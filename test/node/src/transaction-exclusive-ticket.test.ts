import * as sinon from 'sinon'
import { setImmediate } from 'node:timers/promises'
import {
  CommittedTransactionError,
  DummyDriver,
  type Generated,
  Kysely,
  PostgresAdapter,
  PostgresIntrospector,
  PostgresQueryCompiler,
  type DatabaseConnection,
  type Driver,
} from '../../../dist/index.js'
import { Deferred } from '../../../dist/util/deferred.js'
import { expect } from './test-setup.js'

interface TestDatabase {
  person: {
    id: Generated<number>
    first_name: string
  }
}

/**
 * Regression coverage for the exclusive transaction ticket:
 *
 * - a callback transaction's implicit rollback is serialized behind a
 *   detached in-flight query instead of racing it / releasing the connection
 * - `Kysely.destroy` waits for an in-flight controlled transaction operation
 * - destroying a database with an idle open controlled transaction resolves
 * - concurrent duplicate commit calls reach the terminal state once and
 *   release the connection exactly once
 */
describe('transaction exclusive ticket', () => {
  const sandbox = sinon.createSandbox()
  let driver: Driver
  let connection: DatabaseConnection
  let db: Kysely<TestDatabase>

  beforeEach(async () => {
    driver = new DummyDriver()
    connection = await driver.acquireConnection()
    sandbox.stub(driver, 'acquireConnection').resolves(connection)

    db = new Kysely<TestDatabase>({
      dialect: {
        createAdapter: () => new PostgresAdapter(),
        createDriver: () => driver,
        createIntrospector: (db) => new PostgresIntrospector(db),
        createQueryCompiler: () => new PostgresQueryCompiler(),
      },
    })
  })

  afterEach(async () => {
    sandbox.restore()
    await db.destroy()
  })

  it('should serialize a callback rollback behind a detached in-flight query', async () => {
    const order: string[] = []
    const writeStarted = new Deferred<void>()
    const finishWrite = new Deferred<void>()

    sandbox.stub(connection, 'executeQuery').callsFake(async (compiled) => {
      if (compiled.sql.includes('insert into "person"')) {
        order.push('write-start')
        writeStarted.resolve()

        try {
          await finishWrite.promise
        } finally {
          order.push('write-end')
        }
      }

      return { rows: [] }
    })

    sandbox.stub(driver, 'rollbackTransaction').callsFake(async () => {
      order.push('rollback')
    })
    sandbox.stub(driver, 'releaseConnection').callsFake(async () => {
      order.push('release')
    })

    const transaction = db.transaction().execute(async (trx) => {
      // Fire a write without awaiting it, then fail the callback while the
      // write is still in flight on the transaction connection.
      const detached = trx
        .insertInto('person')
        .values({ first_name: 'X' })
        .execute()
      detached.catch(() => undefined)

      await setImmediate()
      throw new Error('callback boom')
    })

    await writeStarted.promise
    await setImmediate()
    expect(order).to.not.include('rollback')

    finishWrite.resolve()

    await expect(transaction).to.be.rejectedWith('callback boom')
    await new Promise((resolve) => setTimeout(resolve, 10))

    expect(order.indexOf('write-end')).to.be.lessThan(order.indexOf('rollback'))
    expect(order.indexOf('rollback')).to.be.lessThan(order.indexOf('release'))
  })

  it('should make destroy wait for an in-flight controlled transaction query', async () => {
    const order: string[] = []
    const queryStarted = new Deferred<void>()
    const finishQuery = new Deferred<void>()

    sandbox.stub(connection, 'executeQuery').callsFake(async () => {
      order.push('query-start')
      queryStarted.resolve()
      await finishQuery.promise
      order.push('query-end')
      return { rows: [] }
    })

    sandbox.stub(driver, 'destroy').callsFake(async () => {
      order.push('driver-destroy')
    })

    const trx = await db.startTransaction().execute()
    const query = trx.selectFrom('person').selectAll().execute()

    await queryStarted.promise
    const destroy = db.destroy()
    await setImmediate()

    expect(order).to.not.include('driver-destroy')

    finishQuery.resolve()
    await query
    await destroy

    expect(order.indexOf('query-end')).to.be.lessThan(
      order.indexOf('driver-destroy'),
    )
  })

  it('should resolve destroy for an idle open controlled transaction', async () => {
    const trx = await db.startTransaction().execute()

    await trx.selectFrom('person').selectAll().execute()
    await trx.savepoint('sp').execute()

    await expect(db.destroy()).to.be.fulfilled
  })

  it('should release the connection once when commit is called concurrently twice', async () => {
    const trx = await db.startTransaction().execute()

    const commitSpy = sandbox.spy(driver, 'commitTransaction')
    const releaseSpy = sandbox.spy(driver, 'releaseConnection')

    const results = await Promise.allSettled([
      trx.commit().execute(),
      trx.commit().execute(),
    ])

    expect(results.some((result) => result.status === 'fulfilled')).to.equal(
      true,
    )

    const rejected = results.find((result) => result.status === 'rejected') as
      PromiseRejectedResult | undefined
    expect(rejected).to.not.equal(undefined)
    expect(rejected!.reason).to.be.instanceOf(CommittedTransactionError)

    expect(commitSpy.calledOnce).to.equal(true)
    expect(releaseSpy.calledOnce).to.equal(true)
  })
})
