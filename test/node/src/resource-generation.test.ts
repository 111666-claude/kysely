import { expect } from './test-setup.js'
import {
  Kysely,
  PostgresAdapter,
  SqliteAdapter,
  SqliteIntrospector,
  SqliteQueryCompiler,
  type DatabaseConnection,
  type Driver,
  type QueryResult,
} from '../../../dist/index.js'

/**
 * Deterministic mock driver/connection for the resource-generation lifecycle
 * tests. Reads are controllable through deferreds and are cancelled through
 * the abort signal passed to `executeQuery`/`streamQuery` (and through the
 * stream iterator's `return()`), mirroring a well-behaved driver.
 */

function deferred<T>(): {
  promise: Promise<T>
  resolve: (value: T | PromiseLike<T>) => void
  reject: (reason?: unknown) => void
} {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

async function waitFor(
  predicate: () => boolean,
  timeout = 5000,
  label = 'condition',
): Promise<void> {
  const start = Date.now()

  while (!predicate()) {
    if (Date.now() - start > timeout) {
      throw new Error(`timed out waiting for ${label}`)
    }

    await new Promise((resolve) => setTimeout(resolve, 2))
  }
}

interface PendingQueryRead {
  promise: Promise<QueryResult<any>>
  signal?: AbortSignal
  cancelled: boolean
  settled: boolean
  succeed(value: QueryResult<any>): void
  fail(error: unknown): void
}

class MockDriver implements Driver {
  readonly supportsMultipleConnections: boolean
  readonly destroyError?: Error

  initCount = 0
  acquireCount = 0
  releaseCount = 0
  destroyCount = 0

  readonly connections: MockConnection[] = []
  readonly pendingQueries: PendingQueryRead[] = []
  readonly streamIterators = new Set<ControllableStreamIterator>()
  destroyed = false

  constructor(
    options: {
      supportsMultipleConnections?: boolean
      destroyError?: Error
    } = {},
  ) {
    this.supportsMultipleConnections =
      options.supportsMultipleConnections ?? true
    this.destroyError = options.destroyError
  }

  async init(): Promise<void> {
    this.initCount++
  }

  async acquireConnection(): Promise<DatabaseConnection> {
    this.acquireCount++
    const connection = new MockConnection(this, this.connections.length + 1)
    this.connections.push(connection)
    return connection
  }

  async releaseConnection(connection: DatabaseConnection): Promise<void> {
    this.releaseCount++
    ;(connection as MockConnection).releaseCount++
  }

  async beginTransaction(): Promise<void> {}
  async commitTransaction(): Promise<void> {}
  async rollbackTransaction(): Promise<void> {}

  async destroy(): Promise<void> {
    this.destroyCount++
    this.destroyed = true

    if (this.destroyError) {
      throw this.destroyError
    }
  }

  async waitForPendingQuery(count = 1): Promise<void> {
    await waitFor(
      () => this.pendingQueries.length >= count,
      5000,
      'a pending query',
    )
  }
}

class MockConnection implements DatabaseConnection {
  readonly driver: MockDriver
  readonly id: number
  releaseCount = 0
  queryCalls = 0
  streamCalls = 0

  constructor(driver: MockDriver, id: number) {
    this.driver = driver
    this.id = id
  }

  async executeQuery<R>(
    _compiledQuery: unknown,
    options?: { signal?: AbortSignal },
  ): Promise<QueryResult<R>> {
    this.queryCalls++

    const d = deferred<QueryResult<R>>()
    const read: PendingQueryRead = {
      promise: d.promise as Promise<QueryResult<any>>,
      signal: options?.signal,
      cancelled: false,
      settled: false,
      succeed: (value) => {
        if (read.settled) return
        read.settled = true
        const index = this.driver.pendingQueries.indexOf(read)
        if (index >= 0) this.driver.pendingQueries.splice(index, 1)
        d.resolve(value as QueryResult<R>)
      },
      fail: (error) => {
        if (read.settled) return
        read.settled = true
        const index = this.driver.pendingQueries.indexOf(read)
        if (index >= 0) this.driver.pendingQueries.splice(index, 1)
        d.reject(error)
      },
    }

    const onAbort = () => {
      read.cancelled = true
      read.fail(read.signal?.reason ?? new Error('query aborted'))
    }

    if (options?.signal) {
      if (options.signal.aborted) {
        onAbort()
      } else {
        options.signal.addEventListener('abort', onAbort, { once: true })
      }
    }

    this.driver.pendingQueries.push(read)
    return d.promise
  }

  streamQuery<R>(
    _compiledQuery: unknown,
    _chunkSize: number,
    options?: { signal?: AbortSignal },
  ): AsyncIterableIterator<QueryResult<R>> {
    this.streamCalls++
    return createControllableStream<R>(this.driver, options?.signal)
  }
}

interface ControllableStreamIterator<R = any> extends AsyncIterableIterator<
  QueryResult<R>
> {
  pushBatch(rows: R[]): void
  endStream(): void
  waitForPendingNext(): Promise<void>
  readonly returnCalls: number
  readonly hasPendingNext: boolean
  readonly pendingCancelled: boolean
}

function createControllableStream<R>(
  driver: MockDriver,
  signal?: AbortSignal,
): ControllableStreamIterator<R> {
  let pending: {
    d: ReturnType<typeof deferred<IteratorResult<QueryResult<R>>>>
    cancelled: boolean
  } | null = null
  const queue: R[][] = []
  let ended = false
  let returnCalls = 0

  const settlePending = (
    settle: (
      d: ReturnType<typeof deferred<IteratorResult<QueryResult<R>>>>,
    ) => void,
  ): void => {
    if (!pending) return
    const current = pending
    pending = null
    settle(current.d)
  }

  const iterator: ControllableStreamIterator<R> = {
    next(): Promise<IteratorResult<QueryResult<R>>> {
      if (queue.length > 0) {
        const rows = queue.shift()!
        return Promise.resolve({
          value: { rows } as QueryResult<R>,
          done: false,
        })
      }

      if (ended) {
        return Promise.resolve({ value: undefined, done: true })
      }

      const d = deferred<IteratorResult<QueryResult<R>>>()
      const read = { d, cancelled: false }
      pending = read

      const onAbort = () => {
        read.cancelled = true
        settlePending((dd) =>
          dd.reject(signal?.reason ?? new Error('stream aborted')),
        )
      }

      if (signal) {
        if (signal.aborted) onAbort()
        else signal.addEventListener('abort', onAbort, { once: true })
      }

      return d.promise
    },

    async return(value?: unknown): Promise<IteratorResult<QueryResult<R>>> {
      returnCalls++
      ended = true
      settlePending((d) => d.resolve({ value: undefined, done: true }))
      return { value: value as QueryResult<R> | undefined, done: true }
    },

    [Symbol.asyncIterator]() {
      return this
    },

    pushBatch(rows: R[]): void {
      if (pending) {
        const current = pending
        pending = null
        current.d.resolve({ value: { rows } as QueryResult<R>, done: false })
      } else {
        queue.push(rows)
      }
    },

    endStream(): void {
      ended = true
      settlePending((d) => d.resolve({ value: undefined, done: true }))
    },

    async waitForPendingNext(): Promise<void> {
      await waitFor(() => pending !== null, 5000, 'a pending stream read')
    },

    get returnCalls(): number {
      return returnCalls
    },

    get hasPendingNext(): boolean {
      return pending !== null
    },

    get pendingCancelled(): boolean {
      return pending?.cancelled ?? false
    },
  }

  driver.streamIterators.add(iterator as ControllableStreamIterator)
  return iterator
}

function createDb(
  driver: MockDriver,
  supportsMultipleConnections = true,
): Kysely<{ person: { id: number } }> {
  return new Kysely<{ person: { id: number } }>({
    dialect: {
      // PostgresAdapter defaults to multiple connections; SqliteAdapter is
      // single-connection and drives the RuntimeDriver mutex.
      createAdapter: () =>
        supportsMultipleConnections
          ? new PostgresAdapter()
          : new SqliteAdapter(),
      createDriver: () => driver,
      createQueryCompiler: () => new SqliteQueryCompiler(),
      createIntrospector: (db) => new SqliteIntrospector(db),
    },
  })
}

async function getStreamIterator(
  driver: MockDriver,
): Promise<ControllableStreamIterator> {
  await waitFor(
    () => driver.streamIterators.size >= 1,
    5000,
    'a stream to be created',
  )
  return [...driver.streamIterators][0]
}

describe('resource generation lifecycle', function () {
  this.timeout(15000)

  it('observes the success terminal state and balances acquire/release over repeats', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)

    for (let i = 0; i < 30; i++) {
      const query = db.selectFrom('person').selectAll().execute()
      await driver.waitForPendingQuery()
      driver.pendingQueries.at(-1)!.succeed({ rows: [{ id: i }] })
      const rows = await query
      expect(rows[0].id).to.equal(i)
    }

    await waitFor(() => driver.releaseCount === 30, 5000, '30 releases')
    expect(driver.acquireCount).to.equal(30)
    expect(driver.releaseCount).to.equal(30)
    expect(driver.pendingQueries).to.have.length(0)

    await db.destroy()
    expect(driver.destroyCount).to.equal(1)
  })

  it('observes the failure terminal state with the original error and releases once', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)
    const originalError = new Error('query blew up')

    const query = db.selectFrom('person').selectAll().execute()
    await driver.waitForPendingQuery()
    driver.pendingQueries[0]!.fail(originalError)

    await expect(query).to.be.rejectedWith(originalError)
    await waitFor(() => driver.releaseCount === 1, 5000, 'one release')
    expect(driver.acquireCount).to.equal(1)
    expect(driver.releaseCount).to.equal(1)

    await db.destroy()
  })

  it('cancels a long query when the driver is closed and releases the connection once', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)

    const query = db.selectFrom('person').selectAll().execute()
    await driver.waitForPendingQuery()
    const read = driver.pendingQueries[0]!

    await db.destroy()

    await expect(query).to.be.rejected
    expect(read.cancelled).to.equal(true)

    await waitFor(() => driver.releaseCount === 1, 5000, 'release after close')
    expect(driver.acquireCount).to.equal(1)
    expect(driver.releaseCount).to.equal(1)
    expect(driver.pendingQueries).to.have.length(0)

    await expect(
      db.selectFrom('person').selectAll().execute(),
    ).to.be.rejectedWith('driver has already been destroyed')
  })

  it('cancels a pending stream read on close, returns the iterator and releases once', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)
    const rows: number[] = []

    const consumer = (async () => {
      for await (const row of db
        .selectFrom('person')
        .selectAll()
        .stream({ chunkSize: 1 })) {
        rows.push(row.id)
      }
    })()

    const stream = await getStreamIterator(driver)
    await stream.waitForPendingNext()
    stream.pushBatch([{ id: 1 }])
    await waitFor(() => rows.length === 1, 5000, 'first streamed row')
    await stream.waitForPendingNext()

    await db.destroy()

    await expect(consumer).to.be.rejected
    expect(stream.returnCalls).to.be.at.least(1)
    expect(stream.hasPendingNext).to.equal(false)

    await waitFor(() => driver.releaseCount === 1, 5000, 'stream release')
    expect(driver.acquireCount).to.equal(1)
    expect(driver.releaseCount).to.equal(1)
  })

  it('preserves the original close error from destroy()', async () => {
    const closeError = new Error('pool close failed')
    const driver = new MockDriver({ destroyError: closeError })
    const db = createDb(driver)

    const query = db.selectFrom('person').selectAll().execute()
    await driver.waitForPendingQuery()
    driver.pendingQueries[0]!.succeed({ rows: [] })
    await query
    await waitFor(() => driver.releaseCount === 1)

    await expect(db.destroy()).to.be.rejectedWith(closeError)
    expect(driver.destroyCount).to.equal(1)
  })

  it('does not accumulate connections or permits across repeated cancel cycles', async () => {
    for (let cycle = 0; cycle < 15; cycle++) {
      const driver = new MockDriver()
      const db = createDb(driver)

      const query = db.selectFrom('person').selectAll().execute()
      await driver.waitForPendingQuery()
      await db.destroy()
      await expect(query).to.be.rejected

      await waitFor(
        () => driver.releaseCount === 1,
        5000,
        `cycle ${cycle} release`,
      )
      expect(driver.acquireCount, `cycle ${cycle} acquire`).to.equal(1)
      expect(driver.releaseCount, `cycle ${cycle} release`).to.equal(1)
      expect(driver.pendingQueries, `cycle ${cycle} pending`).to.have.length(0)
      expect(driver.streamIterators.size, `cycle ${cycle} streams`).to.equal(0)
    }
  })

  it('recovers the single-connection mutex permit after an aborted queued acquire', async () => {
    const driver = new MockDriver({ supportsMultipleConnections: false })
    const db = createDb(driver, false)

    const first = db.selectFrom('person').selectAll().execute()
    await driver.waitForPendingQuery()
    const firstRead = driver.pendingQueries[0]!

    const controller = new AbortController()
    const second = db
      .selectFrom('person')
      .selectAll()
      .execute({ signal: controller.signal })

    await new Promise((resolve) => setTimeout(resolve, 30))
    controller.abort(new Error('cancel queued acquire'))
    await expect(second).to.be.rejectedWith('cancel queued acquire')

    firstRead.succeed({ rows: [{ id: 7 }] })
    const firstRows = await first
    expect(firstRows[0].id).to.equal(7)
    await waitFor(() => driver.releaseCount >= 1)

    const third = db.selectFrom('person').selectAll().execute()
    await driver.waitForPendingQuery(1)
    const thirdRead = driver.pendingQueries[0]!
    thirdRead.succeed({ rows: [{ id: 8 }] })
    const thirdRows = await third
    expect(thirdRows[0].id).to.equal(8)

    await waitFor(() => driver.releaseCount === 2)
    await db.destroy()
  })

  it('keeps ordinary transactions compatible and releases the connection once', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)

    const transaction = db.transaction().execute(async (trx) => {
      return await trx.selectFrom('person').selectAll().execute()
    })

    await driver.waitForPendingQuery()
    driver.pendingQueries[0]!.succeed({ rows: [{ id: 1 }] })

    const rows = await transaction
    expect(rows).to.deep.equal([{ id: 1 }])

    await waitFor(() => driver.releaseCount === 1)
    expect(driver.acquireCount).to.equal(1)
    expect(driver.releaseCount).to.equal(1)

    await db.destroy()
  })

  it('disposes abort scopes for repeated pre-aborted streams and keeps the db usable', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)
    const reason = new Error('pre-aborted stream')

    for (let i = 0; i < 50; i++) {
      await expect(
        (async () => {
          for await (const _row of db
            .selectFrom('person')
            .selectAll()
            .stream({ chunkSize: 1, signal: AbortSignal.abort(reason) })) {
            // noop
          }
        })(),
      ).to.be.rejectedWith(reason)
    }

    expect(driver.acquireCount).to.equal(0)

    const query = db.selectFrom('person').selectAll().execute()
    await driver.waitForPendingQuery()
    driver.pendingQueries[0]!.succeed({ rows: [{ id: 1 }] })
    const rows = await query
    expect(rows[0].id).to.equal(1)

    await waitFor(() => driver.releaseCount === 1)
    await db.destroy()
  })
})
