import { expect } from './test-setup.js'
import {
  Kysely,
  PostgresAdapter,
  SqliteAdapter,
  SqliteDialect,
  SqliteIntrospector,
  SqliteQueryCompiler,
  type DatabaseConnection,
  type Driver,
  type KyselyConfig,
  type Logger,
  type QueryResult,
} from '../../../dist/index.js'
import Database from 'better-sqlite3'

/**
 * Deterministic lifecycle tests for async query streams.
 *
 * A controllable mock driver/connection makes the three terminal states
 * (success / failure / cancellation) and the resource accounting observable
 * without a real database. A real better-sqlite3 dialect covers the sync
 * iterator (`statement.iterate`) integration.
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

interface StreamHooks {
  /** Called when the driver receives the stream call. */
  onStream?: (compiledQuery: {
    sql: string
    parameters: readonly unknown[]
    queryId: { queryId: string }
  }) => void
  /** When true (default), an abort signal rejects a pending read. */
  signalAware?: boolean
}

class ControllableStream<R = any> implements AsyncIterableIterator<
  QueryResult<R>
> {
  readonly #driver: MockDriver
  readonly #signal?: AbortSignal
  #pending: {
    d: ReturnType<typeof deferred<IteratorResult<QueryResult<R>>>>
  } | null = null
  readonly #queue: R[][] = []
  #ended = false
  #returnCalls = 0
  #nextCalls = 0
  abortedBySignal = false

  constructor(driver: MockDriver, signal?: AbortSignal) {
    this.#driver = driver
    this.#signal = signal

    if (signal) {
      if (signal.aborted) {
        this.#onAbort()
      } else {
        signal.addEventListener('abort', () => this.#onAbort(), { once: true })
      }
    }

    driver.streams.add(this)
  }

  #onAbort(): void {
    this.abortedBySignal = true

    if (this.#pending) {
      const pending = this.#pending
      this.#pending = null
      pending.d.reject(this.#signal?.reason ?? new Error('stream aborted'))
    }
  }

  next(): Promise<IteratorResult<QueryResult<R>>> {
    this.#nextCalls++

    if (this.#queue.length > 0) {
      const rows = this.#queue.shift()!
      return Promise.resolve({ value: { rows } as QueryResult<R>, done: false })
    }

    if (this.#ended) {
      return Promise.resolve({ value: undefined, done: true })
    }

    const d = deferred<IteratorResult<QueryResult<R>>>()
    this.#pending = { d }
    return d.promise
  }

  async return(value?: unknown): Promise<IteratorResult<QueryResult<R>>> {
    this.#returnCalls++
    this.#ended = true

    if (this.#pending) {
      const pending = this.#pending
      this.#pending = null
      pending.d.resolve({ value: undefined, done: true })
    }

    return { value: value as QueryResult<R> | undefined, done: true }
  }

  [Symbol.asyncIterator](): this {
    return this
  }

  pushBatch(rows: R[]): void {
    if (this.#pending) {
      const pending = this.#pending
      this.#pending = null
      pending.d.resolve({ value: { rows } as QueryResult<R>, done: false })
    } else {
      this.#queue.push(rows)
    }
  }

  failNext(error: unknown): void {
    if (this.#pending) {
      const pending = this.#pending
      this.#pending = null
      pending.d.reject(error)
    }
  }

  endStream(): void {
    this.#ended = true

    if (this.#pending) {
      const pending = this.#pending
      this.#pending = null
      pending.d.resolve({ value: undefined, done: true })
    }
  }

  async waitForPendingNext(): Promise<void> {
    await waitFor(() => this.#pending !== null, 5000, 'a pending stream read')
  }

  get returnCalls(): number {
    return this.#returnCalls
  }

  get nextCalls(): number {
    return this.#nextCalls
  }

  get hasPendingNext(): boolean {
    return this.#pending !== null
  }
}

class MockConnection implements DatabaseConnection {
  readonly driver: MockDriver
  readonly id: number
  identityAtAcquire: string

  constructor(driver: MockDriver, id: number) {
    this.driver = driver
    this.id = id
    this.identityAtAcquire = driver.currentIdentity
  }

  async executeQuery<R>(): Promise<QueryResult<R>> {
    return { rows: [] }
  }

  streamQuery<R>(
    compiledQuery: Parameters<DatabaseConnection['streamQuery']>[0],
    _chunkSize: number,
    options?: { signal?: AbortSignal },
  ): AsyncIterableIterator<QueryResult<R>> {
    this.driver.lastCompiledQuery = compiledQuery as never
    this.driver.lastStreamIdentity = this.identityAtAcquire

    if (this.driver.streamQueryError) {
      throw this.driver.streamQueryError
    }

    return new ControllableStream<R>(
      this.driver,
      this.driver.hooks.signalAware === false ? undefined : options?.signal,
    )
  }
}

class MockDriver implements Driver {
  readonly streams = new Set<ControllableStream>()
  readonly connections: MockConnection[] = []

  initCount = 0
  acquireCount = 0
  releaseCount = 0
  destroyCount = 0
  currentIdentity = 'identity-A'
  lastStreamIdentity: string | undefined
  streamQueryError: unknown
  lastCompiledQuery:
    | {
        sql: string
        parameters: readonly unknown[]
        queryId: { queryId: string }
      }
    | undefined
  hooks: StreamHooks = {}

  async init(): Promise<void> {
    this.initCount++
  }

  async acquireConnection(): Promise<DatabaseConnection> {
    this.acquireCount++
    const connection = new MockConnection(this, this.acquireCount)
    this.connections.push(connection)
    return connection
  }

  async releaseConnection(_connection: DatabaseConnection): Promise<void> {
    this.releaseCount++
  }

  async beginTransaction(): Promise<void> {}
  async commitTransaction(): Promise<void> {}
  async rollbackTransaction(): Promise<void> {}

  async destroy(): Promise<void> {
    this.destroyCount++
  }

  async waitForStream(count = 1): Promise<ControllableStream> {
    await waitFor(
      () => this.streams.size >= count,
      5000,
      `${count} stream(s) created`,
    )
    return [...this.streams][this.streams.size - 1]
  }
}

function createDb(
  driver: MockDriver,
  options: { singleConnection?: boolean; log?: Logger } = {},
): Kysely<{ person: { id: number; secret_col: string | null } }> {
  const config: KyselyConfig = {
    dialect: {
      createAdapter: () =>
        options.singleConnection ? new SqliteAdapter() : new PostgresAdapter(),
      createDriver: () => driver,
      createQueryCompiler: () => new SqliteQueryCompiler(),
      createIntrospector: (db) => new SqliteIntrospector(db),
    },
    ...(options.log ? { log: options.log } : {}),
  }

  return new Kysely<{ person: { id: number; secret_col: string | null } }>(
    config,
  )
}

describe('stream lifecycle hardening (uid1225)', function () {
  this.timeout(20000)

  it('observes the success terminal state and balances acquire/release over repeats', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)

    for (let cycle = 0; cycle < 25; cycle++) {
      const stream = db
        .selectFrom('person')
        .selectAll()
        .stream({ chunkSize: 4 })

      const collected: number[] = []

      const consumer = (async () => {
        for await (const row of stream) {
          collected.push(row.id)
        }
      })()

      const mockStream = await driver.waitForStream(cycle + 1)
      await mockStream.waitForPendingNext()
      mockStream.pushBatch(
        Array.from({ length: 4 }, (_, i) => ({ id: cycle * 10 + i })),
      )
      await waitFor(() => collected.length === 4, 5000, `cycle ${cycle} rows`)
      mockStream.endStream()
      await consumer

      expect(collected).to.deep.equal([0, 1, 2, 3].map((i) => cycle * 10 + i))
      expect(mockStream.returnCalls, `cycle ${cycle} return once`).to.equal(1)
    }

    await waitFor(() => driver.releaseCount === 25, 5000, '25 releases')
    expect(driver.acquireCount).to.equal(25)
    expect(driver.releaseCount).to.equal(25)
    expect([...driver.streams].every((s) => s.returnCalls === 1)).to.equal(true)

    await db.destroy()
    expect(driver.destroyCount).to.equal(1)
  })

  it('observes the failure terminal state, keeps the query id and never adds parameters', async () => {
    const secret = 'super-secret-token-42'
    const driver = new MockDriver()
    const db = createDb(driver)
    const decodeError = new Error('cannot decode column "payload"')

    const consumer = (async () => {
      const rows: number[] = []

      for await (const row of db
        .selectFrom('person')
        .select('id')
        .where('secret_col', '=', secret)
        .stream({ chunkSize: 1 })) {
        rows.push(row.id)
      }

      return rows
    })()

    const mockStream = await driver.waitForStream()
    await mockStream.waitForPendingNext()
    mockStream.failNext(decodeError)

    const caught = await consumer.then(
      () => {
        throw new Error('stream should have failed')
      },
      (error) => error as unknown as Error & { queryId?: string },
    )

    // The original error identity/message is preserved (no wrapping).
    expect(caught).to.equal(decodeError)
    // The error carries the query id of the executed query.
    expect(caught.queryId).to.equal(driver.lastCompiledQuery?.queryId.queryId)
    expect(caught.queryId).to.be.a('string').and.have.length.greaterThan(0)
    // Kysely must not append the bound parameters (which contain the secret).
    expect(caught.message).to.not.include(secret)
    expect(JSON.stringify(caught)).to.not.include(secret)
    expect(driver.lastCompiledQuery?.parameters).to.include(secret)

    await waitFor(() => driver.releaseCount === 1, 5000, 'one release')
    expect(driver.acquireCount).to.equal(1)
    expect(driver.releaseCount).to.equal(1)
    expect(mockStream.returnCalls).to.equal(1)
    expect(mockStream.hasPendingNext).to.equal(false)

    await db.destroy()
  })

  it('delivers buffered rows before a later decode error and releases once', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)
    const laterError = new TypeError('decode failed at row 2')

    const rows: number[] = []
    let caughtError: unknown
    const consumer = (async () => {
      for await (const row of db.selectFrom('person').selectAll().stream()) {
        rows.push(row.id)
      }
    })()

    const mockStream = await driver.waitForStream()
    await mockStream.waitForPendingNext()
    mockStream.pushBatch([{ id: 1 }, { id: 2 }])
    await waitFor(() => rows.length === 2, 5000, 'two buffered rows')
    await mockStream.waitForPendingNext()
    mockStream.failNext(laterError)

    try {
      await consumer
      throw new Error('stream should have failed')
    } catch (error) {
      caughtError = error
    }

    expect(caughtError).to.equal(laterError)
    expect(rows).to.deep.equal([1, 2])
    expect((caughtError as { queryId?: string }).queryId).to.equal(
      driver.lastCompiledQuery?.queryId.queryId,
    )

    await waitFor(() => driver.releaseCount === 1, 5000, 'release after error')
    expect(mockStream.returnCalls).to.equal(1)
    expect(driver.acquireCount).to.equal(1)
    expect(driver.releaseCount).to.equal(1)

    await db.destroy()
  })

  it('observes the cancellation terminal state on consumer break and releases promptly', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)
    const consumed: number[] = []

    const consumer = (async () => {
      for await (const row of db
        .selectFrom('person')
        .selectAll()
        .stream({ chunkSize: 1 })) {
        consumed.push(row.id)

        if (consumed.length === 1) {
          break
        }
      }
    })()

    const mockStream = await driver.waitForStream()
    await mockStream.waitForPendingNext()
    mockStream.pushBatch([{ id: 1 }])
    await waitFor(() => consumed.length === 1, 5000, 'first row')

    await consumer

    // Give any cleanup microtasks/ticks a chance to run.
    await new Promise((resolve) => setTimeout(resolve, 50))

    expect(consumed).to.deep.equal([1])
    expect(mockStream.returnCalls).to.equal(1)
    expect(mockStream.nextCalls).to.equal(1, 'no read after break')
    expect(mockStream.hasPendingNext).to.equal(false)

    await waitFor(() => driver.releaseCount === 1, 5000, 'release after break')
    expect(driver.acquireCount).to.equal(1)
    expect(driver.releaseCount).to.equal(1)

    await db.destroy()
  })

  it('cancels via AbortSignal while a read is pending with the stable reason and timing', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)
    const controller = new AbortController()
    const reason = new Error('cancel the stream')

    const consumer = (async () => {
      for await (const _row of db
        .selectFrom('person')
        .selectAll()
        .stream({ chunkSize: 1, signal: controller.signal })) {
        // no rows are ever pushed; the read stays pending
      }
    })()

    const mockStream = await driver.waitForStream()
    await mockStream.waitForPendingNext()

    controller.abort(reason)

    const error = await consumer.then(
      () => {
        throw new Error('stream should have been aborted')
      },
      (e) => e as Error & { __kysely_timing__?: string },
    )

    expect(error).to.equal(reason)
    expect(error.__kysely_timing__).to.equal('during query streaming')
    expect(mockStream.abortedBySignal).to.equal(true)
    expect(mockStream.returnCalls).to.be.greaterThanOrEqual(1)

    await waitFor(() => driver.releaseCount === 1, 5000, 'release after abort')
    expect(driver.acquireCount).to.equal(1)
    expect(driver.releaseCount).to.equal(1)
    expect(mockStream.hasPendingNext).to.equal(false)

    await db.destroy()
  })

  it('keeps the "during result transformation" timing when aborted by a plugin', async () => {
    const driver = new MockDriver()
    const abortController = new AbortController()
    const reason = new Error('abort during transform')
    const db = createDb(driver).withPlugin({
      transformQuery: (args) => args.node,
      transformResult: async (args) => {
        abortController.abort(reason)
        return args.result
      },
    })

    const consumer = (async () => {
      for await (const _row of db
        .selectFrom('person')
        .selectAll()
        .stream({ chunkSize: 1, signal: abortController.signal })) {
        // noop
      }
    })()

    const mockStream = await driver.waitForStream()
    await mockStream.waitForPendingNext()
    mockStream.pushBatch([{ id: 1 }])

    const error = await consumer.then(
      () => {
        throw new Error('stream should have been aborted')
      },
      (e) => e as Error & { __kysely_timing__?: string },
    )

    expect(error).to.equal(reason)
    expect(error.__kysely_timing__).to.equal('during result transformation')

    await waitFor(() => driver.releaseCount === 1, 5000, 'release')
    await db.destroy()
  })

  it('rejects a pre-aborted stream before acquiring a connection and stays usable', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)
    const reason = new Error('already aborted')
    const signal = AbortSignal.abort(reason)

    for (let i = 0; i < 50; i++) {
      let caught: unknown

      try {
        for await (const _row of db
          .selectFrom('person')
          .selectAll()
          .stream({ chunkSize: 1, signal })) {
          // noop
        }
      } catch (error) {
        caught = error
      }

      expect(caught, `iteration ${i}`).to.equal(reason)
      expect(
        (caught as Error & { __kysely_timing__?: string }).__kysely_timing__,
        `iteration ${i}`,
      ).to.equal('before connection acquisition')
    }

    expect(driver.acquireCount).to.equal(0)
    expect(driver.streams.size).to.equal(0)

    // The instance is still fully usable. MockConnection.executeQuery resolves
    // with an empty result and the connection is released once.
    const rows = await db.selectFrom('person').selectAll().execute()
    expect(rows).to.deep.equal([])

    await waitFor(() => driver.releaseCount === 1, 5000, 'execute release')
    expect(driver.acquireCount).to.equal(1)
    expect(driver.releaseCount).to.equal(1)

    await db.destroy()
  })

  it('does not accumulate connections or mutex permits across repeated break cycles', async () => {
    const driver = new MockDriver()
    const db = createDb(driver, { singleConnection: true })

    for (let cycle = 0; cycle < 15; cycle++) {
      const consumer = (async () => {
        for await (const row of db
          .selectFrom('person')
          .selectAll()
          .stream({ chunkSize: 1 })) {
          if (row.id === 1) {
            break
          }
        }
      })()

      const mockStream = await driver.waitForStream(cycle + 1)
      await mockStream.waitForPendingNext()
      mockStream.pushBatch([{ id: 1 }])
      await consumer

      await waitFor(
        () => driver.releaseCount === cycle + 1,
        5000,
        `cycle ${cycle} release`,
      )
      expect(driver.acquireCount, `cycle ${cycle} acquire`).to.equal(cycle + 1)
      expect(driver.releaseCount, `cycle ${cycle} release`).to.equal(cycle + 1)
      expect(mockStream.returnCalls, `cycle ${cycle} return`).to.equal(1)
    }

    // A subsequent ordinary query can still acquire the single-connection
    // mutex permit.
    await db.selectFrom('person').selectAll().execute()
    await waitFor(() => driver.releaseCount === 16, 5000, 'final release')

    await db.destroy()
  })

  it('applies identity/permission changes to later streams and keeps secrets out of errors and logs', async () => {
    const capturedLogEvents: unknown[] = []
    const driver = new MockDriver()
    const logger: Logger = (event) => {
      capturedLogEvents.push(event)
    }
    const db = createDb(driver, { log: logger })
    const secret = 'rotating-secret-value'

    // First stream runs under identity-A.
    const first = (async () => {
      for await (const _row of db
        .selectFrom('person')
        .selectAll()
        .where('secret_col', '=', secret)
        .stream()) {
        // noop
      }
    })()
    const firstStream = await driver.waitForStream(1)
    await firstStream.waitForPendingNext()
    firstStream.endStream()
    await first
    expect(driver.lastStreamIdentity).to.equal('identity-A')
    await waitFor(() => driver.releaseCount === 1, 5000, 'first release')

    // Identity/permission changes before the next operation.
    driver.currentIdentity = 'identity-B-rotated'

    const second = (async () => {
      const rows: number[] = []
      for await (const row of db.selectFrom('person').selectAll().stream()) {
        rows.push(row.id)
      }
      return rows
    })()
    const secondStream = await driver.waitForStream(2)
    await secondStream.waitForPendingNext()
    secondStream.pushBatch([{ id: 7 }])
    secondStream.endStream()
    expect(await second).to.deep.equal([7])
    expect(driver.lastStreamIdentity).to.equal('identity-B-rotated')

    await waitFor(() => driver.releaseCount === 2, 5000, 'second release')

    // A failing stream must not surface the secret in the thrown error.
    const failing = (async () => {
      for await (const _row of db
        .selectFrom('person')
        .selectAll()
        .where('secret_col', '=', secret)
        .stream()) {
        // noop
      }
    })()
    const failingStream = await driver.waitForStream(3)
    await failingStream.waitForPendingNext()
    failingStream.failNext(new Error('connection reset by peer'))

    const error = (await failing.catch((e) => e)) as Error
    expect(error.message).to.equal('connection reset by peer')
    expect(error).to.have.property('queryId')
    expect(JSON.stringify(error)).to.not.include(secret)

    await waitFor(() => driver.releaseCount === 3, 5000, 'failing release')

    // The custom logger receives structured events; Kysely's own error text
    // (the driver error message) contains no bound parameter.
    const errorLogEvents = capturedLogEvents.filter(
      (event) => (event as { level?: string }).level === 'error',
    )
    expect(errorLogEvents.length).to.be.greaterThan(0)
    for (const event of errorLogEvents) {
      const e = event as { error?: unknown }
      expect(
        e.error instanceof Error ? e.error.message : String(e.error),
      ).to.not.include(secret)
    }

    await db.destroy()
  })

  it('keeps ordinary execute and executeTakeFirst compatible', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)

    const rows = await db.selectFrom('person').selectAll().execute()
    expect(rows).to.deep.equal([])
    await waitFor(() => driver.releaseCount === 1, 5000, 'execute release')

    const first = await db.selectFrom('person').selectAll().executeTakeFirst()
    expect(first).to.be.undefined

    await waitFor(() => driver.releaseCount === 2, 5000, 'takeFirst release')
    expect(driver.acquireCount).to.equal(2)
    expect(driver.releaseCount).to.equal(2)

    await db.destroy()
  })

  it('annotates and releases when the driver throws synchronously from streamQuery', async () => {
    const driver = new MockDriver()
    const db = createDb(driver)
    const setupError = new Error('streaming is not supported by this driver')
    driver.streamQueryError = setupError

    let caught: unknown

    try {
      for await (const _row of db.selectFrom('person').selectAll().stream()) {
        // noop
      }
    } catch (error) {
      caught = error
    }

    expect(caught).to.equal(setupError)
    expect((caught as { queryId?: string }).queryId).to.equal(
      driver.lastCompiledQuery?.queryId.queryId,
    )

    await waitFor(
      () => driver.releaseCount === 1,
      5000,
      'release after sync throw',
    )
    expect(driver.acquireCount).to.equal(1)
    expect(driver.releaseCount).to.equal(1)
    expect(driver.streams.size).to.equal(0)

    await db.destroy()
  })

  it('removes the forwarding listener from the caller signal on every settled stream', async () => {
    // Duck-typed signal that records listener registration/removal so listener
    // accumulation across repeated streams is observable.
    class CountingSignal {
      aborted = false
      reason = undefined
      adds = 0
      removes = 0
      #listeners = new Set<() => void>()

      addEventListener(_type: string, listener: () => void): void {
        this.adds++
        this.#listeners.add(listener)
      }

      removeEventListener(_type: string, listener: () => void): void {
        this.removes++
        this.#listeners.delete(listener)
      }
    }

    const driver = new MockDriver()
    const db = createDb(driver)

    for (let cycle = 0; cycle < 20; cycle++) {
      const signal = new CountingSignal()
      const consumer = (async () => {
        for await (const _row of db
          .selectFrom('person')
          .selectAll()
          .stream({ signal: signal as unknown as AbortSignal })) {
          // noop
        }
      })()

      const mockStream = await driver.waitForStream(cycle + 1)
      await mockStream.waitForPendingNext()
      mockStream.endStream()
      await consumer

      expect(signal.adds, `cycle ${cycle} add`).to.equal(1)
      expect(signal.removes, `cycle ${cycle} remove`).to.equal(1)
    }

    await waitFor(() => driver.releaseCount === 20, 5000, '20 releases')
    await db.destroy()
  })

  it('works with the real sqlite sync iterator and releases on break and full drain', async () => {
    const sqlite = new Database(':memory:')
    sqlite.exec('create table person (id integer primary key)')

    for (let i = 1; i <= 100; i++) {
      sqlite.prepare('insert into person (id) values (?)').run(i)
    }

    const db = new Kysely<{ person: { id: number } }>({
      dialect: new SqliteDialect({ database: async () => sqlite }),
    })

    // Full drain.
    const all: number[] = []
    for await (const row of db
      .selectFrom('person')
      .select('id')
      .orderBy('id')
      .stream(10)) {
      all.push(row.id)
    }
    expect(all).to.have.length(100)
    expect(all[0]).to.equal(1)
    expect(all[99]).to.equal(100)

    // Early break releases the connection/statement promptly and the db
    // remains usable.
    const firstHalf: number[] = []
    for await (const row of db
      .selectFrom('person')
      .select('id')
      .orderBy('id')
      .stream(10)) {
      firstHalf.push(row.id)
      if (firstHalf.length === 25) {
        break
      }
    }
    expect(firstHalf).to.have.length(25)

    const count = await db
      .selectFrom('person')
      .select(db.fn.countAll().as('count'))
      .executeTakeFirstOrThrow()
    expect(Number(count.count)).to.equal(100)

    await db.destroy()
    expect(sqlite.open).to.equal(false)
  })
})
