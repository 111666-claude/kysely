import type { ConnectionProvider } from '../driver/connection-provider.js'
import type {
  DatabaseConnection,
  QueryResult,
} from '../driver/database-connection.js'
import type { CompiledQuery } from '../query-compiler/compiled-query.js'
import type { KyselyPlugin } from '../plugin/kysely-plugin.js'
import { freeze } from '../util/object-utils.js'
import type { QueryId } from '../util/query-id.js'
import type { DialectAdapter } from '../dialect/dialect-adapter.js'
import type { QueryExecutor } from './query-executor.js'
import { provideControlledConnection } from '../util/provide-controlled-connection.js'
import {
  type AbortableOperationOptions,
  type AbortableQueryOptions,
  ABORTED,
  assertNotAborted,
  combineAbortSignals,
  getInflightQueryAbortHandler,
  printBackgroundFail,
  throwReasonWithTiming,
} from '../util/abort.js'
import { Deferred } from '../util/deferred.js'
import { ResourceGeneration } from '../util/resource-generation.js'
import type { RootOperationNode } from '../operation-node/root-operation-node.js'

const NO_PLUGINS: ReadonlyArray<KyselyPlugin> = freeze([])

export abstract class QueryExecutorBase implements QueryExecutor {
  readonly #plugins: ReadonlyArray<KyselyPlugin>
  readonly #generation: ResourceGeneration

  constructor(
    plugins: ReadonlyArray<KyselyPlugin> = NO_PLUGINS,
    generation?: ResourceGeneration,
  ) {
    this.#plugins = plugins
    this.#generation = generation ?? new ResourceGeneration()
  }

  /**
   * The resource generation all queries and streams executed by this executor
   * are bound to. It is shared with the `RuntimeDriver` of the same `Kysely`
   * instance and closed by `destroy()`.
   *
   * @internal
   */
  protected get generation(): ResourceGeneration {
    return this.#generation
  }

  abstract get adapter(): DialectAdapter

  get plugins(): ReadonlyArray<KyselyPlugin> {
    return this.#plugins
  }

  transformQuery<T extends RootOperationNode>(node: T, queryId: QueryId): T {
    for (const plugin of this.#plugins) {
      const transformedNode = plugin.transformQuery({ node, queryId })

      // We need to do a runtime check here. There is no good way
      // to write types that enforce this constraint.
      if (transformedNode.kind === node.kind) {
        node = transformedNode as T
      } else {
        throw new Error(
          [
            `KyselyPlugin.transformQuery must return a node`,
            `of the same kind that was given to it.`,
            `The plugin was given a ${node.kind}`,
            `but it returned a ${transformedNode.kind}`,
          ].join(' '),
        )
      }
    }

    return node
  }

  abstract compileQuery(
    node: RootOperationNode,
    queryId: QueryId,
  ): CompiledQuery

  abstract provideConnection<T>(
    consumer: (connection: DatabaseConnection) => Promise<T>,
    options?: AbortableOperationOptions,
  ): Promise<T>

  async executeQuery<R>(
    compiledQuery: CompiledQuery,
    options?: AbortableQueryOptions,
  ): Promise<QueryResult<R>> {
    const { inflightQueryAbortStrategy = 'ignore query', signal: userSignal } =
      options || {}

    // Bind the query to the current resource generation. The generation signal
    // is aborted by `Kysely.destroy()` even when the caller didn't pass a signal,
    // so a query in flight when the driver is closed is cancelled instead of
    // leaving its read and connection occupied.
    const abortScope = combineAbortSignals(userSignal, this.generation.signal)
    const signal = abortScope.signal

    try {
      assertNotAborted(signal, 'before query execution')

      // The database-side abort strategy is a caller opt-in tied to a caller
      // signal; generation close only drives the generic signal/race teardown.
      const effectiveAbortStrategy = userSignal
        ? inflightQueryAbortStrategy
        : 'ignore query'

      options = freeze({ signal })

      const { connection, release } = await provideControlledConnection(
        this,
        options,
      )

      const controlConnectionProvider = this.provideConnection.bind(this)
      const { promise: abortPromise, resolve } = new Deferred<typeof ABORTED>()

      const abortListener = () => resolve(ABORTED)
      signal.addEventListener('abort', abortListener, { once: true })

      try {
        assertNotAborted(signal, 'before query execution', release)

        const inflightQueryAbortHandler = getInflightQueryAbortHandler(
          effectiveAbortStrategy,
          connection,
          release,
        )

        if (inflightQueryAbortHandler && connection.collectSessionInfo) {
          assertNotAborted(signal, 'before query execution', release)

          const collectPromise = connection.collectSessionInfo()

          const result = await Promise.race([
            abortPromise,
            collectPromise,
          ]).catch((error) => {
            release()
            throw error
          })

          if (result === ABORTED) {
            void collectPromise
              .catch(printBackgroundFail('collectSessionInfo'))
              .finally(release)

            throwReasonWithTiming(signal.reason, 'before query execution')
          }
        }

        const queryPromise = connection.executeQuery(compiledQuery, options)

        const result = await Promise.race([abortPromise, queryPromise])
          // only the query can error. in that case, we want to release immediately.
          .catch((error) => {
            release()
            throw error
          })

        if (result === ABORTED) {
          void Promise.allSettled([
            queryPromise.catch(printBackgroundFail('query')),
            inflightQueryAbortHandler?.(controlConnectionProvider).catch(
              printBackgroundFail('inflightQueryAbortHandler'),
            ),
          ])
            // the abort handler might use the same connection that runs the query.
            .finally(release)

          throwReasonWithTiming(signal.reason, 'during query execution')
        } else {
          release()
        }

        const transformPromise = this.#transformResult<R>(
          result,
          compiledQuery.queryId,
          options,
        )

        const transformedResult = await Promise.race([
          abortPromise,
          transformPromise,
        ])

        if (transformedResult === ABORTED) {
          transformPromise.catch(printBackgroundFail('plugins.transformResult'))

          throwReasonWithTiming(signal.reason, 'during result transformation')
        }

        return transformedResult
      } finally {
        resolve(ABORTED)
        signal.removeEventListener('abort', abortListener)
      }
    } finally {
      abortScope.dispose()
    }
  }

  async *stream<R>(
    compiledQuery: CompiledQuery,
    chunkSize: number,
    options?: AbortableOperationOptions,
  ): AsyncIterableIterator<QueryResult<R>> {
    const { signal: userSignal } = options || {}

    // Bind the stream to the resource generation as well: closing the owning
    // `Kysely` aborts the signal handed to the connection and the loop races
    // pending reads against it, so an unfinished stream read is cancelled and
    // the underlying iterator is returned instead of keeping the connection
    // and background reads occupied.
    const abortScope = combineAbortSignals(userSignal, this.generation.signal)
    const signal = abortScope.signal
    const streamOptions = freeze({ signal })

    let connection: DatabaseConnection | undefined
    let release: (() => void) | undefined
    let asyncIterator: AsyncIterableIterator<QueryResult<R>> | undefined
    let releasePrerequisite: Promise<unknown> | undefined

    try {
      assertNotAborted(signal, 'before connection acquisition')

      const controlledConnection = await provideControlledConnection(
        this,
        streamOptions,
      )
      connection = controlledConnection.connection
      release = controlledConnection.release

      assertNotAborted(signal, 'before query streaming', release)

      const { queryId } = compiledQuery

      asyncIterator = connection.streamQuery(
        compiledQuery,
        chunkSize,
        streamOptions,
      )

      while (true) {
        assertNotAborted(signal, 'during query streaming')

        // A fresh abort race per wait keeps the abort deferred and its signal
        // listener local to this iteration and disposes them as soon as the
        // wait settles. Racing every row against one stream-long abort promise
        // would accumulate reactions (and retain every row) for the stream's
        // lifetime (see kysely#2419).
        const nextRace = createAbortRace(signal)
        const nextPromise = asyncIterator.next()

        let nextResult: IteratorResult<QueryResult<R>> | typeof ABORTED
        try {
          nextResult = await nextRace.race(nextPromise)
        } finally {
          nextRace.dispose()
        }

        if (nextResult === ABORTED) {
          releasePrerequisite = nextPromise.catch(
            printBackgroundFail('iterator.next'),
          )

          throwReasonWithTiming(signal.reason, 'during query streaming')
        }

        if (nextResult.done) {
          break
        }

        // Attach the abort race BEFORE starting the transformation: a plugin's
        // `transformResult` may abort the signal synchronously while it runs.
        const transformRace = createAbortRace(signal)
        const transformPromise = this.#transformResult<R>(
          nextResult.value,
          queryId,
          streamOptions,
        )

        let transformedResult: QueryResult<R> | typeof ABORTED
        try {
          transformedResult = await transformRace.race(transformPromise)
        } finally {
          transformRace.dispose()
        }

        if (transformedResult === ABORTED) {
          releasePrerequisite = transformPromise.catch(
            printBackgroundFail('plugins.transformResult'),
          )

          throwReasonWithTiming(signal.reason, 'during result transformation')
        }

        yield transformedResult
      }
    } finally {
      const cleanup = (asyncIterator?.return?.() || Promise.resolve())
        .finally(() => releasePrerequisite)
        .finally(() => release?.())

      if (!releasePrerequisite) {
        await cleanup
      }

      // Remove the forwarding listeners from the caller and generation signals
      // even if acquisition or an early abort assertion failed.
      abortScope.dispose()
    }
  }

  abstract withConnectionProvider(
    connectionProvider: ConnectionProvider,
  ): QueryExecutorBase

  abstract withPlugin(plugin: KyselyPlugin): QueryExecutorBase
  abstract withPlugins(plugin: ReadonlyArray<KyselyPlugin>): QueryExecutorBase
  abstract withPluginAtFront(plugin: KyselyPlugin): QueryExecutorBase
  abstract withoutPlugins(): QueryExecutorBase

  async #transformResult<T>(
    result: QueryResult<any>,
    queryId: QueryId,
    options?: AbortableOperationOptions | undefined,
  ): Promise<QueryResult<T>> {
    const { signal } = options || {}

    for (const plugin of this.#plugins) {
      result = await plugin.transformResult(freeze({ queryId, result, signal }))
    }

    return result
  }
}

/**
 * Creates a per-wait abort race for a stream iteration.
 *
 * The abort deferred and the `abort` listener are local to a single `next()`
 * or result-transformation wait and are disposed by {@link AbortRace.dispose}
 * as soon as the race settles. This avoids accumulating reactions (and the
 * rows they close over) on a stream-long abort promise.
 */
function createAbortRace(signal: AbortSignal): AbortRace {
  const { promise: abortPromise, resolve } = new Deferred<typeof ABORTED>()

  const abortListener = () => resolve(ABORTED)
  signal.addEventListener('abort', abortListener, { once: true })

  return {
    race<T>(promise: Promise<T>): Promise<T | typeof ABORTED> {
      return Promise.race([promise, abortPromise])
    },
    dispose(): void {
      signal.removeEventListener('abort', abortListener)
      resolve(ABORTED)
    },
  }
}

interface AbortRace {
  race<T>(promise: Promise<T>): Promise<T | typeof ABORTED>
  dispose(): void
}
