import type { ConnectionProvider } from '../driver/connection-provider.js'
import type {
  DatabaseConnection,
  QueryResult,
} from '../driver/database-connection.js'
import type { CompiledQuery } from '../query-compiler/compiled-query.js'
import type { KyselyPlugin } from '../plugin/kysely-plugin.js'
import { freeze } from '../util/object-utils.js'
import { markErrorWithQueryId, type QueryId } from '../util/query-id.js'
import type { DialectAdapter } from '../dialect/dialect-adapter.js'
import type { QueryExecutor } from './query-executor.js'
import {
  provideControlledConnection,
  type ControlledConnection,
} from '../util/provide-controlled-connection.js'
import {
  type AbortableOperationOptions,
  type AbortableQueryOptions,
  ABORTED,
  assertNotAborted,
  createAbortRace,
  getInflightQueryAbortHandler,
  printBackgroundFail,
  throwReasonWithTiming,
} from '../util/abort.js'
import { Deferred } from '../util/deferred.js'
import type { RootOperationNode } from '../operation-node/root-operation-node.js'

const NO_PLUGINS: ReadonlyArray<KyselyPlugin> = freeze([])

/**
 * Reason used to abort a stream's single cancellation source when the consumer
 * closes the stream early (break or `iterator.return()`). This never reaches
 * the consumer as an error: an early close is a normal terminal state for the
 * consumer. It only notifies signal-aware drivers and pending reads.
 */
const CONSUMER_CANCELLED_REASON: Error = new Error(
  'The query stream was cancelled by the consumer.',
)

/**
 * The single cancellation source owned by one {@link QueryExecutorBase.stream}
 * call.
 *
 * It forwards the caller's `AbortSignal` (preserving its reason) and can be
 * cancelled once when the consumer closes the stream without exhausting it.
 * The signal exposed via {@link StreamCancellation.signal} is the only signal
 * handed to the driver and used by the per-wait abort races, so every
 * cancellation trigger converges on one source.
 */
class StreamCancellation {
  readonly #controller = new AbortController()
  #removeExternalListener: (() => void) | undefined

  constructor(externalSignal?: AbortSignal) {
    if (!externalSignal) {
      return
    }

    if (externalSignal.aborted) {
      this.#controller.abort(externalSignal.reason)
      return
    }

    const listener = () => {
      if (!this.#controller.signal.aborted) {
        this.#controller.abort(externalSignal.reason)
      }
    }

    externalSignal.addEventListener('abort', listener, { once: true })
    this.#removeExternalListener = () =>
      externalSignal.removeEventListener('abort', listener)
  }

  get signal(): AbortSignal {
    return this.#controller.signal
  }

  cancel(reason?: unknown): void {
    if (!this.#controller.signal.aborted) {
      this.#controller.abort(reason)
    }
  }

  /**
   * Removes the forwarding listener from the caller's signal. Must be called
   * when the stream settles so repeated streams don't accumulate listeners on
   * long-lived caller signals.
   */
  disposeExternal(): void {
    this.#removeExternalListener?.()
    this.#removeExternalListener = undefined
  }
}

export abstract class QueryExecutorBase implements QueryExecutor {
  readonly #plugins: ReadonlyArray<KyselyPlugin>

  constructor(plugins: ReadonlyArray<KyselyPlugin> = NO_PLUGINS) {
    this.#plugins = plugins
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
    const { inflightQueryAbortStrategy = 'ignore query', signal } =
      options || {}

    // intentionally isolating the simple common case from the new cancellation flow.
    if (!signal) {
      const result = await this.provideConnection(async (connection) => {
        return await connection.executeQuery(compiledQuery)
      }, options)

      return await this.#transformResult<R>(result, compiledQuery.queryId)
    }

    assertNotAborted(signal, 'before query execution')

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
        inflightQueryAbortStrategy,
        connection,
        release,
      )

      if (inflightQueryAbortHandler && connection.collectSessionInfo) {
        assertNotAborted(signal, 'before query execution', release)

        const collectPromise = connection.collectSessionInfo()

        const result = await Promise.race([abortPromise, collectPromise]).catch(
          (error) => {
            release()
            throw error
          },
        )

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
  }

  async *stream<R>(
    compiledQuery: CompiledQuery,
    chunkSize: number,
    options?: AbortableOperationOptions,
  ): AsyncIterableIterator<QueryResult<R>> {
    const externalSignal = options?.signal
    const { queryId } = compiledQuery

    // One cancellation source per stream. Caller abort, consumer break and
    // explicit iterator return all converge here. The signal is the only one
    // passed to the driver and the per-wait races.
    const cancellation = new StreamCancellation(externalSignal)
    const signal = cancellation.signal
    const streamOptions: AbortableOperationOptions = freeze({ signal })

    let controlledConnection: ControlledConnection | undefined
    let asyncIterator: AsyncIterableIterator<QueryResult<R>> | undefined
    let releasePrerequisite: Promise<unknown> | undefined

    // The underlying iterator is closed and the connection released at most
    // once each, no matter which terminal path the stream takes.
    let iteratorReturned = false
    let connectionReleased = false

    // 'open' means the generator left the loop without a terminal outcome,
    // which only happens when the consumer closed the stream early.
    let streamOutcome: 'open' | 'completed' | 'failed' | 'cancelled' = 'open'

    const releaseConnectionOnce = (): void => {
      if (connectionReleased) {
        return
      }

      connectionReleased = true
      controlledConnection?.release()
    }

    const returnIteratorOnce = async (): Promise<void> => {
      if (iteratorReturned) {
        return
      }

      iteratorReturned = true

      if (!asyncIterator?.return) {
        return
      }

      try {
        await asyncIterator.return()
      } catch (error) {
        // Teardown failures must not mask the stream's terminal error or hang
        // the cleanup. The driver's own iterator `finally` still runs.
        printBackgroundFail('stream iterator.return')(error)
      }
    }

    try {
      // Preserve the pre-acquisition rejection exactly: the caller's own
      // reason and the stable timing label.
      assertNotAborted(externalSignal, 'before connection acquisition')

      controlledConnection = await provideControlledConnection(
        this,
        streamOptions,
      )

      assertNotAborted(signal, 'before query streaming', releaseConnectionOnce)

      const connection = controlledConnection.connection

      asyncIterator = connection.streamQuery(
        compiledQuery,
        chunkSize,
        streamOptions,
      )

      while (true) {
        assertNotAborted(signal, 'during query streaming')

        // A fresh race per wait keeps the abort machinery local to this read
        // (and disposes its listener/reactions immediately), instead of
        // racing every row against one stream-long abort promise that would
        // retain every streamed row.
        const nextRace = createAbortRace(signal)
        const nextPromise = asyncIterator.next()

        let nextResult: IteratorResult<QueryResult<R>> | typeof ABORTED

        try {
          nextResult = await nextRace.race(nextPromise)
        } catch (error) {
          // A signal-aware driver may reject the in-flight read with the abort
          // reason while the abort is dispatched. Treat that as cancellation
          // so the stable abort reason and timing label are preserved.
          if (signal.aborted) {
            releasePrerequisite = nextPromise.catch(
              printBackgroundFail('iterator.next'),
            )

            throwReasonWithTiming(signal.reason, 'during query streaming')
          }

          throw error
        } finally {
          nextRace.dispose()
        }

        if (nextResult === ABORTED) {
          streamOutcome = 'cancelled'

          // The read may still be in flight. Attach a rejection handler so it
          // can't become an unhandled rejection and chain the connection
          // release after it settles (the driver may still use the connection
          // in its own cleanup).
          releasePrerequisite = nextPromise.catch(
            printBackgroundFail('iterator.next'),
          )

          throwReasonWithTiming(signal.reason, 'during query streaming')
        }

        if (nextResult.done) {
          streamOutcome = 'completed'
          break
        }

        const transformRace = createAbortRace(signal)
        const transformPromise = this.#transformResult<R>(
          nextResult.value,
          queryId,
          streamOptions,
        )

        let transformedResult: QueryResult<R> | typeof ABORTED

        try {
          transformedResult = await transformRace.race(transformPromise)
        } catch (error) {
          if (signal.aborted) {
            releasePrerequisite = transformPromise.catch(
              printBackgroundFail('plugins.transformResult'),
            )

            throwReasonWithTiming(signal.reason, 'during result transformation')
          }

          throw error
        } finally {
          transformRace.dispose()
        }

        if (transformedResult === ABORTED) {
          streamOutcome = 'cancelled'

          releasePrerequisite = transformPromise.catch(
            printBackgroundFail('plugins.transformResult'),
          )

          throwReasonWithTiming(signal.reason, 'during result transformation')
        }

        yield transformedResult
      }
    } catch (error) {
      if (streamOutcome === 'open') {
        streamOutcome = 'failed'
      }

      // Correlate the failure with the query without wrapping the error and
      // without adding query parameters (which may contain secrets).
      markErrorWithQueryId(error, queryId)

      throw error
    } finally {
      cancellation.disposeExternal()

      // Consumer break / explicit return without exhaustion or an error:
      // fire the single cancellation source so signal-aware drivers stop an
      // unfinished read and release any buffered resources.
      if (streamOutcome === 'open') {
        streamOutcome = 'cancelled'
        cancellation.cancel(CONSUMER_CANCELLED_REASON)
      }

      const cleanup = returnIteratorOnce()
        .then(() => releasePrerequisite)
        .then(releaseConnectionOnce)
        .catch(printBackgroundFail('stream cleanup'))

      if (releasePrerequisite) {
        // An abort won against an in-flight operation. Deliver the abort
        // reason immediately while teardown/release finish in the background
        // once the detached read settles.
        //
        // The cleanup chain is intentionally not awaited here.
      } else {
        // Success, failure or consumer close: await the full teardown so the
        // iterator and connection are released before the stream settles and
        // unconsumed rows are not left occupying resources.
        await cleanup
      }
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
