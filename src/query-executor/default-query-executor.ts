import type { ConnectionProvider } from '../driver/connection-provider.js'
import type { DatabaseConnection } from '../driver/database-connection.js'
import type { CompiledQuery } from '../query-compiler/compiled-query.js'
import type { QueryCompiler } from '../query-compiler/query-compiler.js'
import type { KyselyPlugin } from '../plugin/kysely-plugin.js'
import { QueryExecutorBase } from './query-executor-base.js'
import type { DialectAdapter } from '../dialect/dialect-adapter.js'
import type { QueryId } from '../util/query-id.js'
import type { RootOperationNode } from '../operation-node/root-operation-node.js'
import type { AbortableOperationOptions } from '../util/abort.js'
import { ResourceGeneration } from '../util/resource-generation.js'

export class DefaultQueryExecutor extends QueryExecutorBase {
  #compiler: QueryCompiler
  #adapter: DialectAdapter
  #connectionProvider: ConnectionProvider
  #generation: ResourceGeneration

  constructor(
    compiler: QueryCompiler,
    adapter: DialectAdapter,
    connectionProvider: ConnectionProvider,
    plugins: KyselyPlugin[] = [],
    generation?: ResourceGeneration,
  ) {
    super(plugins, generation)

    this.#compiler = compiler
    this.#adapter = adapter
    this.#connectionProvider = connectionProvider
    this.#generation = generation ?? new ResourceGeneration()
  }

  get adapter(): DialectAdapter {
    return this.#adapter
  }

  compileQuery(node: RootOperationNode, queryId: QueryId): CompiledQuery {
    return this.#compiler.compileQuery(node, queryId)
  }

  provideConnection<T>(
    consumer: (connection: DatabaseConnection) => Promise<T>,
    options?: AbortableOperationOptions,
  ): Promise<T> {
    return this.#connectionProvider.provideConnection(consumer, options)
  }

  withPlugins(plugins: ReadonlyArray<KyselyPlugin>): DefaultQueryExecutor {
    return new DefaultQueryExecutor(
      this.#compiler,
      this.#adapter,
      this.#connectionProvider,
      [...this.plugins, ...plugins],
      this.#generation,
    )
  }

  withPlugin(plugin: KyselyPlugin): DefaultQueryExecutor {
    return new DefaultQueryExecutor(
      this.#compiler,
      this.#adapter,
      this.#connectionProvider,
      [...this.plugins, plugin],
      this.#generation,
    )
  }

  withPluginAtFront(plugin: KyselyPlugin): DefaultQueryExecutor {
    return new DefaultQueryExecutor(
      this.#compiler,
      this.#adapter,
      this.#connectionProvider,
      [plugin, ...this.plugins],
      this.#generation,
    )
  }

  withConnectionProvider(
    connectionProvider: ConnectionProvider,
  ): DefaultQueryExecutor {
    return new DefaultQueryExecutor(
      this.#compiler,
      this.#adapter,
      connectionProvider,
      [...this.plugins],
      this.#generation,
    )
  }

  withoutPlugins(): DefaultQueryExecutor {
    return new DefaultQueryExecutor(
      this.#compiler,
      this.#adapter,
      this.#connectionProvider,
      [],
      this.#generation,
    )
  }
}
