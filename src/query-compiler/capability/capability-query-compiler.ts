import type { DialectAdapter } from '../../dialect/dialect-adapter.js'
import type { RootOperationNode } from '../../operation-node/root-operation-node.js'
import type { CompiledQuery } from '../compiled-query.js'
import type { QueryCompiler } from '../query-compiler.js'
import { freeze } from '../../util/object-utils.js'
import { createQueryId, type QueryId } from '../../util/query-id.js'
import {
  createDegradedLegacyPlan,
  planCompilation,
  type CompilationPlan,
} from './compilation-plan.js'
import {
  negotiateCapabilityProtocol,
  resolveDialectCapabilities,
  type CapabilityProfileProvider,
  type DialectCapabilityProfile,
} from './dialect-capabilities.js'
import {
  defaultCompilerMigration,
  type CompilerMigration,
} from './compiler-migration.js'
import { createFeatureNotSupportedError } from './feature-not-supported-error.js'
import { runCompilationParityChecks } from './parity-validation.js'
import type { MigrationValidationReport } from './compiler-migration.js'

/**
 * A {@link CompiledQuery} together with the {@link CompilationPlan} that
 * produced it.
 */
export interface PlannedCompiledQuery<O = unknown> extends CompiledQuery<O> {
  readonly plan: CompilationPlan
}

export interface CapabilityAwareQueryCompilerOptions {
  /**
   * Explicit capability profile or a provider resolving one from the
   * wrapped compiler/adapter. When omitted, the profile is detected from the
   * wrapped compiler's class chain, falling back to
   * {@link GENERIC_CAPABILITIES} for unknown extensions.
   */
  readonly capabilities?: DialectCapabilityProfile | CapabilityProfileProvider

  /**
   * Migration controller governing the active route. Defaults to the
   * process-wide {@link defaultCompilerMigration}.
   */
  readonly migration?: CompilerMigration

  /**
   * Adapter of the wrapped dialect, used by capability providers.
   */
  readonly adapter?: DialectAdapter
}

/**
 * A `QueryCompiler` decorator that implements the capability-driven
 * compilation migration.
 *
 * It wraps the dialect's own compiler (the exact instance created by
 * `Dialect.createQueryCompiler()`, including any user subclass overrides):
 *
 * - On the `legacy` route it delegates directly to the wrapped compiler, so
 *   output and extension behaviour are identical to the pre-migration path.
 * - On the `capability` route it first builds a complete
 *   {@link CompilationPlan} against the dialect capabilities (throwing a
 *   {@link KyselyFeatureNotSupportedError} before any SQL is emitted when a
 *   feature has no safe lowering), applies any planned tree lowerings, and
 *   then compiles the resulting tree with the wrapped compiler in a single
 *   visitor pass. SQL and parameters are therefore produced together in
 *   placeholder order, regardless of fallback rewrites.
 * - An unknown capability protocol version triggers the migration's explicit
 *   degradation policy (legacy compilation plus an event, or a feature
 *   error).
 *
 * Use {@link CapabilityDialect} to install this compiler into a Kysely
 * instance, or wrap a compiler directly for tooling/tests.
 */
export class CapabilityAwareQueryCompiler implements QueryCompiler {
  readonly #legacy: QueryCompiler
  readonly #capabilities:
    DialectCapabilityProfile | CapabilityProfileProvider | undefined
  readonly #migration: CompilerMigration
  readonly #adapter: DialectAdapter | undefined

  constructor(
    legacyCompiler: QueryCompiler,
    options: CapabilityAwareQueryCompilerOptions = {},
  ) {
    this.#legacy = legacyCompiler
    this.#capabilities = options.capabilities
    this.#migration = options.migration ?? defaultCompilerMigration
    this.#adapter = options.adapter
  }

  /**
   * The wrapped legacy/dialect compiler. Existing compiler extensions remain
   * the object that performs the actual SQL generation.
   */
  get legacyCompiler(): QueryCompiler {
    return this.#legacy
  }

  /**
   * The migration controller controlling route switches and degradation
   * events.
   */
  get migration(): CompilerMigration {
    return this.#migration
  }

  /**
   * The resolved capability profile for this compiler.
   */
  get capabilities(): DialectCapabilityProfile {
    return resolveDialectCapabilities({
      capabilities: this.#capabilities,
      compiler: this.#legacy,
      adapter: this.#adapter,
    })
  }

  /**
   * Compiles a query using the route currently selected on the migration
   * controller.
   *
   * On the legacy route this is a direct delegation and never plans or
   * rewrites. On the capability route the full plan-first pipeline runs.
   */
  compileQuery(node: RootOperationNode, queryId: QueryId): CompiledQuery {
    if (this.#migration.route === 'legacy') {
      return this.#legacy.compileQuery(node, queryId)
    }

    return this.compilePlannedQuery(node, queryId)
  }

  /**
   * Always runs the capability plan-first pipeline, independent of the
   * migration route. This is the entry point used by validation tooling and
   * by callers that want the plan alongside the compiled query.
   */
  compilePlannedQuery(
    node: RootOperationNode,
    queryId: QueryId = createQueryId(),
  ): PlannedCompiledQuery {
    const profile = this.capabilities
    const negotiation = negotiateCapabilityProtocol(profile)

    if (!negotiation.supported) {
      const decision = this.#migration.handleUnknownCapabilityVersion({
        dialect: profile.dialect,
        requestedVersion: negotiation.requestedVersion,
        supportedVersion: negotiation.supportedVersion,
      })

      if (!decision.degradeToLegacy) {
        throw createFeatureNotSupportedError(
          'CAPABILITY_PROTOCOL_VERSION_UNKNOWN',
          'capability-protocol',
          profile.dialect,
          `profile protocolVersion ${negotiation.requestedVersion} is unknown ` +
            `(supported: ${negotiation.supportedVersion}) and the policy is "error"`,
          {
            requestedVersion: negotiation.requestedVersion,
            supportedVersion: negotiation.supportedVersion,
          },
        )
      }

      // Explicit degradation: legacy SQL/parameters for the original tree,
      // with a plan recording why the capability path was bypassed.
      const compiled = this.#legacy.compileQuery(node, queryId)
      const plan = createDegradedLegacyPlan(node, profile, decision.event)

      return freeze({ ...compiled, plan }) as PlannedCompiledQuery
    }

    // Planning validates every feature and decides all lowerings before the
    // compiler is invoked. Unsupported features throw here, so the wrapped
    // compiler never sees a partially planned query.
    const plan = planCompilation(node, profile)

    // One compile pass over the (possibly lowered) tree: the visitor emits
    // SQL and appends parameters in the same traversal, keeping the parameter
    // array aligned with placeholder order after any fallback rewrite.
    const compiled = this.#legacy.compileQuery(plan.node, queryId)

    return freeze({ ...compiled, plan }) as PlannedCompiledQuery
  }

  /**
   * Runs the built-in parity/feature validation battery for this compiler and
   * its resolved profile.
   *
   * The returned report is suitable for passing to
   * {@link CompilerMigration.validate}; a migration can only be committed
   * after such a report passes.
   */
  runParityValidation(): MigrationValidationReport {
    return runCompilationParityChecks({
      legacyCompiler: this.#legacy,
      capabilityCompiler: this,
      capabilities: this.capabilities,
      adapter: this.#adapter,
    })
  }
}
