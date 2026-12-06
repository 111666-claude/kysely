export {
  KyselyFeatureNotSupportedError,
  isKyselyFeatureNotSupportedError,
  markAsFeatureNotSupportedError,
  createFeatureNotSupportedError,
  type CompilationFeatureCode,
  type FeatureNotSupportedErrorOptions,
} from './feature-not-supported-error.js'

export {
  CAPABILITY_PROTOCOL_VERSION,
  POSTGRES_CAPABILITIES,
  SQLITE_CAPABILITIES,
  MYSQL_CAPABILITIES,
  MSSQL_CAPABILITIES,
  GENERIC_CAPABILITIES,
  resolveDialectCapabilities,
  detectDialectCapabilities,
  negotiateCapabilityProtocol,
  type PlaceholderStyle,
  type ReturningCapability,
  type MergeCapability,
  type JsonOperatorCapability,
  type JsonPathDialect,
  type JsonOperatorFallback,
  type DialectCapabilityProfile,
  type CapabilityProfileProvider,
  type ResolveCapabilitiesArgs,
  type CapabilityProtocolNegotiation,
} from './dialect-capabilities.js'

export {
  planCompilation,
  createDegradedLegacyPlan,
  type CompilationPlan,
  type PlannedFeature,
  type PlannedFeatureKind,
  type FeatureStrategy,
  type PlannedRewrite,
  type PlanCompilationOptions,
} from './compilation-plan.js'

export {
  CapabilityLoweringTransformer,
  buildJsonPathFromOperatorChain,
  type LoweringId,
  type LoweringOptions,
} from './lowering-transformer.js'

export {
  CapabilityAwareQueryCompiler,
  type PlannedCompiledQuery,
  type CapabilityAwareQueryCompilerOptions,
} from './capability-query-compiler.js'

export {
  CompilerMigration,
  CompilerMigrationError,
  defaultCompilerMigration,
  negotiateCompilerClientVersion,
  CURRENT_COMPILER_CLIENT_VERSION,
  MIN_COMPILER_CLIENT_VERSION,
  type CompilerRoute,
  type CompilerMigrationPhase,
  type UnknownCapabilityVersionPolicy,
  type CapabilityDegradationEvent,
  type MigrationValidationCheck,
  type MigrationValidationReport,
  type CompilerMigrationOptions,
  type RouteChange,
  type ClientVersionNegotiationStatus,
  type ClientVersionNegotiation,
} from './compiler-migration.js'

export {
  CapabilityDialect,
  createCapabilityDialect,
  type CapabilityDialectOptions,
} from './capability-dialect.js'

export {
  runCompilationParityChecks,
  type CompilationParityArgs,
} from './parity-validation.js'
