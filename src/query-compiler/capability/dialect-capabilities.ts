import type { DialectAdapter } from '../../dialect/dialect-adapter.js'
import { MssqlQueryCompiler } from '../../dialect/mssql/mssql-query-compiler.js'
import { MysqlQueryCompiler } from '../../dialect/mysql/mysql-query-compiler.js'
import { PostgresQueryCompiler } from '../../dialect/postgres/postgres-query-compiler.js'
import { SqliteQueryCompiler } from '../../dialect/sqlite/sqlite-query-compiler.js'
import type { QueryCompiler } from '../query-compiler.js'

/**
 * Version of the capability profile protocol understood by this planner.
 *
 * Capability profiles carry their own `protocolVersion`. A profile whose
 * version is unknown to the running planner (for example a profile produced by
 * a newer Kysely release during a rolling migration) is never interpreted
 * speculatively: the migration layer either degrades to the legacy compiler
 * path explicitly or throws a {@link KyselyFeatureNotSupportedError}.
 */
export const CAPABILITY_PROTOCOL_VERSION = 1

/**
 * The placeholder syntax emitted by a dialect's query compiler.
 */
export type PlaceholderStyle = 'numbered' | 'question' | 'at-indexed'

/**
 * How a dialect handles the `returning` clause of insert/update/delete/merge.
 *
 * - `native`: the dialect supports `returning` directly (PostgreSQL, SQLite
 *   >= 3.35).
 * - `output-lowering`: the dialect uses the `output` clause instead (SQL
 *   Server). The planner rewrites `ReturningNode`s into `OutputNode`s and
 *   qualifies bare columns with the `inserted`/`deleted` pseudo-tables.
 * - `unsupported`: there is no equivalent clause the planner can safely emit.
 */
export type ReturningCapability = 'native' | 'output-lowering' | 'unsupported'

/**
 * Whether the dialect supports the `merge` statement natively.
 *
 * `merge` with multiple conditional actions cannot be equivalently lowered to
 * ordinary insert/update/delete statements in general, so `unsupported`
 * means the planner rejects the query with a feature error.
 */
export type MergeCapability = 'native' | 'unsupported'

/**
 * Whether the structured JSON arrow operators (`->` / `->>`) are emitted
 * natively by the dialect compiler.
 */
export type JsonOperatorCapability = 'native' | 'unsupported'

/**
 * The JSON path dialect used by the `->$` / `->>$` path form.
 */
export type JsonPathDialect =
  'sql-jsonpath' | 'sqlite-jsonpath' | 'function-path'

/**
 * Safe function-level lowerings the planner may apply to JSON operator
 * chains when arrow operators are unavailable. `null` means no equivalent
 * lowering exists and the query must be rejected.
 */
export type JsonOperatorFallback = 'json-extract' | 'json-value' | null

/**
 * A structured description of the SQL features a dialect's compiler can
 * express.
 *
 * The capability profile is the single source of truth the
 * {@link CompilationPlanner} uses to build a complete compilation plan before
 * any SQL is generated. It describes *capabilities*, not compiler output
 * details: the dialect's own {@link QueryCompiler} remains responsible for
 * the exact SQL syntax and placeholder numbering.
 */
export interface DialectCapabilityProfile {
  /**
   * Capability protocol version this profile was written for.
   */
  readonly protocolVersion: number

  /**
   * Stable dialect identifier, e.g. `postgres`, `sqlite`, `mysql`, `mssql`
   * or a custom dialect name.
   */
  readonly dialect: string

  /**
   * Human-readable dialect name used in errors and diagnostics.
   */
  readonly label: string

  /**
   * Placeholder style of the wrapped query compiler.
   */
  readonly placeholders: PlaceholderStyle

  /**
   * How `returning` is supported.
   */
  readonly returning: ReturningCapability

  /**
   * Whether `merge` is supported natively.
   */
  readonly merge: MergeCapability

  /**
   * Whether JSON arrow operator chains are supported natively.
   */
  readonly jsonOperators: JsonOperatorCapability

  /**
   * JSON path dialect for path expressions.
   */
  readonly jsonPath: JsonPathDialect

  /**
   * Optional safe lowering for JSON operator chains when
   * {@link jsonOperators} is `unsupported`.
   */
  readonly jsonOperatorFallback?: JsonOperatorFallback

  /**
   * Dialect-specific degradation notes included in plans and diagnostics.
   */
  readonly notes?: readonly string[]
}

/**
 * Capabilities of PostgreSQL and PGlite (both use
 * {@link PostgresQueryCompiler}).
 *
 * `returning` and `merge` (PostgreSQL 15+) are native, and JSON access uses
 * the `->` / `->>` operators with SQL/JSON path literals.
 */
export const POSTGRES_CAPABILITIES: DialectCapabilityProfile = freezeProfile({
  protocolVersion: CAPABILITY_PROTOCOL_VERSION,
  dialect: 'postgres',
  label: 'PostgreSQL',
  placeholders: 'numbered',
  returning: 'native',
  merge: 'native',
  jsonOperators: 'native',
  jsonPath: 'sql-jsonpath',
  notes: [
    'RETURNING is supported natively.',
    'MERGE is supported natively (PostgreSQL 15+).',
    'JSON expressions use -> / ->> operators and SQL/JSON path literals.',
  ],
})

/**
 * Capabilities of SQLite (uses {@link SqliteQueryCompiler}).
 *
 * SQLite supports `returning` (3.35+), `merge` (3.45+) and the JSON arrow
 * operators (3.38+), but its JSON path/function surface and literal escaping
 * differ from PostgreSQL. When arrow operators are unavailable in a locked
 * down profile, chains can be lowered to `json_extract`.
 */
export const SQLITE_CAPABILITIES: DialectCapabilityProfile = freezeProfile({
  protocolVersion: CAPABILITY_PROTOCOL_VERSION,
  dialect: 'sqlite',
  label: 'SQLite',
  placeholders: 'question',
  returning: 'native',
  merge: 'native',
  jsonOperators: 'native',
  jsonPath: 'sqlite-jsonpath',
  jsonOperatorFallback: 'json-extract',
  notes: [
    'RETURNING is supported natively (SQLite 3.35+).',
    'MERGE is supported natively (SQLite 3.45+).',
    'JSON arrow operators are supported (SQLite 3.38+); json_extract is the safe function lowering.',
    'Placeholders are `?` and identifier quoting uses double quotes.',
  ],
})

/**
 * Capabilities of MySQL (uses {@link MysqlQueryCompiler}).
 *
 * MySQL has no `returning` clause and no `merge` statement (the idiomatic
 * upsert path is `on duplicate key update`, which is a separate builder
 * feature). JSON arrow operators are supported by MySQL 5.7+.
 */
export const MYSQL_CAPABILITIES: DialectCapabilityProfile = freezeProfile({
  protocolVersion: CAPABILITY_PROTOCOL_VERSION,
  dialect: 'mysql',
  label: 'MySQL',
  placeholders: 'question',
  returning: 'unsupported',
  merge: 'unsupported',
  jsonOperators: 'native',
  jsonPath: 'sql-jsonpath',
  notes: [
    'RETURNING is not supported; use insertId or a follow-up select.',
    'MERGE is not supported; use insert ... on duplicate key update for upserts.',
    'JSON expressions use -> / ->> operators.',
  ],
})

/**
 * Capabilities of Microsoft SQL Server (uses
 * {@link MssqlQueryCompiler}).
 *
 * DML returning is lowered to the `output` clause with `inserted`/`deleted`
 * pseudo-tables. `merge` is native (and the compiler terminates it with a
 * semicolon). Structured JSON arrow chains have no safe generic lowering in
 * this planner, so they are rejected with a feature error; use the JSON helper
 * raw expressions or `json_value` explicitly.
 */
export const MSSQL_CAPABILITIES: DialectCapabilityProfile = freezeProfile({
  protocolVersion: CAPABILITY_PROTOCOL_VERSION,
  dialect: 'mssql',
  label: 'Microsoft SQL Server',
  placeholders: 'at-indexed',
  returning: 'output-lowering',
  merge: 'native',
  jsonOperators: 'unsupported',
  jsonPath: 'function-path',
  jsonOperatorFallback: null,
  notes: [
    'RETURNING is lowered to OUTPUT with inserted/deleted pseudo-tables.',
    'MERGE is supported natively and terminated with a semicolon.',
    'JSON arrow chains are not lowered automatically; use JSON_VALUE/JSON_QUERY or raw SQL.',
  ],
})

/**
 * Conservative profile for unknown/custom compilers.
 *
 * All features are assumed to be handled by the wrapped compiler itself:
 * the planner records usage but applies no rewrites and raises no feature
 * errors. This preserves compatibility with existing compiler extensions and
 * third-party dialects.
 */
export const GENERIC_CAPABILITIES: DialectCapabilityProfile = freezeProfile({
  protocolVersion: CAPABILITY_PROTOCOL_VERSION,
  dialect: 'generic',
  label: 'Generic dialect',
  placeholders: 'numbered',
  returning: 'native',
  merge: 'native',
  jsonOperators: 'native',
  jsonPath: 'sql-jsonpath',
  notes: [
    'No built-in capability mapping for this compiler; the wrapped compiler owns all SQL generation.',
  ],
})

/**
 * Resolves a capability profile from an explicit profile or a provider.
 */
export type CapabilityProfileProvider = (context: {
  readonly compiler: QueryCompiler
  readonly adapter?: DialectAdapter
}) => DialectCapabilityProfile | undefined

export interface ResolveCapabilitiesArgs {
  readonly capabilities?: DialectCapabilityProfile | CapabilityProfileProvider
  readonly compiler: QueryCompiler
  readonly adapter?: DialectAdapter
}

/**
 * Resolves the capability profile for a compiler.
 *
 * Resolution order:
 * 1. An explicit {@link DialectCapabilityProfile}.
 * 2. A {@link CapabilityProfileProvider}.
 * 3. A built-in mapping based on the compiler's class chain (including
 *    subclasses of the built-in compilers used by custom dialects).
 * 4. {@link GENERIC_CAPABILITIES} for unknown compiler extensions.
 */
export function resolveDialectCapabilities(
  args: ResolveCapabilitiesArgs,
): DialectCapabilityProfile {
  const { capabilities, compiler, adapter } = args

  if (isCapabilityProfile(capabilities)) {
    return capabilities
  }

  if (typeof capabilities === 'function') {
    const provided = capabilities({ compiler, adapter })
    if (provided) {
      return provided
    }
  }

  return detectDialectCapabilities(compiler)
}

/**
 * Detects the built-in capability profile for a compiler instance by its
 * prototype chain. Custom compilers extending a built-in compiler inherit the
 * corresponding profile.
 */
export function detectDialectCapabilities(
  compiler: QueryCompiler,
): DialectCapabilityProfile {
  if (compiler instanceof MssqlQueryCompiler) {
    return MSSQL_CAPABILITIES
  }

  if (compiler instanceof MysqlQueryCompiler) {
    return MYSQL_CAPABILITIES
  }

  if (compiler instanceof SqliteQueryCompiler) {
    return SQLITE_CAPABILITIES
  }

  if (compiler instanceof PostgresQueryCompiler) {
    return POSTGRES_CAPABILITIES
  }

  return GENERIC_CAPABILITIES
}

/**
 * Result of negotiating a capability profile's protocol version.
 */
export interface CapabilityProtocolNegotiation {
  readonly supported: boolean
  readonly requestedVersion: number
  readonly supportedVersion: number
  readonly reason?: 'unknown-protocol-version'
}

/**
 * Checks that a profile's protocol version is one this planner understands.
 *
 * Only the exact current protocol version is accepted in this release; any
 * other value (newer profiles from a rolling upgrade, or unversioned profiles)
 * is treated as unknown and must trigger explicit degradation rather than
 * speculative compilation.
 */
export function negotiateCapabilityProtocol(
  profile: DialectCapabilityProfile,
  supportedVersion: number = CAPABILITY_PROTOCOL_VERSION,
): CapabilityProtocolNegotiation {
  if (profile.protocolVersion === supportedVersion) {
    return {
      supported: true,
      requestedVersion: profile.protocolVersion,
      supportedVersion,
    }
  }

  return {
    supported: false,
    requestedVersion: profile.protocolVersion,
    supportedVersion,
    reason: 'unknown-protocol-version',
  }
}

function isCapabilityProfile(
  value: DialectCapabilityProfile | CapabilityProfileProvider | undefined,
): value is DialectCapabilityProfile {
  return (
    isObjectLike(value) &&
    typeof (value as DialectCapabilityProfile).protocolVersion === 'number' &&
    typeof (value as DialectCapabilityProfile).dialect === 'string'
  )
}

function isObjectLike(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

function freezeProfile(
  profile: DialectCapabilityProfile,
): DialectCapabilityProfile {
  return Object.freeze({
    ...profile,
    ...(profile.notes ? { notes: Object.freeze([...profile.notes]) } : {}),
  })
}
