import { isObject, isString } from '../../util/object-utils.js'

const FEATURE_NOT_SUPPORTED_ERROR_PROPERTY: unique symbol = Symbol.for(
  'kysely.KyselyFeatureNotSupportedError',
)

/**
 * Stable codes identifying a compiler feature that cannot be lowered for the
 * target dialect's capabilities.
 *
 * The codes are part of the public API: callers (and migration tooling) can
 * branch on them instead of matching error messages.
 */
export type CompilationFeatureCode =
  | 'RETURNING_NOT_SUPPORTED'
  | 'MERGE_NOT_SUPPORTED'
  | 'JSON_OPERATOR_NOT_SUPPORTED'
  | 'JSON_PATH_NOT_SUPPORTED'
  | 'CAPABILITY_PROTOCOL_VERSION_UNKNOWN'
  | 'COMPILATION_PLAN_INVALID'

/**
 * Options for {@link KyselyFeatureNotSupportedError}.
 */
export interface FeatureNotSupportedErrorOptions extends ErrorOptions {
  /**
   * Stable machine-readable code for the unsupported feature.
   */
  readonly code: CompilationFeatureCode

  /**
   * The logical feature that could not be compiled, e.g. `returning`,
   * `merge` or `json-operators`.
   */
  readonly feature: string

  /**
   * The dialect identifier the query was planned for.
   */
  readonly dialect?: string

  /**
   * Optional structured context (capability values, occurrence counts, ...).
   */
  readonly details?: Readonly<Record<string, unknown>>
}

/**
 * Thrown by the capability-aware compiler when a query uses a feature that
 * the target dialect cannot express and no equivalent, safe lowering exists.
 *
 * The error is thrown during the planning phase, before any SQL is emitted or
 * the wrapped compiler is invoked, so callers never receive a half-compiled
 * query.
 *
 * Recognizes errors created by any copy of Kysely via
 * {@link isKyselyFeatureNotSupportedError}.
 */
export class KyselyFeatureNotSupportedError extends Error {
  override name = 'KyselyFeatureNotSupportedError'

  readonly code: CompilationFeatureCode
  readonly feature: string
  readonly dialect?: string
  readonly details?: Readonly<Record<string, unknown>>

  constructor(message: string, options: FeatureNotSupportedErrorOptions) {
    super(message, options)
    this.code = options.code
    this.feature = options.feature
    this.dialect = options.dialect
    this.details = options.details

    markAsFeatureNotSupportedError(this)
  }
}

/**
 * Returns `true` if the error is a {@link KyselyFeatureNotSupportedError}.
 *
 * Recognizes errors created or marked by any copy of Kysely.
 */
export function isKyselyFeatureNotSupportedError(
  error: unknown,
): error is KyselyFeatureNotSupportedError {
  return isObject(error) && FEATURE_NOT_SUPPORTED_ERROR_PROPERTY in error
}

/**
 * Marks an arbitrary error as a {@link KyselyFeatureNotSupportedError}.
 *
 * This is used when a feature error crosses a package boundary or is
 * reconstructed by tooling.
 */
export function markAsFeatureNotSupportedError(error: unknown): void {
  if (!isObject(error) || !Object.isExtensible(error)) {
    throw new KyselyFeatureNotSupportedError(
      `Cannot mark a non-extensible error as a feature-not-supported error: ${String(
        error,
      )}`,
      {
        code: 'COMPILATION_PLAN_INVALID',
        feature: 'capability-planner',
        cause: error,
      },
    )
  }

  Object.defineProperty(error, FEATURE_NOT_SUPPORTED_ERROR_PROPERTY, {
    value: true,
  })
}

/**
 * Creates a {@link KyselyFeatureNotSupportedError} with a consistent message
 * shape used by the capability planner.
 */
export function createFeatureNotSupportedError(
  code: CompilationFeatureCode,
  feature: string,
  dialect: string,
  reason: string,
  details?: Readonly<Record<string, unknown>>,
): KyselyFeatureNotSupportedError {
  const suffix = isString(reason) && reason.length > 0 ? `: ${reason}` : ''

  return new KyselyFeatureNotSupportedError(
    `Compiler feature "${feature}" (${code}) is not supported by dialect "${dialect}"${suffix}. ` +
      `No equivalent lowering is available.`,
    { code, feature, dialect, details },
  )
}
