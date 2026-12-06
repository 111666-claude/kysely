import { randomString } from '../../util/random-string.js'
import { freeze } from '../../util/object-utils.js'

/**
 * The two compiler paths that coexist during a compiler migration window.
 *
 * - `legacy`: the historical dialect compiler path. Behaviour is byte-for-byte
 *   the pre-migration behaviour, including custom `QueryCompiler` extensions.
 * - `capability`: the capability-planned path that forms a complete
 *   {@link CompilationPlan} before the single-pass SQL/parameter compile.
 */
export type CompilerRoute = 'legacy' | 'capability'

/**
 * Lifecycle phase of a {@link CompilerMigration}.
 *
 * The default phase is `initial` on the legacy route. The capability route is
 * only selected by {@link CompilerMigration.commit} after a validation report
 * passed. {@link CompilerMigration.rollback} returns to the legacy route at
 * runtime without restarting the process.
 */
export type CompilerMigrationPhase =
  | 'initial'
  | 'validating'
  | 'validated'
  | 'commit-rejected'
  | 'committed'
  | 'rolled-back'
  | 'manual'

/**
 * Policy for a capability profile whose protocol version is unknown to the
 * running planner.
 *
 * - `degrade-legacy` (default): compile the query through the legacy compiler
 *   unchanged and record an explicit {@link CapabilityDegradationEvent}.
 * - `error`: throw a `KyselyFeatureNotSupportedError` with
 *   `CAPABILITY_PROTOCOL_VERSION_UNKNOWN`.
 */
export type UnknownCapabilityVersionPolicy = 'degrade-legacy' | 'error'

/**
 * A single explicit degradation or migration observation. Events are the
 * auditable record that the migration handled an incompatible/unknown
 * situation safely instead of producing incorrect SQL.
 */
export interface CapabilityDegradationEvent {
  readonly id: string
  readonly at: number
  readonly kind:
    | 'unknown-capability-version'
    | 'unsupported-feature'
    | 'planner-failure'
    | 'route-change'
  readonly message: string
  readonly code?: string
  readonly dialect?: string
  readonly route: CompilerRoute
  readonly details?: Readonly<Record<string, unknown>>
}

/**
 * One check in a migration validation battery.
 */
export interface MigrationValidationCheck {
  readonly name: string
  readonly ok: boolean
  readonly detail?: string
}

/**
 * Result of running the migration validation battery.
 *
 * A report is considered passing only when every check passes. The controller
 * stores the latest report and {@link CompilerMigration.commit} refuses to
 * switch the default route without a passing report.
 */
export interface MigrationValidationReport {
  readonly ok: boolean
  readonly checks: ReadonlyArray<MigrationValidationCheck>
  readonly validatedAt: number
}

export interface CompilerMigrationOptions {
  /**
   * Route the migration starts on. Defaults to `legacy` so the new path is
   * never active before validation and an explicit commit.
   */
  readonly initialRoute?: CompilerRoute

  /**
   * What to do when an unknown capability protocol version is encountered.
   * Defaults to `degrade-legacy`.
   */
  readonly unknownVersionPolicy?: UnknownCapabilityVersionPolicy

  /**
   * Maximum number of degradation events kept in memory. Defaults to 100.
   * Oldest events are dropped first.
   */
  readonly maxEvents?: number

  /**
   * Called synchronously whenever a degradation event is recorded.
   */
  readonly onDegradation?: (event: CapabilityDegradationEvent) => void

  /**
   * Called whenever the active route changes.
   */
  readonly onRouteChange?: (change: RouteChange) => void
}

export interface RouteChange {
  readonly from: CompilerRoute
  readonly to: CompilerRoute
  readonly phase: CompilerMigrationPhase
  readonly reason?: string
  readonly at: number
}

/**
 * A runtime-switchable compiler migration controller.
 *
 * It models the migration window in which the legacy and capability compiler
 * paths coexist:
 *
 * ```ts
 * const migration = new CompilerMigration()
 *
 * // 1. Validate the new path against a parity battery.
 * const report = await migration.validate(() => runParityChecks(...))
 *
 * // 2. Only after complete validation, switch the default path.
 * migration.commit()
 *
 * // 3. If anything looks wrong, roll back at runtime -- no restart needed.
 * migration.rollback()
 * ```
 *
 * The controller is instance-scoped so different Kysely instances / tests can
 * run independent migrations. A process-wide {@link defaultCompilerMigration}
 * singleton is provided for applications that want a single global switch.
 */
export class CompilerMigration {
  #route: CompilerRoute
  #phase: CompilerMigrationPhase
  #report: MigrationValidationReport | undefined
  #events: CapabilityDegradationEvent[] = []
  #listeners = new Set<() => void>()

  readonly #unknownVersionPolicy: UnknownCapabilityVersionPolicy
  readonly #maxEvents: number
  readonly #onDegradation?: (event: CapabilityDegradationEvent) => void
  readonly #onRouteChange?: (change: RouteChange) => void

  constructor(options: CompilerMigrationOptions = {}) {
    this.#route = options.initialRoute ?? 'legacy'
    this.#phase = this.#route === 'capability' ? 'manual' : 'initial'
    this.#unknownVersionPolicy =
      options.unknownVersionPolicy ?? 'degrade-legacy'
    this.#maxEvents = options.maxEvents ?? 100
    this.#onDegradation = options.onDegradation
    this.#onRouteChange = options.onRouteChange
  }

  /**
   * The currently active compiler route. The capability compiler consults
   * this on every compile, so flipping it takes effect immediately for all
   * subsequent queries without rebuilding the Kysely instance or restarting
   * the process.
   */
  get route(): CompilerRoute {
    return this.#route
  }

  /**
   * Current lifecycle phase.
   */
  get phase(): CompilerMigrationPhase {
    return this.#phase
  }

  /**
   * The latest validation report, if any.
   */
  get validationReport(): MigrationValidationReport | undefined {
    return this.#report
  }

  /**
   * Policy used for unknown capability protocol versions.
   */
  get unknownVersionPolicy(): UnknownCapabilityVersionPolicy {
    return this.#unknownVersionPolicy
  }

  /**
   * Recorded degradation/observation events, oldest first.
   */
  get events(): ReadonlyArray<CapabilityDegradationEvent> {
    return this.#events
  }

  /**
   * Runs a validation battery and stores the report.
   *
   * Validation never changes the active route: the new path is only selected
   * later by {@link commit}. The validator may be synchronous or asynchronous.
   */
  async validate(
    validator: () =>
      MigrationValidationReport | Promise<MigrationValidationReport>,
  ): Promise<MigrationValidationReport> {
    this.#phase = 'validating'
    this.#emitChange()

    const report = await validator()
    this.#report = freeze({
      ...report,
      checks: freeze([...report.checks]),
    })

    this.#phase = report.ok ? 'validated' : 'commit-rejected'
    this.#emitChange()

    return this.#report
  }

  /**
   * Switches the default compiler route to the capability path.
   *
   * Throws unless a validation report exists and passed every check. This is
   * the "complete validation and commit" gate: a half-validated or failing
   * migration can never become the default.
   */
  commit(reason: string = 'validation passed'): RouteChange {
    if (!this.#report?.ok) {
      this.#phase = 'commit-rejected'
      this.#emitChange()

      throw new CompilerMigrationError(
        'Cannot commit the capability compiler path: no passing validation report. ' +
          'Run migration.validate(...) with a fully passing parity/feature battery first.',
        { phase: this.#phase, report: this.#report },
      )
    }

    return this.#switchRoute('capability', 'committed', reason)
  }

  /**
   * Switches back to the legacy compiler path at runtime.
   *
   * Rollback is unconditional and immediate: every subsequent compile uses
   * the original dialect compiler, so old behaviour keeps working during the
   * migration window and after rollback without a restart or redeployment.
   */
  rollback(reason: string = 'rollback to legacy compiler path'): RouteChange {
    return this.#switchRoute('legacy', 'rolled-back', reason)
  }

  /**
   * Explicitly selects a route (for operational switches and tests).
   *
   * Prefer {@link commit} for the validated default-path switch. This method
   * is the low-level switch used by rollback and by operators who manage
   * their own validation gate.
   */
  useRoute(route: CompilerRoute, reason?: string): RouteChange {
    const phase: CompilerMigrationPhase =
      route === 'legacy' ? 'rolled-back' : 'manual'

    return this.#switchRoute(route, phase, reason)
  }

  /**
   * Records an explicit degradation event and applies the unknown-version
   * policy.
   *
   * Returns `degradeToLegacy: true` when the caller should compile the
   * current query through the legacy path (the default policy), and
   * `false` when the policy is `error` (the caller is expected to throw the
   * feature error). The recorded event is returned so callers can attach it
   * to the compilation plan.
   */
  handleUnknownCapabilityVersion(details: {
    readonly dialect?: string
    readonly requestedVersion: number
    readonly supportedVersion: number
  }): {
    readonly degradeToLegacy: boolean
    readonly event: CapabilityDegradationEvent
  } {
    const event = this.recordEvent({
      kind: 'unknown-capability-version',
      code: 'CAPABILITY_PROTOCOL_VERSION_UNKNOWN',
      dialect: details.dialect,
      route: this.#route,
      message:
        `Unknown compiler capability protocol version ${details.requestedVersion} ` +
        `(supported: ${details.supportedVersion}) for dialect ` +
        `"${details.dialect ?? 'unknown'}".`,
      details: { ...details },
    })

    return {
      degradeToLegacy: this.#unknownVersionPolicy === 'degrade-legacy',
      event,
    }
  }

  /**
   * Appends a degradation/observation event, enforcing the max-event bound
   * and invoking the optional sink.
   */
  recordEvent(
    event: Omit<CapabilityDegradationEvent, 'id' | 'at'> &
      Partial<Pick<CapabilityDegradationEvent, 'id' | 'at'>>,
  ): CapabilityDegradationEvent {
    const full: CapabilityDegradationEvent = freeze({
      id: event.id ?? `deg_${randomString(10)}`,
      at: event.at ?? Date.now(),
      ...event,
    })

    this.#events.push(full)

    if (this.#events.length > this.#maxEvents) {
      this.#events.splice(0, this.#events.length - this.#maxEvents)
    }

    this.#onDegradation?.(full)
    return full
  }

  /**
   * Clears recorded events (mainly useful in tests).
   */
  clearEvents(): void {
    this.#events = []
  }

  /**
   * Subscribes to route/phase changes. Returns an unsubscribe function.
   */
  subscribe(listener: () => void): () => void {
    this.#listeners.add(listener)
    return () => {
      this.#listeners.delete(listener)
    }
  }

  #switchRoute(
    route: CompilerRoute,
    phase: CompilerMigrationPhase,
    reason?: string,
  ): RouteChange {
    const from = this.#route
    const change: RouteChange = freeze({
      from,
      to: route,
      phase,
      reason,
      at: Date.now(),
    })

    this.#route = route
    this.#phase = phase

    if (from !== route) {
      this.recordEvent({
        kind: 'route-change',
        message: `Compiler route switched from "${from}" to "${route}"${
          reason ? ` (${reason})` : ''
        }.`,
        route,
        details: { phase, reason },
      })
      this.#onRouteChange?.(change)
    }

    this.#emitChange()
    return change
  }

  #emitChange(): void {
    for (const listener of this.#listeners) {
      listener()
    }
  }
}

/**
 * Error thrown when a migration lifecycle operation is invalid (for example
 * committing without a passing validation report).
 */
export class CompilerMigrationError extends Error {
  override name = 'CompilerMigrationError'

  constructor(
    message: string,
    _options?: {
      readonly phase?: CompilerMigrationPhase
      readonly report?: unknown
    },
  ) {
    super(message)
  }
}

/**
 * Process-wide default migration controller.
 *
 * Applications using {@link CapabilityDialect} without an explicit migration
 * share this singleton, enabling a global validate → commit → rollback switch
 * that takes effect at runtime. Instance-scoped controllers are recommended
 * for multi-tenant or test-isolated setups.
 */
export const defaultCompilerMigration: CompilerMigration =
  new CompilerMigration()

/**
 * Client/compiler protocol version negotiation for the migration window.
 *
 * Old clients do not declare a version (`requestedVersion === undefined`):
 * they keep using the legacy route through their original dialect. New
 * clients declare the current {@link CURRENT_COMPILER_CLIENT_VERSION}. A
 * declared version outside the supported range is an unknown client version
 * and must enter explicit degradation.
 */
export const CURRENT_COMPILER_CLIENT_VERSION = 1
export const MIN_COMPILER_CLIENT_VERSION = 1

export type ClientVersionNegotiationStatus =
  'legacy-client' | 'current-client' | 'unknown-version'

export interface ClientVersionNegotiation {
  readonly status: ClientVersionNegotiationStatus
  readonly requestedVersion?: number
  readonly currentVersion: number
  readonly minVersion: number
}

/**
 * Negotiates the compiler client protocol version.
 */
export function negotiateCompilerClientVersion(
  requestedVersion?: number,
): ClientVersionNegotiation {
  if (requestedVersion === undefined) {
    return {
      status: 'legacy-client',
      currentVersion: CURRENT_COMPILER_CLIENT_VERSION,
      minVersion: MIN_COMPILER_CLIENT_VERSION,
    }
  }

  if (
    Number.isInteger(requestedVersion) &&
    requestedVersion >= MIN_COMPILER_CLIENT_VERSION &&
    requestedVersion <= CURRENT_COMPILER_CLIENT_VERSION
  ) {
    return {
      status: 'current-client',
      requestedVersion,
      currentVersion: CURRENT_COMPILER_CLIENT_VERSION,
      minVersion: MIN_COMPILER_CLIENT_VERSION,
    }
  }

  return {
    status: 'unknown-version',
    requestedVersion,
    currentVersion: CURRENT_COMPILER_CLIENT_VERSION,
    minVersion: MIN_COMPILER_CLIENT_VERSION,
  }
}
