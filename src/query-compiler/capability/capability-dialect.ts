import type { DatabaseIntrospector } from '../../dialect/database-introspector.js'
import type { Dialect } from '../../dialect/dialect.js'
import type { DialectAdapter } from '../../dialect/dialect-adapter.js'
import type { Kysely } from '../../kysely.js'
import type { QueryCompiler } from '../query-compiler.js'
import { CapabilityAwareQueryCompiler } from './capability-query-compiler.js'
import type {
  CapabilityProfileProvider,
  DialectCapabilityProfile,
} from './dialect-capabilities.js'
import {
  defaultCompilerMigration,
  type CompilerMigration,
} from './compiler-migration.js'

export interface CapabilityDialectOptions {
  /**
   * Capability profile or provider for the wrapped dialect. When omitted,
   * the profile is detected from the wrapped compiler's class chain.
   */
  readonly capabilities?: DialectCapabilityProfile | CapabilityProfileProvider

  /**
   * Migration controller governing the legacy/capability route switch and
   * degradation events. Defaults to the process-wide
   * {@link defaultCompilerMigration}.
   */
  readonly migration?: CompilerMigration
}

/**
 * A {@link Dialect} decorator that installs the capability-planned query
 * compiler around any existing dialect.
 *
 * All other dialect responsibilities (driver, adapter, introspector) are
 * delegated to the wrapped dialect unchanged. The wrapped dialect's own
 * compiler is used as the legacy delegate and as the final SQL emitter on the
 * capability path, so dialect-specific compiler subclasses and user compiler
 * extensions keep working exactly as before.
 *
 * ### Example
 *
 * ```ts
 * import { Kysely, SqliteDialect } from 'kysely'
 * import { CapabilityDialect, CompilerMigration } from 'kysely'
 * import Database from 'better-sqlite3'
 *
 * const migration = new CompilerMigration()
 * const dialect = new CapabilityDialect(
 *   new SqliteDialect({ database: new Database(':memory:') }),
 *   { migration },
 * )
 *
 * const db = new Kysely({ dialect })
 *
 * // Start on the legacy route (default). Validate the new path, then commit:
 * await migration.validate(() => dialect.compiler.runParityValidation())
 * migration.commit()
 *
 * // Roll back at runtime if needed -- no restart:
 * migration.rollback()
 * ```
 */
export class CapabilityDialect implements Dialect {
  readonly #base: Dialect
  readonly #compiler: CapabilityAwareQueryCompiler
  readonly #adapter: DialectAdapter

  constructor(baseDialect: Dialect, options: CapabilityDialectOptions = {}) {
    this.#base = baseDialect

    const legacyCompiler: QueryCompiler = baseDialect.createQueryCompiler()
    this.#adapter = baseDialect.createAdapter()

    this.#compiler = new CapabilityAwareQueryCompiler(legacyCompiler, {
      capabilities: options.capabilities,
      migration: options.migration ?? defaultCompilerMigration,
      adapter: this.#adapter,
    })
  }

  /**
   * The capability-aware compiler installed for this dialect. Use it to run
   * parity validation or to compile a query with its plan directly.
   */
  get compiler(): CapabilityAwareQueryCompiler {
    return this.#compiler
  }

  /**
   * The migration controller used by this dialect.
   */
  get migration(): CompilerMigration {
    return this.#compiler.migration
  }

  createDriver() {
    return this.#base.createDriver()
  }

  createQueryCompiler(): QueryCompiler {
    return this.#compiler
  }

  createAdapter(): DialectAdapter {
    return this.#adapter
  }

  createIntrospector(db: Kysely<any>): DatabaseIntrospector {
    return this.#base.createIntrospector(db)
  }
}

/**
 * Convenience factory for {@link CapabilityDialect}.
 */
export function createCapabilityDialect(
  baseDialect: Dialect,
  options?: CapabilityDialectOptions,
): CapabilityDialect {
  return new CapabilityDialect(baseDialect, options)
}
