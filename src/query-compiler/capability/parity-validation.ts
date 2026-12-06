import type { RootOperationNode } from '../../operation-node/root-operation-node.js'
import { DummyDriver } from '../../driver/dummy-driver.js'
import type { DatabaseIntrospector } from '../../dialect/database-introspector.js'
import { DialectAdapterBase } from '../../dialect/dialect-adapter-base.js'
import type { DialectAdapter } from '../../dialect/dialect-adapter.js'
import { Kysely } from '../../kysely.js'
import { sql } from '../../raw-builder/sql.js'
import { createQueryId } from '../../util/query-id.js'
import type { QueryCompiler } from '../query-compiler.js'
import type { CapabilityAwareQueryCompiler } from './capability-query-compiler.js'
import type { DialectCapabilityProfile } from './dialect-capabilities.js'
import type {
  MigrationValidationCheck,
  MigrationValidationReport,
} from './compiler-migration.js'

/**
 * Minimal concrete adapter for the compile-only parity database. Compilation
 * never touches adapter lock methods.
 */
class ParityAdapter extends DialectAdapterBase {
  override async acquireMigrationLock(): Promise<void> {}
  override async releaseMigrationLock(): Promise<void> {}
}

export interface CompilationParityArgs {
  readonly legacyCompiler: QueryCompiler
  readonly capabilityCompiler: CapabilityAwareQueryCompiler
  readonly capabilities: DialectCapabilityProfile
  readonly adapter?: DialectAdapter
}

interface CanonicalQuery {
  readonly name: string
  readonly node: RootOperationNode
}

/**
 * Runs a canonical battery of representative queries through both the legacy
 * compiler and the capability-planned compiler.
 *
 * For profiles that apply no lowerings to a query, the compiled SQL and
 * parameters must be byte/deep equal — this is the backward-compatibility
 * gate for the migration. For queries that trigger a planned lowering, the
 * capability compile must still succeed and the rewrite is recorded as a
 * separate check. Any thrown feature error or compile failure fails the
 * report, so {@link CompilerMigration.commit} cannot switch the default
 * path on an unvalidated migration.
 */
export function runCompilationParityChecks(
  args: CompilationParityArgs,
): MigrationValidationReport {
  const { legacyCompiler, capabilityCompiler, capabilities, adapter } = args

  // The Kysely instance is only used to build operation nodes; its driver is
  // a DummyDriver and its compiler is the legacy compiler under test.
  const db = new Kysely<any>({
    dialect: {
      createDriver: () => new DummyDriver(),
      createQueryCompiler: () => legacyCompiler,
      createAdapter: () => adapter ?? new ParityAdapter(),
      createIntrospector: () => ({}) as DatabaseIntrospector,
    },
  })

  const queries = buildCanonicalQueries(db)
  const checks: MigrationValidationCheck[] = []

  for (const query of queries) {
    try {
      const legacy = legacyCompiler.compileQuery(query.node, createQueryId())
      const planned = capabilityCompiler.compilePlannedQuery(
        query.node,
        createQueryId(),
      )

      if (planned.plan.rewrites.length > 0) {
        checks.push({
          name: `lowering:${query.name}`,
          ok: planned.sql.length > 0,
          detail: planned.plan.rewrites.map((rewrite) => rewrite.id).join(','),
        })
        checks.push({
          name: `compile:${query.name}`,
          ok: planned.sql.length > 0 && Array.isArray(planned.parameters),
        })
        continue
      }

      const sqlEqual = planned.sql === legacy.sql
      const parametersEqual = sameParameters(
        planned.parameters,
        legacy.parameters,
      )

      checks.push({
        name: `sql-parity:${query.name}`,
        ok: sqlEqual,
        detail: sqlEqual
          ? undefined
          : `legacy=${JSON.stringify(legacy.sql)} capability=${JSON.stringify(
              planned.sql,
            )}`,
      })
      checks.push({
        name: `parameters-parity:${query.name}`,
        ok: parametersEqual,
        detail: parametersEqual
          ? undefined
          : `legacy=${JSON.stringify(legacy.parameters)} capability=${JSON.stringify(
              planned.parameters,
            )}`,
      })
    } catch (error) {
      checks.push({
        name: query.name,
        ok: false,
        detail: error instanceof Error ? error.message : String(error),
      })
    }
  }

  return {
    ok: checks.every((check) => check.ok),
    checks,
    validatedAt: Date.now(),
  }
}

function buildCanonicalQueries(db: Kysely<any>): ReadonlyArray<CanonicalQuery> {
  return [
    {
      name: 'select-where-params',
      node: db
        .selectFrom('person')
        .select(['id', 'first_name'])
        .where('id', '=', 1)
        .where('first_name', '=', 'Ada')
        .toOperationNode(),
    },
    {
      name: 'select-join-order-limit',
      node: db
        .selectFrom('person')
        .innerJoin('pet', 'pet.owner_id', 'person.id')
        .select(['person.id', 'pet.name'])
        .orderBy('person.id')
        .limit(10)
        .toOperationNode(),
    },
    {
      name: 'insert-values',
      node: db
        .insertInto('person')
        .values({ first_name: 'Grace', last_name: 'Hopper' })
        .toOperationNode(),
    },
    {
      name: 'insert-returning',
      node: db
        .insertInto('person')
        .values({ first_name: 'Grace' })
        .returning(['id', 'first_name'])
        .toOperationNode(),
    },
    {
      name: 'update-returning',
      node: db
        .updateTable('person')
        .set({ first_name: 'Ada' })
        .where('id', '=', 1)
        .returning('id')
        .toOperationNode(),
    },
    {
      name: 'delete-returning',
      node: db
        .deleteFrom('person')
        .where('id', '=', 1)
        .returning('id')
        .toOperationNode(),
    },
    {
      name: 'merge',
      node: db
        .mergeInto('person')
        .using('pet', 'pet.owner_id', 'person.id')
        .whenMatched()
        .thenDelete()
        .toOperationNode(),
    },
    {
      name: 'json-arrow-chain',
      node: db
        .selectFrom('person')
        .select((eb: any) => eb.ref('profile', '->>').key('city').as('city'))
        .toOperationNode(),
    },
    {
      name: 'json-path',
      node: db
        .selectFrom('person')
        .select((eb: any) => eb.ref('profile', '->>$').key('url').as('url'))
        .toOperationNode(),
    },
    {
      name: 'raw-sql',
      node: sql`select * from person where id = ${1}`.toOperationNode(),
    },
  ]
}

function sameParameters(a: readonly unknown[], b: readonly unknown[]): boolean {
  if (a.length !== b.length) {
    return false
  }

  for (let i = 0; i < a.length; ++i) {
    if (!sameValue(a[i], b[i])) {
      return false
    }
  }

  return true
}

function sameValue(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) {
    return true
  }

  if (a instanceof Date && b instanceof Date && a.getTime() === b.getTime()) {
    return true
  }

  if (
    typeof a === 'object' &&
    a !== null &&
    typeof b === 'object' &&
    b !== null
  ) {
    return JSON.stringify(a) === JSON.stringify(b)
  }

  return false
}
