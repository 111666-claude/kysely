import Database from 'better-sqlite3'
import { PGlite } from '@electric-sql/pglite'

import {
  CapabilityAwareQueryCompiler,
  CapabilityDialect,
  CompilerMigration,
  DummyDriver,
  Kysely,
  KyselyFeatureNotSupportedError,
  MSSQL_CAPABILITIES,
  MssqlQueryCompiler,
  MYSQL_CAPABILITIES,
  PGliteDialect,
  POSTGRES_CAPABILITIES,
  PostgresAdapter,
  PostgresQueryCompiler,
  SQLITE_CAPABILITIES,
  SqliteAdapter,
  SqliteDialect,
  SqliteQueryCompiler,
  createQueryId,
  isKyselyFeatureNotSupportedError,
  negotiateCapabilityProtocol,
  negotiateCompilerClientVersion,
  planCompilation,
  sql,
  type DialectAdapter,
  type QueryCompiler,
} from '../../../dist/index.js'
import { expect } from './test-setup.js'

function createCompileDb(
  compiler: QueryCompiler,
  adapter: DialectAdapter = new PostgresAdapter(),
): Kysely<any> {
  return new Kysely<any>({
    dialect: {
      createDriver: () => new DummyDriver(),
      createQueryCompiler: () => compiler,
      createAdapter: () => adapter,
      createIntrospector: () => ({}) as any,
    },
  })
}

function committedMigration(): CompilerMigration {
  const migration = new CompilerMigration()
  migration.useRoute('capability')
  return migration
}

describe('capability-based query compiler migration', () => {
  describe('dialect capability profiles', () => {
    it('describes the postgres/sqlite/mysql/mssql feature matrix', () => {
      expect(POSTGRES_CAPABILITIES).to.include({
        dialect: 'postgres',
        placeholders: 'numbered',
        returning: 'native',
        merge: 'native',
        jsonOperators: 'native',
      })

      expect(SQLITE_CAPABILITIES).to.include({
        dialect: 'sqlite',
        placeholders: 'question',
        returning: 'native',
        merge: 'native',
        jsonOperators: 'native',
        jsonPath: 'sqlite-jsonpath',
        jsonOperatorFallback: 'json-extract',
      })

      expect(MYSQL_CAPABILITIES).to.include({
        dialect: 'mysql',
        returning: 'unsupported',
        merge: 'unsupported',
        jsonOperators: 'native',
      })

      expect(MSSQL_CAPABILITIES).to.include({
        dialect: 'mssql',
        placeholders: 'at-indexed',
        returning: 'output-lowering',
        merge: 'native',
        jsonOperators: 'unsupported',
      })
    })

    it('detects profiles from compiler class chains, including subclasses', () => {
      const cap = new CapabilityAwareQueryCompiler(new SqliteQueryCompiler())
      expect(cap.capabilities.dialect).to.equal('sqlite')

      const pg = new CapabilityAwareQueryCompiler(new PostgresQueryCompiler())
      expect(pg.capabilities.dialect).to.equal('postgres')

      const mssql = new CapabilityAwareQueryCompiler(new MssqlQueryCompiler())
      expect(mssql.capabilities.dialect).to.equal('mssql')

      class CustomSqliteCompiler extends SqliteQueryCompiler {}
      const custom = new CapabilityAwareQueryCompiler(
        new CustomSqliteCompiler(),
      )
      expect(custom.capabilities.dialect).to.equal('sqlite')

      class TotallyCustomCompiler implements QueryCompiler {
        compileQuery(node: any, queryId: any) {
          return new PostgresQueryCompiler().compileQuery(node, queryId)
        }
      }

      const generic = new CapabilityAwareQueryCompiler(
        new TotallyCustomCompiler(),
      )
      expect(generic.capabilities.dialect).to.equal('generic')
    })

    it('negotiates protocol and client versions explicitly', () => {
      expect(negotiateCapabilityProtocol(POSTGRES_CAPABILITIES).supported).to.be
        .true

      const futureProfile = { ...POSTGRES_CAPABILITIES, protocolVersion: 99 }
      const negotiation = negotiateCapabilityProtocol(futureProfile)
      expect(negotiation.supported).to.be.false
      expect(negotiation.reason).to.equal('unknown-protocol-version')

      expect(negotiateCompilerClientVersion(undefined).status).to.equal(
        'legacy-client',
      )
      expect(negotiateCompilerClientVersion(1).status).to.equal(
        'current-client',
      )
      expect(negotiateCompilerClientVersion(42).status).to.equal(
        'unknown-version',
      )
    })
  })

  describe('plan-first compilation with one-pass SQL/parameter emission', () => {
    it('keeps postgres SQL and parameters identical to the legacy compiler for native features', () => {
      const legacy = new PostgresQueryCompiler()
      const cap = new CapabilityAwareQueryCompiler(legacy, {
        capabilities: POSTGRES_CAPABILITIES,
        migration: committedMigration(),
      })
      const db = createCompileDb(legacy)

      const nodes = [
        db
          .selectFrom('person')
          .select(['id', 'first_name'])
          .where('id', '=', 1)
          .where('first_name', '=', 'Ada')
          .toOperationNode(),
        db
          .insertInto('person')
          .values({ first_name: 'Grace' })
          .returning(['id', 'first_name'])
          .toOperationNode(),
        db
          .updateTable('person')
          .set({ first_name: 'Ada' })
          .where('id', '=', 1)
          .returning('id')
          .toOperationNode(),
        db
          .deleteFrom('person')
          .where('id', '=', 1)
          .returning('id')
          .toOperationNode(),
        db
          .mergeInto('person')
          .using('pet', 'pet.owner_id', 'person.id')
          .whenMatched()
          .thenDelete()
          .toOperationNode(),
        db
          .selectFrom('person')
          .select((eb: any) => eb.ref('profile', '->>').key('city').as('city'))
          .toOperationNode(),
      ]

      for (const node of nodes) {
        const expected = legacy.compileQuery(node, createQueryId())
        const planned = cap.compilePlannedQuery(node, createQueryId())

        expect(planned.sql).to.equal(expected.sql)
        expect(planned.parameters).to.eql(expected.parameters)
        expect(planned.plan.rewrites).to.have.length(0)
      }
    })

    it('throws a clear feature error before invoking the delegate when no lowering exists', () => {
      const inner = new PostgresQueryCompiler()
      let delegateCalls = 0
      const delegate: QueryCompiler = {
        compileQuery(node, queryId) {
          delegateCalls += 1
          return inner.compileQuery(node, queryId)
        },
      }

      const cap = new CapabilityAwareQueryCompiler(delegate, {
        capabilities: MYSQL_CAPABILITIES,
        migration: committedMigration(),
      })
      const db = createCompileDb(inner)

      const mergeNode = db
        .mergeInto('person')
        .using('pet', 'pet.owner_id', 'person.id')
        .whenMatched()
        .thenDelete()
        .toOperationNode()

      let error: unknown
      try {
        cap.compilePlannedQuery(mergeNode, createQueryId())
      } catch (e) {
        error = e
      }

      expect(isKyselyFeatureNotSupportedError(error)).to.be.true
      expect((error as any).code).to.equal('MERGE_NOT_SUPPORTED')
      expect((error as any).feature).to.equal('merge')
      expect((error as any).dialect).to.equal('mysql')
      expect(delegateCalls).to.equal(0)

      const returningNode = db
        .insertInto('person')
        .values({ first_name: 'X' })
        .returning('id')
        .toOperationNode()

      expect(() => planCompilation(returningNode, MYSQL_CAPABILITIES)).to.throw(
        /RETURNING_NOT_SUPPORTED|not supported/,
      )

      const jsonNode = db
        .selectFrom('person')
        .select((eb: any) => eb.ref('data', '->').key('a').as('a'))
        .toOperationNode()

      expect(() => planCompilation(jsonNode, MSSQL_CAPABILITIES)).to.throw(
        KyselyFeatureNotSupportedError,
      )
    })

    it('reorders parameters correctly when the returning->output fallback moves a parameter clause', () => {
      const legacy = new MssqlQueryCompiler()
      const cap = new CapabilityAwareQueryCompiler(legacy, {
        capabilities: MSSQL_CAPABILITIES,
        migration: committedMigration(),
      })
      const db = createCompileDb(legacy)

      const node = db
        .insertInto('person')
        .values({ first_name: 'insert-val' })
        .returning((eb: any) => eb.val('return-val').as('tag'))
        .toOperationNode()

      const legacyCompiled = legacy.compileQuery(node, createQueryId())
      expect(legacyCompiled.sql).to.equal(
        'insert into "person" ("first_name") values (@1) returning @2 as "tag"',
      )
      expect(legacyCompiled.parameters).to.eql(['insert-val', 'return-val'])

      const planned = cap.compilePlannedQuery(node, createQueryId())

      expect(planned.plan.rewrites.some((r) => r.id === 'returning-to-output'))
        .to.be.true
      expect(planned.sql).to.equal(
        'insert into "person" ("first_name") output @1 as "tag" values (@2)',
      )
      // Parameters follow the post-fallback placeholder emission order.
      expect(planned.parameters).to.eql(['return-val', 'insert-val'])

      // The original tree is not mutated: compiling it through the legacy
      // compiler still yields the old clause/parameter order.
      const stillLegacy = legacy.compileQuery(node, createQueryId())
      expect(stillLegacy.parameters).to.eql(['insert-val', 'return-val'])
      expect(stillLegacy.sql).to.contain('returning')
    })

    it('lowers returningAll to output inserted.* for the output capability', () => {
      const legacy = new MssqlQueryCompiler()
      const cap = new CapabilityAwareQueryCompiler(legacy, {
        capabilities: MSSQL_CAPABILITIES,
        migration: committedMigration(),
      })
      const db = createCompileDb(legacy)

      const node = db
        .insertInto('person')
        .values({ first_name: 'Z' })
        .returningAll()
        .toOperationNode()

      const planned = cap.compilePlannedQuery(node, createQueryId())
      expect(planned.sql).to.contain('output "inserted".*')
      expect(planned.sql).to.not.contain('returning')
    })

    it('passes raw SQL through untouched on the capability path', () => {
      const legacy = new SqliteQueryCompiler()
      const cap = new CapabilityAwareQueryCompiler(legacy, {
        capabilities: SQLITE_CAPABILITIES,
        migration: committedMigration(),
      })

      const node = sql`select * from person where id = ${42}`.toOperationNode()

      const planned = cap.compilePlannedQuery(node, createQueryId())
      expect(planned.sql).to.equal('select * from person where id = ?')
      expect(planned.parameters).to.eql([42])
      expect(
        planned.plan.features.some(
          (f) => f.kind === 'raw' && f.strategy === 'passthrough',
        ),
      ).to.be.true
    })
  })

  describe('runtime migration switch, validation and rollback', () => {
    it('refuses to commit before a passing validation report and switches/rolls back at runtime', async () => {
      const migration = new CompilerMigration()
      const dialect = new CapabilityDialect(
        new SqliteDialect({ database: async () => new Database(':memory:') }),
        { migration },
      )

      expect(migration.route).to.equal('legacy')
      expect(() => migration.commit()).to.throw(/no passing validation report/)

      const report = await migration.validate(() =>
        dialect.compiler.runParityValidation(),
      )
      expect(report.ok).to.be.true
      expect(report.checks.length).to.be.greaterThan(0)
      expect(report.checks.filter((c) => !c.ok)).to.have.length(0)

      const change = migration.commit()
      expect(change.to).to.equal('capability')
      expect(migration.route).to.equal('capability')
      expect(migration.phase).to.equal('committed')

      migration.rollback()
      expect(migration.route).to.equal('legacy')
      expect(migration.phase).to.equal('rolled-back')
      expect(migration.events.some((e) => e.kind === 'route-change')).to.be.true
    })

    it('keeps the legacy behaviour identical while the migration is on the legacy route', () => {
      const baseCompiler = new SqliteQueryCompiler()
      const migration = new CompilerMigration() // defaults to legacy
      const dialect = new CapabilityDialect(
        new SqliteDialect({ database: async () => new Database(':memory:') }),
        { migration },
      )

      const db = new Kysely<any>({ dialect })
      const query = db
        .selectFrom('person')
        .select(['id', 'name'])
        .where('id', '=', 7)

      const viaDecorator = query.compile()
      const viaBase = baseCompiler.compileQuery(
        query.toOperationNode(),
        createQueryId(),
      )

      expect(viaDecorator.sql).to.equal(viaBase.sql)
      expect(viaDecorator.parameters).to.eql(viaBase.parameters)
      expect(migration.route).to.equal('legacy')
    })

    it('degrades explicitly on unknown capability protocol versions and supports error policy', () => {
      const futureProfile = { ...SQLITE_CAPABILITIES, protocolVersion: 99 }
      const node = createCompileDb(
        new SqliteQueryCompiler(),
        new SqliteAdapter(),
      )
        .selectFrom('person')
        .select('id')
        .toOperationNode()

      const migration = new CompilerMigration()
      migration.useRoute('capability')
      const cap = new CapabilityAwareQueryCompiler(new SqliteQueryCompiler(), {
        capabilities: futureProfile,
        migration,
      })

      const planned = cap.compilePlannedQuery(node, createQueryId())
      expect(planned.plan.status).to.equal('degraded-legacy')
      expect(planned.sql).to.equal('select "id" from "person"')
      expect(
        migration.events.some(
          (e) =>
            e.kind === 'unknown-capability-version' &&
            e.code === 'CAPABILITY_PROTOCOL_VERSION_UNKNOWN',
        ),
      ).to.be.true

      const strict = new CompilerMigration({ unknownVersionPolicy: 'error' })
      strict.useRoute('capability')
      const strictCap = new CapabilityAwareQueryCompiler(
        new SqliteQueryCompiler(),
        { capabilities: futureProfile, migration: strict },
      )

      let error: unknown
      try {
        strictCap.compilePlannedQuery(node, createQueryId())
      } catch (e) {
        error = e
      }

      expect(isKyselyFeatureNotSupportedError(error)).to.be.true
      expect((error as any).code).to.equal(
        'CAPABILITY_PROTOCOL_VERSION_UNKNOWN',
      )
    })
  })

  describe('dialect execution through CapabilityDialect', () => {
    it('lowers SQLite JSON arrow chains to json_extract and executes equivalently after commit', async () => {
      const fallbackProfile = {
        ...SQLITE_CAPABILITIES,
        jsonOperators: 'unsupported' as const,
        jsonOperatorFallback: 'json-extract' as const,
      }
      const migration = new CompilerMigration()
      const dialect = new CapabilityDialect(
        new SqliteDialect({
          database: async () => new Database(':memory:'),
        }),
        { capabilities: fallbackProfile, migration },
      )
      const db = new Kysely<any>({ dialect })

      try {
        await db.schema
          .createTable('json_demo')
          .addColumn('id', 'integer', (c) => c.primaryKey())
          .addColumn('data', 'text', (c) => c.notNull())
          .execute()

        await db
          .insertInto('json_demo')
          .values({
            id: 1,
            data: JSON.stringify({ city: 'Berlin', tags: ['a', 'b'] }),
          })
          .execute()

        const cityQuery = db
          .selectFrom('json_demo')
          .select((eb: any) => eb.ref('data', '->>').key('city').as('city'))

        // Legacy route first: native arrow syntax.
        expect(cityQuery.compile().sql).to.contain(`->>'city'`)

        migration.useRoute('capability')

        const compiled = cityQuery.compile()
        expect(compiled.sql).to.equal(
          `select json_extract("data", '$."city"') as "city" from "json_demo"`,
        )

        const row: any = await cityQuery.executeTakeFirstOrThrow()
        expect(row.city).to.equal('Berlin')

        const tagsQuery = db
          .selectFrom('json_demo')
          .select((eb: any) =>
            eb.ref('data', '->').key('tags').at(0).as('tag0'),
          )

        expect(tagsQuery.compile().sql).to.equal(
          `select json_extract("data", '$."tags"[0]') as "tag0" from "json_demo"`,
        )
        const tagsRow: any = await tagsQuery.executeTakeFirstOrThrow()
        expect(tagsRow.tag0).to.equal('a')

        // Runtime rollback restores the old behaviour without rebuilding db.
        migration.rollback()
        expect(cityQuery.compile().sql).to.contain(`->>'city'`)
        const rolledBackRow: any = await cityQuery.executeTakeFirstOrThrow()
        expect(rolledBackRow.city).to.equal('Berlin')
      } finally {
        await db.destroy()
      }
    })

    it('runs native postgres returning and JSON through PGlite on the committed capability path', async function () {
      this.timeout(30000)

      const migration = committedMigration()
      const dialect = new CapabilityDialect(
        new PGliteDialect({ pglite: async () => new PGlite() }),
        { capabilities: POSTGRES_CAPABILITIES, migration },
      )
      const db = new Kysely<any>({ dialect })

      try {
        await db.schema
          .createTable('cap_pg_demo')
          .addColumn('id', 'serial', (c) => c.primaryKey())
          .addColumn('name', 'text', (c) => c.notNull())
          .addColumn('data', 'jsonb')
          .execute()

        const inserted = await db
          .insertInto('cap_pg_demo')
          .values({
            name: 'Ada',
            data: JSON.stringify({ city: 'London' }),
          })
          .returning(['id', 'name'])
          .executeTakeFirstOrThrow()

        expect(inserted.name).to.equal('Ada')

        const row: any = await db
          .selectFrom('cap_pg_demo')
          .select((eb: any) => eb.ref('data', '->>').key('city').as('city'))
          .executeTakeFirstOrThrow()

        expect(row.city).to.equal('London')
      } finally {
        await db.destroy()
      }
    })
  })
})
