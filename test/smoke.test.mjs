// End-to-end check of the adapter against a real H2 file database with AUTO_SERVER=TRUE, while a
// separate JVM (playing the application) already holds the file. Run: node --test test/
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs'
import { homedir, tmpdir } from 'node:os'
import { join } from 'node:path'
import { after, before, test } from 'node:test'
import { createInterface } from 'node:readline'
import driver, { splitStatements } from '../h2-adapter.mjs'

const dir = mkdtempSync(join(tmpdir(), 'datanoa-h2-'))
const url = `jdbc:h2:file:${join(dir, 'app').replaceAll('\\', '/')};AUTO_SERVER=TRUE`
const profile = { id: 't', name: 'test', driver: 'custom', database: 'h2', url, user: 'sa' }

/** The "application": a bridge process that opens the database first and keeps it open. */
let app
/** @type {any} */
let session

/**
 * The Java and H2 jar the "application" runs with, found the way the adapter finds them:
 * h2-adapter.json next to the adapter, else the newest H2 in ~/.m2 and Java from JAVA_HOME or PATH.
 */
function runtime() {
  const configFile = join(import.meta.dirname, '..', 'h2-adapter.json')
  const config = existsSync(configFile) ? JSON.parse(readFileSync(configFile, 'utf8')) : {}
  let jar = config.h2Jar
  if (!jar) {
    const root = join(homedir(), '.m2', 'repository', 'com', 'h2database', 'h2')
    const num = (v) => v.split(/[.-]/).map((x) => Number.parseInt(x, 10) || 0)
    const newest = existsSync(root)
      ? readdirSync(root)
          .filter((v) => existsSync(join(root, v, `h2-${v}.jar`)))
          .sort((a, b) => {
            const [pa, pb] = [num(a), num(b)]
            for (let i = 0; i < Math.max(pa.length, pb.length); i++) if ((pa[i] ?? 0) !== (pb[i] ?? 0)) return (pa[i] ?? 0) - (pb[i] ?? 0)
            return 0
          })
          .at(-1)
      : undefined
    if (newest) jar = join(root, newest, `h2-${newest}.jar`)
  }
  if (!jar || !existsSync(jar)) throw new Error('No H2 jar: set h2Jar in h2-adapter.json or install com.h2database:h2 in ~/.m2')
  const java = config.java || (process.env.JAVA_HOME ? join(process.env.JAVA_HOME, 'bin', 'java') : 'java')
  return { java, jar }
}

function startApp() {
  const { java, jar } = runtime()
  app = spawn(java, ['-cp', jar, join(import.meta.dirname, '..', 'H2Bridge.java')], { stdio: ['pipe', 'pipe', 'inherit'] })
  const lines = createInterface({ input: app.stdout })
  const replies = new Map()
  let ready
  const readyP = new Promise((r) => (ready = r))
  lines.on('line', (l) => {
    const m = JSON.parse(l)
    if ('ready' in m) ready(m)
    else replies.get(m.id)?.(m)
  })
  let id = 0
  const call = (sql) =>
    new Promise((resolve, reject) => {
      const n = ++id
      replies.set(n, (m) => (m.ok ? resolve(m.result) : reject(new Error(m.error.message))))
      app.stdin.write(`${JSON.stringify({ id: n, op: 'query', sql })}\n`)
    })
  app.stdin.write(`${JSON.stringify({ op: 'open', url, user: 'sa', password: '' })}\n`)
  return { readyP, call }
}

before(async () => {
  const { readyP, call } = startApp()
  const ready = await readyP
  assert.equal(ready.ready, true, JSON.stringify(ready))
  await call(`CREATE TABLE CUSTOMER(ID INT AUTO_INCREMENT PRIMARY KEY, NAME VARCHAR(50) NOT NULL, EMAIL VARCHAR(80) UNIQUE,
              BALANCE DECIMAL(12,2) DEFAULT 0, CREATED TIMESTAMP DEFAULT CURRENT_TIMESTAMP, PHOTO VARBINARY(16), SCORE DOUBLE)`)
  await call(`CREATE TABLE ORDERS(ID INT PRIMARY KEY, CUSTOMER_ID INT REFERENCES CUSTOMER(ID) ON DELETE CASCADE, TOTAL DECIMAL(10,2) CHECK (TOTAL >= 0))`)
  await call(`CREATE INDEX IDX_ORDERS_TOTAL ON ORDERS(TOTAL DESC)`)
  await call(`CREATE VIEW RICH AS SELECT * FROM CUSTOMER WHERE BALANCE > 100`)
  await call(`CREATE TABLE NOKEY(A INT)`)
  await call(`CREATE SEQUENCE SEQ_X`)
  await call(`INSERT INTO CUSTOMER(NAME, EMAIL, BALANCE, PHOTO, SCORE) VALUES ('Ada', 'ada@x', 150.5, X'0a0b', 1.5), ('Bob', 'bob@x', 20, NULL, NULL)`)
  await call(`INSERT INTO ORDERS VALUES (1, 1, 10.00), (2, 1, 20.00)`)
  session = await driver.createSession(profile, '')
})

after(async () => {
  await session?.close()
  app?.stdin.end(`${JSON.stringify({ op: 'close' })}\n`)
  await new Promise((r) => app.once('exit', r))
  rmSync(dir, { recursive: true, force: true })
})

test('splits scripts on top-level semicolons only', () => {
  assert.deepEqual(splitStatements(`SELECT 'a;b'; -- c;\nSELECT "x;y" /* ; */; CREATE ALIAS F AS $$ int f() { return 1; } $$;`), [
    "SELECT 'a;b'",
    '-- c;\nSELECT "x;y" /* ; */',
    'CREATE ALIAS F AS $$ int f() { return 1; } $$',
  ])
})

test('connects next to the application through AUTO_SERVER', async () => {
  const res = await session.test()
  assert.equal(res.ok, true)
  assert.match(res.message, /^H2 2\./)
  assert.equal(session.isAlive(), true)
})

test('lists schemas and objects', async () => {
  assert.deepEqual(await session.listSchemas(), { schemas: ['PUBLIC'], defaultSchema: 'PUBLIC' })
  const objects = await session.listObjects('PUBLIC')
  const names = objects.map((o) => `${o.kind}:${o.name}`)
  for (const n of ['table:CUSTOMER', 'table:ORDERS', 'view:RICH', 'table:NOKEY', 'sequence:SEQ_X']) assert.ok(names.includes(n), n)
})

test('treats an unknown schema (the form Database value) as the default schema', async () => {
  // Datanoa passes the connection's Database field ("default") as the selected schema.
  assert.equal((await session.listObjects('default')).length, (await session.listObjects('PUBLIC')).length)
  assert.equal((await session.listObjects('public')).length, (await session.listObjects('PUBLIC')).length)
  assert.equal((await session.getTableDetails('CUSTOMER', 'default')).schema, 'PUBLIC')
  assert.equal((await session.fetchPage({ table: 'CUSTOMER', schema: 'default', page: 1, pageSize: 5 })).totalRows, 2)
})

test('describes a table: columns, keys, indexes, foreign keys, checks, DDL', async () => {
  const c = await session.getTableDetails('CUSTOMER', 'PUBLIC')
  assert.deepEqual(c.primaryKey, ['ID'])
  const id = c.columns.find((x) => x.name === 'ID')
  assert.equal(id.isAutoIncrement, true)
  assert.equal(c.columns.find((x) => x.name === 'NAME').type, 'CHARACTER VARYING(50)')
  assert.equal(c.columns.find((x) => x.name === 'BALANCE').type, 'DECIMAL(12, 2)')
  assert.ok(c.indexes.some((i) => i.isUnique && i.columns.includes('EMAIL')))
  assert.deepEqual(c.inboundForeignKeys.map((f) => f.fromTable), ['ORDERS'])
  assert.match(c.ddl, /CREATE CACHED TABLE "PUBLIC"\."CUSTOMER"/)
  assert.doesNotMatch(c.ddl, /CREATE USER/)

  const o = await session.getTableDetails('ORDERS')
  assert.deepEqual(o.foreignKeys.map((f) => [f.column, f.referencedTable, f.referencedColumn, f.onDelete]), [['CUSTOMER_ID', 'CUSTOMER', 'ID', 'CASCADE']])
  assert.equal(o.checkConstraints.length, 1)
  assert.ok(o.indexes.some((i) => i.name === 'IDX_ORDERS_TOTAL' && i.columnSpecs[0].desc))

  assert.match(await session.getDdl('RICH'), /^CREATE VIEW "PUBLIC"\."RICH" AS/)
})

test('pages through a table with filter and sort', async () => {
  const page = await session.fetchPage({ table: 'CUSTOMER', page: 1, pageSize: 1, sortColumn: 'NAME', sortDirection: 'DESC' })
  assert.equal(page.totalRows, 2)
  assert.equal(page.rows.length, 1)
  assert.equal(page.rows[0].NAME, 'Bob')
  assert.equal(page.canEdit, true)
  const filtered = await session.fetchPage({ table: 'CUSTOMER', page: 1, pageSize: 50, whereClause: `"NAME" = 'Ada'` })
  assert.equal(filtered.totalRows, 1)
  assert.equal(filtered.rows[0].PHOTO, '0a0b')
  assert.equal(filtered.rows[0].BALANCE, 150.5)
  assert.match(filtered.rows[0].CREATED, /^\d{4}-\d\d-\d\dT/)
  await assert.rejects(session.fetchPage({ table: 'CUSTOMER', page: 1, pageSize: 5, whereClause: '1=1; DROP TABLE ORDERS' }))
  assert.equal((await session.fetchPage({ table: 'RICH', page: 1, pageSize: 5 })).canEdit, false)
  assert.equal((await session.fetchPage({ table: 'NOKEY', page: 1, pageSize: 5 })).canEdit, false)
})

test('runs scripts with several result sets, and reports the failing statement', async () => {
  const res = await session.runQuery('q1', `UPDATE CUSTOMER SET SCORE = 2 WHERE ID = 2; SELECT NAME, SCORE FROM CUSTOMER ORDER BY ID`)
  assert.equal(res.isSelect, true)
  assert.deepEqual(res.rows, [['Ada', 1.5], ['Bob', 2]])
  assert.equal(res.resultSets.length, 2)
  assert.equal(res.affectedRows, 1)

  const capped = await session.runQuery('q2', 'SELECT X FROM SYSTEM_RANGE(1, 50)', 10)
  assert.equal(capped.rows.length, 10)
  assert.equal(capped.truncated, true)

  await assert.rejects(session.runQuery('q3', 'SELECT 1; SELEC 2'), (err) => err.failedStatementIndex === 1 && err.statementCount === 2)
})

test('cancels a running query and stays usable', async () => {
  const running = session.runQuery('slow', 'SELECT COUNT(*) FROM SYSTEM_RANGE(1, 1000000) a, SYSTEM_RANGE(1, 1000000) b')
  await new Promise((r) => setTimeout(r, 500))
  await session.cancelQuery('slow')
  await assert.rejects(running, (err) => err.code === 'cancelled')
  assert.equal((await session.runQuery('after', 'SELECT 1')).rows[0][0], 1)
})

test('times out a query', async () => {
  await assert.rejects(session.runQuery('t', 'SELECT COUNT(*) FROM SYSTEM_RANGE(1, 1000000) a, SYSTEM_RANGE(1, 1000000) b', 10, 1000))
})

test('edits a cell with the optimistic lock, and refuses a stale edit', async () => {
  const res = await session.updateCell({ table: 'CUSTOMER', primaryKeys: { ID: 2 }, column: 'NAME', newValue: 'Bobby', originalValue: 'Bob' })
  assert.equal(res.ok, true)
  assert.equal(res.updatedRecord.NAME, 'Bobby')
  await assert.rejects(
    session.updateCell({ table: 'CUSTOMER', primaryKeys: { ID: 2 }, column: 'NAME', newValue: 'X', originalValue: 'Bob' }),
    (err) => err.code === 'conflict'
  )
  const bin = await session.updateCell({ table: 'CUSTOMER', primaryKeys: { ID: 1 }, column: 'PHOTO', newValue: 'ff00', originalValue: '0a0b' })
  assert.equal(bin.updatedRecord.PHOTO, 'ff00')
  const ts = await session.updateCell({ table: 'CUSTOMER', primaryKeys: { ID: 1 }, column: 'CREATED', newValue: '2024-05-06T07:08:09' })
  assert.equal(ts.updatedRecord.CREATED, '2024-05-06T07:08:09')
})

test('applies staged changes atomically, with a preview', async () => {
  const changes = {
    table: 'CUSTOMER',
    inserts: [{ NAME: 'Cy', EMAIL: 'cy@x', BALANCE: '5.25' }],
    updates: [{ primaryKeys: { ID: 1 }, changes: { BALANCE: 200 }, originalRow: { ID: 1, BALANCE: 150.5, SCORE: 1.5 } }],
    deletes: [],
  }
  const preview = await session.previewChanges(changes)
  assert.deepEqual(preview.statements, [
    `UPDATE "PUBLIC"."CUSTOMER" SET "BALANCE" = 200 WHERE "ID" = 1 AND "BALANCE" = 150.5;`,
    `INSERT INTO "PUBLIC"."CUSTOMER" ("NAME", "EMAIL", "BALANCE") VALUES ('Cy', 'cy@x', '5.25');`,
  ])
  const res = await session.applyChanges(changes)
  assert.deepEqual([res.inserted, res.updated, res.deleted], [1, 1, 0])

  // A conflicting update rolls back the whole batch, including the insert before it.
  await assert.rejects(
    session.applyChanges({
      table: 'CUSTOMER',
      inserts: [{ NAME: 'Ghost' }],
      updates: [{ primaryKeys: { ID: 1 }, changes: { NAME: 'Z' }, originalRow: { NAME: 'not Ada' } }],
    }),
    (err) => err.code === 'conflict'
  )
  const ghost = await session.runQuery('g', `SELECT COUNT(*) FROM CUSTOMER WHERE NAME = 'Ghost'`)
  assert.equal(ghost.rows[0][0], 0)

  const del = await session.applyChanges({ table: 'CUSTOMER', deleteRows: [{ ID: 3, NAME: 'Cy' }] })
  assert.equal(del.deleted, 1)
  await assert.rejects(session.applyChanges({ table: 'NOKEY', inserts: [{ A: 1 }] }), (err) => err.code === 'NO_KEY')
})

test('manual transactions: begin, edit, rollback, and auto-commit off', async () => {
  let state = await session.beginTransaction()
  assert.equal(state.active, true)
  await session.updateCell({ table: 'CUSTOMER', primaryKeys: { ID: 2 }, column: 'NAME', newValue: 'InTx' })
  await session.runQuery('tx1', `UPDATE CUSTOMER SET SCORE = 9 WHERE ID = 2`)
  assert.equal(session.getTransactionState().statementCount, 2)
  // The open transaction's changes show in its own pages, not to other sessions.
  assert.equal((await session.fetchPage({ table: 'CUSTOMER', page: 1, pageSize: 10, whereClause: `"ID" = 2` })).rows[0].NAME, 'InTx')
  state = await session.rollbackTransaction()
  assert.equal(state.active, false)
  assert.equal((await session.fetchPage({ table: 'CUSTOMER', page: 1, pageSize: 10, whereClause: `"ID" = 2` })).rows[0].NAME, 'Bobby')

  await session.setAutoCommit(false)
  await session.runQuery('tx2', `UPDATE CUSTOMER SET SCORE = 3 WHERE ID = 2`)
  assert.equal(session.getTransactionState().active, true)
  await assert.rejects(session.setAutoCommit(true), (err) => err.code === 'TX_ACTIVE')
  await session.commitTransaction()
  await session.setAutoCommit(true)
  assert.deepEqual(session.getTransactionState(), { active: false, autoCommit: true, statementCount: 0, supported: true })
})

test('reports a bad URL and a closed session clearly', async () => {
  const bad = await driver.testConnection({ ...profile, url: 'jdbc:postgresql://x' }, '')
  assert.equal(bad.ok, false)
  const s = await driver.createSession(profile, '')
  await s.close()
  assert.equal(s.isAlive(), false)
  await assert.rejects(s.runQuery('x', 'SELECT 1'), (err) => err.code === 'SESSION_CLOSED')
})
