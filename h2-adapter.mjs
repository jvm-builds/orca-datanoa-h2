// @ts-check
// Datanoa BYOD adapter for H2 (Custom Adapter slot).
// Each session starts H2Bridge.java (next to this file) with `java -cp <h2.jar> H2Bridge.java` and
// talks to it over JSON lines. The JDBC URL comes from the connection's URL field, unchanged, so
// ;AUTO_SERVER=TRUE reaches the database your application already has open.
// Optional h2-adapter.json next to this file: { "h2Jar": "C:/.../h2-2.4.240.jar", "java": "C:/.../java.exe" }

import { spawn } from 'node:child_process'
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { createInterface } from 'node:readline'
import { fileURLToPath } from 'node:url'

const DRIVER_TYPE = 'custom'
const ADAPTER_DIR = fileURLToPath(new URL('.', import.meta.url))
const BRIDGE_SOURCE = join(ADAPTER_DIR, 'H2Bridge.java')
const CONFIG_FILE = join(ADAPTER_DIR, 'h2-adapter.json')
const START_TIMEOUT_MS = 30_000
const SYSTEM_SCHEMAS = ['INFORMATION_SCHEMA']
const BLOB_PLACEHOLDER = /^\[BLOB\s+\d+\s*B\]$/i
/** Types whose value cannot safely be compared for the optimistic lock. */
const NO_EQUALITY_TYPE =
  /\b(?:REAL|FLOAT|DOUBLE|DECFLOAT|JSON|BLOB|CLOB|BINARY LARGE OBJECT|CHARACTER LARGE OBJECT|ARRAY|ROW|GEOMETRY|JAVA_OBJECT|OTHER)\b/i
const BINARY_TYPE = /\b(?:BINARY|VARBINARY|BINARY VARYING)\b/i
const DDL_STATEMENT = /^\s*(?:CREATE|ALTER|DROP|TRUNCATE|RENAME|COMMENT)\b/i
const TX_STATEMENT = /^\s*(?:BEGIN|START\s+TRANSACTION|COMMIT|ROLLBACK|END)\b/i

// ---------------------------------------------------------------------------------------------
// Configuration

/** @returns {{ h2Jar?: string, java?: string }} */
function readConfig() {
  if (!existsSync(CONFIG_FILE)) return {}
  try {
    const parsed = JSON.parse(readFileSync(CONFIG_FILE, 'utf8'))
    return parsed && typeof parsed === 'object' ? parsed : {}
  } catch (err) {
    throw new Error(`Cannot read ${CONFIG_FILE}: ${err instanceof Error ? err.message : String(err)}`)
  }
}

/** @param {string} a @param {string} b */
function compareVersions(a, b) {
  const pa = a.split(/[.-]/).map((x) => Number.parseInt(x, 10) || 0)
  const pb = b.split(/[.-]/).map((x) => Number.parseInt(x, 10) || 0)
  for (let i = 0; i < Math.max(pa.length, pb.length); i++) {
    const d = (pa[i] ?? 0) - (pb[i] ?? 0)
    if (d !== 0) return d
  }
  return 0
}

/** The newest H2 jar in the local Maven repository. */
function findMavenH2Jar() {
  const root = join(homedir(), '.m2', 'repository', 'com', 'h2database', 'h2')
  if (!existsSync(root)) return undefined
  const versions = readdirSync(root)
    .filter((v) => existsSync(join(root, v, `h2-${v}.jar`)))
    .sort(compareVersions)
  const newest = versions.at(-1)
  return newest ? join(root, newest, `h2-${newest}.jar`) : undefined
}

function resolveRuntime() {
  const config = readConfig()
  const h2Jar = config.h2Jar || findMavenH2Jar()
  if (!h2Jar || !existsSync(h2Jar)) {
    throw new Error(
      `No H2 jar found. Set "h2Jar" in ${CONFIG_FILE}, or install H2 in ~/.m2 (com.h2database:h2).`
    )
  }
  let java = config.java
  if (!java && process.env.JAVA_HOME) {
    const candidate = join(process.env.JAVA_HOME, 'bin', process.platform === 'win32' ? 'java.exe' : 'java')
    if (existsSync(candidate)) java = candidate
  }
  return { h2Jar, java: java || 'java' }
}

// ---------------------------------------------------------------------------------------------
// Errors

/**
 * @param {string} message
 * @param {string} code
 * @param {Record<string, unknown>} [extra]
 */
function driverError(message, code, extra = {}) {
  const err = /** @type {Error & Record<string, unknown>} */ (new Error(message))
  err.name = 'DatabaseDriverError'
  err.code = code
  err.driver = DRIVER_TYPE
  Object.assign(err, extra)
  return err
}

// ---------------------------------------------------------------------------------------------
// Bridge process

class Bridge {
  /** @type {import('node:child_process').ChildProcessWithoutNullStreams} */
  #proc
  #nextId = 1
  /** @type {Map<number, { resolve: (v: any) => void, reject: (e: Error) => void }>} */
  #pending = new Map()
  #stderr = /** @type {string[]} */ ([])
  #alive = true
  version = ''
  defaultSchema = 'PUBLIC'

  /** @param {string} url @param {string} user @param {string} password */
  static async open(url, user, password) {
    const { h2Jar, java } = resolveRuntime()
    const bridge = new Bridge(java, h2Jar)
    await bridge.#handshake(url, user, password)
    return bridge
  }

  /** @param {string} java @param {string} h2Jar */
  constructor(java, h2Jar) {
    this.#proc = spawn(java, ['-Dfile.encoding=UTF-8', '-cp', h2Jar, BRIDGE_SOURCE], {
      stdio: ['pipe', 'pipe', 'pipe'],
      windowsHide: true,
    })
    this.#proc.stdin.setDefaultEncoding('utf8')
    this.#proc.stderr.setEncoding('utf8')
    this.#proc.stderr.on('data', (chunk) => {
      this.#stderr.push(String(chunk))
      if (this.#stderr.length > 50) this.#stderr.shift()
    })
    this.#proc.on('exit', (code) => this.#fail(`H2 bridge exited (code ${code}). ${this.stderrTail()}`))
    this.#proc.on('error', (err) => this.#fail(`Cannot start Java (${java}): ${err.message}`))
    this.#proc.stdin.on('error', () => undefined)
  }

  stderrTail() {
    return this.#stderr.join('').trim().split(/\r?\n/).slice(-5).join(' | ')
  }

  /** @param {string} url @param {string} user @param {string} password */
  #handshake(url, user, password) {
    return new Promise((resolve, reject) => {
      const lines = createInterface({ input: this.#proc.stdout, crlfDelay: Number.POSITIVE_INFINITY })
      const timer = setTimeout(() => {
        reject(new Error(`H2 bridge did not start within ${START_TIMEOUT_MS / 1000}s. ${this.stderrTail()}`))
        this.kill()
      }, START_TIMEOUT_MS)
      let ready = false
      this.#pending.set(0, {
        resolve: () => undefined,
        reject: (e) => {
          clearTimeout(timer)
          reject(e)
        },
      })
      lines.on('line', (line) => {
        /** @type {any} */
        let msg
        try {
          msg = JSON.parse(line)
        } catch {
          this.#stderr.push(line)
          return
        }
        if (!ready) {
          ready = true
          clearTimeout(timer)
          this.#pending.delete(0)
          if (msg.ready) {
            this.version = String(msg.version ?? '')
            this.defaultSchema = String(msg.schema ?? 'PUBLIC')
            resolve(undefined)
          } else {
            reject(driverError(msg.error?.message ?? 'Cannot open the H2 database', 'CONNECTION_FAILED'))
          }
          return
        }
        const waiter = this.#pending.get(msg.id)
        if (!waiter) return
        this.#pending.delete(msg.id)
        if (msg.ok) waiter.resolve(msg.result)
        else {
          const e = msg.error ?? {}
          waiter.reject(
            driverError(String(e.message ?? 'H2 error'), String(e.code ?? 'H2_ERROR'), {
              sqlState: e.sqlState,
              statementIndex: e.statementIndex,
            })
          )
        }
      })
      this.#write({ op: 'open', url, user, password })
    })
  }

  /** @param {unknown} obj */
  #write(obj) {
    this.#proc.stdin.write(`${JSON.stringify(obj)}\n`)
  }

  /** @param {string} message */
  #fail(message) {
    if (!this.#alive) return
    this.#alive = false
    const err = driverError(message, 'SESSION_CLOSED')
    for (const waiter of this.#pending.values()) waiter.reject(err)
    this.#pending.clear()
  }

  get alive() {
    return this.#alive
  }

  /**
   * @param {string} op
   * @param {Record<string, unknown>} [args]
   * @returns {Promise<any>}
   */
  call(op, args = {}) {
    if (!this.#alive) return Promise.reject(driverError('Session is closed', 'SESSION_CLOSED'))
    const id = this.#nextId++
    return new Promise((resolve, reject) => {
      this.#pending.set(id, { resolve, reject })
      this.#write({ id, op, ...args })
    })
  }

  async close() {
    if (!this.#alive) return
    const exited = new Promise((resolve) => this.#proc.once('exit', resolve))
    try {
      this.#write({ op: 'close' })
      this.#proc.stdin.end()
    } catch {
      // already gone
    }
    const timer = setTimeout(() => this.kill(), 7000)
    await exited
    clearTimeout(timer)
    this.#fail('Session is closed')
  }

  kill() {
    try {
      this.#proc.kill()
    } catch {
      // already gone
    }
  }
}

// ---------------------------------------------------------------------------------------------
// SQL helpers

/** @param {string} name */
function q(name) {
  return `"${String(name).replaceAll('"', '""')}"`
}

/** @param {string} table @param {string} schema */
function qTable(table, schema) {
  return `${q(schema)}.${q(table)}`
}

/** @param {unknown} v */
function literal(v) {
  if (v === null || v === undefined) return 'NULL'
  if (typeof v === 'number' || typeof v === 'bigint') return String(v)
  if (typeof v === 'boolean') return v ? 'TRUE' : 'FALSE'
  if (typeof v === 'object' && v && '$hex' in v) return `X'${String(/** @type {any} */ (v).$hex)}'`
  const s = typeof v === 'object' ? JSON.stringify(v) : String(v)
  return `'${s.replaceAll("'", "''")}'`
}

/**
 * Splits a script into statements on top-level semicolons, skipping quotes, comments and
 * $$ ... $$ bodies.
 * @param {string} sql
 */
export function splitStatements(sql) {
  /** @type {string[]} */
  const out = []
  let start = 0
  let i = 0
  const n = sql.length
  while (i < n) {
    const c = sql[i]
    const next = sql[i + 1]
    if (c === "'" || c === '"' || c === '`') {
      i++
      while (i < n) {
        if (sql[i] === c) {
          if (sql[i + 1] === c) i += 2
          else break
        } else i++
      }
      i++
    } else if (c === '-' && next === '-') {
      while (i < n && sql[i] !== '\n') i++
    } else if (c === '/' && next === '*') {
      const end = sql.indexOf('*/', i + 2)
      i = end < 0 ? n : end + 2
    } else if (c === '$' && next === '$') {
      const end = sql.indexOf('$$', i + 2)
      i = end < 0 ? n : end + 2
    } else if (c === ';') {
      out.push(sql.slice(start, i))
      i++
      start = i
    } else i++
  }
  out.push(sql.slice(start))
  return out.map((s) => s.trim()).filter((s) => stripComments(s).length > 0)
}

/** @param {string} sql */
function stripComments(sql) {
  return sql
    .replace(/\/\*[\s\S]*?\*\//g, ' ')
    .replace(/--[^\n]*/g, ' ')
    .trim()
}

/** Rejects a filter fragment that could end the statement or open a comment. @param {string | undefined} clause */
function safeClause(clause) {
  if (!clause || !clause.trim()) return ''
  const stripped = clause.replace(/'(?:[^']|'')*'|"(?:[^"]|"")*"/g, '')
  if (/;|--|\/\*/.test(stripped)) throw driverError('Filter contains ";" or a comment', 'INVALID_FILTER')
  return clause.trim()
}

/** @param {{ DATA_TYPE: string, CHARACTER_MAXIMUM_LENGTH?: number|null, NUMERIC_PRECISION?: number|null, NUMERIC_SCALE?: number|null, DECLARED_DATA_TYPE?: string|null, DECLARED_NUMERIC_PRECISION?: number|null, DECLARED_NUMERIC_SCALE?: number|null }} c */
function columnTypeName(c) {
  const t = String(c.DATA_TYPE)
  if (/^(CHARACTER|CHARACTER VARYING|VARCHAR_IGNORECASE|BINARY|BINARY VARYING)$/i.test(t) && c.CHARACTER_MAXIMUM_LENGTH) {
    return `${t}(${c.CHARACTER_MAXIMUM_LENGTH})`
  }
  if (/^(NUMERIC|DECIMAL)$/i.test(t) && c.DECLARED_NUMERIC_PRECISION) {
    // H2 stores DECIMAL as NUMERIC; show the type as declared.
    const declared = String(c.DECLARED_DATA_TYPE || t)
    return c.DECLARED_NUMERIC_SCALE
      ? `${declared}(${c.DECLARED_NUMERIC_PRECISION}, ${c.DECLARED_NUMERIC_SCALE})`
      : `${declared}(${c.DECLARED_NUMERIC_PRECISION})`
  }
  return t
}

// ---------------------------------------------------------------------------------------------
// Session

/** @typedef {{ name: string, type: string, nativeType: string, nullable: boolean, defaultValue: string | null, isPrimaryKey: boolean, isAutoIncrement: boolean, isGenerated?: boolean, generatedExpression?: string }} ColumnInfo */

class H2Session {
  driverType = DRIVER_TYPE
  #bridge
  #closed = false
  /** Manual-commit mode chosen in the toolbar (Datanoa's autoCommit). */
  #autoCommit = true
  #txActive = false
  #statementCount = 0
  /** @type {number | undefined} */
  #txStartedAt
  /** @type {Map<string, any>} */
  #details = new Map()
  /** @type {Set<string>} */
  #cancelled = new Set()
  /** @type {string[] | undefined} */
  #schemaNames

  /** @param {any} profile @param {Bridge} bridge */
  constructor(profile, bridge) {
    this.profile = profile
    this.#bridge = bridge
  }

  #ensureOpen() {
    if (this.#closed || !this.#bridge.alive) throw driverError('Session is closed', 'SESSION_CLOSED')
  }

  /** Catalog queries: on the meta connection, rows as objects. @param {string} sql @param {unknown[]} [params] @returns {Promise<any[]>} */
  async #meta(sql, params = []) {
    this.#ensureOpen()
    const res = await this.#bridge.call('query', { conn: 'meta', sql, params, maxRows: 0, objects: true })
    return res.rows
  }

  /** The connection that sees the open transaction's changes. */
  #dataConn() {
    return this.#txActive ? 'main' : 'meta'
  }

  /**
   * The H2 schema a request means. Datanoa may pass the form's Database value (e.g. "default") as
   * the schema; a name that is not a schema falls back to H2's default schema, and the case of an
   * existing name is corrected (public -> PUBLIC).
   * @param {string | undefined} schema
   */
  async #schemaOf(schema) {
    if (!schema) return this.#bridge.defaultSchema
    if (this.#schemaNames?.includes(schema)) return schema
    this.#schemaNames = (await this.listSchemas()).schemas
    if (this.#schemaNames.includes(schema)) return schema
    const folded = this.#schemaNames.find((n) => n.toUpperCase() === schema.toUpperCase())
    return folded ?? this.#bridge.defaultSchema
  }

  /** @param {{ autoCommit?: boolean }} res */
  #syncTx(res) {
    if (typeof res?.autoCommit !== 'boolean') return
    if (!res.autoCommit && !this.#txActive) {
      this.#txActive = true
      this.#statementCount = 0
      this.#txStartedAt = Date.now()
    } else if (res.autoCommit && this.#txActive) {
      this.#txActive = false
      this.#statementCount = 0
      this.#txStartedAt = undefined
    }
  }

  async #beginIfManual() {
    if (!this.#autoCommit && !this.#txActive) await this.beginTransaction()
  }

  isAlive() {
    return !this.#closed && this.#bridge.alive
  }

  async test() {
    try {
      this.#ensureOpen()
      await this.#bridge.call('ping', { conn: 'meta' })
      return { ok: true, message: `H2 ${this.#bridge.version}` }
    } catch (err) {
      return { ok: false, message: err instanceof Error ? err.message : String(err) }
    }
  }

  async close() {
    if (this.#closed) return
    this.#closed = true
    await this.#bridge.close()
  }

  clearSchemaCache() {
    this.#details.clear()
    this.#schemaNames = undefined
  }

  async listSchemas() {
    const rows = await this.#meta(
      `SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA
        WHERE SCHEMA_NAME NOT IN (${SYSTEM_SCHEMAS.map(literal).join(', ')}) ORDER BY SCHEMA_NAME`
    )
    return { schemas: rows.map((r) => String(r.SCHEMA_NAME)), defaultSchema: this.#bridge.defaultSchema }
  }

  /** @param {string} [schema] */
  async listObjects(schema) {
    if (schema) schema = await this.#schemaOf(schema)
    const filter = schema
      ? 'TABLE_SCHEMA = ?'
      : `TABLE_SCHEMA NOT IN (${SYSTEM_SCHEMAS.map(literal).join(', ')})`
    const params = schema ? [schema] : []
    const tables = await this.#meta(
      `SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, ROW_COUNT_ESTIMATE, REMARKS FROM INFORMATION_SCHEMA.TABLES
        WHERE ${filter} ORDER BY TABLE_SCHEMA, TABLE_NAME`,
      params
    )
    const sequences = await this.#meta(
      `SELECT SEQUENCE_SCHEMA AS TABLE_SCHEMA, SEQUENCE_NAME FROM INFORMATION_SCHEMA.SEQUENCES
        WHERE ${filter.replaceAll('TABLE_SCHEMA', 'SEQUENCE_SCHEMA')} ORDER BY SEQUENCE_SCHEMA, SEQUENCE_NAME`,
      params
    )
    return [
      ...tables.map((r) => ({
        name: String(r.TABLE_NAME),
        schema: String(r.TABLE_SCHEMA),
        kind: r.TABLE_TYPE === 'VIEW' ? 'view' : 'table',
        ...(r.REMARKS ? { detail: String(r.REMARKS) } : {}),
        ...(typeof r.ROW_COUNT_ESTIMATE === 'number' ? { estimatedRows: r.ROW_COUNT_ESTIMATE } : {}),
      })),
      ...sequences.map((r) => ({ name: String(r.SEQUENCE_NAME), schema: String(r.TABLE_SCHEMA), kind: 'sequence' })),
    ]
  }

  /** @param {string} table @param {string} [schema] */
  async getTableDetails(table, schema) {
    const s = await this.#schemaOf(schema)
    const key = `${s}\u0000${table}`
    const cached = this.#details.get(key)
    if (cached) return cached

    const [t] = await this.#meta(
      'SELECT TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?',
      [s, table]
    )
    if (!t) throw driverError(`Table ${s}.${table} not found`, 'NOT_FOUND')
    const kind = t.TABLE_TYPE === 'VIEW' ? 'view' : 'table'

    const pkRows = await this.#meta(
      `SELECT k.COLUMN_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS c
         JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k
           ON k.CONSTRAINT_SCHEMA = c.CONSTRAINT_SCHEMA AND k.CONSTRAINT_NAME = c.CONSTRAINT_NAME
        WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ? AND c.CONSTRAINT_TYPE = 'PRIMARY KEY'
        ORDER BY k.ORDINAL_POSITION`,
      [s, table]
    )
    const primaryKey = pkRows.map((r) => String(r.COLUMN_NAME))

    const colRows = await this.#meta(
      `SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, DECLARED_DATA_TYPE, DECLARED_NUMERIC_PRECISION,
              DECLARED_NUMERIC_SCALE, IS_NULLABLE, COLUMN_DEFAULT, IS_IDENTITY, IS_GENERATED, GENERATION_EXPRESSION
         FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`,
      [s, table]
    )
    /** @type {ColumnInfo[]} */
    const columns = colRows.map((c) => ({
      name: String(c.COLUMN_NAME),
      type: columnTypeName(c),
      nativeType: String(c.DATA_TYPE),
      nullable: c.IS_NULLABLE === 'YES',
      defaultValue: c.COLUMN_DEFAULT == null ? null : String(c.COLUMN_DEFAULT),
      isPrimaryKey: primaryKey.includes(String(c.COLUMN_NAME)),
      isAutoIncrement: c.IS_IDENTITY === 'YES',
      ...(c.IS_GENERATED === 'ALWAYS'
        ? { isGenerated: true, generatedExpression: String(c.GENERATION_EXPRESSION ?? '') }
        : {}),
    }))

    const idxRows = await this.#meta(
      `SELECT i.INDEX_NAME, i.INDEX_TYPE_NAME, ic.COLUMN_NAME, ic.ORDERING_SPECIFICATION
         FROM INFORMATION_SCHEMA.INDEXES i
         JOIN INFORMATION_SCHEMA.INDEX_COLUMNS ic
           ON ic.INDEX_SCHEMA = i.INDEX_SCHEMA AND ic.INDEX_NAME = i.INDEX_NAME AND ic.TABLE_NAME = i.TABLE_NAME
        WHERE i.TABLE_SCHEMA = ? AND i.TABLE_NAME = ?
        ORDER BY i.INDEX_NAME, ic.ORDINAL_POSITION`,
      [s, table]
    )
    /** @type {Map<string, any>} */
    const indexes = new Map()
    for (const r of idxRows) {
      const name = String(r.INDEX_NAME)
      let idx = indexes.get(name)
      if (!idx) {
        const type = String(r.INDEX_TYPE_NAME)
        const isPrimary = type === 'PRIMARY KEY'
        idx = {
          name,
          isPrimary,
          isUnique: isPrimary || /UNIQUE/.test(type),
          columns: [],
          columnSpecs: [],
          ...(isPrimary ? { origin: 'pk' } : /UNIQUE/.test(type) ? { origin: 'u' } : { origin: 'c' }),
        }
        indexes.set(name, idx)
      }
      idx.columns.push(String(r.COLUMN_NAME))
      idx.columnSpecs.push({ name: String(r.COLUMN_NAME), ...(r.ORDERING_SPECIFICATION === 'DESC' ? { desc: true } : {}) })
    }

    const fkSql = (/** @type {'out' | 'in'} */ dir) => `
      SELECT rc.CONSTRAINT_NAME, fk.TABLE_SCHEMA AS FROM_SCHEMA, fk.TABLE_NAME AS FROM_TABLE, fk.COLUMN_NAME AS FROM_COLUMN,
             pk.TABLE_SCHEMA AS TO_SCHEMA, pk.TABLE_NAME AS TO_TABLE, pk.COLUMN_NAME AS TO_COLUMN,
             rc.UPDATE_RULE, rc.DELETE_RULE
        FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc
        JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE fk
          ON fk.CONSTRAINT_SCHEMA = rc.CONSTRAINT_SCHEMA AND fk.CONSTRAINT_NAME = rc.CONSTRAINT_NAME
        JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE pk
          ON pk.CONSTRAINT_SCHEMA = rc.UNIQUE_CONSTRAINT_SCHEMA AND pk.CONSTRAINT_NAME = rc.UNIQUE_CONSTRAINT_NAME
         AND pk.ORDINAL_POSITION = fk.POSITION_IN_UNIQUE_CONSTRAINT
       WHERE ${dir === 'out' ? 'fk' : 'pk'}.TABLE_SCHEMA = ? AND ${dir === 'out' ? 'fk' : 'pk'}.TABLE_NAME = ?
       ORDER BY rc.CONSTRAINT_NAME, fk.ORDINAL_POSITION`
    const outRows = await this.#meta(fkSql('out'), [s, table])
    const inRows = await this.#meta(fkSql('in'), [s, table])

    const checks = await this.#meta(
      `SELECT cc.CHECK_CLAUSE FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS c
         JOIN INFORMATION_SCHEMA.CHECK_CONSTRAINTS cc
           ON cc.CONSTRAINT_SCHEMA = c.CONSTRAINT_SCHEMA AND cc.CONSTRAINT_NAME = c.CONSTRAINT_NAME
        WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ? AND c.CONSTRAINT_TYPE = 'CHECK'`,
      [s, table]
    )
    const triggers = await this.#meta(
      `SELECT TRIGGER_NAME, ACTION_TIMING, EVENT_MANIPULATION, JAVA_CLASS FROM INFORMATION_SCHEMA.TRIGGERS
        WHERE EVENT_OBJECT_SCHEMA = ? AND EVENT_OBJECT_TABLE = ?`,
      [s, table]
    )

    let ddl
    try {
      ddl = await this.getDdl(table, s)
    } catch {
      ddl = undefined
    }

    const details = {
      name: table,
      schema: s,
      kind,
      columns,
      primaryKey,
      indexes: [...indexes.values()],
      foreignKeys: outRows.map((r) => ({
        constraintName: String(r.CONSTRAINT_NAME),
        column: String(r.FROM_COLUMN),
        referencedTable: String(r.TO_TABLE),
        referencedColumn: String(r.TO_COLUMN),
        referencedSchema: String(r.TO_SCHEMA),
        onDelete: String(r.DELETE_RULE),
        onUpdate: String(r.UPDATE_RULE),
      })),
      inboundForeignKeys: inRows.map((r) => ({
        fromTable: String(r.FROM_TABLE),
        fromColumn: String(r.FROM_COLUMN),
        toColumn: String(r.TO_COLUMN),
        onDelete: String(r.DELETE_RULE),
      })),
      checkConstraints: checks.map((r) => String(r.CHECK_CLAUSE)),
      triggers: triggers.map((r) => ({
        name: String(r.TRIGGER_NAME),
        sql: `CREATE TRIGGER ${q(String(r.TRIGGER_NAME))} ${r.ACTION_TIMING} ${r.EVENT_MANIPULATION} ON ${qTable(table, s)} CALL '${r.JAVA_CLASS ?? ''}'`,
      })),
      ...(ddl ? { ddl } : {}),
      completeness: 'full',
    }
    this.#details.set(key, details)
    return details
  }

  /** @param {string} table @param {string} [schema] */
  async getDdl(table, schema) {
    const s = await this.#schemaOf(schema)
    const [view] = await this.#meta(
      'SELECT VIEW_DEFINITION FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?',
      [s, table]
    )
    if (view) return `CREATE VIEW ${qTable(table, s)} AS\n${String(view.VIEW_DEFINITION).trim()};`
    const rows = await this.#meta(`SCRIPT NODATA NOSETTINGS TABLE ${qTable(table, s)}`)
    return rows
      .map((r) => String(r.SCRIPT).replaceAll('\r\n', '\n'))
      .filter((line) => !line.startsWith('--') && !/^CREATE (USER|SCHEMA|DOMAIN)\b/.test(line) && !/^SET\b/.test(line))
      .join('\n\n')
  }

  /** @param {{ table: string, schema?: string, page: number, pageSize: number, sortColumn?: string, sortDirection?: 'ASC'|'DESC', whereClause?: string, orderByClause?: string, bypassTransaction?: boolean }} params */
  async fetchPage(params) {
    this.#ensureOpen()
    const s = await this.#schemaOf(params.schema)
    const details = await this.getTableDetails(params.table, s)
    const page = Math.max(1, Math.floor(Number(params.page) || 1))
    const pageSize = Math.max(1, Math.min(10000, Math.floor(Number(params.pageSize) || 100)))
    const where = safeClause(params.whereClause)
    const orderBy = safeClause(params.orderByClause)
    const whereSql = where ? ` WHERE ${where}` : ''
    let orderSql = ''
    if (orderBy) orderSql = ` ORDER BY ${orderBy}`
    else if (params.sortColumn) orderSql = ` ORDER BY ${q(params.sortColumn)} ${params.sortDirection === 'DESC' ? 'DESC' : 'ASC'}`
    else if (details.primaryKey.length > 0) orderSql = ` ORDER BY ${details.primaryKey.map(q).join(', ')}`
    const conn = params.bypassTransaction ? 'meta' : this.#dataConn()
    const from = qTable(params.table, s)
    const count = await this.#bridge.call('query', {
      conn,
      sql: `SELECT COUNT(*) AS TOTAL FROM ${from}${whereSql}`,
      maxRows: 0,
      objects: true,
    })
    const data = await this.#bridge.call('query', {
      conn,
      sql: `SELECT * FROM ${from}${whereSql}${orderSql} LIMIT ? OFFSET ?`,
      params: [pageSize, (page - 1) * pageSize],
      maxRows: 0,
      objects: true,
    })
    return {
      columns: details.columns,
      rows: data.rows,
      totalRows: Number(count.rows[0]?.TOTAL ?? 0),
      page,
      pageSize,
      primaryKey: details.primaryKey,
      canEdit: details.kind === 'table' && details.primaryKey.length > 0 && !this.profile.readOnly,
    }
  }

  // --- Edits ---------------------------------------------------------------------------------

  /** @param {any} details @param {string} column */
  #columnType(details, column) {
    return details.columns.find((/** @type {ColumnInfo} */ c) => c.name === column)?.type ?? ''
  }

  /** Converts a grid value into a bridge parameter for the column. @param {any} details @param {string} column @param {unknown} value */
  #param(details, column, value) {
    if (value === undefined) return null
    if (typeof value === 'string' && BINARY_TYPE.test(this.#columnType(details, column))) return { $hex: value }
    return value
  }

  /** @param {any} details @param {string} column @param {unknown} value */
  #comparable(details, column, value) {
    if (value === undefined) return false
    if (value === null) return true
    if (typeof value === 'object') return false
    if (typeof value === 'string' && (BLOB_PLACEHOLDER.test(value.trim()) || value.length >= 64 * 1024)) return false
    return !NO_EQUALITY_TYPE.test(this.#columnType(details, column))
  }

  /**
   * WHERE clause matching the primary key and, for the optimistic lock, the original values.
   * @param {any} details @param {Record<string, unknown>} keys @param {Record<string, unknown>} [original]
   */
  #where(details, keys, original = {}) {
    /** @type {string[]} */
    const clauses = []
    /** @type {unknown[]} */
    const params = []
    /** @type {string[]} */
    const preview = []
    const add = (/** @type {string} */ col, /** @type {unknown} */ val) => {
      if (val === null) {
        clauses.push(`${q(col)} IS NULL`)
        preview.push(`${q(col)} IS NULL`)
      } else {
        const p = this.#param(details, col, val)
        clauses.push(`${q(col)} = ?`)
        params.push(p)
        preview.push(`${q(col)} = ${literal(p)}`)
      }
    }
    for (const [col, val] of Object.entries(keys)) add(col, val)
    for (const [col, val] of Object.entries(original)) {
      if (col in keys || !this.#comparable(details, col, val)) continue
      add(col, val)
    }
    if (clauses.length === 0) throw driverError('Refusing to change rows without a key', 'NO_KEY')
    return { sql: clauses.join(' AND '), params, preview: preview.join(' AND ') }
  }

  /** @param {{ table: string, schema?: string, inserts?: Record<string, unknown>[], updates?: { primaryKeys: Record<string, unknown>, changes: Record<string, unknown>, originalRow?: Record<string, unknown> }[], deletes?: Record<string, unknown>[], deleteRows?: Record<string, unknown>[] }} params */
  async #buildChanges(params) {
    const s = await this.#schemaOf(params.schema)
    const details = await this.getTableDetails(params.table, s)
    if (details.kind !== 'table') throw driverError('Views cannot be edited', 'READ_ONLY')
    if (details.primaryKey.length === 0) throw driverError('Tables without a primary key cannot be edited', 'NO_KEY')
    const from = qTable(params.table, s)
    /** @type {{ sql: string, params: unknown[], expectRows?: boolean, preview: string, kind: 'delete'|'update'|'insert' }[]} */
    const statements = []

    const keyOf = (/** @type {Record<string, unknown>} */ row) =>
      Object.fromEntries(details.primaryKey.map((/** @type {string} */ k) => [k, row[k]]))
    const deletes = [...(params.deletes ?? []), ...(params.deleteRows ?? []).map(keyOf)]
    for (const keys of deletes) {
      const w = this.#where(details, keys)
      statements.push({ kind: 'delete', sql: `DELETE FROM ${from} WHERE ${w.sql}`, params: w.params, expectRows: true, preview: `DELETE FROM ${from} WHERE ${w.preview};` })
    }
    for (const u of params.updates ?? []) {
      const entries = Object.entries(u.changes).filter(([, v]) => v !== undefined)
      if (entries.length === 0) continue
      const setParams = entries.map(([c, v]) => this.#param(details, c, v))
      const original = u.originalRow
        ? Object.fromEntries(entries.filter(([c]) => u.originalRow && c in u.originalRow).map(([c]) => [c, u.originalRow?.[c]]))
        : {}
      const w = this.#where(details, u.primaryKeys, original)
      statements.push({
        kind: 'update',
        sql: `UPDATE ${from} SET ${entries.map(([c]) => `${q(c)} = ?`).join(', ')} WHERE ${w.sql}`,
        params: [...setParams, ...w.params],
        expectRows: true,
        preview: `UPDATE ${from} SET ${entries.map(([c], i) => `${q(c)} = ${literal(setParams[i])}`).join(', ')} WHERE ${w.preview};`,
      })
    }
    for (const row of params.inserts ?? []) {
      const entries = Object.entries(row).filter(([, v]) => v !== undefined)
      const values = entries.map(([c, v]) => this.#param(details, c, v))
      const cols = entries.map(([c]) => q(c)).join(', ')
      statements.push(
        entries.length === 0
          ? { kind: 'insert', sql: `INSERT INTO ${from} DEFAULT VALUES`, params: [], preview: `INSERT INTO ${from} DEFAULT VALUES;` }
          : {
              kind: 'insert',
              sql: `INSERT INTO ${from} (${cols}) VALUES (${values.map(() => '?').join(', ')})`,
              params: values,
              preview: `INSERT INTO ${from} (${cols}) VALUES (${values.map(literal).join(', ')});`,
            }
      )
    }
    return statements
  }

  /** @param {any} params */
  async previewChanges(params) {
    const statements = await this.#buildChanges(params)
    return { statements: statements.map((s) => s.preview) }
  }

  /** @param {any} params */
  async applyChanges(params) {
    this.#ensureOpen()
    if (this.profile.readOnly) throw driverError('Connection is read-only', 'READ_ONLY')
    const statements = await this.#buildChanges(params)
    if (statements.length === 0) return { ok: true, inserted: 0, updated: 0, deleted: 0, statements: [] }
    await this.#beginIfManual()
    const res = await this.#bridge.call('batch', {
      conn: 'main',
      statements: statements.map(({ sql, params: p, expectRows }) => ({ sql, params: p, expectRows })),
    })
    if (this.#txActive) this.#statementCount += statements.length
    this.#details.clear()
    const sum = (/** @type {string} */ kind) =>
      statements.reduce((acc, s, i) => acc + (s.kind === kind ? Number(res.counts[i] ?? 0) : 0), 0)
    return {
      ok: true,
      inserted: sum('insert'),
      updated: sum('update'),
      deleted: sum('delete'),
      statements: statements.map((s) => s.preview),
    }
  }

  /** @param {{ table: string, schema?: string, primaryKeys: Record<string, unknown>, column: string, newValue: unknown, originalValue?: unknown }} params */
  async updateCell(params) {
    this.#ensureOpen()
    if (this.profile.readOnly) throw driverError('Connection is read-only', 'READ_ONLY')
    const s = await this.#schemaOf(params.schema)
    const details = await this.getTableDetails(params.table, s)
    if (details.kind !== 'table' || details.primaryKey.length === 0) {
      throw driverError('Only tables with a primary key can be edited', 'NO_KEY')
    }
    const from = qTable(params.table, s)
    const value = this.#param(details, params.column, params.newValue)
    const original = params.originalValue === undefined ? {} : { [params.column]: params.originalValue }
    const w = this.#where(details, params.primaryKeys, original)
    await this.#beginIfManual()
    const res = await this.#bridge.call('batch', {
      conn: 'main',
      statements: [{ sql: `UPDATE ${from} SET ${q(params.column)} = ? WHERE ${w.sql}`, params: [value, ...w.params], expectRows: true }],
    })
    if (this.#txActive) this.#statementCount++
    const keys = { ...params.primaryKeys }
    if (params.column in keys) keys[params.column] = params.newValue
    const r = this.#where(details, keys)
    const reload = await this.#bridge.call('query', {
      conn: 'main',
      sql: `SELECT * FROM ${from} WHERE ${r.sql}`,
      params: r.params,
      maxRows: 1,
      objects: true,
    })
    return { ok: true, affectedRows: Number(res.counts[0] ?? 0), updatedRecord: reload.rows[0] }
  }

  // --- Queries -------------------------------------------------------------------------------

  /** @param {string} queryId @param {string} sql @param {number} [maxRows] @param {number} [timeoutMs] */
  async runQuery(queryId, sql, maxRows = 1000, timeoutMs) {
    this.#ensureOpen()
    const statements = splitStatements(sql)
    if (statements.length === 0) {
      return { columns: [], rows: [], rowCount: 0, executionTimeMs: 0, truncated: false, isSelect: false }
    }
    if (!statements.every((st) => TX_STATEMENT.test(st))) await this.#beginIfManual()
    const started = performance.now()
    /** @type {any[]} */
    const sets = []
    /** @type {any} */
    let lastSelect
    let affected = 0
    try {
      for (let i = 0; i < statements.length; i++) {
        if (this.#cancelled.has(queryId)) throw driverError('Query cancelled', 'cancelled')
        const st = statements[i]
        let res
        try {
          res = await this.#bridge.call('query', {
            conn: 'main',
            sql: st,
            maxRows,
            timeoutMs: timeoutMs ?? 0,
            queryId,
          })
        } catch (err) {
          if (statements.length > 1 && err && typeof err === 'object') {
            Object.assign(err, { failedStatementIndex: i, statementCount: statements.length })
          }
          throw err
        } finally {
          if (DDL_STATEMENT.test(stripComments(st))) this.#details.clear()
        }
        const wasActive = this.#txActive
        this.#syncTx(res)
        if (this.#txActive && wasActive && !TX_STATEMENT.test(stripComments(st))) this.#statementCount++
        const preview = st.replace(/\s+/g, ' ').slice(0, 120)
        if (res.isSelect) {
          lastSelect = {
            columns: res.columns,
            rows: res.rows,
            rowCount: res.rows.length,
            truncated: Boolean(res.truncated),
            isSelect: true,
          }
          sets.push({ index: i, sqlPreview: preview, sql: st, executionTimeMs: res.executionTimeMs, ...lastSelect })
        } else {
          affected += Number(res.affectedRows ?? 0)
          sets.push({
            index: i,
            sqlPreview: preview,
            sql: st,
            executionTimeMs: res.executionTimeMs,
            columns: [{ name: 'affected_rows', type: 'INTEGER' }],
            rows: [[res.affectedRows ?? 0]],
            rowCount: 1,
            affectedRows: res.affectedRows ?? 0,
            truncated: false,
            isSelect: false,
          })
        }
      }
    } finally {
      this.#cancelled.delete(queryId)
    }
    const executionTimeMs = Math.round(performance.now() - started)
    const multi = sets.length > 1 ? { resultSets: sets } : {}
    return lastSelect
      ? { ...lastSelect, affectedRows: affected, executionTimeMs, ...multi }
      : { columns: [], rows: [], rowCount: 0, affectedRows: affected, executionTimeMs, truncated: false, isSelect: false, ...multi }
  }

  /** @param {string} queryId */
  async cancelQuery(queryId) {
    this.#ensureOpen()
    this.#cancelled.add(queryId)
    await this.#bridge.call('cancel', { queryId })
    return { ok: true }
  }

  /** @param {string} table @param {string | undefined} schema @param {number} timeoutMs */
  async countRowsOutsideTransaction(table, schema, timeoutMs) {
    const res = await this.#bridge.call('query', {
      conn: 'meta',
      sql: `SELECT COUNT(*) AS TOTAL FROM ${qTable(table, await this.#schemaOf(schema))}`,
      maxRows: 0,
      timeoutMs,
      objects: true,
    })
    return Number(res.rows[0]?.TOTAL ?? 0)
  }

  // --- Transactions --------------------------------------------------------------------------

  getTransactionState() {
    return {
      active: this.#txActive,
      autoCommit: this.#autoCommit,
      statementCount: this.#statementCount,
      ...(this.#txStartedAt ? { startedAt: this.#txStartedAt } : {}),
      supported: true,
    }
  }

  async beginTransaction() {
    this.#ensureOpen()
    if (this.#txActive) throw driverError('Transaction is already active', 'TX_ALREADY_ACTIVE')
    await this.#bridge.call('begin', { conn: 'main' })
    this.#txActive = true
    this.#statementCount = 0
    this.#txStartedAt = Date.now()
    return this.getTransactionState()
  }

  async commitTransaction() {
    this.#ensureOpen()
    if (this.#txActive) await this.#bridge.call('commit', { conn: 'main' })
    this.#txActive = false
    this.#statementCount = 0
    this.#txStartedAt = undefined
    this.#details.clear()
    return this.getTransactionState()
  }

  async rollbackTransaction() {
    this.#ensureOpen()
    if (this.#txActive) await this.#bridge.call('rollback', { conn: 'main' })
    this.#txActive = false
    this.#statementCount = 0
    this.#txStartedAt = undefined
    this.#details.clear()
    return this.getTransactionState()
  }

  /** @param {boolean} enabled */
  async setAutoCommit(enabled) {
    this.#ensureOpen()
    if (enabled && this.#txActive) {
      throw driverError('Commit or rollback the active transaction before switching to Auto-Commit', 'TX_ACTIVE')
    }
    this.#autoCommit = Boolean(enabled)
    return this.getTransactionState()
  }
}

// ---------------------------------------------------------------------------------------------
// Driver

/** @param {any} profile */
function jdbcUrlOf(profile) {
  for (const candidate of [profile?.url, profile?.database, profile?.host]) {
    if (typeof candidate === 'string' && candidate.trim().toLowerCase().startsWith('jdbc:h2:')) return candidate.trim()
  }
  throw driverError('Put the H2 JDBC URL (jdbc:h2:...) in the connection URL field', 'INVALID_CONFIG')
}

const driver = {
  type: DRIVER_TYPE,
  /** Read by a patched Datanoa to enable grid edits and manual transactions for this adapter. */
  capabilities: { gridEdit: true, transactions: true },

  /** @param {any} profile @param {string} [password] */
  async createSession(profile, password) {
    const bridge = await Bridge.open(jdbcUrlOf(profile), profile?.user ?? '', password ?? '')
    return new H2Session(profile, bridge)
  },

  /** @param {any} profile @param {string} [password] */
  async testConnection(profile, password) {
    /** @type {H2Session | undefined} */
    let session
    try {
      session = await this.createSession(profile, password)
      return await session.test()
    } catch (err) {
      return { ok: false, message: err instanceof Error ? err.message : String(err) }
    } finally {
      await session?.close().catch(() => undefined)
    }
  },
}

export default driver
