/**
 * In-memory stand-in for `CassandraConnection` that executes the subset of CQL used by the
 * Cassandra persistence layer and, more importantly, rejects what a real Cassandra cluster
 * (and the Node.js driver configured by `CassandraConnection.connect`) would reject:
 *
 *  - conditional (LWT) batches must touch exactly one table and one partition;
 *  - `SELECT DISTINCT` may only select partition key (or static) columns, and all of them;
 *  - WHERE clauses must follow primary-key restriction rules unless ALLOW FILTERING is used;
 *  - `ALLOW FILTERING` is flagged (thrown by default) because it implies a scan;
 *  - logged batches over the 5 KiB warn / 50 KiB fail thresholds warn / fail;
 *  - bound values must be encodable by the driver with `useBigIntAsLong: true`
 *    (for example `types.Long` is rejected for `bigint` columns, blobs must be Buffers);
 *  - paging state round-trips like the driver (`ResultSet.pageState` is a hex string).
 *
 * The schema is learned from the real CREATE TABLE statements: call `initializeSchemas()` (which
 * runs the production schema initializers against this fake) before using a store.
 */
import { types } from 'cassandra-driver';
import type { CassandraConnection, CassandraStatement } from '../../src/persistence/cassandra.js';
import { initializeCassandraHistorySchema } from '../../src/persistence/cassandra-history-schema.js';
import { initializeCassandraMatchingSchema } from '../../src/persistence/cassandra-matching-schema.js';
import { initializeCassandraNamespaceSchema } from '../../src/persistence/cassandra-namespaces.js';

export class CassandraInvalidRequest extends Error {
  override name = 'ResponseError';
  readonly code = 0x2200;
}

export interface FakeCassandraOptions {
  /** Throw when a query uses ALLOW FILTERING (default true). The use is always recorded in `flags`. */
  rejectAllowFiltering?: boolean;
  /** Logged batch mutation size that is recorded as a warning (Cassandra default 5 KiB). */
  batchWarnBytes?: number;
  /** Logged batch mutation size that is rejected (Cassandra default 50 KiB). */
  batchFailBytes?: number;
}

export interface FakeStatementRecord {
  query: string;
  parameters: unknown[];
  /** Index of the batch the statement belonged to, if any. */
  batch?: number;
  conditional: boolean;
  serialConsistency: unknown;
}

interface ColumnDefinition {
  name: string;
  type: string;
  kind: 'partition_key' | 'clustering' | 'regular' | 'static';
  position: number;
  descending: boolean;
}

interface TableDefinition {
  name: string;
  columns: Map<string, ColumnDefinition>;
  partitionKey: string[];
  clustering: string[];
}

type Cell = unknown;

interface StoredRow {
  clustering: unknown[];
  cells: Map<string, Cell>;
  marker: boolean;
  lwt: boolean;
}

interface StoredPartition {
  key: unknown[];
  rows: Map<string, StoredRow>;
}

type Term = { kind: 'param'; index: number } | { kind: 'literal'; value: unknown };

type Relation =
  | { kind: 'single'; column: string; op: string; value: Term }
  | { kind: 'in'; column: string; values: Term[] | Term }
  | { kind: 'tuple'; columns: string[]; op: string; values: Term[] };

type Assignment =
  | { kind: 'set'; column: string; value: Term }
  | { kind: 'add'; column: string; value: Term }
  | { kind: 'remove'; column: string; value: Term }
  | { kind: 'element'; column: string; key: Term; value: Term };

interface Condition { column: string; op: string; value: Term; key?: Term }

interface Selector { kind: 'column' | 'count' | 'star'; column?: string; alias: string }

interface SelectStatement {
  kind: 'select';
  keyspaceTable: string;
  table: string;
  distinct: boolean;
  selectors: Selector[];
  where: Relation[];
  groupBy: string[];
  orderBy: Array<{ column: string; descending: boolean }>;
  limit?: Term;
  allowFiltering: boolean;
}

/** A bound or literal `USING TTL` / `USING TIMESTAMP` value (the driver binds them as int / bigint). */
interface UsingOption { kind: 'ttl' | 'timestamp'; value: Term }

interface InsertStatement {
  kind: 'insert';
  table: string;
  columns: string[];
  values: Term[];
  ifNotExists: boolean;
  using: UsingOption[];
}

interface UpdateStatement {
  kind: 'update';
  table: string;
  assignments: Assignment[];
  where: Relation[];
  ifExists: boolean;
  conditions: Condition[];
  using: UsingOption[];
}

interface DeleteStatement {
  kind: 'delete';
  table: string;
  targets: Array<{ column: string; key?: Term }>;
  where: Relation[];
  ifExists: boolean;
  conditions: Condition[];
  using: UsingOption[];
}

interface DdlStatement {
  kind: 'create-table' | 'create-type' | 'alter-add' | 'ignored-ddl';
  table?: string;
  definition?: TableDefinition;
  typeName?: string;
  fields?: string[];
  column?: ColumnDefinition;
}

type ParsedStatement = SelectStatement | InsertStatement | UpdateStatement | DeleteStatement | DdlStatement;

interface Parsed { statement: ParsedStatement; parameterCount: number }

interface Token { kind: 'ident' | 'quoted' | 'string' | 'number' | 'param' | 'op'; value: string }

const OPERATORS = ['<=', '>=', '!=', '<', '>', '=', '+', '-', '*', '(', ')', ',', '.', '[', ']', '{', '}', ':', ';'];

function tokenize(query: string): Token[] {
  const tokens: Token[] = [];
  let index = 0;
  while (index < query.length) {
    const char = query[index]!;
    if (/\s/.test(char)) { index++; continue; }
    if (query.startsWith('--', index) || query.startsWith('//', index)) {
      while (index < query.length && query[index] !== '\n') index++;
      continue;
    }
    if (query.startsWith('/*', index)) {
      const end = query.indexOf('*/', index + 2);
      index = end < 0 ? query.length : end + 2;
      continue;
    }
    if (char === '\'') {
      let value = '';
      index++;
      for (;;) {
        if (index >= query.length) throw new CassandraInvalidRequest('Unterminated string literal');
        if (query[index] === '\'') {
          if (query[index + 1] === '\'') { value += '\''; index += 2; continue; }
          index++;
          break;
        }
        value += query[index++];
      }
      tokens.push({ kind: 'string', value });
      continue;
    }
    if (char === '"') {
      const end = query.indexOf('"', index + 1);
      tokens.push({ kind: 'quoted', value: query.slice(index + 1, end) });
      index = end + 1;
      continue;
    }
    if (char === '?') { tokens.push({ kind: 'param', value: '?' }); index++; continue; }
    const number = /^\d+(\.\d+)?/.exec(query.slice(index));
    if (number) { tokens.push({ kind: 'number', value: number[0] }); index += number[0].length; continue; }
    const ident = /^[A-Za-z_][A-Za-z0-9_]*/.exec(query.slice(index));
    if (ident) { tokens.push({ kind: 'ident', value: ident[0] }); index += ident[0].length; continue; }
    const operator = OPERATORS.find(candidate => query.startsWith(candidate, index));
    if (!operator) throw new CassandraInvalidRequest(`line 1: syntax error near ${query.slice(index, index + 20)}`);
    tokens.push({ kind: 'op', value: operator });
    index += operator.length;
  }
  return tokens;
}

class Parser {
  private position = 0;
  parameterCount = 0;

  constructor(private readonly tokens: Token[], private readonly query: string) {}

  private peek(offset = 0): Token | undefined { return this.tokens[this.position + offset]; }

  private fail(message: string): never {
    throw new CassandraInvalidRequest(`${message} in query: ${this.query.replace(/\s+/g, ' ').trim()}`);
  }

  private isKeyword(word: string, offset = 0): boolean {
    const token = this.peek(offset);
    return token?.kind === 'ident' && token.value.toUpperCase() === word;
  }

  private acceptKeyword(...words: string[]): boolean {
    if (!words.every((word, offset) => this.isKeyword(word, offset))) return false;
    this.position += words.length;
    return true;
  }

  private expectKeyword(...words: string[]): void {
    if (!this.acceptKeyword(...words)) this.fail(`Expected ${words.join(' ')}`);
  }

  private acceptOp(op: string): boolean {
    const token = this.peek();
    if (token?.kind !== 'op' || token.value !== op) return false;
    this.position++;
    return true;
  }

  private expectOp(op: string): void {
    if (!this.acceptOp(op)) this.fail(`Expected '${op}'`);
  }

  private identifier(): string {
    const token = this.peek();
    if (!token || (token.kind !== 'ident' && token.kind !== 'quoted')) this.fail('Expected identifier');
    this.position++;
    return token.kind === 'quoted' ? token.value : token.value.toLowerCase();
  }

  private tableName(): { full: string; table: string } {
    const first = this.identifier();
    if (this.acceptOp('.')) {
      const second = this.identifier();
      return { full: `${first}.${second}`, table: second };
    }
    return { full: first, table: first };
  }

  private term(): Term {
    const token = this.peek();
    if (!token) this.fail('Expected term');
    if (token.kind === 'param') {
      this.position++;
      return { kind: 'param', index: this.parameterCount++ };
    }
    if (token.kind === 'string') { this.position++; return { kind: 'literal', value: token.value }; }
    if (token.kind === 'number') { this.position++; return { kind: 'literal', value: Number(token.value) }; }
    if (token.kind === 'op' && token.value === '-' && this.peek(1)?.kind === 'number') {
      this.position += 2;
      return { kind: 'literal', value: -Number(this.tokens[this.position - 1]!.value) };
    }
    if (token.kind === 'ident') {
      const upper = token.value.toUpperCase();
      if (upper === 'TRUE' || upper === 'FALSE') { this.position++; return { kind: 'literal', value: upper === 'TRUE' }; }
      if (upper === 'NULL') { this.position++; return { kind: 'literal', value: null }; }
    }
    if (token.kind === 'op' && (token.value === '{' || token.value === '[')) {
      const close = token.value === '{' ? '}' : ']';
      this.position++;
      const items: unknown[] = [];
      const entries: Array<[unknown, unknown]> = [];
      let isMap = false;
      while (!this.acceptOp(close)) {
        const item = this.term();
        if (item.kind !== 'literal') this.fail('Bind markers inside collection literals are not supported by the fake');
        if (this.acceptOp(':')) {
          isMap = true;
          const value = this.term();
          if (value.kind !== 'literal') this.fail('Bind markers inside collection literals are not supported by the fake');
          entries.push([item.value, value.value]);
        } else {
          items.push(item.value);
        }
        this.acceptOp(',');
      }
      return { kind: 'literal', value: isMap ? new Map(entries) : items };
    }
    this.fail(`Unexpected token ${token.value}`);
  }

  private relation(): Relation {
    if (this.acceptOp('(')) {
      const columns = [this.identifier()];
      while (this.acceptOp(',')) columns.push(this.identifier());
      this.expectOp(')');
      const op = this.operator();
      this.expectOp('(');
      const values = [this.term()];
      while (this.acceptOp(',')) values.push(this.term());
      this.expectOp(')');
      if (values.length !== columns.length) this.fail('Tuple relation arity mismatch');
      return { kind: 'tuple', columns, op, values };
    }
    if (this.isKeyword('TOKEN')) this.fail('token() relations are not supported by the fake');
    const column = this.identifier();
    if (this.acceptKeyword('IN')) {
      if (this.acceptOp('(')) {
        const values: Term[] = [];
        if (!this.acceptOp(')')) {
          values.push(this.term());
          while (this.acceptOp(',')) values.push(this.term());
          this.expectOp(')');
        }
        return { kind: 'in', column, values };
      }
      return { kind: 'in', column, values: this.term() };
    }
    if (this.isKeyword('CONTAINS')) this.fail('CONTAINS relations are not supported by the fake');
    const op = this.operator();
    return { kind: 'single', column, op, value: this.term() };
  }

  private operator(): string {
    const token = this.peek();
    if (token?.kind === 'op' && ['=', '<', '>', '<=', '>=', '!='].includes(token.value)) {
      this.position++;
      return token.value;
    }
    this.fail('Expected comparison operator');
  }

  private whereClause(): Relation[] {
    if (!this.acceptKeyword('WHERE')) return [];
    const relations = [this.relation()];
    while (this.acceptKeyword('AND')) relations.push(this.relation());
    return relations;
  }

  private conditions(): { ifExists: boolean; conditions: Condition[]; ifNotExists: boolean } {
    if (!this.acceptKeyword('IF')) return { ifExists: false, conditions: [], ifNotExists: false };
    if (this.acceptKeyword('NOT', 'EXISTS')) return { ifExists: false, conditions: [], ifNotExists: true };
    if (this.acceptKeyword('EXISTS')) return { ifExists: true, conditions: [], ifNotExists: false };
    const conditions: Condition[] = [];
    do {
      const column = this.identifier();
      let key: Term | undefined;
      if (this.acceptOp('[')) { key = this.term(); this.expectOp(']'); }
      if (this.acceptKeyword('IN')) this.fail('IN conditions are not supported by the fake');
      const op = this.operator();
      conditions.push({ column, op, value: this.term(), ...(key ? { key } : {}) });
    } while (this.acceptKeyword('AND'));
    return { ifExists: false, conditions, ifNotExists: false };
  }

  private usingClause(): UsingOption[] {
    const options: UsingOption[] = [];
    if (!this.acceptKeyword('USING')) return options;
    do {
      const kind = this.acceptKeyword('TTL') ? 'ttl' : this.acceptKeyword('TIMESTAMP') ? 'timestamp' : undefined;
      if (!kind) this.fail('Expected TTL or TIMESTAMP');
      options.push({ kind: kind!, value: this.term() });
    } while (this.acceptKeyword('AND'));
    return options;
  }

  private cqlType(): string {
    let depth = 0;
    let text = '';
    for (;;) {
      const token = this.peek();
      if (!token) break;
      if (depth === 0 && token.kind === 'op' && (token.value === ',' || token.value === ')')) break;
      if (depth === 0 && token.kind === 'ident' && ['PRIMARY', 'STATIC'].includes(token.value.toUpperCase())) break;
      if (token.kind === 'op' && token.value === '<') depth++;
      if (token.kind === 'op' && token.value === '>') depth--;
      text += token.kind === 'op' && token.value === ',' ? ',' : token.value.toLowerCase();
      this.position++;
    }
    return normalizeType(text);
  }

  parse(): ParsedStatement {
    let statement: ParsedStatement;
    if (this.acceptKeyword('SELECT')) statement = this.select();
    else if (this.acceptKeyword('INSERT', 'INTO')) statement = this.insert();
    else if (this.acceptKeyword('UPDATE')) statement = this.update();
    else if (this.acceptKeyword('DELETE')) statement = this.delete();
    else if (this.acceptKeyword('CREATE', 'TABLE')) statement = this.createTable();
    else if (this.acceptKeyword('CREATE', 'TYPE')) statement = this.createType();
    else if (this.acceptKeyword('ALTER', 'TABLE')) statement = this.alterTable();
    else if (this.isKeyword('CREATE') || this.isKeyword('DROP') || this.isKeyword('TRUNCATE')) {
      this.position = this.tokens.length;
      statement = { kind: 'ignored-ddl' };
    } else this.fail('Unsupported statement');
    this.acceptOp(';');
    if (this.position !== this.tokens.length) this.fail(`Unexpected trailing token ${this.peek()?.value}`);
    return statement;
  }

  private select(): SelectStatement {
    const distinct = this.acceptKeyword('DISTINCT');
    const selectors: Selector[] = [];
    do {
      if (this.acceptOp('*')) { selectors.push({ kind: 'star', alias: '*' }); continue; }
      if (this.isKeyword('COUNT') && this.peek(1)?.value === '(') {
        this.position += 2;
        if (!this.acceptOp('*')) this.term();
        this.expectOp(')');
        selectors.push({ kind: 'count', alias: this.acceptKeyword('AS') ? this.identifier() : 'count' });
        continue;
      }
      const column = this.identifier();
      if (this.peek()?.value === '(') this.fail(`Function ${column}() is not supported by the fake`);
      selectors.push({ kind: 'column', column, alias: this.acceptKeyword('AS') ? this.identifier() : column });
    } while (this.acceptOp(','));
    this.expectKeyword('FROM');
    const { full, table } = this.tableName();
    const where = this.whereClause();
    const groupBy: string[] = [];
    if (this.acceptKeyword('GROUP', 'BY')) {
      do groupBy.push(this.identifier()); while (this.acceptOp(','));
    }
    const orderBy: Array<{ column: string; descending: boolean }> = [];
    if (this.acceptKeyword('ORDER', 'BY')) {
      do {
        const column = this.identifier();
        const descending = this.acceptKeyword('DESC');
        if (!descending) this.acceptKeyword('ASC');
        orderBy.push({ column, descending });
      } while (this.acceptOp(','));
    }
    if (this.acceptKeyword('PER', 'PARTITION', 'LIMIT')) this.fail('PER PARTITION LIMIT is not supported by the fake');
    const limit = this.acceptKeyword('LIMIT') ? this.term() : undefined;
    const allowFiltering = this.acceptKeyword('ALLOW', 'FILTERING');
    return {
      kind: 'select', keyspaceTable: full, table, distinct, selectors, where, groupBy, orderBy,
      ...(limit ? { limit } : {}), allowFiltering,
    };
  }

  private insert(): InsertStatement {
    const { table } = this.tableName();
    this.expectOp('(');
    const columns = [this.identifier()];
    while (this.acceptOp(',')) columns.push(this.identifier());
    this.expectOp(')');
    this.expectKeyword('VALUES');
    this.expectOp('(');
    const values = [this.term()];
    while (this.acceptOp(',')) values.push(this.term());
    this.expectOp(')');
    if (values.length !== columns.length) this.fail('Unmatched column names/values');
    const ifNotExists = this.acceptKeyword('IF', 'NOT', 'EXISTS');
    const using = this.usingClause();
    return { kind: 'insert', table, columns, values, ifNotExists, using };
  }

  private update(): UpdateStatement {
    const { table } = this.tableName();
    const using = this.usingClause();
    this.expectKeyword('SET');
    const assignments: Assignment[] = [];
    do {
      const column = this.identifier();
      if (this.acceptOp('[')) {
        const key = this.term();
        this.expectOp(']');
        this.expectOp('=');
        assignments.push({ kind: 'element', column, key, value: this.term() });
        continue;
      }
      this.expectOp('=');
      const next = this.peek();
      if ((next?.kind === 'ident' || next?.kind === 'quoted') && next.value.toLowerCase() === column &&
        this.peek(1)?.kind === 'op' && (this.peek(1)!.value === '+' || this.peek(1)!.value === '-')) {
        this.position++;
        const op = this.tokens[this.position++]!.value;
        assignments.push({ kind: op === '+' ? 'add' : 'remove', column, value: this.term() });
        continue;
      }
      assignments.push({ kind: 'set', column, value: this.term() });
    } while (this.acceptOp(','));
    const where = this.whereClause();
    const { ifExists, conditions, ifNotExists } = this.conditions();
    if (ifNotExists) this.fail('IF NOT EXISTS is not valid for UPDATE');
    return { kind: 'update', table, assignments, where, ifExists, conditions, using };
  }

  private delete(): DeleteStatement {
    const targets: Array<{ column: string; key?: Term }> = [];
    if (!this.isKeyword('FROM')) {
      do {
        const column = this.identifier();
        if (this.acceptOp('[')) {
          const key = this.term();
          this.expectOp(']');
          targets.push({ column, key });
        } else targets.push({ column });
      } while (this.acceptOp(','));
    }
    this.expectKeyword('FROM');
    const { table } = this.tableName();
    const using = this.usingClause();
    const where = this.whereClause();
    const { ifExists, conditions, ifNotExists } = this.conditions();
    if (ifNotExists) this.fail('IF NOT EXISTS is not valid for DELETE');
    return { kind: 'delete', table, targets, where, ifExists, conditions, using };
  }

  private createTable(): DdlStatement {
    this.acceptKeyword('IF', 'NOT', 'EXISTS');
    const { table } = this.tableName();
    this.expectOp('(');
    const columns = new Map<string, ColumnDefinition>();
    let partitionKey: string[] = [];
    let clustering: string[] = [];
    const staticColumns = new Set<string>();
    do {
      if (this.acceptKeyword('PRIMARY', 'KEY')) {
        this.expectOp('(');
        if (this.acceptOp('(')) {
          partitionKey = [this.identifier()];
          while (this.acceptOp(',')) partitionKey.push(this.identifier());
          this.expectOp(')');
        } else {
          partitionKey = [this.identifier()];
        }
        while (this.acceptOp(',')) clustering.push(this.identifier());
        this.expectOp(')');
        continue;
      }
      const name = this.identifier();
      const type = this.cqlType();
      if (this.acceptKeyword('STATIC')) staticColumns.add(name);
      if (this.acceptKeyword('PRIMARY', 'KEY')) { partitionKey = [name]; clustering = []; }
      columns.set(name, { name, type, kind: 'regular', position: -1, descending: false });
    } while (this.acceptOp(','));
    this.expectOp(')');
    const descending = new Set<string>();
    if (this.acceptKeyword('WITH')) {
      while (this.position < this.tokens.length) {
        if (this.acceptKeyword('CLUSTERING', 'ORDER', 'BY')) {
          this.expectOp('(');
          do {
            const column = this.identifier();
            if (this.acceptKeyword('DESC')) descending.add(column);
            else this.acceptKeyword('ASC');
          } while (this.acceptOp(','));
          this.expectOp(')');
        } else {
          this.position++;
        }
      }
    }
    if (partitionKey.length === 0) this.fail(`Table ${table} has no PRIMARY KEY`);
    partitionKey.forEach((name, position) => {
      const column = columns.get(name);
      if (!column) this.fail(`Unknown primary key column ${name}`);
      column.kind = 'partition_key';
      column.position = position;
    });
    clustering.forEach((name, position) => {
      const column = columns.get(name);
      if (!column) this.fail(`Unknown clustering column ${name}`);
      column.kind = 'clustering';
      column.position = position;
      column.descending = descending.has(name);
    });
    for (const name of staticColumns) columns.get(name)!.kind = 'static';
    return { kind: 'create-table', table, definition: { name: table, columns, partitionKey, clustering } };
  }

  private createType(): DdlStatement {
    this.acceptKeyword('IF', 'NOT', 'EXISTS');
    const { table: typeName } = this.tableName();
    this.expectOp('(');
    const fields: string[] = [];
    do {
      fields.push(this.identifier());
      this.cqlType();
    } while (this.acceptOp(','));
    this.expectOp(')');
    return { kind: 'create-type', typeName, fields };
  }

  private alterTable(): DdlStatement {
    const { table } = this.tableName();
    this.expectKeyword('ADD');
    this.acceptKeyword('IF', 'NOT', 'EXISTS');
    const name = this.identifier();
    const type = this.cqlType();
    return { kind: 'alter-add', table, column: { name, type, kind: 'regular', position: -1, descending: false } };
  }
}

function normalizeType(type: string): string {
  const normalized = type.toLowerCase().replace(/\s+/g, '');
  return normalized === 'varchar' ? 'text' : normalized;
}

function splitTypeArguments(type: string): { base: string; args: string[] } {
  const open = type.indexOf('<');
  if (open < 0) return { base: type, args: [] };
  const base = type.slice(0, open);
  const inner = type.slice(open + 1, -1);
  const args: string[] = [];
  let depth = 0;
  let start = 0;
  for (let index = 0; index < inner.length; index++) {
    if (inner[index] === '<') depth++;
    else if (inner[index] === '>') depth--;
    else if (inner[index] === ',' && depth === 0) { args.push(inner.slice(start, index)); start = index + 1; }
  }
  args.push(inner.slice(start));
  return { base, args };
}

function unfrozen(type: string): string {
  const { base, args } = splitTypeArguments(type);
  return base === 'frozen' ? unfrozen(args[0]!) : type;
}

function describe(value: unknown): string {
  if (typeof value === 'bigint') return `${value}n`;
  if (value instanceof types.Long) return `Long(${value.toString()})`;
  try {
    return JSON.stringify(value) ?? String(value);
  } catch {
    return String(value);
  }
}

/** Mirrors cassandra-driver's encoder (with useBigIntAsLong) and returns the value as stored. */
function encodeValue(rawType: string, value: unknown, column: string): unknown {
  if (value === undefined || value === null) return null;
  const type = unfrozen(rawType);
  const { base, args } = splitTypeArguments(type);
  const fail = (expected: string): never => {
    throw new TypeError(`Fake Cassandra driver: ${column} (${type}) expected ${expected}, obtained ${describe(value)}`);
  };
  if (Buffer.isBuffer(value) && base !== 'blob') return fail('a non-Buffer value (Buffers are sent as raw bytes)');
  switch (base) {
    case 'bigint':
    case 'counter':
      if (typeof value === 'string' && /^-?\d+$/.test(value)) return BigInt(value);
      if (typeof value !== 'bigint') return fail('BigInt (useBigIntAsLong is enabled)');
      if (value < -(1n << 63n) || value >= (1n << 63n)) return fail('a signed 64-bit BigInt');
      return value;
    case 'int':
    case 'smallint':
    case 'tinyint': {
      if (typeof value === 'bigint') return fail('Number (BigInt cannot be converted)');
      const number = Number(value);
      if (typeof value !== 'number' && typeof value !== 'string' || !Number.isFinite(number)) return fail('Number');
      const bits = base === 'int' ? 32 : base === 'smallint' ? 16 : 8;
      if (!Number.isInteger(number) || number < -(2 ** (bits - 1)) || number >= 2 ** (bits - 1)) {
        return fail(`a ${bits}-bit integer`);
      }
      return number;
    }
    case 'double':
    case 'float':
      if (typeof value !== 'number') return fail('Number');
      return value;
    case 'text':
    case 'ascii':
      if (typeof value !== 'string') return fail('String');
      return value;
    case 'boolean':
      return Boolean(value);
    case 'blob':
      if (!Buffer.isBuffer(value)) return fail('Buffer');
      return Buffer.from(value);
    case 'uuid':
    case 'timeuuid':
      if (typeof value === 'string') {
        try {
          return types.Uuid.fromString(value);
        } catch {
          return fail('a valid UUID string');
        }
      }
      if (!(value instanceof types.Uuid)) return fail('Uuid/String');
      return types.Uuid.fromString(value.toString());
    case 'timestamp': {
      let millis: number;
      if (value instanceof Date) millis = value.getTime();
      else if (typeof value === 'string') millis = new Date(value).getTime();
      else if (typeof value === 'number') millis = value;
      else {
        try {
          millis = Number(BigInt(value as bigint));
        } catch {
          return fail('Date/Number/String');
        }
      }
      if (!Number.isFinite(millis)) return fail('a valid timestamp');
      return new Date(millis);
    }
    case 'map': {
      const entries = value instanceof Map ? [...value.entries()]
        : typeof value === 'object' ? Object.entries(value as Record<string, unknown>) : fail('Map/Object');
      const stored = new Map<string, [unknown, unknown]>();
      for (const [key, item] of entries) {
        const encodedKey = encodeValue(args[0]!, key, `${column} key`);
        if (encodedKey === null) return fail('non-null map keys');
        stored.set(keyString(args[0]!, encodedKey), [encodedKey, encodeValue(args[1]!, item, `${column} value`)]);
      }
      return stored.size ? stored : null;
    }
    case 'set': {
      const items = value instanceof Set ? [...value] : Array.isArray(value) ? value : fail('Set/Array');
      const stored = new Map<string, unknown>();
      for (const item of items) {
        const encoded = encodeValue(args[0]!, item, `${column} element`);
        stored.set(keyString(args[0]!, encoded), encoded);
      }
      return stored.size ? stored : null;
    }
    case 'list': {
      if (!Array.isArray(value)) return fail('Array');
      const items = (value as unknown[]).map(item => encodeValue(args[0]!, item, `${column} element`));
      return items.length ? items : null;
    }
    default:
      if (typeof value !== 'object') return fail('an object for a user-defined type');
      return structuredCloneValue(value);
  }
}

function structuredCloneValue(value: unknown): unknown {
  if (Buffer.isBuffer(value)) return Buffer.from(value);
  if (value instanceof Uint8Array) return Buffer.from(value);
  if (Array.isArray(value)) return value.map(structuredCloneValue);
  if (value && typeof value === 'object' && !(value instanceof Date) && !(value instanceof types.Uuid)) {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, structuredCloneValue(item)]));
  }
  return value;
}

/** Converts a stored value into what the driver returns to callers. */
function decodeValue(rawType: string, stored: unknown): unknown {
  if (stored === null || stored === undefined) return null;
  const type = unfrozen(rawType);
  const { base, args } = splitTypeArguments(type);
  switch (base) {
    case 'blob': return Buffer.from(stored as Buffer);
    case 'uuid': return types.Uuid.fromString(String(stored));
    case 'timeuuid': return types.TimeUuid.fromString(String(stored));
    case 'timestamp': return new Date((stored as Date).getTime());
    case 'map': return new Map([...(stored as Map<string, [unknown, unknown]>).values()]
      .map(([key, item]) => [decodeValue(args[0]!, key), decodeValue(args[1]!, item)]));
    case 'set': return new Set([...(stored as Map<string, unknown>).values()].map(item => decodeValue(args[0]!, item)));
    case 'list': return (stored as unknown[]).map(item => decodeValue(args[0]!, item));
    default: return structuredCloneValue(stored);
  }
}

function keyString(rawType: string, value: unknown): string {
  if (value === null || value === undefined) return '\u0000null';
  const base = splitTypeArguments(unfrozen(rawType)).base;
  switch (base) {
    case 'blob': return `x:${(value as Buffer).toString('hex')}`;
    case 'uuid':
    case 'timeuuid': return `u:${String(value).toLowerCase()}`;
    case 'timestamp': return `t:${(value as Date).getTime()}`;
    default: return `${typeof value}:${String(value)}`;
  }
}

function compareStored(rawType: string, left: unknown, right: unknown): number {
  if (left === null || left === undefined) return right === null || right === undefined ? 0 : -1;
  if (right === null || right === undefined) return 1;
  const base = splitTypeArguments(unfrozen(rawType)).base;
  switch (base) {
    case 'bigint':
    case 'counter': return (left as bigint) < (right as bigint) ? -1 : (left as bigint) > (right as bigint) ? 1 : 0;
    case 'int':
    case 'smallint':
    case 'tinyint':
    case 'double':
    case 'float': return (left as number) - (right as number);
    case 'timestamp': return (left as Date).getTime() - (right as Date).getTime();
    case 'boolean': return Number(left) - Number(right);
    case 'blob': return Buffer.compare(left as Buffer, right as Buffer);
    case 'uuid':
    case 'timeuuid': {
      const leftBuffer = (left as types.Uuid).getBuffer();
      const rightBuffer = (right as types.Uuid).getBuffer();
      const versionDelta = (leftBuffer[6]! >> 4) - (rightBuffer[6]! >> 4);
      return versionDelta || Buffer.compare(leftBuffer, rightBuffer);
    }
    case 'text':
    case 'ascii': return Buffer.compare(Buffer.from(left as string, 'utf8'), Buffer.from(right as string, 'utf8'));
    default: return keyString(rawType, left).localeCompare(keyString(rawType, right));
  }
}

function compareOp(op: string, delta: number): boolean {
  switch (op) {
    case '=': return delta === 0;
    case '!=': return delta !== 0;
    case '<': return delta < 0;
    case '<=': return delta <= 0;
    case '>': return delta > 0;
    case '>=': return delta >= 0;
    default: throw new CassandraInvalidRequest(`Unsupported operator ${op}`);
  }
}

/** Estimates the serialized mutation size the way Cassandra's batch size guard roughly sees it. */
function estimateBytes(value: unknown): number {
  if (value === null || value === undefined) return 0;
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) return value.byteLength;
  if (typeof value === 'string') return Buffer.byteLength(value, 'utf8');
  if (typeof value === 'bigint' || value instanceof Date || value instanceof types.Long) return 8;
  if (typeof value === 'number') return 8;
  if (typeof value === 'boolean') return 1;
  if (value instanceof types.Uuid) return 16;
  if (value instanceof Map) {
    let total = 0;
    for (const [key, item] of value) total += estimateBytes(key) + estimateBytes(item);
    return total;
  }
  if (value instanceof Set || Array.isArray(value)) {
    let total = 0;
    for (const item of value) total += estimateBytes(item);
    return total;
  }
  if (typeof value === 'object') {
    return Object.values(value as Record<string, unknown>).reduce<number>((sum, item) => sum + estimateBytes(item), 0);
  }
  return 8;
}

interface KeyRestriction { eq?: unknown[]; slices: Array<{ op: string; value: unknown }> }

interface Mutation {
  table: TableDefinition;
  partitionKey: unknown[];
  conditional: boolean;
  /** Applies the cell-writing half of the statement. */
  write(): void;
  /** Applies tombstones; executed after all writes of a batch so equal-timestamp deletes win. */
  erase(): void;
  check(): { applied: boolean; row?: Record<string, unknown> };
  bytes: number;
  usesIn: boolean;
}

export interface FakeResultSet {
  rows: Array<Record<string, unknown>>;
  rowLength: number;
  pageState: string | null;
  wasApplied(): boolean;
  first(): Record<string, unknown> | null;
}

function resultSet(rows: Array<Record<string, unknown>>, pageState: string | null = null): FakeResultSet {
  return {
    rows,
    rowLength: rows.length,
    pageState,
    wasApplied() {
      const applied = rows[0]?.['[applied]'];
      return typeof applied === 'boolean' ? applied : true;
    },
    first() { return rows[0] ?? null; },
  };
}

interface PagingCursor { partition: string; clustering: unknown[] | undefined; returned: number }

export class FakeCassandraConnection {
  readonly keyspace = 'temporal_fake';
  readonly tables = new Map<string, TableDefinition>();
  readonly userTypes = new Map<string, string[]>();
  private readonly data = new Map<string, Map<string, StoredPartition>>();
  private readonly parsed = new Map<string, Parsed>();
  private readonly cursors = new Map<string, PagingCursor>();
  private cursorSequence = 0;
  private batchSequence = 0;
  /** Every statement sent, in order. */
  readonly statements: FakeStatementRecord[] = [];
  /** Non-fatal findings: ALLOW FILTERING uses, batch size warnings, mixed LWT / plain writes. */
  readonly flags: string[] = [];
  private readonly options: Required<FakeCassandraOptions>;
  /** Called before each statement or batch executes; tests use it to inject failures. */
  beforeExecute: ((query: string, parameters: readonly unknown[]) => void | Promise<void>) | undefined;
  private closed = false;

  constructor(options: FakeCassandraOptions = {}) {
    this.options = {
      rejectAllowFiltering: options.rejectAllowFiltering ?? true,
      batchWarnBytes: options.batchWarnBytes ?? 5 * 1024,
      batchFailBytes: options.batchFailBytes ?? 50 * 1024,
    };
  }

  /** Typed view used to hand the fake to production stores. */
  get connection(): CassandraConnection {
    return this as unknown as CassandraConnection;
  }

  async initializeSchemas(): Promise<this> {
    await initializeCassandraHistorySchema(this.connection);
    await initializeCassandraMatchingSchema(this.connection);
    await initializeCassandraNamespaceSchema(this.connection);
    return this;
  }

  conditionalOptions(options: Record<string, unknown> = {}): Record<string, unknown> {
    return {
      consistency: types.consistencies.localQuorum,
      serialConsistency: types.consistencies.localSerial,
      ...options,
    };
  }

  async close(): Promise<void> {
    this.closed = true;
  }

  /** Statements recorded since `mark` (an index into `statements`). */
  statementsSince(mark: number): FakeStatementRecord[] {
    return this.statements.slice(mark);
  }

  /** Returns rows of a table, decoded the way the driver would return them. */
  dump(table: string): Array<Record<string, unknown>> {
    const definition = this.table(table);
    const rows: Array<Record<string, unknown>> = [];
    for (const partition of this.sortedPartitions(definition)) {
      for (const row of this.sortedRows(definition, partition)) rows.push(this.decodeRow(definition, partition, row));
    }
    return rows;
  }

  private parse(query: string): Parsed {
    const cached = this.parsed.get(query);
    if (cached) return cached;
    const parser = new Parser(tokenize(query), query);
    const statement = parser.parse();
    const parsed = { statement, parameterCount: parser.parameterCount };
    this.parsed.set(query, parsed);
    return parsed;
  }

  private table(name: string): TableDefinition {
    const table = this.tables.get(name);
    if (!table) throw new CassandraInvalidRequest(`unconfigured table ${name}`);
    return table;
  }

  private column(table: TableDefinition, name: string): ColumnDefinition {
    const column = table.columns.get(name);
    if (!column) throw new CassandraInvalidRequest(`Undefined column name ${name} in table ${table.name}`);
    return column;
  }

  private bind(term: Term, parameters: readonly unknown[]): unknown {
    return term.kind === 'param' ? parameters[term.index] : term.value;
  }

  private literalFor(type: string, value: unknown, column: string): unknown {
    const base = splitTypeArguments(unfrozen(type)).base;
    if (typeof value === 'number' && (base === 'bigint' || base === 'counter')) return BigInt(value);
    if (typeof value === 'number' && base === 'timestamp') return new Date(value);
    return encodeValue(type, value, column);
  }

  /** A bound LIMIT is an `int` to the driver: a BigInt (or a non-integer) is rejected before it is sent. */
  private limitValue(term: Term, parameters: readonly unknown[]): number {
    const value = this.bind(term, parameters);
    return term.kind === 'param' ? Number(encodeValue('int', value, '[limit]')) : Number(value);
  }

  private bound(table: TableDefinition, column: string, term: Term, parameters: readonly unknown[]): unknown {
    const definition = this.column(table, column);
    const value = this.bind(term, parameters);
    return term.kind === 'literal'
      ? this.literalFor(definition.type, value, column)
      : encodeValue(definition.type, value, column);
  }

  async execute(
    query: string,
    parameters: readonly unknown[] = [],
    options: Record<string, unknown> = {},
  ): Promise<FakeResultSet> {
    if (this.closed) throw new Error('Cassandra connection is closed');
    const parsed = this.parse(query);
    if (parsed.parameterCount !== parameters.length) {
      throw new CassandraInvalidRequest(
        `Invalid amount of bind variables: expected ${parsed.parameterCount}, received ${parameters.length}`);
    }
    const conditional = isConditional(parsed.statement);
    this.statements.push({
      query, parameters: [...parameters], conditional, serialConsistency: options.serialConsistency,
    });
    await this.beforeExecute?.(query, parameters);
    const statement = parsed.statement;
    switch (statement.kind) {
      case 'select': return this.select(statement, parameters, options);
      case 'create-table':
        if (!this.tables.has(statement.table!)) this.tables.set(statement.table!, statement.definition!);
        return resultSet([]);
      case 'create-type':
        if (!this.userTypes.has(statement.typeName!)) this.userTypes.set(statement.typeName!, statement.fields!);
        return resultSet([]);
      case 'alter-add': {
        const table = this.table(statement.table!);
        if (!table.columns.has(statement.column!.name)) table.columns.set(statement.column!.name, statement.column!);
        return resultSet([]);
      }
      case 'ignored-ddl': return resultSet([]);
      default: {
        this.requireSerialConsistency(conditional, options, query);
        const mutations = this.mutations(statement, parameters);
        return this.applyMutations(mutations, conditional);
      }
    }
  }

  async batch(
    statements: readonly CassandraStatement[],
    options: Record<string, unknown> = {},
  ): Promise<FakeResultSet> {
    if (this.closed) throw new Error('Cassandra connection is closed');
    if (statements.length === 0) throw new Error('A Cassandra batch must contain at least one statement');
    const batchIndex = this.batchSequence++;
    const mutations: Mutation[] = [];
    let conditional = false;
    for (const item of statements) {
      const parameters = item.parameters ?? [];
      const parsed = this.parse(item.query);
      if (parsed.parameterCount !== parameters.length) {
        throw new CassandraInvalidRequest(
          `Invalid amount of bind variables: expected ${parsed.parameterCount}, received ${parameters.length}`);
      }
      if (parsed.statement.kind !== 'insert' && parsed.statement.kind !== 'update' && parsed.statement.kind !== 'delete') {
        throw new CassandraInvalidRequest('Invalid statement in batch: only UPDATE, INSERT and DELETE statements are allowed.');
      }
      const statementConditional = isConditional(parsed.statement);
      conditional ||= statementConditional;
      this.statements.push({
        query: item.query, parameters: [...parameters], batch: batchIndex,
        conditional: statementConditional, serialConsistency: options.serialConsistency,
      });
      mutations.push(...this.mutations(parsed.statement, parameters));
    }
    await this.beforeExecute?.(`BATCH#${batchIndex}`, []);
    this.requireSerialConsistency(conditional, options, `BATCH#${batchIndex}`);
    if (conditional) {
      const tables = new Set(mutations.map(mutation => mutation.table.name));
      if (tables.size > 1) {
        throw new CassandraInvalidRequest(
          `Batch with conditions cannot span multiple tables (found ${[...tables].sort().join(', ')})`);
      }
      const partitions = new Set(mutations.map(mutation =>
        mutation.partitionKey.map((value, index) =>
          keyString(this.column(mutation.table, mutation.table.partitionKey[index]!).type, value)).join('\u0001')));
      if (partitions.size > 1) {
        throw new CassandraInvalidRequest('Batch with conditions cannot span multiple partitions');
      }
      if (mutations.some(mutation => mutation.usesIn)) {
        throw new CassandraInvalidRequest('IN on the clustering key columns is not supported with conditional updates');
      }
    }
    if (options.logged !== false) {
      const bytes = mutations.reduce((sum, mutation) => sum + mutation.bytes, 0);
      if (bytes > this.options.batchFailBytes) {
        throw new CassandraInvalidRequest(
          `Batch too large: ${bytes} bytes exceeds batch_size_fail_threshold of ${this.options.batchFailBytes}`);
      }
      if (bytes > this.options.batchWarnBytes) {
        this.flags.push(`BATCH_SIZE_WARN: logged batch of ${bytes} bytes for ${[...new Set(
          mutations.map(mutation => mutation.table.name))].join(', ')}`);
      }
    }
    return this.applyMutations(mutations, conditional);
  }

  private requireSerialConsistency(conditional: boolean, options: Record<string, unknown>, query: string): void {
    if (conditional && options.serialConsistency === undefined) {
      this.flags.push(`LWT_DEFAULT_SERIAL: conditional write without serialConsistency: ${query.replace(/\s+/g, ' ').trim()}`);
    }
  }

  private applyMutations(mutations: Mutation[], conditional: boolean): FakeResultSet {
    if (conditional) {
      const outcomes = mutations.filter(mutation => mutation.conditional).map(mutation => mutation.check());
      if (outcomes.some(outcome => !outcome.applied)) {
        const rows = outcomes.map(outcome => ({ ...(outcome.row ?? {}), '[applied]': false }));
        return resultSet(rows.length ? rows : [{ '[applied]': false }]);
      }
    }
    for (const mutation of mutations) mutation.write();
    for (const mutation of mutations) mutation.erase();
    return resultSet(conditional ? [{ '[applied]': true }] : []);
  }

  private partitions(table: TableDefinition): Map<string, StoredPartition> {
    let partitions = this.data.get(table.name);
    if (!partitions) {
      partitions = new Map();
      this.data.set(table.name, partitions);
    }
    return partitions;
  }

  private partitionString(table: TableDefinition, key: unknown[]): string {
    return key.map((value, index) => keyString(this.column(table, table.partitionKey[index]!).type, value)).join('\u0001');
  }

  private clusteringString(table: TableDefinition, key: unknown[]): string {
    return key.map((value, index) => keyString(this.column(table, table.clustering[index]!).type, value)).join('\u0001');
  }

  private compareClustering(table: TableDefinition, left: unknown[], right: unknown[]): number {
    for (let index = 0; index < Math.min(left.length, right.length); index++) {
      const column = this.column(table, table.clustering[index]!);
      const delta = compareStored(column.type, left[index], right[index]);
      if (delta !== 0) return column.descending ? -delta : delta;
    }
    return left.length - right.length;
  }

  private sortedPartitions(table: TableDefinition): StoredPartition[] {
    return [...this.partitions(table).entries()]
      .sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0)
      .map(([, partition]) => partition);
  }

  private sortedRows(table: TableDefinition, partition: StoredPartition): StoredRow[] {
    return [...partition.rows.values()].sort((left, right) => this.compareClustering(table, left.clustering, right.clustering));
  }

  private rowExists(row: StoredRow | undefined): boolean {
    return Boolean(row && (row.marker || [...row.cells.values()].some(value => value !== null && value !== undefined)));
  }

  private decodeRow(table: TableDefinition, partition: StoredPartition, row: StoredRow | undefined): Record<string, unknown> {
    const decoded: Record<string, unknown> = {};
    table.partitionKey.forEach((name, index) => { decoded[name] = decodeValue(this.column(table, name).type, partition.key[index]); });
    table.clustering.forEach((name, index) => { decoded[name] = decodeValue(this.column(table, name).type, row?.clustering[index]); });
    for (const column of table.columns.values()) {
      if (column.kind === 'regular' || column.kind === 'static') {
        decoded[column.name] = decodeValue(column.type, row?.cells.get(column.name));
      }
    }
    return decoded;
  }

  /** Validates WHERE restrictions and returns per-column restrictions with bound values. */
  private restrictions(
    table: TableDefinition,
    relations: Relation[],
    parameters: readonly unknown[],
    kind: 'select' | 'update' | 'delete',
    allowFiltering: boolean,
    query: string,
  ): {
    keys: Map<string, KeyRestriction>;
    tuples: Array<{ columns: string[]; op: string; values: unknown[] }>;
    regular: Array<{ column: string; op: string; value: unknown }>;
    needsFiltering: boolean;
    partitionComplete: boolean;
    usesIn: boolean;
    clusteringPrefix: number;
    clusteringSlice: boolean;
  } {
    const keys = new Map<string, KeyRestriction>();
    const tuples: Array<{ columns: string[]; op: string; values: unknown[] }> = [];
    const regular: Array<{ column: string; op: string; value: unknown }> = [];
    let usesIn = false;
    const restrict = (column: string): KeyRestriction => {
      const existing = keys.get(column) ?? { slices: [] };
      keys.set(column, existing);
      return existing;
    };
    for (const relation of relations) {
      if (relation.kind === 'tuple') {
        relation.columns.forEach(column => {
          if (this.column(table, column).kind !== 'clustering') {
            throw new CassandraInvalidRequest(`Multi-column relations can only be applied to clustering columns but was applied to: ${column}`);
          }
        });
        tuples.push({
          columns: relation.columns,
          op: relation.op,
          values: relation.columns.map((column, index) => this.bound(table, column, relation.values[index]!, parameters)),
        });
        continue;
      }
      const column = this.column(table, relation.column);
      if (relation.kind === 'in') {
        usesIn = true;
        const values = Array.isArray(relation.values)
          ? relation.values.map(term => this.bound(table, column.name, term, parameters))
          : (() => {
            const list = this.bind(relation.values, parameters);
            if (!Array.isArray(list)) throw new TypeError(`Fake Cassandra driver: IN ? for ${column.name} expects an array`);
            return list.map(item => encodeValue(column.type, item, column.name));
          })();
        if (column.kind === 'regular' || column.kind === 'static') {
          throw new CassandraInvalidRequest(`IN predicates on non-primary-key columns (${column.name}) is not yet supported`);
        }
        restrict(column.name).eq = values;
        continue;
      }
      if (relation.op === '!=') throw new CassandraInvalidRequest(`Unsupported "!=" relation: ${column.name} != ?`);
      const value = this.bound(table, column.name, relation.value, parameters);
      if (value === null) throw new CassandraInvalidRequest(`Invalid null value in condition for column ${column.name}`);
      if (column.kind === 'regular' || column.kind === 'static') {
        regular.push({ column: column.name, op: relation.op, value });
        continue;
      }
      const restriction = restrict(column.name);
      if (relation.op === '=') {
        if (restriction.eq) throw new CassandraInvalidRequest(`${column.name} cannot be restricted by more than one relation if it includes an Equal`);
        restriction.eq = [value];
      } else {
        restriction.slices.push({ op: relation.op, value });
      }
    }

    let needsFiltering = regular.length > 0;
    const restrictedPartition = table.partitionKey.filter(name => keys.has(name));
    if (kind === 'select' && regular.length > 0 && kind === 'select') needsFiltering = true;
    let partitionComplete = restrictedPartition.length === table.partitionKey.length &&
      table.partitionKey.every(name => keys.get(name)!.eq && keys.get(name)!.slices.length === 0);
    if (restrictedPartition.length > 0 && !partitionComplete) {
      if (kind !== 'select') {
        throw new CassandraInvalidRequest(`Missing mandatory PRIMARY KEY part ${table.partitionKey.find(name => !keys.get(name)?.eq)}`);
      }
      needsFiltering = true;
      partitionComplete = false;
    }
    if (kind !== 'select' && restrictedPartition.length === 0) {
      throw new CassandraInvalidRequest(`Some partition key parts are missing: ${table.partitionKey.join(', ')}`);
    }

    // Clustering columns must be restricted as a prefix; a slice ends the prefix.
    let clusteringPrefix = 0;
    let clusteringSlice = false;
    let ended = false;
    const tupleByStart = new Map(tuples.map(tuple => [tuple.columns[0]!, tuple]));
    for (let index = 0; index < table.clustering.length; index++) {
      const name = table.clustering[index]!;
      const restriction = keys.get(name);
      const tuple = tupleByStart.get(name);
      const restricted = Boolean(restriction) || Boolean(tuple) || tuples.some(item => item.columns.includes(name));
      if (!restricted) {
        ended = true;
        continue;
      }
      if (ended) {
        if (kind !== 'select') {
          throw new CassandraInvalidRequest(`PRIMARY KEY column "${name}" cannot be restricted as preceding column "${table.clustering[index - 1]}" is not restricted`);
        }
        needsFiltering = true;
        continue;
      }
      if (clusteringSlice) {
        if (kind !== 'select') {
          throw new CassandraInvalidRequest(`Clustering column "${name}" cannot be restricted (preceding column is restricted by a non-EQ relation)`);
        }
        needsFiltering = true;
        continue;
      }
      if (tuple) {
        const expected = table.clustering.slice(index, index + tuple.columns.length);
        if (expected.join(',') !== tuple.columns.join(',')) {
          throw new CassandraInvalidRequest(`Clustering columns must appear in the PRIMARY KEY order in multi-column relations: (${tuple.columns.join(', ')})`);
        }
        if (tuple.op !== '=') clusteringSlice = true;
        else clusteringPrefix += tuple.columns.length;
        index += tuple.columns.length - 1;
        continue;
      }
      if (restriction!.slices.length > 0) {
        clusteringSlice = true;
      } else {
        clusteringPrefix++;
      }
    }
    if (tuples.some(tuple => !tupleByStart.has(tuple.columns[0]!))) needsFiltering = true;

    if (kind === 'select') {
      const clusteringRestricted = table.clustering.some(name => keys.has(name)) || tuples.length > 0;
      if (clusteringRestricted && !partitionComplete) needsFiltering = true;
      if (needsFiltering && !allowFiltering) {
        throw new CassandraInvalidRequest(
          'Cannot execute this query as it might involve data filtering and thus may have unpredictable performance. ' +
          `If you want to execute this query despite the performance unpredictability, use ALLOW FILTERING: ${query.replace(/\s+/g, ' ').trim()}`);
      }
    } else {
      if (regular.length > 0) throw new CassandraInvalidRequest(`Non PRIMARY KEY columns found in where clause: ${regular.map(item => item.column).join(', ')}`);
      if (kind === 'update' && (clusteringSlice || clusteringPrefix < table.clustering.length)) {
        const missing = table.clustering[clusteringPrefix];
        throw new CassandraInvalidRequest(clusteringSlice
          ? 'Slice restrictions are not supported on the clustering columns in UPDATE statements'
          : `Missing mandatory PRIMARY KEY part ${missing}`);
      }
    }
    return { keys, tuples, regular, needsFiltering, partitionComplete, usesIn, clusteringPrefix, clusteringSlice };
  }

  private partitionKeys(table: TableDefinition, keys: Map<string, KeyRestriction>): unknown[][] {
    let combinations: unknown[][] = [[]];
    for (const name of table.partitionKey) {
      const values = keys.get(name)!.eq!;
      combinations = combinations.flatMap(prefix => values.map(value => [...prefix, value]));
    }
    return combinations;
  }

  private rowMatches(
    table: TableDefinition,
    row: StoredRow,
    restrictions: ReturnType<FakeCassandraConnection['restrictions']>,
  ): boolean {
    for (const [name, restriction] of restrictions.keys) {
      const column = this.column(table, name);
      if (column.kind !== 'clustering') continue;
      const value = row.clustering[column.position];
      if (restriction.eq && !restriction.eq.some(candidate => compareStored(column.type, value, candidate) === 0)) return false;
      for (const slice of restriction.slices) {
        if (!compareOp(slice.op, compareStored(column.type, value, slice.value))) return false;
      }
    }
    for (const tuple of restrictions.tuples) {
      let delta = 0;
      for (let index = 0; index < tuple.columns.length && delta === 0; index++) {
        const column = this.column(table, tuple.columns[index]!);
        delta = compareStored(column.type, row.clustering[column.position], tuple.values[index]);
      }
      if (!compareOp(tuple.op, delta)) return false;
    }
    for (const filter of restrictions.regular) {
      const column = this.column(table, filter.column);
      const value = row.cells.get(filter.column);
      if (value === null || value === undefined) return false;
      if (!compareOp(filter.op, compareStored(column.type, value, filter.value))) return false;
    }
    return true;
  }

  private partitionMatches(
    table: TableDefinition,
    partition: StoredPartition,
    keys: Map<string, KeyRestriction>,
  ): boolean {
    return table.partitionKey.every((name, index) => {
      const restriction = keys.get(name);
      if (!restriction) return true;
      const type = this.column(table, name).type;
      const value = partition.key[index];
      if (restriction.eq && !restriction.eq.some(candidate => compareStored(type, value, candidate) === 0)) return false;
      return restriction.slices.every(slice => compareOp(slice.op, compareStored(type, value, slice.value)));
    });
  }

  private select(statement: SelectStatement, parameters: readonly unknown[], options: Record<string, unknown>): FakeResultSet {
    if (statement.keyspaceTable.startsWith('system_schema.')) return this.systemSchema(statement, parameters);
    const table = this.table(statement.table);
    const query = `SELECT ... FROM ${table.name}`;
    if (statement.allowFiltering) {
      const message = `ALLOW_FILTERING: ${table.name}: ${statement.where.map(relation =>
        relation.kind === 'tuple' ? `(${relation.columns.join(',')})` : relation.column).join(', ')}`;
      this.flags.push(message);
      if (this.options.rejectAllowFiltering) {
        throw new CassandraInvalidRequest(`ALLOW FILTERING is rejected by the fake (full scan): ${message}`);
      }
    }
    for (const selector of statement.selectors) {
      if (selector.kind === 'column') this.column(table, selector.column!);
    }
    if (statement.distinct) {
      for (const selector of statement.selectors) {
        if (selector.kind !== 'column') throw new CassandraInvalidRequest('SELECT DISTINCT only supports column selections');
        const column = this.column(table, selector.column!);
        if (column.kind !== 'partition_key' && column.kind !== 'static') {
          throw new CassandraInvalidRequest(
            `SELECT DISTINCT queries must only request partition key columns and/or static columns (not ${column.name})`);
        }
      }
      const selected = new Set(statement.selectors.map(selector => selector.column));
      const missing = table.partitionKey.filter(name => !selected.has(name));
      if (missing.length > 0) {
        throw new CassandraInvalidRequest(`SELECT DISTINCT queries must request all the partition key columns (missing ${missing.join(', ')})`);
      }
      for (const relation of statement.where) {
        const columns = relation.kind === 'tuple' ? relation.columns : [relation.column];
        for (const name of columns) {
          const column = this.column(table, name);
          if (column.kind !== 'partition_key' && column.kind !== 'static') {
            throw new CassandraInvalidRequest(
              `SELECT DISTINCT with WHERE clause only supports restriction by partition key and/or static columns (${name})`);
          }
        }
      }
    }
    if (statement.groupBy.length > 0) throw new CassandraInvalidRequest('GROUP BY is not supported by the fake');
    const restrictions = this.restrictions(table, statement.where, parameters, 'select', statement.allowFiltering, query);
    if (statement.orderBy.length > 0) {
      if (!restrictions.partitionComplete) {
        throw new CassandraInvalidRequest('ORDER BY is only supported when the partition key is restricted by an EQ or an IN.');
      }
      statement.orderBy.forEach((order, index) => {
        if (table.clustering[index] !== order.column) {
          throw new CassandraInvalidRequest(`Order by currently only supports the ordering of columns following their declared order in the PRIMARY KEY (${order.column})`);
        }
      });
    }
    const reverse = statement.orderBy.length > 0 &&
      statement.orderBy[0]!.descending !== this.column(table, statement.orderBy[0]!.column).descending;

    let partitions: StoredPartition[];
    if (restrictions.partitionComplete) {
      const stored = this.partitions(table);
      partitions = this.partitionKeys(table, restrictions.keys)
        .map(key => stored.get(this.partitionString(table, key)))
        .filter((partition): partition is StoredPartition => partition !== undefined);
      const seen = new Set<StoredPartition>();
      partitions = partitions.filter(partition => !seen.has(partition) && (seen.add(partition), true));
      partitions.sort((left, right) => {
        const a = this.partitionString(table, left.key);
        const b = this.partitionString(table, right.key);
        return a < b ? -1 : a > b ? 1 : 0;
      });
    } else {
      partitions = this.sortedPartitions(table).filter(partition => this.partitionMatches(table, partition, restrictions.keys));
    }

    const matches: Array<{ partition: StoredPartition; row: StoredRow | undefined }> = [];
    for (const partition of partitions) {
      if (statement.distinct) {
        if ([...partition.rows.values()].some(row => this.rowExists(row))) matches.push({ partition, row: undefined });
        continue;
      }
      const rows = this.sortedRows(table, partition).filter(row => this.rowExists(row) && this.rowMatches(table, row, restrictions));
      if (reverse) rows.reverse();
      for (const row of rows) matches.push({ partition, row });
    }

    const project = (partition: StoredPartition, row: StoredRow | undefined): Record<string, unknown> => {
      const full = this.decodeRow(table, partition, row);
      const projected: Record<string, unknown> = {};
      for (const selector of statement.selectors) {
        if (selector.kind === 'star') Object.assign(projected, full);
        else if (selector.kind === 'column') projected[selector.alias] = full[selector.column!];
      }
      return projected;
    };

    if (statement.selectors.some(selector => selector.kind === 'count')) {
      const limitValue = statement.limit ? this.limitValue(statement.limit, parameters) : Infinity;
      const counted = matches.slice(0, limitValue);
      const first = counted[0];
      const row: Record<string, unknown> = first ? project(first.partition, first.row) : {};
      for (const selector of statement.selectors) {
        if (selector.kind === 'count') row[selector.alias] = BigInt(counted.length);
        else if (!first && selector.kind === 'column') row[selector.alias] = null;
      }
      return resultSet([row]);
    }

    const limit = statement.limit ? this.limitValue(statement.limit, parameters) : Infinity;
    if (!Number.isSafeInteger(limit) && limit !== Infinity || limit < 1) {
      throw new CassandraInvalidRequest('LIMIT must be strictly positive');
    }
    const fetchSize = Number(options.fetchSize ?? 5000);
    let start = 0;
    let returned = 0;
    const pageState = options.pageState;
    if (pageState !== undefined && pageState !== null) {
      const token = Buffer.isBuffer(pageState)
        ? pageState.toString('latin1')
        : typeof pageState === 'string' ? Buffer.from(pageState, 'hex').toString('latin1') : undefined;
      const cursor = token === undefined ? undefined : this.cursors.get(token);
      if (!cursor) throw new CassandraInvalidRequest('Invalid value for the paging state');
      returned = cursor.returned;
      start = matches.findIndex(match => {
        const partition = this.partitionString(table, match.partition.key);
        if (partition !== cursor.partition) return reverse ? false : partition > cursor.partition;
        if (!cursor.clustering || !match.row) return false;
        const delta = this.compareClustering(table, match.row.clustering, cursor.clustering);
        return reverse ? delta < 0 : delta > 0;
      });
      if (start < 0) start = matches.length;
    }
    const remaining = limit - returned;
    const take = Math.min(fetchSize, remaining);
    const page = matches.slice(start, start + take);
    const rows = page.map(match => project(match.partition, match.row));
    let nextState: string | null = null;
    const last = page.at(-1);
    if (last && start + page.length < matches.length && returned + page.length < limit) {
      const token = `fake-page-${++this.cursorSequence}`;
      this.cursors.set(token, {
        partition: this.partitionString(table, last.partition.key),
        clustering: last.row?.clustering,
        returned: returned + page.length,
      });
      nextState = Buffer.from(token, 'latin1').toString('hex');
    }
    return resultSet(rows, nextState);
  }

  private systemSchema(statement: SelectStatement, parameters: readonly unknown[]): FakeResultSet {
    const filters = new Map<string, unknown>();
    for (const relation of statement.where) {
      if (relation.kind !== 'single' || relation.op !== '=') throw new CassandraInvalidRequest('Unsupported system_schema query');
      filters.set(relation.column, this.bind(relation.value, parameters));
    }
    if (statement.table === 'columns') {
      const rows: Array<Record<string, unknown>> = [];
      for (const table of this.tables.values()) {
        if (filters.has('table_name') && filters.get('table_name') !== table.name) continue;
        for (const column of table.columns.values()) {
          const row: Record<string, unknown> = {
            keyspace_name: this.keyspace, table_name: table.name, column_name: column.name,
            kind: column.kind, position: column.position, type: column.type.replaceAll(',', ', '),
            clustering_order: column.kind === 'clustering' ? column.descending ? 'desc' : 'asc' : 'none',
          };
          rows.push(Object.fromEntries(statement.selectors.flatMap(selector =>
            selector.kind === 'star' ? Object.entries(row) : [[selector.alias, row[selector.column!]]])));
        }
      }
      return resultSet(rows);
    }
    if (statement.table === 'types') {
      const fields = this.userTypes.get(String(filters.get('type_name')));
      return resultSet(fields ? [{ field_names: [...fields] }] : []);
    }
    if (statement.table === 'tables') {
      return resultSet([...this.tables.keys()].map(name => ({ table_name: name })));
    }
    throw new CassandraInvalidRequest(`Unsupported system_schema table ${statement.table}`);
  }

  /** Binds `USING TTL` (int, 0 to 20 years) and `USING TIMESTAMP` (bigint) the way the driver types them. */
  private checkUsing(using: readonly UsingOption[], parameters: readonly unknown[]): void {
    for (const option of using) {
      const raw = this.bind(option.value, parameters);
      if (option.kind === 'timestamp') {
        if (option.value.kind === 'param') encodeValue('bigint', raw, '[timestamp]');
        continue;
      }
      const ttl = option.value.kind === 'param' ? encodeValue('int', raw, '[ttl]') : Number(raw);
      if (typeof ttl !== 'number' || ttl < 0 || ttl > 630_720_000) {
        throw new CassandraInvalidRequest(`ttl is out of range: ${String(raw)} (must be between 0 and 630720000)`);
      }
    }
  }

  private mutations(statement: ParsedStatement, parameters: readonly unknown[]): Mutation[] {
    if (statement.kind === 'insert' || statement.kind === 'update' || statement.kind === 'delete') {
      this.checkUsing(statement.using, parameters);
    }
    switch (statement.kind) {
      case 'insert': return [this.insertMutation(statement, parameters)];
      case 'update': return this.updateMutations(statement, parameters);
      case 'delete': return this.deleteMutations(statement, parameters);
      default: throw new CassandraInvalidRequest(`Unsupported mutation ${statement.kind}`);
    }
  }

  private rowFor(table: TableDefinition, partitionKey: unknown[], clustering: unknown[], create: boolean): {
    partition: StoredPartition | undefined;
    row: StoredRow | undefined;
  } {
    const partitions = this.partitions(table);
    const partitionString = this.partitionString(table, partitionKey);
    let partition = partitions.get(partitionString);
    if (!partition && create) {
      partition = { key: partitionKey, rows: new Map() };
      partitions.set(partitionString, partition);
    }
    if (!partition) return { partition: undefined, row: undefined };
    const clusteringString = this.clusteringString(table, clustering);
    let row = partition.rows.get(clusteringString);
    if (!row && create) {
      row = { clustering, cells: new Map(), marker: false, lwt: false };
      partition.rows.set(clusteringString, row);
    }
    return { partition, row };
  }

  private cleanup(table: TableDefinition, partitionKey: unknown[]): void {
    const partitions = this.partitions(table);
    const partitionString = this.partitionString(table, partitionKey);
    const partition = partitions.get(partitionString);
    if (!partition) return;
    for (const [key, row] of partition.rows) {
      if (!this.rowExists(row)) partition.rows.delete(key);
    }
    if (partition.rows.size === 0) partitions.delete(partitionString);
  }

  private noteWrite(table: TableDefinition, row: StoredRow | undefined, conditional: boolean, description: string): void {
    if (!row) return;
    if (conditional) row.lwt = true;
    else if (row.lwt) this.flags.push(`MIXED_LWT: non-conditional ${description} on LWT-managed row in ${table.name}`);
  }

  private currentRow(table: TableDefinition, partitionKey: unknown[], clustering: unknown[]): Record<string, unknown> | undefined {
    const { partition, row } = this.rowFor(table, partitionKey, clustering, false);
    return partition && this.rowExists(row) ? this.decodeRow(table, partition, row) : undefined;
  }

  private evaluateConditions(
    table: TableDefinition,
    partitionKey: unknown[],
    clustering: unknown[],
    ifExists: boolean,
    ifNotExists: boolean,
    conditions: Condition[],
    parameters: readonly unknown[],
  ): { applied: boolean; row?: Record<string, unknown> } {
    const current = this.currentRow(table, partitionKey, clustering);
    const { row: stored } = this.rowFor(table, partitionKey, clustering, false);
    if (ifNotExists) return current ? { applied: false, row: current } : { applied: true };
    if (ifExists) return current ? { applied: true } : { applied: false };
    for (const condition of conditions) {
      const column = this.column(table, condition.column);
      if (column.kind === 'partition_key' || column.kind === 'clustering') {
        throw new CassandraInvalidRequest(`PRIMARY KEY column '${column.name}' cannot have IF conditions`);
      }
      const storedValue = this.rowExists(stored) ? stored!.cells.get(column.name) ?? null : null;
      let actual: unknown = storedValue;
      let expected: unknown;
      let type = column.type;
      if (condition.key) {
        const { args } = splitTypeArguments(unfrozen(column.type));
        const key = encodeValue(args[0]!, this.bind(condition.key, parameters), column.name);
        actual = (storedValue as Map<string, [unknown, unknown]> | null)?.get(keyString(args[0]!, key))?.[1] ?? null;
        type = args[1]!;
        expected = encodeValue(type, this.bind(condition.value, parameters), column.name);
      } else {
        expected = this.bound(table, column.name, condition.value, parameters);
      }
      let holds: boolean;
      if (expected === null || actual === null) {
        holds = condition.op === '=' ? expected === actual : condition.op === '!=' ? expected !== actual : false;
      } else if (splitTypeArguments(unfrozen(type)).base === 'map' || splitTypeArguments(unfrozen(type)).base === 'set') {
        const same = JSON.stringify([...(actual as Map<string, unknown>).keys()]) ===
          JSON.stringify([...(expected as Map<string, unknown>).keys()]);
        holds = condition.op === '=' ? same : !same;
      } else {
        holds = compareOp(condition.op, compareStored(type, actual, expected));
      }
      if (!holds) {
        return { applied: false, row: current ?? Object.fromEntries(conditions.map(item => [item.column, null])) };
      }
    }
    return { applied: true };
  }

  private insertMutation(statement: InsertStatement, parameters: readonly unknown[]): Mutation {
    const table = this.table(statement.table);
    const values = new Map<string, unknown>();
    statement.columns.forEach((name, index) => {
      if (values.has(name)) throw new CassandraInvalidRequest(`Multiple definitions found for column ${name}`);
      values.set(name, this.bound(table, name, statement.values[index]!, parameters));
    });
    for (const name of [...table.partitionKey, ...table.clustering]) {
      if (!values.has(name)) throw new CassandraInvalidRequest(`Some ${table.partitionKey.includes(name) ? 'partition' : 'clustering'} key parts are missing: ${name}`);
      if (values.get(name) === null) throw new CassandraInvalidRequest(`Invalid null value in condition for column ${name}`);
    }
    const partitionKey = table.partitionKey.map(name => values.get(name));
    const clustering = table.clustering.map(name => values.get(name));
    const regular = [...values.entries()].filter(([name]) => !table.partitionKey.includes(name) && !table.clustering.includes(name));
    return {
      table,
      partitionKey,
      conditional: statement.ifNotExists,
      usesIn: false,
      bytes: [...values.values()].reduce<number>((sum, value) => sum + estimateBytes(value), 0),
      check: () => this.evaluateConditions(table, partitionKey, clustering, false, statement.ifNotExists, [], parameters),
      write: () => {
        const { row } = this.rowFor(table, partitionKey, clustering, true);
        this.noteWrite(table, row, statement.ifNotExists, 'INSERT');
        row!.marker = true;
        for (const [name, value] of regular) if (value !== null) row!.cells.set(name, value);
      },
      erase: () => {
        const { row } = this.rowFor(table, partitionKey, clustering, false);
        if (row) for (const [name, value] of regular) if (value === null) row.cells.delete(name);
        this.cleanup(table, partitionKey);
      },
    };
  }

  private updateMutations(statement: UpdateStatement, parameters: readonly unknown[]): Mutation[] {
    const table = this.table(statement.table);
    const conditional = statement.ifExists || statement.conditions.length > 0;
    const restrictions = this.restrictions(table, statement.where, parameters, 'update', false, 'UPDATE');
    if (restrictions.tuples.length > 0) throw new CassandraInvalidRequest('Multi-column relations are not supported in UPDATE');
    for (const assignment of statement.assignments) {
      const column = this.column(table, assignment.column);
      if (column.kind === 'partition_key' || column.kind === 'clustering') {
        throw new CassandraInvalidRequest(`PRIMARY KEY part ${column.name} found in SET part`);
      }
    }
    if (conditional && restrictions.usesIn) {
      throw new CassandraInvalidRequest('IN on the clustering key columns is not supported with conditional updates');
    }
    let clusteringKeys: unknown[][] = [[]];
    for (const name of table.clustering) {
      const values = restrictions.keys.get(name)!.eq!;
      clusteringKeys = clusteringKeys.flatMap(prefix => values.map(value => [...prefix, value]));
    }
    const bound = statement.assignments.map(assignment => {
      const column = this.column(table, assignment.column);
      if (assignment.kind === 'element') {
        const { args } = splitTypeArguments(unfrozen(column.type));
        return {
          assignment, column,
          key: encodeValue(args[0]!, this.bind(assignment.key, parameters), column.name),
          value: encodeValue(args[1]!, this.bind(assignment.value, parameters), column.name),
        };
      }
      return { assignment, column, key: undefined, value: this.bound(table, column.name, assignment.value, parameters) };
    });
    const bytes = bound.reduce((sum, item) => sum + estimateBytes(item.value) + estimateBytes(item.key), 0);
    const mutations: Mutation[] = [];
    for (const partitionKey of this.partitionKeys(table, restrictions.keys)) {
      for (const clustering of clusteringKeys) {
        mutations.push({
          table, partitionKey, conditional, usesIn: restrictions.usesIn, bytes,
          check: () => this.evaluateConditions(table, partitionKey, clustering, statement.ifExists, false,
            statement.conditions, parameters),
          write: () => {
            const { row } = this.rowFor(table, partitionKey, clustering, true);
            this.noteWrite(table, row, conditional, 'UPDATE');
            for (const item of bound) {
              const { base, args } = splitTypeArguments(unfrozen(item.column.type));
              const current = row!.cells.get(item.column.name) ?? null;
              switch (item.assignment.kind) {
                case 'set':
                  if (item.value !== null) row!.cells.set(item.column.name, item.value);
                  break;
                case 'element': {
                  if (item.value === null) break;
                  const next = new Map(current as Map<string, [unknown, unknown]> | null ?? []);
                  next.set(keyString(args[0]!, item.key), [item.key, item.value]);
                  row!.cells.set(item.column.name, next);
                  break;
                }
                case 'add':
                  if (base === 'counter' || base === 'bigint') {
                    row!.cells.set(item.column.name, ((current as bigint | null) ?? 0n) + (item.value as bigint));
                  } else if (base === 'list') {
                    row!.cells.set(item.column.name, [...(current as unknown[] | null ?? []), ...(item.value as unknown[] | null ?? [])]);
                  } else if (item.value !== null) {
                    row!.cells.set(item.column.name, new Map([...(current as Map<string, unknown> | null ?? []),
                      ...(item.value as Map<string, unknown>)]));
                  }
                  break;
                case 'remove':
                  break;
              }
            }
          },
          erase: () => {
            const { row } = this.rowFor(table, partitionKey, clustering, false);
            if (row) {
              for (const item of bound) {
                const { base, args } = splitTypeArguments(unfrozen(item.column.type));
                const current = row.cells.get(item.column.name) ?? null;
                if (item.assignment.kind === 'set' && item.value === null) row.cells.delete(item.column.name);
                if (item.assignment.kind === 'element' && item.value === null && current) {
                  const next = new Map(current as Map<string, unknown>);
                  next.delete(keyString(args[0]!, item.key));
                  if (next.size) row.cells.set(item.column.name, next);
                  else row.cells.delete(item.column.name);
                }
                if (item.assignment.kind === 'remove' && current && item.value !== null) {
                  if (base === 'counter' || base === 'bigint') {
                    row.cells.set(item.column.name, (current as bigint) - (item.value as bigint));
                    continue;
                  }
                  const next = new Map(current as Map<string, unknown>);
                  const removed = item.value instanceof Map ? [...item.value.keys()] : [];
                  for (const key of removed) next.delete(key);
                  if (next.size) row.cells.set(item.column.name, next);
                  else row.cells.delete(item.column.name);
                }
              }
            }
            this.cleanup(table, partitionKey);
          },
        });
      }
    }
    return mutations;
  }

  private deleteMutations(statement: DeleteStatement, parameters: readonly unknown[]): Mutation[] {
    const table = this.table(statement.table);
    const conditional = statement.ifExists || statement.conditions.length > 0;
    const restrictions = this.restrictions(table, statement.where, parameters, 'delete', false, 'DELETE');
    if (restrictions.tuples.length > 0) throw new CassandraInvalidRequest('Multi-column relations are not supported in DELETE');
    const fullKey = !restrictions.clusteringSlice && restrictions.clusteringPrefix === table.clustering.length;
    if (conditional && (!fullKey || restrictions.usesIn)) {
      throw new CassandraInvalidRequest(
        'DELETE statements must restrict all PRIMARY KEY columns with equality relations in order to use IF conditions');
    }
    if (statement.targets.length > 0 && !fullKey) {
      throw new CassandraInvalidRequest('Range deletions are not supported for specific columns');
    }
    for (const target of statement.targets) {
      const column = this.column(table, target.column);
      if (column.kind === 'partition_key' || column.kind === 'clustering') {
        throw new CassandraInvalidRequest(`Invalid identifier ${column.name} for deletion (should not be a PRIMARY KEY part)`);
      }
    }
    let prefixes: unknown[][] = [[]];
    for (const name of table.clustering.slice(0, restrictions.clusteringPrefix)) {
      const values = restrictions.keys.get(name)!.eq!;
      prefixes = prefixes.flatMap(prefix => values.map(value => [...prefix, value]));
    }
    const mutations: Mutation[] = [];
    for (const partitionKey of this.partitionKeys(table, restrictions.keys)) {
      const targets = fullKey ? prefixes : [undefined];
      for (const clustering of targets) {
        mutations.push({
          table, partitionKey, conditional, usesIn: restrictions.usesIn, bytes: 32,
          check: () => this.evaluateConditions(table, partitionKey, clustering ?? [], statement.ifExists, false,
            statement.conditions, parameters),
          write: () => undefined,
          erase: () => {
            const partitions = this.partitions(table);
            const partition = partitions.get(this.partitionString(table, partitionKey));
            if (!partition) return;
            for (const [key, row] of partition.rows) {
              if (clustering && this.compareClustering(table, row.clustering, clustering) !== 0) continue;
              if (!clustering && !this.rowMatches(table, row, restrictions)) continue;
              this.noteWrite(table, row, conditional, 'DELETE');
              if (statement.targets.length === 0) {
                partition.rows.delete(key);
                continue;
              }
              for (const target of statement.targets) {
                if (!target.key) { row.cells.delete(target.column); continue; }
                const column = this.column(table, target.column);
                const { args } = splitTypeArguments(unfrozen(column.type));
                const current = row.cells.get(target.column) as Map<string, unknown> | undefined;
                if (!current) continue;
                const next = new Map(current);
                next.delete(keyString(args[0]!, encodeValue(args[0]!, this.bind(target.key, parameters), column.name)));
                if (next.size) row.cells.set(target.column, next);
                else row.cells.delete(target.column);
              }
            }
            this.cleanup(table, partitionKey);
          },
        });
      }
    }
    return mutations;
  }
}

function isConditional(statement: ParsedStatement): boolean {
  if (statement.kind === 'insert') return statement.ifNotExists;
  if (statement.kind === 'update' || statement.kind === 'delete') return statement.ifExists || statement.conditions.length > 0;
  return false;
}

/** Builds a fake connection with every production Cassandra schema statement applied. */
export async function createFakeCassandra(options: FakeCassandraOptions = {}): Promise<FakeCassandraConnection> {
  return new FakeCassandraConnection(options).initializeSchemas();
}

/** Builds a single-shard primary History runtime on a fresh fake and starts its shard coordinator. */
export async function createFakeHistoryRuntime(options: FakeCassandraOptions = {}): Promise<{
  fake: FakeCassandraConnection;
  runtime: import('../../src/persistence/cassandra-primary-history-runtime.js').CassandraPrimaryHistoryRuntime;
}> {
  const { CassandraPrimaryHistoryRuntime } = await import('../../src/persistence/cassandra-primary-history-runtime.js');
  const fake = await createFakeCassandra(options);
  const runtime = new CassandraPrimaryHistoryRuntime(fake.connection, {
    coordinator: { historyShardCount: 1, serviceAddress: '127.0.0.1:1', ownerId: 'fake-owner' },
  });
  await runtime.shardCoordinator.start();
  return { fake, runtime };
}
