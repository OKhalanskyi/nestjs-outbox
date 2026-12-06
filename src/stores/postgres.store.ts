import { randomUUID } from 'node:crypto';
import { DEFAULT_TABLE_NAME } from '../constants.js';
import type {
  ClaimedOutboxRecord,
  EnqueueOutboxMessage,
  OutboxRecord,
  OutboxStatus,
  OutboxStore,
  SqlQueryable,
} from '../interfaces.js';

const IDENTIFIER_PART_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

/**
 * Validates and double-quotes a PostgreSQL table identifier (`table` or `schema.table`)
 * so multi-schema setups work safely without risking SQL injection.
 */
export function quotePostgresTableName(tableName: string): string {
  const parts = tableName.split('.');
  if (parts.length < 1 || parts.length > 2 || parts.some((p) => !IDENTIFIER_PART_RE.test(p))) {
    throw new Error(
      `Invalid PostgreSQL table identifier "${tableName}". Expected "table" or "schema.table".`,
    );
  }
  return parts.map((p) => `"${p}"`).join('.');
}

/**
 * Generates idempotent PostgreSQL DDL for the outbox table and its partial
 * `SKIP LOCKED` polling index (excluding historical `published` / `dead_letter` rows).
 */
export function buildOutboxTableSql(tableName: string = DEFAULT_TABLE_NAME): string {
  const quotedTable = quotePostgresTableName(tableName);
  const rawIndexBase = tableName.replace('.', '_');
  const indexName = `"idx_${rawIndexBase}_relay_due"`;

  return [
    `CREATE TABLE IF NOT EXISTS ${quotedTable} (`,
    `  id UUID PRIMARY KEY,`,
    `  topic TEXT NOT NULL,`,
    `  partition_key TEXT,`,
    `  payload JSONB NOT NULL,`,
    `  headers JSONB NOT NULL DEFAULT '{}'::jsonb,`,
    `  status TEXT NOT NULL DEFAULT 'pending',`,
    `  attempts INTEGER NOT NULL DEFAULT 0,`,
    `  available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),`,
    `  locked_until TIMESTAMPTZ,`,
    `  lock_token TEXT,`,
    `  last_error TEXT,`,
    `  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),`,
    `  published_at TIMESTAMPTZ`,
    `);`,
    `CREATE INDEX IF NOT EXISTS ${indexName}`,
    `  ON ${quotedTable} (available_at ASC, created_at ASC)`,
    `  WHERE status IN ('pending', 'processing');`,
  ].join('\n');
}

/**
 * Minimal structural interface for PrismaClient / Prisma interactive `tx` clients,
 * allowing `PostgresOutboxStore` to participate in `prisma.$transaction(...)`
 * without taking a runtime dependency on `@prisma/client`.
 */
export interface PrismaRawClientLike {
  $queryRawUnsafe<T = unknown>(query: string, ...values: unknown[]): Promise<T>;
}

export function createPrismaQueryable(client: PrismaRawClientLike): SqlQueryable {
  return {
    async query<TRow = Record<string, unknown>>(
      sql: string,
      params: readonly unknown[] = [],
    ): Promise<{ rows: TRow[] }> {
      const rows = await client.$queryRawUnsafe<TRow[]>(sql, ...params);
      return { rows };
    },
  };
}

interface RawOutboxRow {
  id: string;
  topic: string;
  partition_key: string | null;
  payload: unknown;
  headers: Record<string, string> | string | null;
  status: OutboxStatus;
  attempts: number | string;
  available_at: Date | string;
  locked_until: Date | string | null;
  lock_token: string | null;
  last_error: string | null;
  created_at: Date | string;
  published_at: Date | string | null;
}

export interface PostgresOutboxStoreOptions {
  /** Default pool / connection used by the background relay (and `insert` when `tx` is omitted). */
  db: SqlQueryable;
  /** Table name (`"outbox_messages"` or `"billing.outbox_messages"`). Default: `"outbox_messages"`. */
  tableName?: string;
}

const RETURNING_COLUMNS = [
  'id',
  'topic',
  'partition_key',
  'payload',
  'headers',
  'status',
  'attempts',
  'available_at',
  'locked_until',
  'lock_token',
  'last_error',
  'created_at',
  'published_at',
].join(', ');

export class PostgresOutboxStore implements OutboxStore<SqlQueryable> {
  private readonly db: SqlQueryable;
  private readonly quotedTable: string;

  constructor(options: PostgresOutboxStoreOptions) {
    this.db = options.db;
    this.quotedTable = quotePostgresTableName(options.tableName ?? DEFAULT_TABLE_NAME);
  }

  async insert(
    messages: readonly EnqueueOutboxMessage[],
    tx?: SqlQueryable,
  ): Promise<OutboxRecord[]> {
    if (messages.length === 0) {
      return [];
    }

    const runner = tx ?? this.db;
    const now = new Date();
    const params: unknown[] = [];
    const tuples: string[] = [];

    for (const msg of messages) {
      const offset = params.length;
      params.push(
        msg.id ?? randomUUID(),
        msg.topic,
        msg.partitionKey ?? null,
        JSON.stringify(msg.payload ?? null),
        JSON.stringify(msg.headers ?? {}),
        msg.availableAt ?? now,
        now,
      );
      tuples.push(
        `($${offset + 1}::uuid, $${offset + 2}, $${offset + 3}, $${offset + 4}::jsonb, $${offset + 5}::jsonb, 'pending', 0, $${offset + 6}::timestamptz, $${offset + 7}::timestamptz)`,
      );
    }

    const sql = [
      `INSERT INTO ${this.quotedTable}`,
      `  (id, topic, partition_key, payload, headers, status, attempts, available_at, created_at)`,
      `VALUES ${tuples.join(', ')}`,
      `RETURNING ${RETURNING_COLUMNS}`,
    ].join('\n');

    const { rows } = await runner.query<RawOutboxRow>(sql, params);
    return rows.map((row) => this.mapRow(row));
  }

  async claimBatch(
    batchSize: number,
    leaseTtlMs: number,
    now: Date = new Date(),
  ): Promise<ClaimedOutboxRecord[]> {
    if (batchSize <= 0) {
      return [];
    }

    const lockToken = randomUUID();
    const lockedUntil = new Date(now.getTime() + leaseTtlMs);

    const sql = [
      `WITH due AS (`,
      `  SELECT id`,
      `  FROM ${this.quotedTable}`,
      `  WHERE (`,
      `    (status = 'pending' AND available_at <= $1::timestamptz)`,
      `    OR (status = 'processing' AND locked_until <= $1::timestamptz)`,
      `  )`,
      `  ORDER BY available_at ASC, created_at ASC`,
      `  LIMIT $2`,
      `  FOR UPDATE SKIP LOCKED`,
      `)`,
      `UPDATE ${this.quotedTable} AS m`,
      `SET status = 'processing',`,
      `    locked_until = $3::timestamptz,`,
      `    lock_token = $4`,
      `FROM due`,
      `WHERE m.id = due.id`,
      `RETURNING m.id, m.topic, m.partition_key, m.payload, m.headers, m.status,`,
      `          m.attempts, m.available_at, m.locked_until, m.lock_token,`,
      `          m.last_error, m.created_at, m.published_at`,
    ].join('\n');

    const { rows } = await this.db.query<RawOutboxRow>(sql, [
      now,
      batchSize,
      lockedUntil,
      lockToken,
    ]);

    return rows.map((row) => ({
      ...this.mapRow(row),
      lockToken: row.lock_token ?? lockToken,
    }));
  }

  async markPublished(
    id: string,
    lockToken: string,
    publishedAt: Date = new Date(),
  ): Promise<boolean> {
    const sql = [
      `UPDATE ${this.quotedTable}`,
      `SET status = 'published',`,
      `    published_at = $3::timestamptz,`,
      `    locked_until = NULL,`,
      `    lock_token = NULL`,
      `WHERE id = $1::uuid`,
      `  AND status = 'processing'`,
      `  AND lock_token = $2`,
      `RETURNING id`,
    ].join('\n');

    const { rows } = await this.db.query<{ id: string }>(sql, [
      id,
      lockToken,
      publishedAt,
    ]);
    return rows.length > 0;
  }

  async markFailed(params: {
    id: string;
    lockToken: string;
    error: string;
    maxAttempts: number;
    nextAvailableAt: Date;
  }): Promise<'retry' | 'dead_letter' | 'stale_lease'> {
    const sql = [
      `UPDATE ${this.quotedTable}`,
      `SET attempts = attempts + 1,`,
      `    status = CASE WHEN attempts + 1 >= $4 THEN 'dead_letter' ELSE 'pending' END,`,
      `    available_at = CASE WHEN attempts + 1 >= $4 THEN available_at ELSE $5::timestamptz END,`,
      `    last_error = $3,`,
      `    locked_until = NULL,`,
      `    lock_token = NULL`,
      `WHERE id = $1::uuid`,
      `  AND status = 'processing'`,
      `  AND lock_token = $2`,
      `RETURNING status`,
    ].join('\n');

    const { rows } = await this.db.query<{ status: OutboxStatus }>(sql, [
      params.id,
      params.lockToken,
      params.error,
      params.maxAttempts,
      params.nextAvailableAt,
    ]);

    const updated = rows[0];
    if (!updated) {
      return 'stale_lease';
    }
    return updated.status === 'dead_letter' ? 'dead_letter' : 'retry';
  }

  async replayDeadLetters(
    ids: readonly string[],
    now: Date = new Date(),
  ): Promise<number> {
    if (ids.length === 0) {
      return 0;
    }

    const placeholders = ids.map((_, idx) => `$${idx + 2}::uuid`).join(', ');
    const sql = [
      `UPDATE ${this.quotedTable}`,
      `SET status = 'pending',`,
      `    attempts = 0,`,
      `    available_at = $1::timestamptz,`,
      `    last_error = NULL,`,
      `    locked_until = NULL,`,
      `    lock_token = NULL`,
      `WHERE status = 'dead_letter'`,
      `  AND id IN (${placeholders})`,
      `RETURNING id`,
    ].join('\n');

    const { rows } = await this.db.query<{ id: string }>(sql, [now, ...ids]);
    return rows.length;
  }

  async prunePublished(olderThan: Date): Promise<number> {
    const sql = [
      `DELETE FROM ${this.quotedTable}`,
      `WHERE status = 'published'`,
      `  AND published_at <= $1::timestamptz`,
      `RETURNING id`,
    ].join('\n');

    const { rows } = await this.db.query<{ id: string }>(sql, [olderThan]);
    return rows.length;
  }

  private mapRow(row: RawOutboxRow): OutboxRecord {
    const parsedPayload =
      typeof row.payload === 'string' ? JSON.parse(row.payload) : row.payload;
    const parsedHeaders =
      typeof row.headers === 'string'
        ? (JSON.parse(row.headers) as Record<string, string>)
        : (row.headers ?? {});

    return {
      id: row.id,
      topic: row.topic,
      partitionKey: row.partition_key,
      payload: parsedPayload,
      headers: parsedHeaders,
      status: row.status,
      attempts: Number(row.attempts),
      availableAt: new Date(row.available_at),
      lockedUntil: row.locked_until ? new Date(row.locked_until) : null,
      lockToken: row.lock_token,
      lastError: row.last_error,
      createdAt: new Date(row.created_at),
      publishedAt: row.published_at ? new Date(row.published_at) : null,
    };
  }
}
