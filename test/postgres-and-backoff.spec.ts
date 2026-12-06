import { describe, expect, it } from 'vitest';
import {
  PostgresOutboxStore,
  buildOutboxTableSql,
  computeRetryDelayMs,
  createPrismaQueryable,
  quotePostgresTableName,
  type SqlQueryable,
} from '../src/index.js';

describe('quotePostgresTableName & buildOutboxTableSql', () => {
  it('quotes simple and schema-qualified identifiers and rejects SQL injection', () => {
    expect(quotePostgresTableName('outbox_messages')).toBe('"outbox_messages"');
    expect(quotePostgresTableName('billing.outbox_events')).toBe(
      '"billing"."outbox_events"',
    );

    expect(() => quotePostgresTableName('outbox; DROP TABLE users;--')).toThrow(
      /Invalid PostgreSQL table identifier/,
    );
    expect(() => quotePostgresTableName('a.b.c')).toThrow(
      /Invalid PostgreSQL table identifier/,
    );
  });

  it('generates partial-indexed PostgreSQL DDL', () => {
    const ddl = buildOutboxTableSql('core.outbox_messages');
    expect(ddl).toContain('CREATE TABLE IF NOT EXISTS "core"."outbox_messages"');
    expect(ddl).toContain('WHERE status IN (\'pending\', \'processing\')');
  });
});

describe('computeRetryDelayMs', () => {
  it('grows exponentially, caps at maxDelayMs, and applies bounded jitter', () => {
    expect(
      computeRetryDelayMs(1, { baseDelayMs: 500, maxDelayMs: 5_000, jitter: false }),
    ).toBe(500);
    expect(
      computeRetryDelayMs(3, { baseDelayMs: 500, maxDelayMs: 5_000, jitter: false }),
    ).toBe(2_000);
    expect(
      computeRetryDelayMs(10, { baseDelayMs: 500, maxDelayMs: 5_000, jitter: false }),
    ).toBe(5_000);

    const low = computeRetryDelayMs(
      2,
      { baseDelayMs: 1_000, maxDelayMs: 10_000, jitter: true },
      () => 0,
    );
    const high = computeRetryDelayMs(
      2,
      { baseDelayMs: 1_000, maxDelayMs: 10_000, jitter: true },
      () => 1,
    );
    expect(low).toBe(1_000); // 0.5 * 2000
    expect(high).toBe(2_000); // 1.0 * 2000
  });
});

describe('PostgresOutboxStore SQL contract & Prisma adapter', () => {
  it('uses transactional runner on insert and FOR UPDATE SKIP LOCKED on claimBatch', async () => {
    const poolCalls: Array<{ sql: string; params: readonly unknown[] }> = [];
    const txCalls: Array<{ sql: string; params: readonly unknown[] }> = [];
    const fixedNow = new Date('2026-12-06T12:00:00.000Z');

    const mockPool: SqlQueryable = {
      async query<TRow>(sql: string, params: readonly unknown[] = []) {
        poolCalls.push({ sql, params });
        if (sql.includes('FOR UPDATE SKIP LOCKED')) {
          return {
            rows: [
              {
                id: '11111111-1111-4111-8111-111111111111',
                topic: 'orders.paid',
                partition_key: 'ord_1',
                payload: { orderId: 'ord_1' },
                headers: { trace: 'abc' },
                status: 'processing',
                attempts: 1,
                available_at: fixedNow.toISOString(),
                locked_until: new Date(fixedNow.getTime() + 30_000).toISOString(),
                lock_token: String(params[3]),
                last_error: null,
                created_at: fixedNow.toISOString(),
                published_at: null,
              },
            ] as TRow[],
          };
        }
        if (sql.includes("SET status = 'published'")) {
          return { rows: [{ id: params[0] }] as TRow[] };
        }
        return { rows: [{ status: 'dead_letter' }] as TRow[] };
      },
    };

    const prismaTx = createPrismaQueryable({
      async $queryRawUnsafe<T>(query: string, ...values: unknown[]): Promise<T> {
        txCalls.push({ sql: query, params: values });
        return [
          {
            id: values[0],
            topic: values[1],
            partition_key: values[2],
            payload: JSON.stringify({ orderId: 'ord_1' }),
            headers: JSON.stringify({ trace: 'abc' }),
            status: 'pending',
            attempts: '0',
            available_at: fixedNow,
            locked_until: null,
            lock_token: null,
            last_error: null,
            created_at: fixedNow,
            published_at: null,
          },
        ] as T;
      },
    });

    const store = new PostgresOutboxStore({
      db: mockPool,
      tableName: 'billing.outbox_messages',
    });

    const inserted = await store.insert(
      [
        {
          topic: 'orders.paid',
          partitionKey: 'ord_1',
          payload: { orderId: 'ord_1' },
          headers: { trace: 'abc' },
        },
      ],
      prismaTx,
    );

    expect(txCalls).toHaveLength(1);
    expect(poolCalls).toHaveLength(0);
    expect(txCalls[0]?.sql).toContain('INSERT INTO "billing"."outbox_messages"');
    expect(inserted[0]?.payload).toEqual({ orderId: 'ord_1' });

    const claimed = await store.claimBatch(25, 30_000, fixedNow);
    expect(claimed).toHaveLength(1);
    expect(poolCalls[0]?.sql).toContain('FOR UPDATE SKIP LOCKED');
    expect(poolCalls[0]?.params[1]).toBe(25);

    const published = await store.markPublished(
      claimed[0]!.id,
      claimed[0]!.lockToken,
      fixedNow,
    );
    expect(published).toBe(true);

    const failedOutcome = await store.markFailed({
      id: claimed[0]!.id,
      lockToken: claimed[0]!.lockToken,
      error: 'NATS timeout',
      maxAttempts: 3,
      nextAvailableAt: new Date(fixedNow.getTime() + 2_000),
    });
    expect(failedOutcome).toBe('dead_letter');
  });
});
