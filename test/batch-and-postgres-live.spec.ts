import 'reflect-metadata';
import { Test } from '@nestjs/testing';
import { Pool } from 'pg';
import { describe, expect, it } from 'vitest';
import {
  MemoryOutboxStore,
  OutboxModule,
  OutboxRelayService,
  OutboxService,
  PostgresOutboxStore,
  buildOutboxTableSql,
} from '../src/index.js';

describe('Batch publishing, dead-letter replay, and pruning', () => {
  it('handles partial batch failures via publishBatch() and replays dead-lettered rows', async () => {
    const store = new MemoryOutboxStore();
    const batchCalls: string[][] = [];
    let failSecondItem = true;

    const moduleRef = await Test.createTestingModule({
      imports: [
        OutboxModule.forRoot({
          store,
          autoStart: false,
          maxAttempts: 2,
          backoff: { baseDelayMs: 1, maxDelayMs: 1, jitter: false },
          transport: {
            async publish() {
              throw new Error('should use publishBatch instead');
            },
            async publishBatch(records) {
              batchCalls.push(records.map((r) => r.id));
              if (failSecondItem) {
                const bad = records.find((r) => r.topic === 'billing.failed');
                if (bad) {
                  return { failed: { [bad.id]: new Error('SQS ThrottlingException') } };
                }
              }
            },
          },
        }),
      ],
    }).compile();

    const app = await moduleRef.init();
    const outbox = app.get(OutboxService);
    const relay = app.get(OutboxRelayService);

    const [m1, m2] = await outbox.enqueueBatch([
      { topic: 'billing.ok', payload: { n: 1 } },
      { topic: 'billing.failed', payload: { n: 2 } },
    ]);

    // Tick 1: m1 published, m2 retried (attempt 1 of 2)
    const t1 = await relay.processBatch(new Date(Date.now() + 10));
    expect(t1).toMatchObject({ claimed: 2, published: 1, retried: 1, deadLettered: 0 });

    // Tick 2: m2 fails again -> dead_letter (attempt 2 of 2)
    const t2 = await relay.processBatch(new Date(Date.now() + 50));
    expect(t2).toMatchObject({ claimed: 1, published: 0, retried: 0, deadLettered: 1 });

    // Replay m2 after downstream issue is resolved
    failSecondItem = false;
    const replayedCount = await outbox.replayDeadLetters([m2!.id]);
    expect(replayedCount).toBe(1);

    const t3 = await relay.processBatch(new Date(Date.now() + 100));
    expect(t3).toMatchObject({ claimed: 1, published: 1, retried: 0, deadLettered: 0 });

    // Prune published rows
    const pruned = await outbox.prunePublished(new Date(Date.now() + 200));
    expect(pruned).toBe(2);
    expect(store.snapshot()).toHaveLength(0);
    expect(batchCalls[0]).toEqual([m1!.id, m2!.id]);

    await app.close();
  });
});

describe.runIf(Boolean(process.env.TEST_DATABASE_URL))(
  'PostgresOutboxStore live PostgreSQL integration',
  () => {
    it('claims disjoint batches concurrently under FOR UPDATE SKIP LOCKED', async () => {
      const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL });
      const tableName = 'outbox_ci_live_messages';

      try {
        await pool.query(`DROP TABLE IF EXISTS "${tableName}"`);
        await pool.query(buildOutboxTableSql(tableName));

        const store = new PostgresOutboxStore({ db: pool, tableName });
        await store.insert(
          Array.from({ length: 10 }, (_, idx) => ({
            topic: 'events.live',
            partitionKey: `k_${idx}`,
            payload: { idx },
          })),
        );

        const [batchA, batchB] = await Promise.all([
          store.claimBatch(6, 30_000),
          store.claimBatch(6, 30_000),
        ]);

        const idsA = new Set(batchA.map((r) => r.id));
        const idsB = new Set(batchB.map((r) => r.id));
        expect(idsA.size + idsB.size).toBe(10);
        for (const id of idsA) {
          expect(idsB.has(id)).toBe(false);
        }

        for (const row of [...batchA, ...batchB]) {
          expect(await store.markPublished(row.id, row.lockToken)).toBe(true);
        }

        const pruned = await store.prunePublished(new Date(Date.now() + 5_000));
        expect(pruned).toBe(10);
      } finally {
        await pool.end();
      }
    });
  },
);
