import 'reflect-metadata';
import { Test } from '@nestjs/testing';
import { describe, expect, it } from 'vitest';
import {
  MemoryOutboxStore,
  OutboxModule,
  OutboxRelayService,
  OutboxService,
  type ClaimedOutboxRecord,
  type OutboxTransport,
  type TransactionalMemoryBuffer,
} from '../src/index.js';

describe('OutboxModule & OutboxRelayService integration', () => {
  it('commits atomically with transaction buffer and skips rolled-back messages', async () => {
    const store = new MemoryOutboxStore();
    const delivered: ClaimedOutboxRecord[] = [];
    const transport: OutboxTransport = {
      async publish(record) {
        delivered.push(record);
      },
    };

    const moduleRef = await Test.createTestingModule({
      imports: [
        OutboxModule.forRoot({
          store,
          transport,
          autoStart: false,
        }),
      ],
    }).compile();

    const app = await moduleRef.init();

    const outbox = app.get<OutboxService<TransactionalMemoryBuffer>>(OutboxService);
    const relay = app.get(OutboxRelayService);

    // Rolled-back transaction must never reach the broker
    const abortedTx = store.createTransaction();
    await outbox.enqueue(
      { topic: 'orders.created', payload: { orderId: 'rolled_back' } },
      abortedTx,
    );
    abortedTx.rollback();

    // Committed transaction must be claimed and published once
    const committedTx = store.createTransaction();
    await outbox.enqueue(
      {
        topic: 'orders.created',
        partitionKey: 'ord_42',
        payload: { orderId: 'ord_42' },
        headers: { 'x-correlation-id': 'corr_1' },
      },
      committedTx,
    );
    committedTx.commit();

    const firstTick = await relay.processBatch();
    expect(firstTick).toEqual({
      claimed: 1,
      published: 1,
      retried: 0,
      deadLettered: 0,
      staleLeases: 0,
    });
    expect(delivered).toHaveLength(1);
    expect(delivered[0]?.payload).toEqual({ orderId: 'ord_42' });

    // Second tick is a no-op
    const secondTick = await relay.processBatch();
    expect(secondTick.claimed).toBe(0);

    await app.close();
  });

  it('retries transient failures with backoff and dead-letters poison messages after maxAttempts', async () => {
    const store = new MemoryOutboxStore();
    let failTransientOnce = true;
    const deliveredIds: string[] = [];

    const moduleRef = await Test.createTestingModule({
      imports: [
        OutboxModule.forRootAsync({
          useFactory: () => ({
            store,
            autoStart: false,
            maxAttempts: 3,
            backoff: { baseDelayMs: 1, maxDelayMs: 2, jitter: false },
            transport: {
              async publish(record) {
                if (record.topic === 'poison.topic') {
                  throw new Error('Schema validation rejected by broker');
                }
                if (failTransientOnce) {
                  failTransientOnce = false;
                  throw new Error('SQS 503 Service Unavailable');
                }
                deliveredIds.push(record.id);
              },
            },
          }),
        }),
      ],
    }).compile();

    const app = await moduleRef.init();

    const outbox = app.get(OutboxService);
    const relay = app.get(OutboxRelayService);

    const okMsg = await outbox.enqueue({ topic: 'healthy.topic', payload: { n: 1 } });
    const poisonMsg = await outbox.enqueue({ topic: 'poison.topic', payload: { bad: true } });

    // Attempt 1: both fail and schedule retry
    const t1 = await relay.processBatch(new Date(Date.now() + 10));
    expect(t1).toMatchObject({ claimed: 2, published: 0, retried: 2, deadLettered: 0 });

    // Attempt 2: healthy succeeds, poison retries again (attempt 2 of 3)
    const t2 = await relay.processBatch(new Date(Date.now() + 50));
    expect(t2).toMatchObject({ claimed: 2, published: 1, retried: 1, deadLettered: 0 });

    // Attempt 3: poison hits maxAttempts (3) and transitions to dead_letter
    const t3 = await relay.processBatch(new Date(Date.now() + 100));
    expect(t3).toMatchObject({ claimed: 1, published: 0, retried: 0, deadLettered: 1 });

    // Attempt 4: dead_letter message is no longer polled
    const t4 = await relay.processBatch(new Date(Date.now() + 500));
    expect(t4.claimed).toBe(0);

    expect(deliveredIds).toEqual([okMsg.id]);
    const rows = store.snapshot();
    const deadRow = rows.find((r) => r.id === poisonMsg.id);
    expect(deadRow?.status).toBe('dead_letter');
    expect(deadRow?.attempts).toBe(3);
    expect(deadRow?.lastError).toContain('Schema validation rejected');

    await app.close();
  });

  it('fences expired leases with lockToken and drains in-flight batch on shutdown', async () => {
    const store = new MemoryOutboxStore();
    const t0 = new Date('2026-12-06T12:00:00.000Z');
    await store.insert([
      { id: 'msg-1', topic: 'events.test', payload: { ok: true }, availableAt: t0 },
    ]);

    const [worker1Claim] = await store.claimBatch(10, 5_000, t0);
    expect(worker1Claim).toBeDefined();

    // While lease is active (t0 + 2s), worker 2 claims nothing (SKIP LOCKED)
    const midLease = await store.claimBatch(10, 5_000, new Date(t0.getTime() + 2_000));
    expect(midLease).toHaveLength(0);

    // After lease expires (t0 + 6s), worker 2 reclaims with a new lockToken
    const [worker2Claim] = await store.claimBatch(10, 5_000, new Date(t0.getTime() + 6_000));
    expect(worker2Claim?.id).toBe('msg-1');
    expect(worker2Claim?.lockToken).not.toBe(worker1Claim?.lockToken);

    // Zombie worker 1 wakes up late — its stale lockToken is fenced off
    const staleAck = await store.markPublished('msg-1', worker1Claim!.lockToken);
    expect(staleAck).toBe(false);

    // Worker 2's valid lockToken succeeds
    const validAck = await store.markPublished('msg-1', worker2Claim!.lockToken);
    expect(validAck).toBe(true);

    // Verify graceful shutdown awaits an in-flight publish
    let publishCompleted = false;
    const moduleRef = await Test.createTestingModule({
      imports: [
        OutboxModule.forRoot({
          store,
          autoStart: true,
          pollIntervalMs: 5_000,
          transport: {
            async publish() {
              await new Promise((r) => setTimeout(r, 40));
              publishCompleted = true;
            },
          },
        }),
      ],
    }).compile();

    await store.insert([{ id: 'msg-drain', topic: 'events.drain', payload: {} }]);
    const app = await moduleRef.init();
    await new Promise((r) => setTimeout(r, 10));
    await app.close();

    expect(publishCompleted).toBe(true);
  });
});
