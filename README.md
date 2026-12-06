# nestjs-outbox

[![npm version](https://img.shields.io/npm/v/@okhalanskyi/nestjs-outbox.svg)](https://www.npmjs.com/package/@okhalanskyi/nestjs-outbox)
[![CI](https://github.com/OKhalanskyi/nestjs-outbox/actions/workflows/ci.yml/badge.svg)](https://github.com/OKhalanskyi/nestjs-outbox/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)

Transactional Outbox module for NestJS and PostgreSQL — atomically persist domain events inside your database transaction and relay them to SQS, NATS JetStream, Kafka, or RabbitMQ with `FOR UPDATE SKIP LOCKED` batch polling, lease fencing, exponential backoff, and dead-lettering.

## Why

Publishing directly to a message broker inside a database transaction risks ghost events (if the DB rolls back after broker publish) or lost events (if the process crashes after DB commit). `nestjs-outbox` closes the dual-write gap without coupling your codebase to a single ORM or message broker:

- **Atomic `FOR UPDATE SKIP LOCKED` batch claim** — Multiple horizontal worker replicas poll concurrently without blocking each other or double-claiming due messages.
- **Crash-safe visibility leases + `lockToken` fencing** — Expired `processing` leases are reclaimed automatically if a pod dies mid-publish, while stale `lockToken` checks prevent zombie workers from overwriting reclaimed rows.
- **Bounded retries + dead-lettering** — Failed broker publishes schedule capped exponential backoff with jitter up to `maxAttempts`, then transition cleanly to `status = 'dead_letter'` with `lastError` preserved.
- **Zero ORM or broker lock-in** — Works directly with `pg` (`Pool` / `PoolClient`), Prisma interactive transactions (`createPrismaQueryable(tx)`), Kysely, or custom stores, and any `OutboxTransport` implementation.
- **Graceful shutdown** — Implements `OnApplicationShutdown` and awaits any in-flight batch before NestJS closes database connections.

## Installation

```bash
npm install @okhalanskyi/nestjs-outbox
```

## Database Schema (PostgreSQL)

Run the generated DDL in a migration (supports `table` or multi-schema `schema.table` names and creates a partial index excluding historical `published` / `dead_letter` rows):

```ts
import { buildOutboxTableSql } from '@okhalanskyi/nestjs-outbox';

console.log(buildOutboxTableSql('outbox_messages'));
```

```sql
CREATE TABLE IF NOT EXISTS "outbox_messages" (
  id UUID PRIMARY KEY,
  topic TEXT NOT NULL,
  partition_key TEXT,
  payload JSONB NOT NULL,
  headers JSONB NOT NULL DEFAULT '{}'::jsonb,
  status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  locked_until TIMESTAMPTZ,
  lock_token TEXT,
  last_error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS "idx_outbox_messages_relay_due"
  ON "outbox_messages" (available_at ASC, created_at ASC)
  WHERE status IN ('pending', 'processing');
```

## Quick Start

### 1. Register `OutboxModule`

```ts
import { Module } from '@nestjs/common';
import { Pool } from 'pg';
import {
  OutboxModule,
  PostgresOutboxStore,
  type ClaimedOutboxRecord,
} from '@okhalanskyi/nestjs-outbox';

@Module({
  imports: [
    OutboxModule.forRootAsync({
      inject: [Pool, JetStreamPublisher],
      useFactory: (pool: Pool, jetstream: JetStreamPublisher) => ({
        store: new PostgresOutboxStore({ db: pool, tableName: 'outbox_messages' }),
        transport: {
          publish: async (record: ClaimedOutboxRecord) => {
            await jetstream.publish(record.topic, JSON.stringify(record.payload), {
              msgID: record.id, // broker-side deduplication key
              headers: record.headers,
            });
          },
        },
        batchSize: 50,
        pollIntervalMs: 1_000,
        leaseTtlMs: 30_000,
        maxAttempts: 8,
      }),
    }),
  ],
})
export class AppModule {}
```

### 2. Enqueue inside a Database Transaction

#### With `pg` (`PoolClient`)

```ts
const client = await this.pool.connect();
try {
  await client.query('BEGIN');
  await client.query('INSERT INTO orders (id, total) VALUES ($1, $2)', [orderId, total]);

  await this.outbox.enqueue(
    {
      topic: 'orders.created',
      partitionKey: orderId,
      payload: { orderId, total },
      headers: { 'x-trace-id': traceId },
    },
    client,
  );

  await client.query('COMMIT');
} catch (err) {
  await client.query('ROLLBACK');
  throw err;
} finally {
  client.release();
}
```

#### With Prisma Interactive Transactions

```ts
import { createPrismaQueryable } from '@okhalanskyi/nestjs-outbox';

await this.prisma.$transaction(async (tx) => {
  const invoice = await tx.invoice.create({ data: dto });

  await this.outbox.enqueue(
    {
      topic: 'billing.invoice.created',
      partitionKey: invoice.id,
      payload: { invoiceId: invoice.id, customerId: invoice.customerId },
    },
    createPrismaQueryable(tx),
  );
});
```

## Message Lifecycle

| State | Meaning |
| :--- | :--- |
| `pending` | Committed and waiting for `available_at <= NOW()` |
| `processing` | Claimed by a relay worker until `locked_until` guarded by `lock_token` |
| `published` | Acknowledged by `OutboxTransport.publish` (`published_at` recorded) |
| `dead_letter` | Reached `maxAttempts`; excluded from polling with `last_error` retained for inspection |

## Batch Publishing, Dead-Letter Replay & Pruning

- **High-throughput batching (`publishBatch`)**: Implement `transport.publishBatch(records)` (for example with AWS SQS `SendMessageBatch` or Kafka `sendBatch`). Return `{ failed: { [recordId]: error } }` to retry failed entries individually while marking succeeded entries `published`.
- **Dead-letter replay**: Call `await outbox.replayDeadLetters([id1, id2])` to reset `dead_letter` rows back to `pending` (`attempts = 0`).
- **Retention cleanup**: Schedule `await outbox.prunePublished(olderThanDate)` to remove historical `published` rows.

## Testing with `MemoryOutboxStore`

For fast unit and integration tests without PostgreSQL, swap in `MemoryOutboxStore` and drive delivery deterministically with `OutboxRelayService.processBatch()`:

```ts
const store = new MemoryOutboxStore();
// Supports simulated transactional commit/rollback via store.createTransaction()
```

## Related Packages (NestJS Reliability Suite)

- [`@okhalanskyi/nestjs-idempotency`](https://github.com/OKhalanskyi/nestjs-idempotency) — **Inbound HTTP layer:** Atomic `Idempotency-Key` request deduplication & response replay for Express and Fastify (Redis & PostgreSQL).
- [`@okhalanskyi/nestjs-outbox`](https://github.com/OKhalanskyi/nestjs-outbox) — **Producer layer:** Transactional Outbox for NestJS & PostgreSQL (`FOR UPDATE SKIP LOCKED` relay, batch publishing, backoff & dead-lettering).
- [`@okhalanskyi/nestjs-inbox`](https://github.com/OKhalanskyi/nestjs-inbox) — **Consumer layer:** Transactional Inbox & idempotent message consumer (`@IdempotentConsumer()`) for SQS, NATS JetStream, Kafka, and webhooks.

## License

[MIT](./LICENSE)
