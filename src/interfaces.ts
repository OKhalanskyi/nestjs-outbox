import type { InjectionToken, ModuleMetadata, OptionalFactoryDependency } from '@nestjs/common';

export type OutboxStatus = 'pending' | 'processing' | 'published' | 'dead_letter';

export interface EnqueueOutboxMessage<TPayload = unknown> {
  /** Optional caller-supplied idempotency / message UUID (auto-generated when omitted). */
  id?: string;
  /** Logical event topic / subject / queue routing name, e.g. `"billing.invoice.paid"`. */
  topic: string;
  /** Optional partition / ordering / aggregate key, e.g. `"order_123"`. */
  partitionKey?: string;
  /** JSON-serializable event payload. */
  payload: TPayload;
  /** Optional string metadata headers propagated to the broker. */
  headers?: Record<string, string>;
  /** Optional future timestamp for delayed delivery (defaults to now). */
  availableAt?: Date;
}

export interface OutboxRecord<TPayload = unknown> {
  id: string;
  topic: string;
  partitionKey: string | null;
  payload: TPayload;
  headers: Record<string, string>;
  status: OutboxStatus;
  attempts: number;
  availableAt: Date;
  lockedUntil: Date | null;
  lockToken: string | null;
  lastError: string | null;
  createdAt: Date;
  publishedAt: Date | null;
}

export interface ClaimedOutboxRecord<TPayload = unknown> extends OutboxRecord<TPayload> {
  lockToken: string;
}

/**
 * Structural SQL query interface satisfied natively by `pg.Pool`, `pg.Client`,
 * `pg.PoolClient` (inside `BEGIN ... COMMIT`), and `createPrismaQueryable(tx)`.
 */
export interface SqlQueryable {
  query<TRow = Record<string, unknown>>(
    sql: string,
    params?: readonly unknown[],
  ): Promise<{ rows: TRow[] }>;
}

export interface OutboxStore<TTx = unknown> {
  /**
   * Inserts one or more messages into the outbox table. Pass the active
   * transaction client (`tx`) so rows commit atomically alongside domain writes.
   */
  insert(
    messages: readonly EnqueueOutboxMessage[],
    tx?: TTx,
  ): Promise<OutboxRecord[]>;

  /**
   * Atomically claims up to `batchSize` eligible messages (`status = 'pending'`
   * or expired `processing` leases) with `FOR UPDATE SKIP LOCKED` semantics and
   * stamps a fresh `lockToken` + `lockedUntil` fence.
   */
  claimBatch(
    batchSize: number,
    leaseTtlMs: number,
    now?: Date,
  ): Promise<ClaimedOutboxRecord[]>;

  /**
   * Marks a claimed message as `published` only if `lockToken` still matches.
   * Returns `true` when updated, `false` if the lease was lost.
   */
  markPublished(
    id: string,
    lockToken: string,
    publishedAt?: Date,
  ): Promise<boolean>;

  /**
   * Records a failed delivery attempt guarded by `lockToken`. When
   * `nextAttemptCount >= maxAttempts`, transitions the row to `dead_letter`;
   * otherwise schedules `availableAt = nextAvailableAt` with `status = 'pending'`.
   */
  markFailed(params: {
    id: string;
    lockToken: string;
    error: string;
    maxAttempts: number;
    nextAvailableAt: Date;
  }): Promise<'retry' | 'dead_letter' | 'stale_lease'>;

  /**
   * Optional: resets specified `dead_letter` message IDs back to `pending`
   * (`attempts = 0`, `last_error = null`) for redelivery.
   */
  replayDeadLetters?(ids: readonly string[], now?: Date): Promise<number>;

  /**
   * Optional: deletes historical `published` messages older than `olderThan`
   * and returns the count of deleted rows.
   */
  prunePublished?(olderThan: Date): Promise<number>;
}

export interface BatchPublishResult {
  /**
   * Map or record of message `id` -> failure reason for partial batch failures
   * (e.g. AWS SQS `SendMessageBatchResult.Failed`). Any claimed record not
   * listed in `failed` is marked `published`.
   */
  failed?: ReadonlyMap<string, unknown> | Record<string, unknown>;
}

export interface OutboxTransport {
  /**
   * Publishes a single claimed outbox message to the external broker.
   */
  publish(record: ClaimedOutboxRecord): Promise<void>;

  /**
   * Optional high-throughput batch publisher (e.g. SQS `SendMessageBatch` or
   * Kafka `sendBatch`). When provided, `OutboxRelayService` invokes
   * `publishBatch(claimed)` once per tick instead of calling `publish` per row.
   */
  publishBatch?(
    records: readonly ClaimedOutboxRecord[],
  ): Promise<void | BatchPublishResult>;
}

export interface OutboxTickMetrics {
  claimed: number;
  published: number;
  retried: number;
  deadLettered: number;
  staleLeases: number;
}

export interface RetryBackoffOptions {
  /** Initial retry delay after attempt #1 fails. Default: `1000` (1s). */
  baseDelayMs?: number;
  /** Maximum capped delay between retries. Default: `300000` (5m). */
  maxDelayMs?: number;
  /** Apply full jitter (`0.5x`–`1.0x`) to avoid retry storms. Default: `true`. */
  jitter?: boolean;
}

export interface OutboxModuleOptions {
  /** Backing persistence store (`PostgresOutboxStore`, `MemoryOutboxStore`, or custom). */
  store: OutboxStore<any>;
  /** Broker transport adapter invoked by the background relay. */
  transport: OutboxTransport;
  /** Start background polling automatically on `onApplicationBootstrap`. Default: `true`. */
  autoStart?: boolean;
  /** Maximum rows claimed per `FOR UPDATE SKIP LOCKED` poll query. Default: `50`. */
  batchSize?: number;
  /** Poll interval when the previous tick was idle or partially full. Default: `1000` ms. */
  pollIntervalMs?: number;
  /** Visibility lease duration while a worker is publishing a claimed batch. Default: `30000` ms. */
  leaseTtlMs?: number;
  /** Maximum delivery attempts before moving a message to `dead_letter`. Default: `8`. */
  maxAttempts?: number;
  /** Exponential backoff settings for failed publish attempts. */
  backoff?: RetryBackoffOptions;
  /** Optional observer hook invoked when an individual publish or poll cycle errors. */
  onError?: (error: unknown, context: { phase: 'poll' | 'publish'; recordId?: string }) => void;
  /** Register `OutboxModule` globally across the NestJS app. Default: `true`. */
  isGlobal?: boolean;
}

export interface OutboxModuleAsyncOptions extends Pick<ModuleMetadata, 'imports'> {
  isGlobal?: boolean;
  inject?: Array<InjectionToken | OptionalFactoryDependency>;
  useFactory: (...args: any[]) => Promise<OutboxModuleOptions> | OutboxModuleOptions;
}
