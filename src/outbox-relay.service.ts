import {
  Inject,
  Injectable,
  type OnApplicationBootstrap,
  type OnApplicationShutdown,
} from '@nestjs/common';
import { computeRetryDelayMs } from './backoff.js';
import {
  DEFAULT_BATCH_SIZE,
  DEFAULT_LEASE_TTL_MS,
  DEFAULT_MAX_ATTEMPTS,
  DEFAULT_POLL_INTERVAL_MS,
  OUTBOX_OPTIONS,
  OUTBOX_STORE,
  OUTBOX_TRANSPORT,
} from './constants.js';
import type {
  ClaimedOutboxRecord,
  OutboxModuleOptions,
  OutboxStore,
  OutboxTickMetrics,
  OutboxTransport,
} from './interfaces.js';

@Injectable()
export class OutboxRelayService
  implements OnApplicationBootstrap, OnApplicationShutdown
{
  private running = false;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private inFlightTick: Promise<OutboxTickMetrics> | null = null;

  constructor(
    @Inject(OUTBOX_STORE)
    private readonly store: OutboxStore,
    @Inject(OUTBOX_TRANSPORT)
    private readonly transport: OutboxTransport,
    @Inject(OUTBOX_OPTIONS)
    private readonly options: OutboxModuleOptions,
  ) {}

  onApplicationBootstrap(): void {
    if (this.options.autoStart ?? true) {
      this.start();
    }
  }

  async onApplicationShutdown(): Promise<void> {
    await this.stop();
  }

  /** Starts the background polling loop if not already running. */
  start(): void {
    if (this.running) {
      return;
    }
    this.running = true;
    this.scheduleNext(0);
  }

  /**
   * Stops scheduling new poll cycles and awaits any in-flight batch so shutdown
   * never abandons half-published work mid-tick.
   */
  async stop(): Promise<void> {
    this.running = false;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    if (this.inFlightTick) {
      await this.inFlightTick.catch(() => undefined);
    }
  }

  /**
   * Claims and processes at most one batch immediately. Safe to call manually in
   * tests, serverless cron handlers, or right after committing a transaction.
   */
  async processBatch(now: Date = new Date()): Promise<OutboxTickMetrics> {
    if (this.inFlightTick) {
      return this.inFlightTick;
    }

    const run = this.executeBatch(now).finally(() => {
      this.inFlightTick = null;
    });
    this.inFlightTick = run;
    return run;
  }

  private scheduleNext(delayMs: number): void {
    if (!this.running) {
      return;
    }
    this.timer = setTimeout(() => {
      this.timer = null;
      void this.pollLoopIteration();
    }, delayMs);
    this.timer.unref?.();
  }

  private async pollLoopIteration(): Promise<void> {
    if (!this.running) {
      return;
    }

    const batchSize = this.options.batchSize ?? DEFAULT_BATCH_SIZE;
    const pollIntervalMs = this.options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;

    try {
      const metrics = await this.processBatch();
      // If a full batch was claimed, drain immediately without sleeping.
      const nextDelay = metrics.claimed >= batchSize ? 0 : pollIntervalMs;
      this.scheduleNext(nextDelay);
    } catch (error) {
      this.options.onError?.(error, { phase: 'poll' });
      this.scheduleNext(pollIntervalMs);
    }
  }

  private async executeBatch(now: Date): Promise<OutboxTickMetrics> {
    const batchSize = this.options.batchSize ?? DEFAULT_BATCH_SIZE;
    const leaseTtlMs = this.options.leaseTtlMs ?? DEFAULT_LEASE_TTL_MS;
    const maxAttempts = this.options.maxAttempts ?? DEFAULT_MAX_ATTEMPTS;

    const claimed = await this.store.claimBatch(batchSize, leaseTtlMs, now);
    const metrics: OutboxTickMetrics = {
      claimed: claimed.length,
      published: 0,
      retried: 0,
      deadLettered: 0,
      staleLeases: 0,
    };

    if (claimed.length === 0) {
      return metrics;
    }

    if (this.transport.publishBatch) {
      try {
        const result = await this.transport.publishBatch(claimed);
        const failedLookup = this.normalizeFailedMap(result?.failed);

        for (const record of claimed) {
          if (failedLookup.has(record.id)) {
            await this.recordFailure(
              record,
              failedLookup.get(record.id),
              maxAttempts,
              metrics,
            );
          } else {
            const marked = await this.store.markPublished(
              record.id,
              record.lockToken,
            );
            if (marked) {
              metrics.published += 1;
            } else {
              metrics.staleLeases += 1;
            }
          }
        }
      } catch (batchError) {
        for (const record of claimed) {
          await this.recordFailure(record, batchError, maxAttempts, metrics);
        }
      }

      return metrics;
    }

    for (const record of claimed) {
      try {
        await this.transport.publish(record);
        const marked = await this.store.markPublished(record.id, record.lockToken);
        if (marked) {
          metrics.published += 1;
        } else {
          metrics.staleLeases += 1;
        }
      } catch (error) {
        await this.recordFailure(record, error, maxAttempts, metrics);
      }
    }

    return metrics;
  }

  private normalizeFailedMap(
    failed?: ReadonlyMap<string, unknown> | Record<string, unknown>,
  ): Map<string, unknown> {
    if (!failed) {
      return new Map();
    }
    if (failed instanceof Map) {
      return new Map(failed);
    }
    return new Map(Object.entries(failed));
  }

  private async recordFailure(
    record: ClaimedOutboxRecord,
    error: unknown,
    maxAttempts: number,
    metrics: OutboxTickMetrics,
  ): Promise<void> {
    this.options.onError?.(error, { phase: 'publish', recordId: record.id });
    const nextAttempt = record.attempts + 1;
    const delayMs = computeRetryDelayMs(nextAttempt, this.options.backoff);
    const nextAvailableAt = new Date(Date.now() + delayMs);
    const errorMessage = error instanceof Error ? error.message : String(error);

    const outcome = await this.store.markFailed({
      id: record.id,
      lockToken: record.lockToken,
      error: errorMessage,
      maxAttempts,
      nextAvailableAt,
    });

    if (outcome === 'dead_letter') {
      metrics.deadLettered += 1;
    } else if (outcome === 'retry') {
      metrics.retried += 1;
    } else {
      metrics.staleLeases += 1;
    }
  }
}
