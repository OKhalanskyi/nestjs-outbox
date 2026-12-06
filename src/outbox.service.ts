import { Inject, Injectable } from '@nestjs/common';
import { OUTBOX_STORE } from './constants.js';
import type {
  EnqueueOutboxMessage,
  OutboxRecord,
  OutboxStore,
} from './interfaces.js';

@Injectable()
export class OutboxService<TTx = unknown> {
  constructor(
    @Inject(OUTBOX_STORE)
    private readonly store: OutboxStore<TTx>,
  ) {}

  /**
   * Enqueues a single outbox message. Pass `tx` to persist inside the caller's
   * open database transaction alongside domain writes.
   */
  async enqueue<TPayload = unknown>(
    message: EnqueueOutboxMessage<TPayload>,
    tx?: TTx,
  ): Promise<OutboxRecord<TPayload>> {
    const [created] = await this.store.insert([message], tx);
    if (!created) {
      throw new Error('OutboxStore.insert returned no record for enqueued message');
    }
    return created as OutboxRecord<TPayload>;
  }

  /**
   * Enqueues multiple outbox messages in a single multi-row `INSERT`.
   */
  async enqueueBatch<TPayload = unknown>(
    messages: readonly EnqueueOutboxMessage<TPayload>[],
    tx?: TTx,
  ): Promise<OutboxRecord<TPayload>[]> {
    if (messages.length === 0) {
      return [];
    }
    const created = await this.store.insert(messages, tx);
    return created as OutboxRecord<TPayload>[];
  }

  /**
   * Resets `dead_letter` messages back to `pending` (`attempts = 0`) so the
   * relay worker attempts delivery again.
   */
  async replayDeadLetters(
    ids: readonly string[],
    now: Date = new Date(),
  ): Promise<number> {
    if (!this.store.replayDeadLetters) {
      throw new Error('Configured OutboxStore does not implement replayDeadLetters()');
    }
    return this.store.replayDeadLetters(ids, now);
  }

  /**
   * Deletes `published` messages older than `olderThan` and returns the count removed.
   */
  async prunePublished(olderThan: Date): Promise<number> {
    if (!this.store.prunePublished) {
      throw new Error('Configured OutboxStore does not implement prunePublished()');
    }
    return this.store.prunePublished(olderThan);
  }
}
