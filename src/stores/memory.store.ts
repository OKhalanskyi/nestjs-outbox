import { randomUUID } from 'node:crypto';
import type {
  ClaimedOutboxRecord,
  EnqueueOutboxMessage,
  OutboxRecord,
  OutboxStore,
} from '../interfaces.js';

export interface TransactionalMemoryBuffer {
  staged: OutboxRecord[];
  commit(): void;
  rollback(): void;
}

export class MemoryOutboxStore implements OutboxStore<TransactionalMemoryBuffer> {
  private readonly records = new Map<string, OutboxRecord>();

  /**
   * Creates an in-memory transaction buffer for testing atomic commit/rollback
   * behavior without a database.
   */
  createTransaction(): TransactionalMemoryBuffer {
    const staged: OutboxRecord[] = [];
    let settled = false;
    return {
      staged,
      commit: () => {
        if (settled) return;
        settled = true;
        for (const record of staged) {
          this.records.set(record.id, this.cloneRecord(record));
        }
      },
      rollback: () => {
        settled = true;
        staged.length = 0;
      },
    };
  }

  async insert(
    messages: readonly EnqueueOutboxMessage[],
    tx?: TransactionalMemoryBuffer,
  ): Promise<OutboxRecord[]> {
    if (messages.length === 0) {
      return [];
    }

    const now = new Date();
    const created: OutboxRecord[] = messages.map((msg) => ({
      id: msg.id ?? randomUUID(),
      topic: msg.topic,
      partitionKey: msg.partitionKey ?? null,
      payload: structuredClone(msg.payload),
      headers: msg.headers ? { ...msg.headers } : {},
      status: 'pending',
      attempts: 0,
      availableAt: msg.availableAt ? new Date(msg.availableAt.getTime()) : now,
      lockedUntil: null,
      lockToken: null,
      lastError: null,
      createdAt: now,
      publishedAt: null,
    }));

    if (tx) {
      tx.staged.push(...created.map((r) => this.cloneRecord(r)));
    } else {
      for (const record of created) {
        this.records.set(record.id, this.cloneRecord(record));
      }
    }

    return created.map((r) => this.cloneRecord(r));
  }

  async claimBatch(
    batchSize: number,
    leaseTtlMs: number,
    now: Date = new Date(),
  ): Promise<ClaimedOutboxRecord[]> {
    const nowMs = now.getTime();
    const eligible = Array.from(this.records.values())
      .filter((r) => {
        if (r.status === 'pending') {
          return r.availableAt.getTime() <= nowMs;
        }
        if (r.status === 'processing') {
          return r.lockedUntil !== null && r.lockedUntil.getTime() <= nowMs;
        }
        return false;
      })
      .sort((a, b) => {
        const availDiff = a.availableAt.getTime() - b.availableAt.getTime();
        return availDiff !== 0
          ? availDiff
          : a.createdAt.getTime() - b.createdAt.getTime();
      })
      .slice(0, Math.max(0, batchSize));

    const lockToken = randomUUID();
    const lockedUntil = new Date(nowMs + leaseTtlMs);
    const claimed: ClaimedOutboxRecord[] = [];

    for (const record of eligible) {
      record.status = 'processing';
      record.lockToken = lockToken;
      record.lockedUntil = lockedUntil;
      claimed.push({
        ...this.cloneRecord(record),
        lockToken,
      });
    }

    return claimed;
  }

  async markPublished(
    id: string,
    lockToken: string,
    publishedAt: Date = new Date(),
  ): Promise<boolean> {
    const record = this.records.get(id);
    if (!record || record.status !== 'processing' || record.lockToken !== lockToken) {
      return false;
    }

    record.status = 'published';
    record.publishedAt = new Date(publishedAt.getTime());
    record.lockToken = null;
    record.lockedUntil = null;
    return true;
  }

  async markFailed(params: {
    id: string;
    lockToken: string;
    error: string;
    maxAttempts: number;
    nextAvailableAt: Date;
  }): Promise<'retry' | 'dead_letter' | 'stale_lease'> {
    const record = this.records.get(params.id);
    if (
      !record ||
      record.status !== 'processing' ||
      record.lockToken !== params.lockToken
    ) {
      return 'stale_lease';
    }

    record.attempts += 1;
    record.lastError = params.error;
    record.lockToken = null;
    record.lockedUntil = null;

    if (record.attempts >= params.maxAttempts) {
      record.status = 'dead_letter';
      return 'dead_letter';
    }

    record.status = 'pending';
    record.availableAt = new Date(params.nextAvailableAt.getTime());
    return 'retry';
  }

  async replayDeadLetters(
    ids: readonly string[],
    now: Date = new Date(),
  ): Promise<number> {
    let count = 0;
    for (const id of ids) {
      const record = this.records.get(id);
      if (record && record.status === 'dead_letter') {
        record.status = 'pending';
        record.attempts = 0;
        record.lastError = null;
        record.lockedUntil = null;
        record.lockToken = null;
        record.availableAt = new Date(now.getTime());
        count += 1;
      }
    }
    return count;
  }

  async prunePublished(olderThan: Date): Promise<number> {
    const cutoff = olderThan.getTime();
    let removed = 0;
    for (const [id, record] of this.records.entries()) {
      if (
        record.status === 'published' &&
        record.publishedAt !== null &&
        record.publishedAt.getTime() <= cutoff
      ) {
        this.records.delete(id);
        removed += 1;
      }
    }
    return removed;
  }

  /** Test helper returning cloned snapshots of all stored records. */
  snapshot(): OutboxRecord[] {
    return Array.from(this.records.values()).map((r) => this.cloneRecord(r));
  }

  private cloneRecord(record: OutboxRecord): OutboxRecord {
    return {
      ...record,
      payload: structuredClone(record.payload),
      headers: { ...record.headers },
      availableAt: new Date(record.availableAt.getTime()),
      lockedUntil: record.lockedUntil ? new Date(record.lockedUntil.getTime()) : null,
      createdAt: new Date(record.createdAt.getTime()),
      publishedAt: record.publishedAt ? new Date(record.publishedAt.getTime()) : null,
    };
  }
}
