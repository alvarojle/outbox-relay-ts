import { randomUUID } from 'node:crypto';
import type {
  EnqueueInput,
  EnqueueResult,
  OutboxRecord,
  OutboxStatus,
  OutboxStore,
} from './types.js';

export interface InMemoryOutboxStoreOptions {
  defaultMaxAttempts?: number;
  now?: () => number;
}

/**
 * Zero-dependency in-memory OutboxStore ideal for unit tests and local prototyping.
 */
export class InMemoryOutboxStore implements OutboxStore {
  private readonly records = new Map<string, OutboxRecord>();
  private readonly idempotencyIndex = new Map<string, string>();
  private readonly defaultMaxAttempts: number;
  private readonly clock: () => number;

  constructor(options: InMemoryOutboxStoreOptions = {}) {
    this.defaultMaxAttempts = Math.max(1, options.defaultMaxAttempts ?? 5);
    this.clock = options.now ?? (() => Date.now());
  }

  async enqueue<TPayload = unknown>(
    input: EnqueueInput<TPayload>
  ): Promise<EnqueueResult<TPayload>> {
    if (input.idempotencyKey) {
      const existingId = this.idempotencyIndex.get(input.idempotencyKey);
      if (existingId) {
        const existing = this.records.get(existingId);
        if (existing) {
          return { record: this.clone(existing) as OutboxRecord<TPayload>, deduplicated: true };
        }
      }
    }

    const now = this.clock();
    const record: OutboxRecord<TPayload> = {
      id: randomUUID(),
      topic: input.topic,
      payload: input.payload,
      idempotencyKey: input.idempotencyKey,
      status: 'pending',
      attempts: 0,
      maxAttempts: Math.max(1, input.maxAttempts ?? this.defaultMaxAttempts),
      nextAttemptAt: now + Math.max(0, input.delayMs ?? 0),
      createdAt: now,
      updatedAt: now,
    };

    this.records.set(record.id, record);
    if (record.idempotencyKey) {
      this.idempotencyIndex.set(record.idempotencyKey, record.id);
    }

    return { record: this.clone(record), deduplicated: false };
  }

  async claimBatch(params: {
    workerId: string;
    limit: number;
    leaseMs: number;
    now: number;
  }): Promise<OutboxRecord[]> {
    const due = Array.from(this.records.values())
      .filter((r) => r.status === 'pending' && r.nextAttemptAt <= params.now)
      .sort((a, b) => a.nextAttemptAt - b.nextAttemptAt || a.createdAt - b.createdAt)
      .slice(0, Math.max(1, params.limit));

    const claimed: OutboxRecord[] = [];
    for (const record of due) {
      record.status = 'processing';
      record.attempts += 1;
      record.lockedBy = params.workerId;
      record.leaseUntil = params.now + Math.max(1, params.leaseMs);
      record.updatedAt = params.now;
      claimed.push(this.clone(record));
    }

    return claimed;
  }

  async markDispatched(id: string, now: number): Promise<void> {
    const record = this.records.get(id);
    if (!record) return;
    record.status = 'dispatched';
    record.lockedBy = undefined;
    record.leaseUntil = undefined;
    record.dispatchedAt = now;
    record.updatedAt = now;
  }

  async scheduleRetry(params: {
    id: string;
    nextAttemptAt: number;
    error: string;
    now: number;
  }): Promise<void> {
    const record = this.records.get(params.id);
    if (!record) return;
    record.status = 'pending';
    record.lockedBy = undefined;
    record.leaseUntil = undefined;
    record.nextAttemptAt = params.nextAttemptAt;
    record.lastError = params.error;
    record.updatedAt = params.now;
  }

  async markDeadLetter(params: { id: string; error: string; now: number }): Promise<void> {
    const record = this.records.get(params.id);
    if (!record) return;
    record.status = 'dead_letter';
    record.lockedBy = undefined;
    record.leaseUntil = undefined;
    record.lastError = params.error;
    record.updatedAt = params.now;
  }

  async reclaimExpiredLeases(now: number): Promise<number> {
    let reclaimed = 0;
    for (const record of this.records.values()) {
      if (
        record.status === 'processing' &&
        record.leaseUntil !== undefined &&
        record.leaseUntil <= now
      ) {
        if (record.attempts >= record.maxAttempts) {
          record.status = 'dead_letter';
          record.lastError = record.lastError ?? 'Lease expired after reaching max attempts';
        } else {
          record.status = 'pending';
          record.nextAttemptAt = now;
        }
        record.lockedBy = undefined;
        record.leaseUntil = undefined;
        record.updatedAt = now;
        reclaimed += 1;
      }
    }
    return reclaimed;
  }

  async getById(id: string): Promise<OutboxRecord | undefined> {
    const record = this.records.get(id);
    return record ? this.clone(record) : undefined;
  }

  async listByStatus(status: OutboxStatus): Promise<OutboxRecord[]> {
    return Array.from(this.records.values())
      .filter((r) => r.status === status)
      .map((r) => this.clone(r));
  }

  private clone<T>(record: OutboxRecord<T>): OutboxRecord<T> {
    return { ...record };
  }
}
