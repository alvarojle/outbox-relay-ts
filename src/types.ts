export type OutboxStatus = 'pending' | 'processing' | 'dispatched' | 'dead_letter';

export interface OutboxRecord<TPayload = unknown> {
  id: string;
  topic: string;
  payload: TPayload;
  idempotencyKey?: string;
  status: OutboxStatus;
  attempts: number;
  maxAttempts: number;
  nextAttemptAt: number;
  leaseUntil?: number;
  lockedBy?: string;
  lastError?: string;
  createdAt: number;
  updatedAt: number;
  dispatchedAt?: number;
}

export interface EnqueueInput<TPayload = unknown> {
  topic: string;
  payload: TPayload;
  idempotencyKey?: string;
  maxAttempts?: number;
  delayMs?: number;
}

export interface EnqueueResult<TPayload = unknown> {
  record: OutboxRecord<TPayload>;
  deduplicated: boolean;
}

export interface OutboxStore {
  enqueue<TPayload = unknown>(input: EnqueueInput<TPayload>): Promise<EnqueueResult<TPayload>>;
  claimBatch(params: {
    workerId: string;
    limit: number;
    leaseMs: number;
    now: number;
  }): Promise<OutboxRecord[]>;
  markDispatched(id: string, now: number): Promise<void>;
  scheduleRetry(params: {
    id: string;
    nextAttemptAt: number;
    error: string;
    now: number;
  }): Promise<void>;
  markDeadLetter(params: { id: string; error: string; now: number }): Promise<void>;
  reclaimExpiredLeases(now: number): Promise<number>;
  getById(id: string): Promise<OutboxRecord | undefined>;
  listByStatus(status: OutboxStatus): Promise<OutboxRecord[]>;
}

export interface BackoffOptions {
  baseDelayMs?: number;
  factor?: number;
  maxDelayMs?: number;
  jitterRatio?: number;
  random?: () => number;
}

export interface RelayHooks {
  onDispatched?: (record: OutboxRecord) => void | Promise<void>;
  onRetry?: (record: OutboxRecord, error: Error, nextAttemptAt: number) => void | Promise<void>;
  onDeadLetter?: (record: OutboxRecord, error: Error) => void | Promise<void>;
  onLeasesReclaimed?: (count: number) => void | Promise<void>;
}

export type OutboxHandler<TPayload = unknown> = (
  record: OutboxRecord<TPayload>
) => Promise<void> | void;

export interface OutboxRelayOptions {
  store: OutboxStore;
  handler: OutboxHandler;
  workerId?: string;
  batchSize?: number;
  concurrency?: number;
  leaseMs?: number;
  pollIntervalMs?: number;
  backoff?: BackoffOptions;
  hooks?: RelayHooks;
  now?: () => number;
}

export interface PollResult {
  reclaimed: number;
  claimed: number;
  dispatched: number;
  retried: number;
  deadLettered: number;
}
