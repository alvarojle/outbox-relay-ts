import { randomUUID } from 'node:crypto';
import { computeBackoffMs } from './backoff.js';
import type {
  BackoffOptions,
  OutboxHandler,
  OutboxRecord,
  OutboxRelayOptions,
  OutboxStore,
  PollResult,
  RelayHooks,
} from './types.js';

function normalizeError(err: unknown): Error {
  if (err instanceof Error) return err;
  return new Error(typeof err === 'string' ? err : JSON.stringify(err));
}

/**
 * Polling worker engine for the Transactional Outbox pattern.
 * Handles lease reclamation, bounded concurrency, exponential backoff retries,
 * Dead Letter Queue transitions, and graceful shutdown.
 */
export class OutboxRelay {
  private readonly store: OutboxStore;
  private readonly handler: OutboxHandler;
  private readonly workerId: string;
  private readonly batchSize: number;
  private readonly concurrency: number;
  private readonly leaseMs: number;
  private readonly pollIntervalMs: number;
  private readonly backoff: BackoffOptions;
  private readonly hooks: RelayHooks;
  private readonly clock: () => number;

  private running = false;
  private timer: ReturnType<typeof setTimeout> | undefined;
  private activePoll: Promise<PollResult> | undefined;

  constructor(options: OutboxRelayOptions) {
    this.store = options.store;
    this.handler = options.handler;
    this.workerId = options.workerId ?? `worker-${randomUUID().slice(0, 8)}`;
    this.batchSize = Math.max(1, options.batchSize ?? 20);
    this.concurrency = Math.max(1, options.concurrency ?? 5);
    this.leaseMs = Math.max(100, options.leaseMs ?? 30_000);
    this.pollIntervalMs = Math.max(10, options.pollIntervalMs ?? 1_000);
    this.backoff = options.backoff ?? {};
    this.hooks = options.hooks ?? {};
    this.clock = options.now ?? (() => Date.now());
  }

  get isRunning(): boolean {
    return this.running;
  }

  /**
   * Run a single reclaim + claim + dispatch cycle.
   */
  async pollOnce(): Promise<PollResult> {
    const now = this.clock();
    const reclaimed = await this.store.reclaimExpiredLeases(now);
    if (reclaimed > 0 && this.hooks.onLeasesReclaimed) {
      await this.hooks.onLeasesReclaimed(reclaimed);
    }

    const batch = await this.store.claimBatch({
      workerId: this.workerId,
      limit: this.batchSize,
      leaseMs: this.leaseMs,
      now,
    });

    const result: PollResult = {
      reclaimed,
      claimed: batch.length,
      dispatched: 0,
      retried: 0,
      deadLettered: 0,
    };

    if (batch.length === 0) {
      return result;
    }

    const queue = [...batch];
    const workerCount = Math.min(this.concurrency, queue.length);

    const processNext = async (): Promise<void> => {
      while (queue.length > 0) {
        const record = queue.shift();
        if (!record) return;
        const outcome = await this.processRecord(record);
        if (outcome === 'dispatched') result.dispatched += 1;
        else if (outcome === 'retried') result.retried += 1;
        else result.deadLettered += 1;
      }
    };

    await Promise.all(Array.from({ length: workerCount }, () => processNext()));
    return result;
  }

  /**
   * Start background polling loop. Safe to call multiple times (no-op if already running).
   */
  start(): void {
    if (this.running) return;
    this.running = true;
    this.scheduleNextTick(0);
  }

  /**
   * Stop scheduling new polls and wait for any in-flight batch to finish cleanly.
   */
  async stop(): Promise<void> {
    this.running = false;
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
    if (this.activePoll) {
      await this.activePoll;
    }
  }

  private scheduleNextTick(delayMs: number): void {
    if (!this.running) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      if (!this.running) return;
      const run = this.pollOnce();
      this.activePoll = run;
      run
        .catch(() => {
          // Swallow unhandled loop errors; store/handler errors are captured per record
        })
        .finally(() => {
          this.activePoll = undefined;
          if (this.running) {
            this.scheduleNextTick(this.pollIntervalMs);
          }
        });
    }, delayMs);
  }

  private async processRecord(
    record: OutboxRecord
  ): Promise<'dispatched' | 'retried' | 'dead_lettered'> {
    try {
      await this.handler(record);
      const now = this.clock();
      await this.store.markDispatched(record.id, now);
      if (this.hooks.onDispatched) {
        await this.hooks.onDispatched(record);
      }
      return 'dispatched';
    } catch (err) {
      const error = normalizeError(err);
      const now = this.clock();
      if (record.attempts >= record.maxAttempts) {
        await this.store.markDeadLetter({ id: record.id, error: error.message, now });
        if (this.hooks.onDeadLetter) {
          await this.hooks.onDeadLetter(record, error);
        }
        return 'dead_lettered';
      }

      const delayMs = computeBackoffMs(record.attempts, this.backoff);
      const nextAttemptAt = now + delayMs;
      await this.store.scheduleRetry({
        id: record.id,
        nextAttemptAt,
        error: error.message,
        now,
      });
      if (this.hooks.onRetry) {
        await this.hooks.onRetry(record, error, nextAttemptAt);
      }
      return 'retried';
    }
  }
}
