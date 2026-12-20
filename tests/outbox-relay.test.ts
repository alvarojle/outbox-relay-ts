import assert from 'node:assert/strict';
import test from 'node:test';
import { computeBackoffMs, InMemoryOutboxStore, OutboxRelay } from '../src/index.js';

test('computeBackoffMs applies exponential growth, capping, and jitter bounds', () => {
  assert.equal(computeBackoffMs(1, { baseDelayMs: 500, factor: 2, jitterRatio: 0 }), 500);
  assert.equal(computeBackoffMs(2, { baseDelayMs: 500, factor: 2, jitterRatio: 0 }), 1000);
  assert.equal(computeBackoffMs(4, { baseDelayMs: 500, factor: 2, maxDelayMs: 2500, jitterRatio: 0 }), 2500);

  const minJitter = computeBackoffMs(1, {
    baseDelayMs: 1000,
    jitterRatio: 0.2,
    random: () => 0,
  });
  const maxJitter = computeBackoffMs(1, {
    baseDelayMs: 1000,
    jitterRatio: 0.2,
    random: () => 1,
  });
  assert.equal(minJitter, 800);
  assert.equal(maxJitter, 1200);
});

test('InMemoryOutboxStore deduplicates enqueued messages by idempotencyKey', async () => {
  const store = new InMemoryOutboxStore();
  const first = await store.enqueue({
    topic: 'whatsapp.send',
    payload: { to: '+51999999999', text: 'Hello' },
    idempotencyKey: 'msg-1',
  });
  const second = await store.enqueue({
    topic: 'whatsapp.send',
    payload: { to: '+51999999999', text: 'Hello' },
    idempotencyKey: 'msg-1',
  });

  assert.equal(first.deduplicated, false);
  assert.equal(second.deduplicated, true);
  assert.equal(first.record.id, second.record.id);
});

test('OutboxRelay retries with backoff and succeeds on later attempt', async () => {
  let now = 10_000;
  const clock = () => now;
  const store = new InMemoryOutboxStore({ defaultMaxAttempts: 3, now: clock });
  const { record } = await store.enqueue({
    topic: 'payment.sync',
    payload: { paymentId: 'pay_123' },
  });

  let callCount = 0;
  const retries: number[] = [];
  const dispatched: string[] = [];

  const relay = new OutboxRelay({
    store,
    now: clock,
    backoff: { baseDelayMs: 1_000, factor: 2, jitterRatio: 0 },
    hooks: {
      onRetry: (_rec, _err, nextAttemptAt) => {
        retries.push(nextAttemptAt);
      },
      onDispatched: (rec) => {
        dispatched.push(rec.id);
      },
    },
    handler: async () => {
      callCount += 1;
      if (callCount < 2) {
        throw new Error('upstream 503');
      }
    },
  });

  const poll1 = await relay.pollOnce();
  assert.equal(poll1.claimed, 1);
  assert.equal(poll1.retried, 1);
  assert.equal(poll1.dispatched, 0);
  assert.deepEqual(retries, [11_000]);

  // Not due yet
  now = 10_500;
  const pollTooEarly = await relay.pollOnce();
  assert.equal(pollTooEarly.claimed, 0);

  // Due now -> succeeds on attempt 2
  now = 11_000;
  const poll2 = await relay.pollOnce();
  assert.equal(poll2.claimed, 1);
  assert.equal(poll2.dispatched, 1);
  assert.deepEqual(dispatched, [record.id]);

  const saved = await store.getById(record.id);
  assert.equal(saved?.status, 'dispatched');
  assert.equal(saved?.attempts, 2);
});

test('OutboxRelay moves permanently failing messages to dead_letter after maxAttempts', async () => {
  let now = 1_000;
  const clock = () => now;
  const store = new InMemoryOutboxStore({ now: clock });
  const { record } = await store.enqueue({
    topic: 'webhook.deliver',
    payload: { url: 'https://example.test/hook' },
    maxAttempts: 2,
  });

  const deadLetters: string[] = [];
  const relay = new OutboxRelay({
    store,
    now: clock,
    backoff: { baseDelayMs: 500, jitterRatio: 0 },
    hooks: {
      onDeadLetter: (rec) => {
        deadLetters.push(rec.id);
      },
    },
    handler: async () => {
      throw new Error('HTTP 500 Permanent Failure');
    },
  });

  const p1 = await relay.pollOnce();
  assert.equal(p1.retried, 1);

  now = 2_000;
  const p2 = await relay.pollOnce();
  assert.equal(p2.deadLettered, 1);
  assert.deepEqual(deadLetters, [record.id]);

  const saved = await store.getById(record.id);
  assert.equal(saved?.status, 'dead_letter');
  assert.equal(saved?.lastError, 'HTTP 500 Permanent Failure');
});

test('OutboxRelay reclaims expired leases left behind by crashed workers', async () => {
  let now = 5_000;
  const clock = () => now;
  const store = new InMemoryOutboxStore({ now: clock });
  await store.enqueue({ topic: 'email.send', payload: { to: 'user@test.dev' } });

  // Simulate another worker claiming the record and crashing before finishing
  const stuck = await store.claimBatch({
    workerId: 'crashed-worker',
    limit: 10,
    leaseMs: 1_000,
    now,
  });
  assert.equal(stuck.length, 1);
  assert.equal(stuck[0]?.status, 'processing');

  // Advance clock past leaseUntil (6_000)
  now = 6_500;
  const processed: string[] = [];
  const relay = new OutboxRelay({
    store,
    now: clock,
    workerId: 'healthy-worker',
    handler: async (rec) => {
      processed.push(rec.id);
    },
  });

  const result = await relay.pollOnce();
  assert.equal(result.reclaimed, 1);
  assert.equal(result.dispatched, 1);
  assert.equal(processed.length, 1);
});

test('OutboxRelay start and stop waits for in-flight handlers (graceful shutdown)', async () => {
  const store = new InMemoryOutboxStore();
  await store.enqueue({ topic: 'job.run', payload: { n: 1 } });

  let finished = false;
  const relay = new OutboxRelay({
    store,
    pollIntervalMs: 25,
    handler: async () => {
      await new Promise((r) => setTimeout(r, 80));
      finished = true;
    },
  });

  relay.start();
  await new Promise((r) => setTimeout(r, 20));
  await relay.stop();

  assert.equal(relay.isRunning, false);
  assert.equal(finished, true);
  const done = await store.listByStatus('dispatched');
  assert.equal(done.length, 1);
});
