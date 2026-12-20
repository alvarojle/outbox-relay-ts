# outbox-relay-ts

[![npm version](https://img.shields.io/npm/v/outbox-relay-ts.svg)](https://www.npmjs.com/package/outbox-relay-ts)
[![CI](https://github.com/alvarojle/outbox-relay-ts/actions/workflows/ci.yml/badge.svg)](https://github.com/alvarojle/outbox-relay-ts/actions/workflows/ci.yml)
[![Node 20+](https://img.shields.io/badge/node-20+-339933.svg)](https://nodejs.org/)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.x-3178C6.svg)](https://www.typescriptlang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Zero-dependency **Transactional Outbox** relay engine written in strict TypeScript.  
Designed for reliable delivery of webhooks, WhatsApp/email notifications, payment callbacks, and cross-service events without pulling in heavy message brokers.

## Features

- **Zero runtime dependencies:** Ships clean ESM + `.d.ts` definitions targeting Node 20+.
- **Lease-based locking & crash recovery:** Automatically reclaims stuck `processing` rows when a worker dies mid-flight.
- **Idempotent enqueueing:** Prevents duplicate rows via optional `idempotencyKey`.
- **Exponential backoff with jitter:** Protects downstream APIs from thundering-herd retries.
- **Dead Letter Queue (DLQ):** Transitions messages to `dead_letter` after `maxAttempts` with the last error preserved.
- **Bounded concurrency & graceful shutdown:** `stop()` awaits in-flight handlers before exiting.
- **Storage-agnostic `OutboxStore` interface:** Includes `InMemoryOutboxStore` for tests and plugs cleanly into PostgreSQL (`FOR UPDATE SKIP LOCKED`), Prisma, TypeORM, or Drizzle.

## Installation

```bash
npm install outbox-relay-ts
```

## Quick Start

```ts
import { InMemoryOutboxStore, OutboxRelay } from 'outbox-relay-ts';

const store = new InMemoryOutboxStore({ defaultMaxAttempts: 5 });

await store.enqueue({
  topic: 'whatsapp.notify',
  payload: { phone: '+51999999999', template: 'order_confirmed' },
  idempotencyKey: 'order:42:confirmed',
});

const relay = new OutboxRelay({
  store,
  batchSize: 20,
  concurrency: 5,
  leaseMs: 30_000,
  pollIntervalMs: 1_000,
  backoff: { baseDelayMs: 1_000, factor: 2, maxDelayMs: 60_000, jitterRatio: 0.2 },
  hooks: {
    onDispatched: (rec) => console.log('Dispatched', rec.id, rec.topic),
    onRetry: (rec, err, nextAt) => console.warn('Retry scheduled', rec.id, err.message, nextAt),
    onDeadLetter: (rec, err) => console.error('Moved to DLQ', rec.id, err.message),
  },
  handler: async (record) => {
    // Call WhatsApp Cloud API, payment webhook, email provider, etc.
    await sendExternalNotification(record.topic, record.payload);
  },
});

relay.start();

process.on('SIGTERM', async () => {
  await relay.stop();
  process.exit(0);
});
```

## Implementing a PostgreSQL `OutboxStore`

For multi-replica production deployments, implement `OutboxStore.claimBatch` using PostgreSQL's `FOR UPDATE SKIP LOCKED`:

```sql
WITH next_batch AS (
  SELECT id
  FROM outbox_events
  WHERE status = 'pending'
    AND next_attempt_at <= $1
  ORDER BY next_attempt_at ASC, created_at ASC
  FOR UPDATE SKIP LOCKED
  LIMIT $2
)
UPDATE outbox_events
SET status = 'processing',
    attempts = attempts + 1,
    locked_by = $3,
    lease_until = $4,
    updated_at = $1
FROM next_batch
WHERE outbox_events.id = next_batch.id
RETURNING outbox_events.*;
```

## Development

```bash
npm install
npm run typecheck
npm run build
npm test
```

## License

MIT
