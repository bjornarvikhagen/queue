# queue

`queue` is a Bun-native, type-safe background jobs library for app-embedded
Postgres queues.

It is intentionally narrow:

- Bun-first
- Postgres-first
- typed payloads
- app-embedded workers
- no broker abstraction layer

## Positioning

This project is strongest when you want:

- one queue library inside a Bun app
- Postgres as the operational backend
- a small API with explicit semantics
- a built-in test harness for workers and jobs

It is not trying to be a universal queue abstraction for every backend or every
workload shape.

## Install

```bash
bun install
```

## Quick Start

```ts
import { createQueue, type JobPayloadMap } from "queue";

type Jobs = {
  "email.send": {
    to: string;
    subject: string;
  };
  "image.resize": {
    assetId: string;
    width: number;
  };
};

const queue = createQueue<Jobs>({
  name: "app",
  url: process.env.DATABASE_URL,
  defaults: {
    leaseMs: 30_000,
    maxAttempts: 5,
    retry: {
      type: "exponential",
      delayMs: 1_000,
      maxDelayMs: 60_000,
    },
  },
});

await queue.enqueue(
  "email.send",
  {
    to: "ops@example.com",
    subject: "Hello from Bun",
  },
  {
    dedupeKey: "email:ops:hello",
  },
);

const worker = queue.createWorker({
  concurrency: 8,
  handlers: {
    "email.send": async (job) => {
      console.log("sending", job.payload.to);

      return {
        delivered: true,
      };
    },
    "image.resize": async (job) => {
      console.log("resizing", job.payload.assetId);
    },
  },
});

await worker.start();
```

## Contract

### Delivery

- delivery is `at-least-once`
- handlers must be idempotent
- a job may run more than once if a worker dies after side effects but before
  completion is persisted

### Ordering

- jobs are claimed in `availableAt`, then `createdAt`, then `id` order
- that gives FIFO behavior among ready jobs in a single queue
- with multiple concurrent workers, completion order is not guaranteed
- `SKIP LOCKED` means claim order is best-effort FIFO, not strict serial

### Retry Semantics

- `attemptsMade` increments when a worker reserves a job
- `maxAttempts` is the total number of execution attempts
- failed jobs with attempts remaining are requeued using the configured retry
  policy
- supported retry policies are `fixed` and `exponential`

### Lease Semantics

- reserving a job sets `workerId` and `leaseUntil`
- workers heartbeat to extend leases while a job is running
- if the lease expires, the job becomes eligible for stalled-job recovery
- stalled-job recovery moves expired running jobs back to `queued`

### Dedupe and Idempotency

- `dedupeKey` prevents duplicate active jobs with the same queue, name, and
  dedupe key
- dedupe only applies while a matching job is `queued` or `running`
- once that job is `completed` or `failed`, the same `dedupeKey` may be used
  again
- dedupe reduces duplicate scheduling, but handler idempotency is still
  required because delivery is at-least-once

## API

### `createQueue(options)`

Creates a Postgres-backed queue.

Required options:

- `name`: logical queue name
- one of:
  `url`: Postgres connection string
  `database`: existing `Bun.SQL` instance

Optional options:

- if `url` and `database` are omitted, `Bun.SQL` falls back to Bun's normal
  environment-based connection resolution
- `schema`: schema containing the jobs table
- `table`: table name, default `bun_queue_jobs`
- `clock`: custom clock, mostly useful for tests
- `defaults`: queue-wide defaults for lease and retry behavior

### `queue.enqueue(name, payload, options?)`

Adds a job to the queue.

Per-job options:

- `id`: explicit job id, default `crypto.randomUUID()`
- `dedupeKey`: active-job dedupe key
- `delayMs`: delay before the job becomes eligible
- `runAt`: explicit schedule time
- `leaseMs`: override queue default lease duration
- `maxAttempts`: override queue default attempt limit
- `retry`: override queue default retry policy
- `metadata`: arbitrary JSON metadata stored with the job

### `queue.createWorker(options)`

Creates a polling worker for the queue.

Worker options:

- `handlers`: job handlers keyed by job name
- `concurrency`: number of polling loops, default `1`
- `pollIntervalMs`: delay between empty polls, default `250`
- `stalledJobCheckIntervalMs`: stalled-job sweep interval, default `5000`
- `stalledJobRequeueLimit`: max stalled jobs recovered per sweep, default `100`
- `workerId`: explicit worker identifier

Workers expose:

- `start()`: begins polling and returns immediately
- `stop()`: stops polling and waits for in-flight jobs to finish
- `runOnce()`: runs at most one job, useful in tests and scripts

## Test Harness

The library includes an in-memory test queue for fast worker tests:

```ts
import { createTestQueue } from "queue";

const queue = createTestQueue({
  name: "test",
});
```

This uses the same `Queue` and `QueueWorker` API as the Postgres-backed queue.

## Storage Model

The Postgres store keeps jobs in a single table and relies on:

- `FOR UPDATE SKIP LOCKED` for safe multi-worker claims
- a partial unique index for active-job dedupe
- explicit timestamps for queueing, leasing, and retries

## Operational Candor

This queue is a good fit when:

- you already run Postgres
- you want jobs in the same app and deployment model
- you prefer SQL inspectability over a separate queueing platform

This queue is a worse fit when:

- you need strict global ordering across many workers
- you need extremely high-throughput broker-style fanout
- you want built-in cron, rate limiting, or large operational dashboards
- you want BullMQ-like Redis-native features or a separate queueing plane

## Development

```bash
bun test
bun run check
bun run test:soak
```

To run the Postgres integration suite, set `TEST_DATABASE_URL` (or
`DATABASE_URL`) and run:

```bash
bun run test:integration
```

The soak runner pushes the real Postgres backend with a few thousand jobs,
seeded failure/retry plans, and concurrent workers:

```bash
bun run test:soak
```

Optional soak controls:

- `SOAK_JOB_COUNT`: total jobs to enqueue, default `3000`
- `SOAK_WORKER_COUNT`: concurrent worker loops, default `12`
- `SOAK_MAX_ATTEMPTS`: per-job attempt cap, default `4`
- `SOAK_RETRY_DELAY_MS`: fixed retry delay, default `5`
- `SOAK_POLL_DELAY_MS`: worker backoff when no job is ready, default `5`
- `SOAK_TIMEOUT_MS`: overall soak timeout, default `120000`
- `SOAK_SEED`: deterministic seed for the retry/failure plan, default `13371`
