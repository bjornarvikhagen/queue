import type { SQL as BunSqlClient } from "bun";

/**
 * JSON primitive values allowed in payloads, metadata, and results.
 */
export type JsonPrimitive = boolean | null | number | string;

/**
 * JSON object values allowed in payloads, metadata, and results.
 */
export interface JsonObject {
  [key: string]: JsonValue;
}

/**
 * JSON values accepted by the queue.
 */
export type JsonValue = JsonObject | JsonPrimitive | JsonValue[];

/**
 * A value that may be returned synchronously or asynchronously.
 */
export type MaybePromise<T> = Promise<T> | T;

/**
 * The lifecycle states a job can move through.
 */
export type JobStatus = "completed" | "failed" | "queued" | "running";

/**
 * The metadata bag attached to a job alongside its payload.
 */
export type JobMetadata = Record<string, JsonValue>;

/**
 * Maps job names to payload shapes.
 */
export type JobPayloadMap = Record<string, JsonValue>;

/**
 * Narrows the set of valid job names for a queue.
 */
export type JobName<TJobs extends JobPayloadMap> = keyof TJobs & string;

/**
 * Defines how a failed job becomes eligible for another attempt.
 */
export interface RetryPolicy {
  delayMs: number;
  maxDelayMs?: number;
  type: "exponential" | "fixed";
}

/**
 * Queue-wide defaults used when enqueue options omit a value.
 */
export interface QueueDefaults {
  leaseMs: number;
  maxAttempts: number;
  retry: RetryPolicy;
}

/**
 * Per-job overrides used when adding work to a queue.
 */
export interface EnqueueOptions {
  dedupeKey?: string;
  delayMs?: number;
  id?: string;
  leaseMs?: number;
  maxAttempts?: number;
  metadata?: JobMetadata;
  retry?: RetryPolicy;
  runAt?: Date;
}

/**
 * The normalized job shape stored by the queue.
 */
export interface StoredJobRecord<TName extends string = string, TPayload extends JsonValue = JsonValue> {
  attemptsMade: number;
  availableAt: Date;
  completedAt: Date | null;
  createdAt: Date;
  dedupeKey: string | null;
  failedAt: Date | null;
  id: string;
  lastError: string | null;
  leaseMs: number;
  leaseUntil: Date | null;
  maxAttempts: number;
  metadata: JobMetadata;
  name: TName;
  payload: TPayload;
  queue: string;
  result: JsonValue | null;
  retry: RetryPolicy;
  startedAt: Date | null;
  status: JobStatus;
  updatedAt: Date;
  workerId: string | null;
}

/**
 * Alias kept for callers that prefer a shorter name.
 */
export type JobRecord<TName extends string = string, TPayload extends JsonValue = JsonValue> = StoredJobRecord<
  TName,
  TPayload
>;

/**
 * Resolves the stored job shape for a queue's payload map.
 */
export type QueueJobFromMap<
  TJobs extends JobPayloadMap,
  TName extends JobName<TJobs> = JobName<TJobs>,
> = StoredJobRecord<TName, TJobs[TName]>;

/**
 * Lightweight counts describing the current queue state.
 */
export interface QueueStats {
  completed: number;
  delayed: number;
  failed: number;
  queued: number;
  running: number;
}

/**
 * Options required to create a queue instance.
 */
export interface CreateQueueOptions<TJobs extends JobPayloadMap> {
  clock?: () => Date;
  database?: BunSqlClient;
  defaults?: Partial<QueueDefaults>;
  name: string;
  schema?: string;
  table?: string;
  url?: string | URL;
}

/**
 * Options for the in-memory test queue.
 */
export interface CreateTestQueueOptions {
  clock?: () => Date;
  defaults?: Partial<QueueDefaults>;
  name?: string;
}

/**
 * Filters used when manually reserving a job.
 */
export interface ReserveOptions<TJobs extends JobPayloadMap> {
  names?: readonly JobName<TJobs>[];
  workerId: string;
}

/**
 * Context provided to a job handler while it is running.
 */
export interface JobContext {
  readonly signal: AbortSignal;
  readonly workerId: string;
  heartbeat(): Promise<boolean>;
}

/**
 * A single job handler for a named job type.
 */
export type QueueHandler<TJobs extends JobPayloadMap, TName extends JobName<TJobs>> = (
  job: QueueJobFromMap<TJobs, TName>,
  context: JobContext,
) => MaybePromise<JsonValue | void>;

/**
 * The set of handlers registered on a worker.
 */
export type WorkerHandlers<TJobs extends JobPayloadMap> = Partial<{
  [K in JobName<TJobs>]: QueueHandler<TJobs, K>;
}>;

/**
 * Worker configuration for polling and dispatching jobs.
 */
export interface WorkerOptions<TJobs extends JobPayloadMap> {
  concurrency?: number;
  handlers: WorkerHandlers<TJobs>;
  pollIntervalMs?: number;
  stalledJobCheckIntervalMs?: number;
  stalledJobRequeueLimit?: number;
  workerId?: string;
}
