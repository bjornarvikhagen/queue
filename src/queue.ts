import { PostgresQueueStore } from "./backends/postgres";
import type { FailJobRequest, QueueStore } from "./store";
import type {
  CreateQueueOptions,
  EnqueueOptions,
  JobName,
  JobPayloadMap,
  JsonValue,
  QueueDefaults,
  QueueJobFromMap,
  QueueStats,
  ReserveOptions,
  StoredJobRecord,
  WorkerOptions,
} from "./types";
import { QueueWorker } from "./worker";
import {
  computeRetryAt,
  formatError,
  mergeQueueDefaults,
  resolveRetryPolicy,
  resolveAvailableAt,
} from "./utils";

/**
 * Public Postgres-first queue facade.
 */
export class Queue<TJobs extends JobPayloadMap> {
  readonly #clock: () => Date;
  readonly #defaults: QueueDefaults;
  readonly #name: string;
  readonly #store: QueueStore;
  #initPromise: Promise<void> | null = null;

  constructor(options: { clock?: () => Date; defaults?: Partial<QueueDefaults>; name: string; store: QueueStore }) {
    this.#clock = options.clock ?? (() => new Date());
    this.#defaults = mergeQueueDefaults(options.defaults);
    this.#name = options.name;
    this.#store = options.store;
  }

  /**
   * The resolved queue defaults applied to new jobs.
   */
  get defaults(): QueueDefaults {
    return this.#defaults;
  }

  /**
   * The logical queue name used for stored jobs.
   */
  get name(): string {
    return this.#name;
  }

  /**
   * Adds a new job to the queue.
   */
  async enqueue<TName extends JobName<TJobs>>(
    name: TName,
    payload: TJobs[TName],
    options: EnqueueOptions = {},
  ): Promise<QueueJobFromMap<TJobs, TName>> {
    await this.#ensureInit();

    const now = this.#now();
    const retry = resolveRetryPolicy(options.retry, this.#defaults.retry);
    const availableAt = resolveAvailableAt(now, options);
    const job = await this.#store.enqueue({
      availableAt,
      createdAt: now,
      dedupeKey: options.dedupeKey ?? null,
      id: options.id ?? crypto.randomUUID(),
      leaseMs: options.leaseMs ?? this.#defaults.leaseMs,
      maxAttempts: options.maxAttempts ?? this.#defaults.maxAttempts,
      metadata: options.metadata ?? {},
      name,
      payload,
      queue: this.#name,
      retry,
      updatedAt: now,
    });

    return this.#castJob<TName>(job)!;
  }

  /**
   * Creates a worker configured to process this queue.
   */
  createWorker(options: WorkerOptions<TJobs>): QueueWorker<TJobs> {
    return new QueueWorker(this, options);
  }

  /**
   * Reserves the next available job for a worker.
   */
  async reserve(options: ReserveOptions<TJobs>): Promise<QueueJobFromMap<TJobs> | null> {
    await this.#ensureInit();

    return this.#castJob(
      await this.#store.reserve({
        names: options.names,
        now: this.#now(),
        queue: this.#name,
        workerId: options.workerId,
      }),
    );
  }

  /**
   * Marks a running job as completed.
   */
  async complete<TName extends JobName<TJobs>>(
    job: QueueJobFromMap<TJobs, TName>,
    workerId: string,
    result: JsonValue | null,
  ): Promise<QueueJobFromMap<TJobs, TName> | null> {
    await this.#ensureInit();

    return this.#castJob<TName>(
      await this.#store.complete({
        id: job.id,
        now: this.#now(),
        queue: this.#name,
        result,
        workerId,
      }),
    );
  }

  /**
   * Marks a running job as failed and optionally schedules a retry.
   */
  async fail<TName extends JobName<TJobs>>(
    job: QueueJobFromMap<TJobs, TName>,
    workerId: string,
    error: unknown,
    retryAt?: Date | null,
  ): Promise<QueueJobFromMap<TJobs, TName> | null> {
    await this.#ensureInit();

    const now = this.#now();
    const request: FailJobRequest = {
      error: formatError(error),
      id: job.id,
      now,
      queue: this.#name,
      retryAt:
        retryAt === undefined
          ? job.attemptsMade < job.maxAttempts
            ? computeRetryAt(now, job.attemptsMade, job.retry)
            : null
          : retryAt,
      workerId,
    };

    return this.#castJob<TName>(await this.#store.fail(request));
  }

  /**
   * Extends the lease for a running job.
   */
  async extendLease<TName extends JobName<TJobs>>(
    job: QueueJobFromMap<TJobs, TName>,
    workerId: string,
  ): Promise<QueueJobFromMap<TJobs, TName> | null> {
    await this.#ensureInit();

    return this.#castJob<TName>(
      await this.#store.extendLease({
        id: job.id,
        now: this.#now(),
        queue: this.#name,
        workerId,
      }),
    );
  }

  /**
   * Fetches a job by id.
   */
  async get<TName extends JobName<TJobs>>(id: string): Promise<QueueJobFromMap<TJobs, TName> | null> {
    await this.#ensureInit();

    return this.#castJob<TName>(await this.#store.get(this.#name, id));
  }

  /**
   * Moves expired running jobs back to the queued state.
   */
  async requeueExpired(limit = 100): Promise<number> {
    await this.#ensureInit();

    return this.#store.requeueExpired({
      limit,
      now: this.#now(),
      queue: this.#name,
    });
  }

  /**
   * Returns a snapshot of queue counts.
   */
  async stats(): Promise<QueueStats> {
    await this.#ensureInit();
    return this.#store.stats(this.#name, this.#now());
  }

  /**
   * Closes the underlying store connection.
   */
  async close(): Promise<void> {
    await this.#store.close();
  }

  #castJob<TName extends JobName<TJobs>>(job: StoredJobRecord | null): QueueJobFromMap<TJobs, TName> | null {
    return job as QueueJobFromMap<TJobs, TName> | null;
  }

  #now(): Date {
    return this.#clock();
  }

  async #ensureInit(): Promise<void> {
    if (!this.#initPromise) {
      this.#initPromise = this.#store.init();
    }

    await this.#initPromise;
  }
}

/**
 * Creates a Postgres-backed queue using Bun.SQL.
 */
export function createQueue<TJobs extends JobPayloadMap>(options: CreateQueueOptions<TJobs>): Queue<TJobs> {
  return new Queue({
    clock: options.clock,
    defaults: options.defaults,
    name: options.name,
    store: new PostgresQueueStore({
      schema: options.schema,
      sql: options.database,
      table: options.table,
      url: options.url,
    }),
  });
}
