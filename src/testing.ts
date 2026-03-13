import type { QueueStore } from "./store";
import type {
  CreateTestQueueOptions,
  JobPayloadMap,
  QueueStats,
  StoredJobRecord,
} from "./types";
import type {
  CompleteJobRequest,
  EnqueueJobRequest,
  ExtendLeaseRequest,
  FailJobRequest,
  RequeueExpiredJobsRequest,
  ReserveJobRequest,
} from "./store";
import { Queue } from "./queue";

/**
 * In-memory queue store intended for tests and local development helpers.
 */
export class InMemoryQueueStore implements QueueStore {
  readonly #jobs = new Map<string, StoredJobRecord>();

  async init(): Promise<void> {}

  async close(): Promise<void> {}

  async enqueue(request: EnqueueJobRequest): Promise<StoredJobRecord> {
    if (request.dedupeKey) {
      const existing = this.#findActiveDedupeJob(request.queue, request.name, request.dedupeKey);
      if (existing) {
        return this.#clone(existing);
      }
    }

    const job: StoredJobRecord = {
      attemptsMade: 0,
      availableAt: new Date(request.availableAt),
      completedAt: null,
      createdAt: new Date(request.createdAt),
      dedupeKey: request.dedupeKey,
      failedAt: null,
      id: request.id,
      lastError: null,
      leaseMs: request.leaseMs,
      leaseUntil: null,
      maxAttempts: request.maxAttempts,
      metadata: request.metadata,
      name: request.name,
      payload: request.payload,
      queue: request.queue,
      result: null,
      retry: request.retry,
      startedAt: null,
      status: "queued",
      updatedAt: new Date(request.updatedAt),
      workerId: null,
    };

    this.#jobs.set(job.id, job);
    return this.#clone(job);
  }

  async reserve(request: ReserveJobRequest): Promise<StoredJobRecord | null> {
    const candidates = [...this.#jobs.values()]
      .filter((job) => {
        if (job.queue !== request.queue || job.status !== "queued" || job.availableAt > request.now) {
          return false;
        }

        if (request.names?.length && !request.names.includes(job.name)) {
          return false;
        }

        return true;
      })
      .sort((left, right) => {
        const byAvailability = left.availableAt.getTime() - right.availableAt.getTime();
        if (byAvailability !== 0) {
          return byAvailability;
        }

        const byCreatedAt = left.createdAt.getTime() - right.createdAt.getTime();
        if (byCreatedAt !== 0) {
          return byCreatedAt;
        }

        return left.id.localeCompare(right.id);
      });
    const job = candidates[0];

    if (!job) {
      return null;
    }

    job.status = "running";
    job.workerId = request.workerId;
    job.attemptsMade += 1;
    job.startedAt ??= new Date(request.now);
    job.updatedAt = new Date(request.now);
    job.leaseUntil = new Date(request.now.getTime() + job.leaseMs);

    return this.#clone(job);
  }

  async complete(request: CompleteJobRequest): Promise<StoredJobRecord | null> {
    const job = this.#getRunningJob(request.queue, request.id, request.workerId);
    if (!job) {
      return null;
    }

    job.status = "completed";
    job.result = request.result;
    job.completedAt = new Date(request.now);
    job.updatedAt = new Date(request.now);
    job.workerId = null;
    job.leaseUntil = null;

    return this.#clone(job);
  }

  async fail(request: FailJobRequest): Promise<StoredJobRecord | null> {
    const job = this.#getRunningJob(request.queue, request.id, request.workerId);
    if (!job) {
      return null;
    }

    job.lastError = request.error;
    job.updatedAt = new Date(request.now);
    job.workerId = null;
    job.leaseUntil = null;

    if (request.retryAt) {
      job.status = "queued";
      job.availableAt = new Date(request.retryAt);
    } else {
      job.status = "failed";
      job.failedAt = new Date(request.now);
    }

    return this.#clone(job);
  }

  async extendLease(request: ExtendLeaseRequest): Promise<StoredJobRecord | null> {
    const job = this.#getRunningJob(request.queue, request.id, request.workerId);
    if (!job) {
      return null;
    }

    job.updatedAt = new Date(request.now);
    job.leaseUntil = new Date(request.now.getTime() + job.leaseMs);

    return this.#clone(job);
  }

  async requeueExpired(request: RequeueExpiredJobsRequest): Promise<number> {
    let count = 0;

    for (const job of this.#jobs.values()) {
      if (count >= request.limit) {
        break;
      }

      if (job.queue !== request.queue || job.status !== "running" || !job.leaseUntil || job.leaseUntil > request.now) {
        continue;
      }

      job.status = "queued";
      job.availableAt = new Date(request.now);
      job.updatedAt = new Date(request.now);
      job.workerId = null;
      job.leaseUntil = null;
      count += 1;
    }

    return count;
  }

  async get(queue: string, id: string): Promise<StoredJobRecord | null> {
    const job = this.#jobs.get(id);
    if (!job || job.queue !== queue) {
      return null;
    }

    return this.#clone(job);
  }

  async stats(queue: string, now: Date): Promise<QueueStats> {
    const jobs = [...this.#jobs.values()].filter((job) => job.queue === queue);

    return {
      completed: jobs.filter((job) => job.status === "completed").length,
      delayed: jobs.filter((job) => job.status === "queued" && job.availableAt > now).length,
      failed: jobs.filter((job) => job.status === "failed").length,
      queued: jobs.filter((job) => job.status === "queued" && job.availableAt <= now).length,
      running: jobs.filter((job) => job.status === "running").length,
    };
  }

  #clone(job: StoredJobRecord): StoredJobRecord {
    return structuredClone(job);
  }

  #findActiveDedupeJob(queue: string, name: string, dedupeKey: string): StoredJobRecord | null {
    for (const job of this.#jobs.values()) {
      if (
        job.queue === queue &&
        job.name === name &&
        job.dedupeKey === dedupeKey &&
        (job.status === "queued" || job.status === "running")
      ) {
        return job;
      }
    }

    return null;
  }

  #getRunningJob(queue: string, id: string, workerId: string): StoredJobRecord | null {
    const job = this.#jobs.get(id);
    if (!job || job.queue !== queue || job.status !== "running" || job.workerId !== workerId) {
      return null;
    }

    return job;
  }
}

/**
 * Creates a queue backed by the in-memory store.
 */
export function createTestQueue<TJobs extends JobPayloadMap>(options: CreateTestQueueOptions = {}): Queue<TJobs> {
  return new Queue({
    clock: options.clock,
    defaults: options.defaults,
    name: options.name ?? "test",
    store: new InMemoryQueueStore(),
  });
}
