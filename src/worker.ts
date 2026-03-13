import type { Queue } from "./queue";
import type {
  JobContext,
  JobName,
  JobPayloadMap,
  QueueJobFromMap,
  WorkerHandlers,
  WorkerOptions,
} from "./types";
import { asJsonValue, ensurePositiveInteger, sleep } from "./utils";

const DEFAULT_POLL_INTERVAL_MS = 250;
const DEFAULT_STALLED_JOB_CHECK_INTERVAL_MS = 5_000;
const DEFAULT_STALLED_JOB_REQUEUE_LIMIT = 100;
const MIN_HEARTBEAT_INTERVAL_MS = 1_000;

interface LeaseHeartbeat {
  done: Promise<void>;
  stop(): void;
}

function isAbortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === "AbortError";
}

/**
 * Polls a queue, reserves jobs, and dispatches them to handlers.
 */
export class QueueWorker<TJobs extends JobPayloadMap> {
  readonly #concurrency: number;
  readonly #handledJobNames: JobName<TJobs>[];
  readonly #handlers: WorkerHandlers<TJobs>;
  readonly #pollIntervalMs: number;
  readonly #queue: Queue<TJobs>;
  readonly #stalledJobCheckIntervalMs: number;
  readonly #stalledJobRequeueLimit: number;
  readonly #workerId: string;
  #lastStalledCheckAt = 0;
  #loops: Promise<void>[] = [];
  #running = false;
  #stopController: AbortController | null = null;
  #stalledCheckPromise: Promise<void> | null = null;

  constructor(queue: Queue<TJobs>, options: WorkerOptions<TJobs>) {
    this.#queue = queue;
    this.#handlers = options.handlers;
    this.#handledJobNames = Object.keys(this.#handlers) as JobName<TJobs>[];
    this.#concurrency = ensurePositiveInteger(options.concurrency ?? 1, "concurrency");
    this.#pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    this.#stalledJobCheckIntervalMs =
      options.stalledJobCheckIntervalMs ?? DEFAULT_STALLED_JOB_CHECK_INTERVAL_MS;
    this.#stalledJobRequeueLimit = ensurePositiveInteger(
      options.stalledJobRequeueLimit ?? DEFAULT_STALLED_JOB_REQUEUE_LIMIT,
      "stalledJobRequeueLimit",
    );
    this.#workerId = options.workerId ?? `worker-${crypto.randomUUID()}`;

    if (this.#handledJobNames.length === 0) {
      throw new Error("QueueWorker requires at least one handler");
    }
  }

  /**
   * The identifier persisted alongside leased jobs.
   */
  get workerId(): string {
    return this.#workerId;
  }

  /**
   * Starts the polling loops and returns immediately.
   */
  async start(): Promise<void> {
    if (this.#running) {
      return;
    }

    this.#running = true;
    this.#stopController = new AbortController();
    this.#loops = Array.from({ length: this.#concurrency }, () => this.#loop(this.#stopController!.signal));
  }

  /**
   * Stops polling and waits for in-flight jobs to finish.
   */
  async stop(): Promise<void> {
    if (!this.#running) {
      return;
    }

    this.#running = false;
    this.#stopController?.abort();
    await Promise.all(this.#loops);
    this.#loops = [];
    this.#stopController = null;
  }

  /**
   * Claims and runs at most one job. Useful in tests and manual loops.
   */
  async runOnce(): Promise<boolean> {
    await this.#maybeRequeueStalledJobs();
    return this.#processNextJob();
  }

  async #loop(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      await this.#maybeRequeueStalledJobs();

      const processed = await this.#processNextJob();
      if (processed) {
        continue;
      }

      try {
        await sleep(this.#pollIntervalMs, signal);
      } catch (error) {
        if (!isAbortError(error)) {
          throw error;
        }
      }
    }
  }

  /**
   * Only one stalled-job sweep should run at a time, even with high concurrency.
   */
  async #maybeRequeueStalledJobs(): Promise<void> {
    const now = Date.now();
    if (now - this.#lastStalledCheckAt < this.#stalledJobCheckIntervalMs) {
      return;
    }

    if (!this.#stalledCheckPromise) {
      this.#lastStalledCheckAt = now;
      this.#stalledCheckPromise = this.#queue
        .requeueExpired(this.#stalledJobRequeueLimit)
        .then(() => undefined)
        .finally(() => {
          this.#stalledCheckPromise = null;
        });
    }

    await this.#stalledCheckPromise;
  }

  async #processNextJob(): Promise<boolean> {
    const job = await this.#queue.reserve({
      names: this.#handledJobNames,
      workerId: this.#workerId,
    });
    if (!job) {
      return false;
    }

    await this.#runJob(job);
    return true;
  }

  async #runJob(job: QueueJobFromMap<TJobs>): Promise<void> {
    const handler = this.#handlers[job.name];
    if (!handler) {
      await this.#queue.fail(job, this.#workerId, new Error(`No handler registered for job ${job.name}`), null);
      return;
    }

    const jobController = new AbortController();
    const heartbeat = this.#startLeaseHeartbeat(job, jobController);
    const context = this.#createJobContext(job, jobController);

    try {
      const result = await handler(job, context);
      await this.#queue.complete(job, this.#workerId, asJsonValue(result));
    } catch (error) {
      if (!isAbortError(error)) {
        await this.#queue.fail(job, this.#workerId, error);
      }
    } finally {
      heartbeat.stop();
      jobController.abort();
      await heartbeat.done;
    }
  }

  #createJobContext(job: QueueJobFromMap<TJobs>, controller: AbortController): JobContext {
    return {
      signal: controller.signal,
      workerId: this.#workerId,
      heartbeat: () => this.#extendLease(job, controller),
    };
  }

  async #extendLease(job: QueueJobFromMap<TJobs>, controller: AbortController): Promise<boolean> {
    const updated = await this.#queue.extendLease(job, this.#workerId);
    if (!updated) {
      controller.abort(new Error("Job lease expired"));
      return false;
    }

    job.leaseUntil = updated.leaseUntil;
    return true;
  }

  #startLeaseHeartbeat(job: QueueJobFromMap<TJobs>, controller: AbortController): LeaseHeartbeat {
    const intervalMs = Math.max(MIN_HEARTBEAT_INTERVAL_MS, Math.floor(job.leaseMs / 2));
    let stopped = false;
    let timerController: AbortController | null = null;

    const done = (async () => {
      while (!stopped && !controller.signal.aborted) {
        timerController = new AbortController();

        try {
          await sleep(intervalMs, timerController.signal);
        } catch (error) {
          if (isAbortError(error)) {
            return;
          }

          throw error;
        }

        if (stopped || controller.signal.aborted) {
          return;
        }

        const extended = await this.#extendLease(job, controller);
        if (!extended) {
          return;
        }
      }
    })().catch((error) => {
      if (!isAbortError(error)) {
        controller.abort(error);
      }
    });

    return {
      done,
      stop() {
        stopped = true;
        timerController?.abort();
      },
    };
  }
}
