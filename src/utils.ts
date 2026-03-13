import type { JsonValue, QueueDefaults, RetryPolicy } from "./types";

export const DEFAULT_RETRY_POLICY: RetryPolicy = {
  delayMs: 1_000,
  type: "exponential",
};

export const DEFAULT_QUEUE_DEFAULTS: QueueDefaults = {
  leaseMs: 30_000,
  maxAttempts: 3,
  retry: DEFAULT_RETRY_POLICY,
};

/**
 * Merges user-provided queue defaults with the library defaults.
 */
export function mergeQueueDefaults(defaults?: Partial<QueueDefaults>): QueueDefaults {
  return {
    leaseMs: defaults?.leaseMs ?? DEFAULT_QUEUE_DEFAULTS.leaseMs,
    maxAttempts: defaults?.maxAttempts ?? DEFAULT_QUEUE_DEFAULTS.maxAttempts,
    retry: mergeRetryPolicy(defaults?.retry, DEFAULT_QUEUE_DEFAULTS.retry),
  };
}

/**
 * Merges a partial retry policy with a fallback policy.
 */
export function mergeRetryPolicy(retry?: Partial<RetryPolicy>, fallback: RetryPolicy = DEFAULT_RETRY_POLICY): RetryPolicy {
  return {
    delayMs: retry?.delayMs ?? fallback.delayMs,
    maxDelayMs: retry?.maxDelayMs ?? fallback.maxDelayMs,
    type: retry?.type ?? fallback.type,
  };
}

/**
 * Resolves the retry policy for a single job.
 */
export function resolveRetryPolicy(retry: RetryPolicy | undefined, fallback: RetryPolicy): RetryPolicy {
  return retry ? { ...retry } : { ...fallback };
}

/**
 * Resolves the earliest time a job may be claimed.
 */
export function resolveAvailableAt(now: Date, options: { delayMs?: number; runAt?: Date }): Date {
  if (options.runAt) {
    return new Date(options.runAt);
  }

  return new Date(now.getTime() + (options.delayMs ?? 0));
}

/**
 * Computes the next retry time for a failed job.
 */
export function computeRetryAt(now: Date, attemptNumber: number, policy: RetryPolicy): Date {
  const baseDelay =
    policy.type === "exponential"
      ? policy.delayMs * Math.max(1, 2 ** Math.max(0, attemptNumber - 1))
      : policy.delayMs;
  const boundedDelay = policy.maxDelayMs ? Math.min(baseDelay, policy.maxDelayMs) : baseDelay;

  return new Date(now.getTime() + boundedDelay);
}

/**
 * Produces a readable error string for storage and logs.
 */
export function formatError(error: unknown): string {
  if (error instanceof Error) {
    if (error.stack) {
      return error.stack;
    }

    return error.message;
  }

  if (typeof error === "string") {
    return error;
  }

  try {
    return JSON.stringify(error);
  } catch {
    return String(error);
  }
}

/**
 * Sleeps until the timeout completes or the signal aborts.
 */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) {
    return Promise.resolve();
  }

  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      cleanup();
      resolve();
    }, ms);

    const onAbort = () => {
      cleanup();
      reject(signal?.reason ?? new DOMException("Aborted", "AbortError"));
    };

    const cleanup = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
    };

    if (signal) {
      signal.addEventListener("abort", onAbort, { once: true });
    }
  });
}

/**
 * Validates integer options such as concurrency or retry limits.
 */
export function ensurePositiveInteger(value: number, name: string): number {
  if (!Number.isInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }

  return value;
}

/**
 * Quotes a PostgreSQL identifier after validating its shape.
 */
export function quotePgIdentifier(identifier: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(identifier)) {
    throw new Error(`Invalid PostgreSQL identifier: ${identifier}`);
  }

  return `"${identifier}"`;
}

/**
 * Serializes a value to JSON for backend storage.
 */
export function stringifyJson(value: unknown): string {
  return JSON.stringify(value);
}

/**
 * Parses a JSON-encoded field, falling back when the value is empty.
 */
export function parseJsonValue<T>(value: unknown, fallback: T): T {
  if (value === null || value === undefined || value === "") {
    return fallback;
  }

  if (typeof value !== "string") {
    return value as T;
  }

  return JSON.parse(value) as T;
}

/**
 * Parses a nullable date returned by a backend.
 */
export function parseOptionalDate(value: unknown): Date | null {
  if (!value) {
    return null;
  }

  if (value instanceof Date) {
    return value;
  }

  return new Date(String(value));
}

/**
 * Parses a required date returned by a backend.
 */
export function parseRequiredDate(value: unknown): Date {
  if (value instanceof Date) {
    return value;
  }

  return new Date(String(value));
}

/**
 * Converts a date to an ISO timestamp for SQL queries.
 */
export function toIsoTimestamp(date: Date): string {
  return date.toISOString();
}

/**
 * Normalizes optional handler return values into stored job results.
 */
export function asJsonValue(value: JsonValue | void): JsonValue | null {
  return value === undefined ? null : value;
}
