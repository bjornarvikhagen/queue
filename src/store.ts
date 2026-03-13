import type {
  JobMetadata,
  JsonValue,
  QueueStats,
  RetryPolicy,
  StoredJobRecord,
} from "./types";

export interface EnqueueJobRequest {
  availableAt: Date;
  createdAt: Date;
  dedupeKey: string | null;
  id: string;
  leaseMs: number;
  maxAttempts: number;
  metadata: JobMetadata;
  name: string;
  payload: JsonValue;
  queue: string;
  retry: RetryPolicy;
  updatedAt: Date;
}

export interface ReserveJobRequest {
  names?: readonly string[];
  now: Date;
  queue: string;
  workerId: string;
}

export interface CompleteJobRequest {
  id: string;
  now: Date;
  queue: string;
  result: JsonValue | null;
  workerId: string;
}

export interface FailJobRequest {
  error: string;
  id: string;
  now: Date;
  queue: string;
  retryAt: Date | null;
  workerId: string;
}

export interface ExtendLeaseRequest {
  id: string;
  now: Date;
  queue: string;
  workerId: string;
}

export interface RequeueExpiredJobsRequest {
  limit: number;
  now: Date;
  queue: string;
}

export interface QueueStore {
  close(): Promise<void>;
  complete(request: CompleteJobRequest): Promise<StoredJobRecord | null>;
  enqueue(request: EnqueueJobRequest): Promise<StoredJobRecord>;
  extendLease(request: ExtendLeaseRequest): Promise<StoredJobRecord | null>;
  fail(request: FailJobRequest): Promise<StoredJobRecord | null>;
  get(queue: string, id: string): Promise<StoredJobRecord | null>;
  init(): Promise<void>;
  requeueExpired(request: RequeueExpiredJobsRequest): Promise<number>;
  reserve(request: ReserveJobRequest): Promise<StoredJobRecord | null>;
  stats(queue: string, now: Date): Promise<QueueStats>;
}
