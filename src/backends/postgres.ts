import { SQL as BunSQL } from "bun";
import type { SQL as BunSqlClient } from "bun";
import type { QueueStore } from "../store";
import type { QueueStats, StoredJobRecord } from "../types";
import {
  DEFAULT_RETRY_POLICY,
  parseJsonValue,
  parseOptionalDate,
  parseRequiredDate,
  quotePgIdentifier,
  stringifyJson,
  toIsoTimestamp,
} from "../utils";
import type {
  CompleteJobRequest,
  EnqueueJobRequest,
  ExtendLeaseRequest,
  FailJobRequest,
  RequeueExpiredJobsRequest,
  ReserveJobRequest,
} from "../store";

const DEFAULT_TABLE_NAME = "bun_queue_jobs";

type PostgresJobRow = {
  attempts_made: number;
  available_at: Date | string;
  completed_at: Date | string | null;
  created_at: Date | string;
  dedupe_key: string | null;
  failed_at: Date | string | null;
  id: string;
  job_name: string;
  last_error: string | null;
  lease_ms: number;
  lease_until: Date | string | null;
  max_attempts: number;
  metadata: unknown;
  payload: unknown;
  queue_name: string;
  result: unknown;
  retry_strategy: unknown;
  started_at: Date | string | null;
  status: StoredJobRecord["status"];
  updated_at: Date | string;
  worker_id: string | null;
};

type PostgresStatsRow = QueueStats;

function createSqlClient(options: PostgresQueueStoreOptions): { ownsClient: boolean; sql: BunSqlClient } {
  if (options.sql) {
    return {
      ownsClient: false,
      sql: options.sql,
    };
  }

  return {
    ownsClient: true,
    sql: options.url ? new BunSQL(options.url) : new BunSQL(),
  };
}

function createQualifiedTableName(schema: string | undefined, table: string): string {
  const quotedTable = quotePgIdentifier(table);
  if (!schema) {
    return quotedTable;
  }

  return `${quotePgIdentifier(schema)}.${quotedTable}`;
}

function createIndexName(schema: string | undefined, table: string, suffix: string): string {
  const prefix = `${schema ?? "public"}_${table}_${suffix}`.replace(/[^A-Za-z0-9_]/g, "_");
  return quotePgIdentifier(prefix);
}

/**
 * Options for the internal PostgreSQL queue store.
 */
export interface PostgresQueueStoreOptions {
  schema?: string;
  sql?: BunSqlClient;
  table?: string;
  url?: string | URL;
}

/**
 * Queue store implemented on top of Bun.SQL and PostgreSQL.
 *
 * The store keeps all jobs in a single table and uses
 * `FOR UPDATE SKIP LOCKED` to claim ready jobs safely across many workers.
 */
export class PostgresQueueStore implements QueueStore {
  readonly #dedupeIndexName: string;
  readonly #leaseIndexName: string;
  readonly #ownsClient: boolean;
  readonly #readyIndexName: string;
  readonly #sql: BunSqlClient;
  readonly #tableName: string;
  #initPromise: Promise<void> | null = null;

  constructor(options: PostgresQueueStoreOptions = {}) {
    const table = options.table ?? DEFAULT_TABLE_NAME;
    const { ownsClient, sql } = createSqlClient(options);

    this.#dedupeIndexName = createIndexName(options.schema, table, "active_dedupe_idx");
    this.#leaseIndexName = createIndexName(options.schema, table, "lease_idx");
    this.#ownsClient = ownsClient;
    this.#readyIndexName = createIndexName(options.schema, table, "ready_idx");
    this.#sql = sql;
    this.#tableName = createQualifiedTableName(options.schema, table);
  }

  async init(): Promise<void> {
    if (!this.#initPromise) {
      this.#initPromise = this.#initialize();
    }

    await this.#initPromise;
  }

  async close(): Promise<void> {
    if (this.#ownsClient) {
      await this.#sql.close();
    }
  }

  async enqueue(request: EnqueueJobRequest): Promise<StoredJobRecord> {
    await this.init();

    const job = await this.#queryStoredJob(
      `
        WITH inserted AS (
          INSERT INTO ${this.#tableName} (
            id,
            queue_name,
            job_name,
            payload,
            metadata,
            dedupe_key,
            status,
            attempts_made,
            max_attempts,
            lease_ms,
            available_at,
            created_at,
            updated_at,
            retry_strategy
          )
          VALUES (
            $1,
            $2,
            $3,
            $4::jsonb,
            $5::jsonb,
            $12,
            'queued',
            0,
            $6,
            $7,
            $8::timestamptz,
            $9::timestamptz,
            $10::timestamptz,
            $11::jsonb
          )
          ON CONFLICT (queue_name, job_name, dedupe_key)
          WHERE dedupe_key IS NOT NULL AND status IN ('queued', 'running')
          DO NOTHING
          RETURNING *
        )
        SELECT * FROM inserted
        UNION ALL
        SELECT *
        FROM ${this.#tableName}
        WHERE queue_name = $2
          AND job_name = $3
          AND dedupe_key = $12
          AND status IN ('queued', 'running')
          AND $12 IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM inserted)
        LIMIT 1
      `,
      [
        request.id,
        request.queue,
        request.name,
        stringifyJson(request.payload),
        stringifyJson(request.metadata),
        request.maxAttempts,
        request.leaseMs,
        toIsoTimestamp(request.availableAt),
        toIsoTimestamp(request.createdAt),
        toIsoTimestamp(request.updatedAt),
        stringifyJson(request.retry),
        request.dedupeKey,
      ],
    );

    if (!job) {
      throw new Error("Postgres enqueue did not return a job row");
    }

    return job;
  }

  async reserve(request: ReserveJobRequest): Promise<StoredJobRecord | null> {
    await this.init();

    const values: unknown[] = [request.queue, toIsoTimestamp(request.now), request.workerId];
    let nameFilter = "";

    if (request.names?.length) {
      values.push(this.#sql.array([...request.names], "TEXT"));
      nameFilter = "AND job_name = ANY($4)";
    }

    return this.#queryStoredJob(
      `
        WITH next_job AS (
          SELECT id
          FROM ${this.#tableName}
          WHERE queue_name = $1
            AND status = 'queued'
            AND available_at <= $2::timestamptz
            ${nameFilter}
          ORDER BY available_at ASC, created_at ASC, id ASC
          FOR UPDATE SKIP LOCKED
          LIMIT 1
        )
        UPDATE ${this.#tableName} AS jobs
        SET
          status = 'running',
          attempts_made = jobs.attempts_made + 1,
          worker_id = $3,
          updated_at = $2::timestamptz,
          started_at = COALESCE(jobs.started_at, $2::timestamptz),
          lease_until = $2::timestamptz + (jobs.lease_ms * INTERVAL '1 millisecond')
        FROM next_job
        WHERE jobs.id = next_job.id
        RETURNING jobs.*
      `,
      values,
    );
  }

  async complete(request: CompleteJobRequest): Promise<StoredJobRecord | null> {
    await this.init();

    return this.#queryStoredJob(
      `
        UPDATE ${this.#tableName}
        SET
          status = 'completed',
          result = $4::jsonb,
          updated_at = $3::timestamptz,
          completed_at = $3::timestamptz,
          worker_id = NULL,
          lease_until = NULL
        WHERE queue_name = $1
          AND id = $2
          AND status = 'running'
          AND worker_id = $5
        RETURNING *
      `,
      [
        request.queue,
        request.id,
        toIsoTimestamp(request.now),
        stringifyJson(request.result),
        request.workerId,
      ],
    );
  }

  async fail(request: FailJobRequest): Promise<StoredJobRecord | null> {
    await this.init();

    if (request.retryAt === null) {
      return this.#queryStoredJob(
        `
          UPDATE ${this.#tableName}
          SET
            status = 'failed',
            last_error = $4,
            updated_at = $3::timestamptz,
            failed_at = $3::timestamptz,
            worker_id = NULL,
            lease_until = NULL
          WHERE queue_name = $1
            AND id = $2
            AND status = 'running'
            AND worker_id = $5
          RETURNING *
        `,
        [request.queue, request.id, toIsoTimestamp(request.now), request.error, request.workerId],
      );
    }

    return this.#queryStoredJob(
      `
        UPDATE ${this.#tableName}
        SET
          status = 'queued',
          last_error = $4,
          updated_at = $3::timestamptz,
          available_at = $5::timestamptz,
          worker_id = NULL,
          lease_until = NULL
        WHERE queue_name = $1
          AND id = $2
          AND status = 'running'
          AND worker_id = $6
        RETURNING *
      `,
      [
        request.queue,
        request.id,
        toIsoTimestamp(request.now),
        request.error,
        toIsoTimestamp(request.retryAt),
        request.workerId,
      ],
    );
  }

  async extendLease(request: ExtendLeaseRequest): Promise<StoredJobRecord | null> {
    await this.init();

    return this.#queryStoredJob(
      `
        UPDATE ${this.#tableName}
        SET
          updated_at = $3::timestamptz,
          lease_until = $3::timestamptz + (lease_ms * INTERVAL '1 millisecond')
        WHERE queue_name = $1
          AND id = $2
          AND status = 'running'
          AND worker_id = $4
        RETURNING *
      `,
      [request.queue, request.id, toIsoTimestamp(request.now), request.workerId],
    );
  }

  async requeueExpired(request: RequeueExpiredJobsRequest): Promise<number> {
    await this.init();

    const row = await this.#queryOne<{ count: number }>(
      `
        WITH expired AS (
          SELECT id
          FROM ${this.#tableName}
          WHERE queue_name = $1
            AND status = 'running'
            AND lease_until IS NOT NULL
            AND lease_until <= $2::timestamptz
          ORDER BY lease_until ASC
          LIMIT $3
          FOR UPDATE SKIP LOCKED
        ),
        updated AS (
          UPDATE ${this.#tableName}
          SET
            status = 'queued',
            updated_at = $2::timestamptz,
            available_at = $2::timestamptz,
            worker_id = NULL,
            lease_until = NULL
          WHERE id IN (SELECT id FROM expired)
          RETURNING id
        )
        SELECT COUNT(*)::int AS count FROM updated
      `,
      [request.queue, toIsoTimestamp(request.now), request.limit],
    );

    return row?.count ?? 0;
  }

  async get(queue: string, id: string): Promise<StoredJobRecord | null> {
    await this.init();

    return this.#queryStoredJob(
      `
        SELECT *
        FROM ${this.#tableName}
        WHERE queue_name = $1
          AND id = $2
        LIMIT 1
      `,
      [queue, id],
    );
  }

  async stats(queue: string, now: Date): Promise<QueueStats> {
    await this.init();

    return (
      (await this.#queryOne<PostgresStatsRow>(
        `
          SELECT
            COUNT(*) FILTER (WHERE status = 'queued' AND available_at <= $2::timestamptz)::int AS queued,
            COUNT(*) FILTER (WHERE status = 'queued' AND available_at > $2::timestamptz)::int AS delayed,
            COUNT(*) FILTER (WHERE status = 'running')::int AS running,
            COUNT(*) FILTER (WHERE status = 'completed')::int AS completed,
            COUNT(*) FILTER (WHERE status = 'failed')::int AS failed
          FROM ${this.#tableName}
          WHERE queue_name = $1
        `,
        [queue, toIsoTimestamp(now)],
      )) ?? {
        completed: 0,
        delayed: 0,
        failed: 0,
        queued: 0,
        running: 0,
      }
    );
  }

  async #initialize(): Promise<void> {
    await this.#sql.connect();

    const statements = [
      `
        CREATE TABLE IF NOT EXISTS ${this.#tableName} (
          id TEXT PRIMARY KEY,
          queue_name TEXT NOT NULL,
          job_name TEXT NOT NULL,
          payload JSONB NOT NULL,
          metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
          dedupe_key TEXT,
          status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'failed')),
          attempts_made INTEGER NOT NULL DEFAULT 0,
          max_attempts INTEGER NOT NULL,
          lease_ms INTEGER NOT NULL,
          available_at TIMESTAMPTZ NOT NULL,
          created_at TIMESTAMPTZ NOT NULL,
          updated_at TIMESTAMPTZ NOT NULL,
          started_at TIMESTAMPTZ,
          completed_at TIMESTAMPTZ,
          failed_at TIMESTAMPTZ,
          lease_until TIMESTAMPTZ,
          worker_id TEXT,
          last_error TEXT,
          retry_strategy JSONB NOT NULL,
          result JSONB
        )
      `,
      `
        CREATE UNIQUE INDEX IF NOT EXISTS ${this.#dedupeIndexName}
        ON ${this.#tableName} (queue_name, job_name, dedupe_key)
        WHERE dedupe_key IS NOT NULL AND status IN ('queued', 'running')
      `,
      `
        CREATE INDEX IF NOT EXISTS ${this.#readyIndexName}
        ON ${this.#tableName} (queue_name, status, available_at, created_at, id)
      `,
      `
        CREATE INDEX IF NOT EXISTS ${this.#leaseIndexName}
        ON ${this.#tableName} (queue_name, status, lease_until)
      `,
    ];

    for (const statement of statements) {
      await this.#sql.unsafe(statement);
    }
  }

  async #queryStoredJob(query: string, values: unknown[]): Promise<StoredJobRecord | null> {
    const row = await this.#queryOne<PostgresJobRow>(query, values);
    return row ? this.#mapJobRow(row) : null;
  }

  async #queryOne<TRow>(query: string, values: unknown[]): Promise<TRow | null> {
    const rows = await this.#sql.unsafe<TRow[]>(query, values);
    return rows[0] ?? null;
  }

  #mapJobRow(row: PostgresJobRow): StoredJobRecord {
    return {
      attemptsMade: row.attempts_made,
      availableAt: parseRequiredDate(row.available_at),
      completedAt: parseOptionalDate(row.completed_at),
      createdAt: parseRequiredDate(row.created_at),
      dedupeKey: row.dedupe_key,
      failedAt: parseOptionalDate(row.failed_at),
      id: row.id,
      lastError: row.last_error,
      leaseMs: row.lease_ms,
      leaseUntil: parseOptionalDate(row.lease_until),
      maxAttempts: row.max_attempts,
      metadata: parseJsonValue(row.metadata, {}),
      name: row.job_name,
      payload: parseJsonValue(row.payload, null),
      queue: row.queue_name,
      result: parseJsonValue(row.result, null),
      retry: parseJsonValue<StoredJobRecord["retry"]>(row.retry_strategy, DEFAULT_RETRY_POLICY),
      startedAt: parseOptionalDate(row.started_at),
      status: row.status,
      updatedAt: parseRequiredDate(row.updated_at),
      workerId: row.worker_id,
    };
  }
}
