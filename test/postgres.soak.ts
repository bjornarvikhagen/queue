import { SQL } from "bun";
import { createQueue } from "../src/queue";
import { quotePgIdentifier, sleep } from "../src/utils";

type SoakJobs = {
  task: {
    index: number;
    plannedFailures: number;
  };
};

type SoakSummary = {
  completed: number;
  failed: number;
  queued: number;
  running: number;
  total: number;
  totalAttempts: number;
};

function parsePositiveInteger(name: string, fallback: number): number {
  const raw = process.env[name];
  if (!raw) {
    return fallback;
  }

  const parsed = Number.parseInt(raw, 10);
  if (!Number.isInteger(parsed) || parsed <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }

  return parsed;
}

function parseSeed(name: string, fallback: number): number {
  const raw = process.env[name];
  if (!raw) {
    return fallback;
  }

  const parsed = Number.parseInt(raw, 10);
  if (!Number.isInteger(parsed)) {
    throw new Error(`${name} must be an integer`);
  }

  return parsed;
}

function mulberry32(seed: number): () => number {
  let state = seed >>> 0;

  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = Math.imul(state ^ (state >>> 15), state | 1);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4_294_967_296;
  };
}

function plannedFailuresForJob(index: number, seed: number, maxAttempts: number): number {
  const random = mulberry32(seed ^ Math.imul(index + 1, 0x9e3779b1))();

  if (random < 0.05) {
    return maxAttempts;
  }

  if (random < 0.18) {
    return Math.max(1, maxAttempts - 1);
  }

  if (random < 0.35) {
    return Math.min(2, maxAttempts - 1);
  }

  if (random < 0.6) {
    return 1;
  }

  return 0;
}

async function readSummary(sql: SQL, tableName: string, queueName: string): Promise<SoakSummary> {
  const rows = await sql.unsafe<SoakSummary[]>(
    `
      SELECT
        COUNT(*)::int AS total,
        COUNT(*) FILTER (WHERE status = 'completed')::int AS completed,
        COUNT(*) FILTER (WHERE status = 'failed')::int AS failed,
        COUNT(*) FILTER (WHERE status = 'queued')::int AS queued,
        COUNT(*) FILTER (WHERE status = 'running')::int AS running,
        COALESCE(SUM(attempts_made), 0)::int AS "totalAttempts"
      FROM ${quotePgIdentifier(tableName)}
      WHERE queue_name = '${queueName}'
    `,
  );

  const summary = rows[0];
  if (!summary) {
    throw new Error("Soak query did not return a summary row");
  }

  return summary;
}

async function main(): Promise<void> {
  const databaseUrl = process.env.TEST_DATABASE_URL ?? process.env.DATABASE_URL;
  if (!databaseUrl) {
    throw new Error("test:soak requires TEST_DATABASE_URL or DATABASE_URL");
  }

  const jobCount = parsePositiveInteger("SOAK_JOB_COUNT", 3_000);
  const workerCount = parsePositiveInteger("SOAK_WORKER_COUNT", 12);
  const maxAttempts = parsePositiveInteger("SOAK_MAX_ATTEMPTS", 4);
  const retryDelayMs = parsePositiveInteger("SOAK_RETRY_DELAY_MS", 5);
  const pollDelayMs = parsePositiveInteger("SOAK_POLL_DELAY_MS", 5);
  const timeoutMs = parsePositiveInteger("SOAK_TIMEOUT_MS", 120_000);
  const seed = parseSeed("SOAK_SEED", 13_371);

  const tableName = `queue_soak_${crypto.randomUUID().replace(/-/g, "_")}`;
  const quotedTableName = quotePgIdentifier(tableName);
  const queueName = `soak_${crypto.randomUUID().replace(/-/g, "_")}`;
  const adminSql = new SQL(databaseUrl);
  const queue = createQueue<SoakJobs>({
    defaults: {
      leaseMs: 30_000,
      maxAttempts,
      retry: {
        delayMs: retryDelayMs,
        type: "fixed",
      },
    },
    name: queueName,
    table: tableName,
    url: databaseUrl,
  });

  const attemptsByJob = new Map<number, number>();
  const finishedJobIds = new Set<string>();
  let expectedCompleted = 0;
  let expectedFailed = 0;
  let expectedAttempts = 0;

  async function dropSoakTable(): Promise<void> {
    await adminSql.unsafe(`DROP TABLE IF EXISTS ${quotedTableName}`);
  }

  try {
    await adminSql.connect();
    await dropSoakTable();

    for (let index = 0; index < jobCount; index += 1) {
      const plannedFailures = plannedFailuresForJob(index, seed, maxAttempts);
      expectedAttempts += Math.min(plannedFailures + 1, maxAttempts);

      if (plannedFailures >= maxAttempts) {
        expectedFailed += 1;
      } else {
        expectedCompleted += 1;
      }

      await queue.enqueue(
        "task",
        {
          index,
          plannedFailures,
        },
        {
          maxAttempts,
          metadata: {
            seed,
            soak: true,
          },
          retry: {
            delayMs: retryDelayMs,
            type: "fixed",
          },
        },
      );
    }

    const startedAt = Date.now();

    await Promise.all(
      Array.from({ length: workerCount }, (_, workerIndex) => {
        const workerId = `soak-worker-${workerIndex}`;

        return (async () => {
          while (finishedJobIds.size < jobCount) {
            if (Date.now() - startedAt > timeoutMs) {
              throw new Error(`Soak test timed out after ${timeoutMs}ms`);
            }

            const job = await queue.reserve({
              names: ["task"],
              workerId,
            });

            if (!job) {
              await sleep(pollDelayMs);
              continue;
            }

            const nextAttemptCount = (attemptsByJob.get(job.payload.index) ?? 0) + 1;
            attemptsByJob.set(job.payload.index, nextAttemptCount);

            if (job.attemptsMade <= job.payload.plannedFailures) {
              const failed = await queue.fail(job, workerId, new Error(`planned soak failure ${job.attemptsMade}`));
              if (failed?.status === "failed") {
                if (finishedJobIds.has(failed.id)) {
                  throw new Error(`Job ${failed.id} reached a terminal state more than once`);
                }

                finishedJobIds.add(failed.id);
              }

              continue;
            }

            const completed = await queue.complete(job, workerId, {
              attempt: job.attemptsMade,
              ok: true,
            });

            if (!completed) {
              throw new Error(`Queue returned null while completing job ${job.id}`);
            }

            if (finishedJobIds.has(completed.id)) {
              throw new Error(`Job ${completed.id} completed more than once`);
            }

            finishedJobIds.add(completed.id);
          }
        })();
      }),
    );

    const stats = await queue.stats();
    const summary = await readSummary(adminSql, tableName, queueName);
    const observedAttempts = [...attemptsByJob.values()].reduce((sum, value) => sum + value, 0);

    if (finishedJobIds.size !== jobCount) {
      throw new Error(`Expected ${jobCount} finished jobs, got ${finishedJobIds.size}`);
    }

    if (observedAttempts !== expectedAttempts) {
      throw new Error(`Expected ${expectedAttempts} attempts, got ${observedAttempts}`);
    }

    if (summary.total !== jobCount) {
      throw new Error(`Expected ${jobCount} stored jobs, got ${summary.total}`);
    }

    if (summary.completed !== expectedCompleted || stats.completed !== expectedCompleted) {
      throw new Error(`Expected ${expectedCompleted} completed jobs, got stats=${stats.completed} summary=${summary.completed}`);
    }

    if (summary.failed !== expectedFailed || stats.failed !== expectedFailed) {
      throw new Error(`Expected ${expectedFailed} failed jobs, got stats=${stats.failed} summary=${summary.failed}`);
    }

    if (summary.queued !== 0 || summary.running !== 0) {
      throw new Error(`Expected no queued or running jobs, got queued=${summary.queued} running=${summary.running}`);
    }

    if (stats.queued !== 0 || stats.running !== 0 || stats.delayed !== 0) {
      throw new Error(`Expected empty live stats, got ${JSON.stringify(stats)}`);
    }

    if (summary.totalAttempts !== expectedAttempts) {
      throw new Error(`Expected ${expectedAttempts} stored attempts, got ${summary.totalAttempts}`);
    }

    console.log(
      JSON.stringify(
        {
          expectedAttempts,
          expectedCompleted,
          expectedFailed,
          jobCount,
          queueName,
          retryDelayMs,
          seed,
          stats,
          summary,
          tableName,
          workerCount,
        },
        null,
        2,
      ),
    );
  } finally {
    await queue.close().catch(() => undefined);
    await dropSoakTable().catch(() => undefined);
    await adminSql.close();
  }
}

await main();
