import { SQL } from "bun";
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { createQueue } from "../src/queue";
import { quotePgIdentifier } from "../src/utils";

type IntegrationJobs = {
  "email.send": {
    to: string;
  };
  ping: {
    value: string;
  };
};

function createMutableClock(startAt: string | Date) {
  const now = new Date(startAt);

  return {
    advance(ms: number) {
      now.setTime(now.getTime() + ms);
    },
    current() {
      return new Date(now);
    },
    now,
  };
}

function randomQueueName(prefix: string): string {
  return `${prefix}_${crypto.randomUUID().replace(/-/g, "_")}`;
}

const databaseUrl = process.env.TEST_DATABASE_URL ?? process.env.DATABASE_URL;

if (!databaseUrl) {
  test.skip("Postgres integration tests require TEST_DATABASE_URL or DATABASE_URL", () => {});
} else {
  const tableName = `queue_integration_${crypto.randomUUID().replace(/-/g, "_")}`;
  const quotedTableName = quotePgIdentifier(tableName);
  const adminSql = new SQL(databaseUrl);

  async function dropIntegrationTable(): Promise<void> {
    await adminSql.unsafe(`DROP TABLE IF EXISTS ${quotedTableName}`);
  }

  describe("Postgres integration", () => {
    beforeAll(async () => {
      await adminSql.connect();
      await dropIntegrationTable();
    });

    afterAll(async () => {
      await dropIntegrationTable();
      await adminSql.close();
    });

    test("claims different jobs for concurrent workers using the same queue", async () => {
      const queueName = randomQueueName("concurrent_claims");
      const queueA = createQueue<IntegrationJobs>({
        name: queueName,
        table: tableName,
        url: databaseUrl,
      });
      const queueB = createQueue<IntegrationJobs>({
        name: queueName,
        table: tableName,
        url: databaseUrl,
      });

      try {
        await queueA.enqueue("ping", {
          value: "one",
        });
        await queueA.enqueue("ping", {
          value: "two",
        });

        const [first, second] = await Promise.all([
          queueA.reserve({
            names: ["ping"],
            workerId: "worker-a",
          }),
          queueB.reserve({
            names: ["ping"],
            workerId: "worker-b",
          }),
        ]);

        expect(first).not.toBeNull();
        expect(second).not.toBeNull();
        expect(first?.id).not.toBe(second?.id);

        const stats = await queueA.stats();
        expect(stats.running).toBe(2);
        expect(stats.queued).toBe(0);
      } finally {
        await queueA.close();
        await queueB.close();
      }
    });

    test("dedupeKey reuses an active job and allows reuse after completion", async () => {
      const queue = createQueue<IntegrationJobs>({
        name: randomQueueName("dedupe"),
        table: tableName,
        url: databaseUrl,
      });

      try {
        const first = await queue.enqueue(
          "email.send",
          {
            to: "ops@example.com",
          },
          {
            dedupeKey: "email:ops",
          },
        );
        const duplicate = await queue.enqueue(
          "email.send",
          {
            to: "ops@example.com",
          },
          {
            dedupeKey: "email:ops",
          },
        );

        expect(duplicate.id).toBe(first.id);

        const reserved = await queue.reserve({
          names: ["email.send"],
          workerId: "worker-a",
        });
        expect(reserved?.id).toBe(first.id);

        const completed = await queue.complete(reserved!, "worker-a", {
          delivered: true,
        });
        expect(completed?.status).toBe("completed");

        const next = await queue.enqueue(
          "email.send",
          {
            to: "ops@example.com",
          },
          {
            dedupeKey: "email:ops",
          },
        );

        expect(next.id).not.toBe(first.id);
      } finally {
        await queue.close();
      }
    });

    test("requeues expired leases and allows the job to be claimed again", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createQueue<IntegrationJobs>({
        clock: clock.current,
        defaults: {
          leaseMs: 1_000,
        },
        name: randomQueueName("lease_recovery"),
        table: tableName,
        url: databaseUrl,
      });

      try {
        const job = await queue.enqueue("ping", {
          value: "recoverable",
        });

        const firstClaim = await queue.reserve({
          names: ["ping"],
          workerId: "worker-a",
        });
        expect(firstClaim?.id).toBe(job.id);
        expect(firstClaim?.status).toBe("running");

        clock.advance(2_000);

        expect(await queue.requeueExpired()).toBe(1);

        const secondClaim = await queue.reserve({
          names: ["ping"],
          workerId: "worker-b",
        });

        expect(secondClaim?.id).toBe(job.id);
        expect(secondClaim?.attemptsMade).toBe(2);
        expect(secondClaim?.workerId).toBe("worker-b");
      } finally {
        await queue.close();
      }
    });

    test("claims ready jobs by availableAt then createdAt order", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createQueue<IntegrationJobs>({
        clock: clock.current,
        name: randomQueueName("ordering"),
        table: tableName,
        url: databaseUrl,
      });

      try {
        const later = await queue.enqueue(
          "ping",
          {
            value: "later",
          },
          {
            delayMs: 2_000,
          },
        );

        clock.advance(1);

        const nowJob = await queue.enqueue("ping", {
          value: "now",
        });

        clock.advance(2_000);

        const firstClaim = await queue.reserve({
          names: ["ping"],
          workerId: "worker-a",
        });
        const secondClaim = await queue.reserve({
          names: ["ping"],
          workerId: "worker-b",
        });

        expect(firstClaim?.id).toBe(nowJob.id);
        expect(secondClaim?.id).toBe(later.id);
      } finally {
        await queue.close();
      }
    });

    test("isolates stats and reservations by queue name on the same table", async () => {
      const firstQueue = createQueue<IntegrationJobs>({
        name: randomQueueName("alpha"),
        table: tableName,
        url: databaseUrl,
      });
      const secondQueue = createQueue<IntegrationJobs>({
        name: randomQueueName("beta"),
        table: tableName,
        url: databaseUrl,
      });

      try {
        const firstJob = await firstQueue.enqueue("ping", {
          value: "alpha",
        });
        await secondQueue.enqueue("ping", {
          value: "beta",
        });

        const claimed = await firstQueue.reserve({
          names: ["ping"],
          workerId: "worker-a",
        });

        expect(claimed?.id).toBe(firstJob.id);

        const firstStats = await firstQueue.stats();
        const secondStats = await secondQueue.stats();

        expect(firstStats.running).toBe(1);
        expect(secondStats.queued).toBe(1);
        expect(secondStats.running).toBe(0);
      } finally {
        await firstQueue.close();
        await secondQueue.close();
      }
    });

    test("persists manual failures, retry scheduling, and completion results", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createQueue<IntegrationJobs>({
        clock: clock.current,
        defaults: {
          maxAttempts: 3,
        },
        name: randomQueueName("manual_state"),
        table: tableName,
        url: databaseUrl,
      });

      try {
        const job = await queue.enqueue(
          "email.send",
          {
            to: "ops@example.com",
          },
          {
            metadata: {
              traceId: "trace-1",
            },
          },
        );

        const firstClaim = await queue.reserve({
          names: ["email.send"],
          workerId: "worker-a",
        });
        expect(firstClaim?.id).toBe(job.id);

        const retryAt = new Date("2026-03-13T10:01:00.000Z");
        const retried = await queue.fail(firstClaim!, "worker-a", new Error("retry me"), retryAt);

        expect(retried?.status).toBe("queued");
        expect(retried?.availableAt.toISOString()).toBe("2026-03-13T10:01:00.000Z");
        expect(retried?.lastError).toContain("retry me");

        clock.advance(60_000);

        const secondClaim = await queue.reserve({
          names: ["email.send"],
          workerId: "worker-b",
        });
        expect(secondClaim?.id).toBe(job.id);
        expect(secondClaim?.attemptsMade).toBe(2);
        expect(secondClaim?.metadata).toEqual({
          traceId: "trace-1",
        });

        const completed = await queue.complete(secondClaim!, "worker-b", {
          delivered: true,
        });

        expect(completed?.status).toBe("completed");
        expect(completed?.result).toEqual({
          delivered: true,
        });

        const stored = await queue.get(job.id);
        expect(stored?.completedAt).not.toBeNull();
        expect(stored?.result).toEqual({
          delivered: true,
        });
      } finally {
        await queue.close();
      }
    });

    test("persists terminal failures when no retry is scheduled", async () => {
      const queue = createQueue<IntegrationJobs>({
        defaults: {
          maxAttempts: 1,
        },
        name: randomQueueName("terminal_fail"),
        table: tableName,
        url: databaseUrl,
      });

      try {
        const job = await queue.enqueue("ping", {
          value: "fail-terminally",
        });

        const claim = await queue.reserve({
          names: ["ping"],
          workerId: "worker-a",
        });
        expect(claim?.id).toBe(job.id);

        const failed = await queue.fail(claim!, "worker-a", new Error("boom"));

        expect(failed?.status).toBe("failed");
        expect(failed?.failedAt).toBeInstanceOf(Date);
        expect(failed?.lastError).toContain("boom");

        const stats = await queue.stats();
        expect(stats.failed).toBe(1);
        expect(stats.running).toBe(0);
      } finally {
        await queue.close();
      }
    });
  });
}
