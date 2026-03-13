import { describe, expect, test } from "bun:test";
import { Queue } from "../src/queue";
import { InMemoryQueueStore, createTestQueue } from "../src/testing";
import type { JobPayloadMap } from "../src/types";
import { computeRetryAt } from "../src/utils";

type EmailJobs = {
  "email.send": {
    to: string;
  };
};

type MixedJobs = {
  "email.send": {
    to: string;
  };
  "image.resize": {
    assetId: string;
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

function createSharedQueue<TJobs extends JobPayloadMap>(name: string, store: InMemoryQueueStore, now: Date) {
  return new Queue<TJobs>({
    clock: () => new Date(now),
    name,
    store,
  });
}

describe("Queue", () => {
  describe("worker execution", () => {
    test("runs a handler and stores the result", async () => {
      const queue = createTestQueue<EmailJobs>({
        name: "jobs",
      });

      const job = await queue.enqueue("email.send", {
        to: "ops@example.com",
      });

      const worker = queue.createWorker({
        handlers: {
          "email.send": async (reservedJob) => {
            expect(reservedJob.id).toBe(job.id);
            expect(reservedJob.attemptsMade).toBe(1);

            return {
              ok: true,
            };
          },
        },
      });

      expect(await worker.runOnce()).toBe(true);

      const stored = await queue.get(job.id);
      expect(stored?.status).toBe("completed");
      expect(stored?.result).toEqual({
        ok: true,
      });
    });

    test("stores null when a handler returns undefined", async () => {
      const queue = createTestQueue<MixedJobs>({
        name: "jobs",
      });

      const job = await queue.enqueue("ping", {
        value: "hello",
      });

      const worker = queue.createWorker({
        handlers: {
          ping: async () => undefined,
        },
      });

      expect(await worker.runOnce()).toBe(true);

      const stored = await queue.get(job.id);
      expect(stored?.status).toBe("completed");
      expect(stored?.result).toBeNull();
    });

    test("returns false from runOnce when there is no eligible work", async () => {
      const queue = createTestQueue<MixedJobs>({
        name: "jobs",
      });

      const worker = queue.createWorker({
        handlers: {
          ping: async () => undefined,
        },
      });

      expect(await worker.runOnce()).toBe(false);
    });

    test("processes only jobs matching registered handlers", async () => {
      const queue = createTestQueue<MixedJobs>({
        name: "jobs",
      });

      const ping = await queue.enqueue("ping", {
        value: "ping",
      });
      await queue.enqueue("image.resize", {
        assetId: "asset-1",
      });

      const handled: string[] = [];
      const worker = queue.createWorker({
        handlers: {
          ping: async (job) => {
            handled.push(job.payload.value);
          },
        },
      });

      expect(await worker.runOnce()).toBe(true);
      expect(handled).toEqual(["ping"]);

      const pingAfter = await queue.get(ping.id);
      expect(pingAfter?.status).toBe("completed");

      const stats = await queue.stats();
      expect(stats.queued).toBe(1);
      expect(stats.completed).toBe(1);
    });

    test("retries failed jobs using the job retry policy", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createTestQueue<EmailJobs>({
        clock: clock.current,
        defaults: {
          maxAttempts: 2,
          retry: {
            delayMs: 5_000,
            type: "fixed",
          },
        },
        name: "jobs",
      });

      const job = await queue.enqueue("email.send", {
        to: "ops@example.com",
      });

      const worker = queue.createWorker({
        handlers: {
          "email.send": async () => {
            throw new Error("boom");
          },
        },
      });

      expect(await worker.runOnce()).toBe(true);

      const retried = await queue.get(job.id);
      expect(retried?.status).toBe("queued");
      expect(retried?.availableAt.toISOString()).toBe(
        computeRetryAt(clock.now, 1, retried!.retry).toISOString(),
      );

      clock.advance(5_000);

      expect(await worker.runOnce()).toBe(true);

      const failed = await queue.get(job.id);
      expect(failed?.status).toBe("failed");
      expect(failed?.attemptsMade).toBe(2);
      expect(failed?.lastError).toContain("boom");
    });

    test("requeues stalled jobs before processing more work", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createTestQueue<MixedJobs>({
        clock: clock.current,
        defaults: {
          leaseMs: 1_000,
        },
        name: "jobs",
      });

      const first = await queue.enqueue("ping", {
        value: "first",
      });
      clock.advance(1);
      await queue.enqueue("ping", {
        value: "second",
      });

      const reserved = await queue.reserve({
        names: ["ping"],
        workerId: "worker-a",
      });
      expect(reserved?.id).toBe(first.id);

      clock.advance(2_000);

      const handled: string[] = [];
      const worker = queue.createWorker({
        handlers: {
          ping: async (job) => {
            handled.push(job.payload.value);
          },
        },
        stalledJobCheckIntervalMs: 0,
      });

      expect(await worker.runOnce()).toBe(true);
      expect(handled).toEqual(["second"]);

      expect(await worker.runOnce()).toBe(true);
      expect(handled).toEqual(["second", "first"]);
    });
  });

  describe("enqueue and storage semantics", () => {
    test("preserves explicit ids and metadata", async () => {
      const queue = createTestQueue<EmailJobs>({
        name: "jobs",
      });

      const job = await queue.enqueue(
        "email.send",
        {
          to: "ops@example.com",
        },
        {
          id: "job-123",
          metadata: {
            traceId: "trace-1",
          },
        },
      );

      expect(job.id).toBe("job-123");
      expect(job.metadata).toEqual({
        traceId: "trace-1",
      });

      const stored = await queue.get("job-123");
      expect(stored?.metadata).toEqual({
        traceId: "trace-1",
      });
    });

    test("supports delayMs and reports delayed jobs in stats", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createTestQueue<MixedJobs>({
        clock: clock.current,
        name: "jobs",
      });

      const job = await queue.enqueue(
        "ping",
        {
          value: "later",
        },
        {
          delayMs: 10_000,
        },
      );

      expect(job.availableAt.toISOString()).toBe("2026-03-13T10:00:10.000Z");

      const before = await queue.stats();
      expect(before.delayed).toBe(1);
      expect(before.queued).toBe(0);

      clock.advance(10_000);

      const after = await queue.stats();
      expect(after.delayed).toBe(0);
      expect(after.queued).toBe(1);
    });

    test("runAt takes precedence over delayMs", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createTestQueue<MixedJobs>({
        clock: clock.current,
        name: "jobs",
      });

      const job = await queue.enqueue(
        "ping",
        {
          value: "scheduled",
        },
        {
          delayMs: 60_000,
          runAt: new Date("2026-03-13T10:00:05.000Z"),
        },
      );

      expect(job.availableAt.toISOString()).toBe("2026-03-13T10:00:05.000Z");
    });

    test("claims queued jobs in availableAt then createdAt order", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createTestQueue<MixedJobs>({
        clock: clock.current,
        name: "jobs",
      });

      const first = await queue.enqueue(
        "ping",
        {
          value: "later",
        },
        {
          delayMs: 2_000,
        },
      );

      clock.advance(1);
      const second = await queue.enqueue("ping", {
        value: "now",
      });

      clock.advance(2_000);

      const reservedFirst = await queue.reserve({
        names: ["ping"],
        workerId: "worker-a",
      });
      const reservedSecond = await queue.reserve({
        names: ["ping"],
        workerId: "worker-b",
      });

      expect(reservedFirst?.id).toBe(second.id);
      expect(reservedSecond?.id).toBe(first.id);
    });

    test("filters reservations by job name", async () => {
      const queue = createTestQueue<MixedJobs>({
        name: "jobs",
      });

      await queue.enqueue("email.send", {
        to: "ops@example.com",
      });
      const image = await queue.enqueue("image.resize", {
        assetId: "asset-1",
      });

      const reserved = await queue.reserve({
        names: ["image.resize"],
        workerId: "worker-a",
      });

      expect(reserved?.id).toBe(image.id);
      expect(reserved?.name).toBe("image.resize");
    });

    test("keeps queue stats in sync across lifecycle transitions", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createTestQueue<MixedJobs>({
        clock: clock.current,
        name: "jobs",
      });

      const queued = await queue.enqueue("ping", {
        value: "ready",
      });
      await queue.enqueue(
        "ping",
        {
          value: "delayed",
        },
        {
          delayMs: 5_000,
        },
      );

      let stats = await queue.stats();
      expect(stats).toEqual({
        completed: 0,
        delayed: 1,
        failed: 0,
        queued: 1,
        running: 0,
      });

      const reserved = await queue.reserve({
        names: ["ping"],
        workerId: "worker-a",
      });
      expect(reserved?.id).toBe(queued.id);

      stats = await queue.stats();
      expect(stats.running).toBe(1);
      expect(stats.queued).toBe(0);

      await queue.complete(reserved!, "worker-a", {
        ok: true,
      });

      stats = await queue.stats();
      expect(stats.completed).toBe(1);
      expect(stats.delayed).toBe(1);
      expect(stats.running).toBe(0);
    });
  });

  describe("dedupe semantics", () => {
    test("dedupeKey collapses active queued duplicates to the same job", async () => {
      const queue = createTestQueue<EmailJobs>({
        name: "jobs",
      });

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
    });

    test("dedupeKey also collapses duplicates while the original job is running", async () => {
      const queue = createTestQueue<EmailJobs>({
        name: "jobs",
      });

      const first = await queue.enqueue(
        "email.send",
        {
          to: "ops@example.com",
        },
        {
          dedupeKey: "email:ops",
        },
      );

      const reserved = await queue.reserve({
        names: ["email.send"],
        workerId: "worker-a",
      });
      expect(reserved?.id).toBe(first.id);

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
    });

    test("allows the same dedupeKey after a job completes", async () => {
      const queue = createTestQueue<EmailJobs>({
        name: "jobs",
      });

      const first = await queue.enqueue(
        "email.send",
        {
          to: "ops@example.com",
        },
        {
          dedupeKey: "email:ops",
        },
      );

      const worker = queue.createWorker({
        handlers: {
          "email.send": async () => undefined,
        },
      });

      expect(await worker.runOnce()).toBe(true);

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
    });

    test("scopes dedupeKey by job name", async () => {
      const queue = createTestQueue<MixedJobs>({
        name: "jobs",
      });

      const email = await queue.enqueue(
        "email.send",
        {
          to: "ops@example.com",
        },
        {
          dedupeKey: "same-key",
        },
      );
      const image = await queue.enqueue(
        "image.resize",
        {
          assetId: "asset-1",
        },
        {
          dedupeKey: "same-key",
        },
      );

      expect(image.id).not.toBe(email.id);
    });
  });

  describe("manual lease and failure controls", () => {
    test("manual heartbeat extends an active lease", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createTestQueue<MixedJobs>({
        clock: clock.current,
        defaults: {
          leaseMs: 1_000,
        },
        name: "jobs",
      });

      const job = await queue.enqueue("ping", {
        value: "lease",
      });

      const reserved = await queue.reserve({
        names: ["ping"],
        workerId: "worker-a",
      });
      expect(reserved?.id).toBe(job.id);
      expect(reserved?.leaseUntil?.toISOString()).toBe("2026-03-13T10:00:01.000Z");

      clock.advance(500);

      const extended = await queue.extendLease(reserved!, "worker-a");
      expect(extended?.leaseUntil?.toISOString()).toBe("2026-03-13T10:00:01.500Z");
    });

    test("does not requeue jobs whose lease has not expired", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createTestQueue<MixedJobs>({
        clock: clock.current,
        defaults: {
          leaseMs: 5_000,
        },
        name: "jobs",
      });

      await queue.enqueue("ping", {
        value: "healthy",
      });
      await queue.reserve({
        names: ["ping"],
        workerId: "worker-a",
      });

      clock.advance(1_000);

      expect(await queue.requeueExpired(10)).toBe(0);

      const stats = await queue.stats();
      expect(stats.running).toBe(1);
      expect(stats.queued).toBe(0);
    });

    test("respects the stalled requeue limit", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createTestQueue<MixedJobs>({
        clock: clock.current,
        defaults: {
          leaseMs: 1_000,
        },
        name: "jobs",
      });

      await queue.enqueue("ping", { value: "one" });
      await queue.enqueue("ping", { value: "two" });
      await queue.enqueue("ping", { value: "three" });

      await queue.reserve({ names: ["ping"], workerId: "worker-a" });
      await queue.reserve({ names: ["ping"], workerId: "worker-b" });
      await queue.reserve({ names: ["ping"], workerId: "worker-c" });

      clock.advance(2_000);

      expect(await queue.requeueExpired(2)).toBe(2);

      const stats = await queue.stats();
      expect(stats.queued).toBe(2);
      expect(stats.running).toBe(1);
    });

    test("supports manual terminal failure before maxAttempts is exhausted", async () => {
      const queue = createTestQueue<MixedJobs>({
        defaults: {
          maxAttempts: 5,
        },
        name: "jobs",
      });

      const job = await queue.enqueue("ping", {
        value: "manual-fail",
      });

      const reserved = await queue.reserve({
        names: ["ping"],
        workerId: "worker-a",
      });
      expect(reserved?.id).toBe(job.id);

      const failed = await queue.fail(reserved!, "worker-a", new Error("stop"), null);
      expect(failed?.status).toBe("failed");
      expect(failed?.attemptsMade).toBe(1);
      expect(failed?.lastError).toContain("stop");
    });

    test("supports custom retryAt overrides", async () => {
      const clock = createMutableClock("2026-03-13T10:00:00.000Z");
      const queue = createTestQueue<MixedJobs>({
        clock: clock.current,
        defaults: {
          maxAttempts: 5,
        },
        name: "jobs",
      });

      const job = await queue.enqueue("ping", {
        value: "custom-retry",
      });

      const reserved = await queue.reserve({
        names: ["ping"],
        workerId: "worker-a",
      });
      expect(reserved?.id).toBe(job.id);

      const retryAt = new Date("2026-03-13T10:01:00.000Z");
      const retried = await queue.fail(reserved!, "worker-a", new Error("retry"), retryAt);

      expect(retried?.status).toBe("queued");
      expect(retried?.availableAt.toISOString()).toBe("2026-03-13T10:01:00.000Z");
    });
  });

  describe("shared store behavior", () => {
    test("isolates jobs by queue name when sharing a store", async () => {
      const sharedStore = new InMemoryQueueStore();
      const now = new Date("2026-03-13T10:00:00.000Z");
      const emailQueue = createSharedQueue<EmailJobs>("emails", sharedStore, now);
      const otherQueue = createSharedQueue<EmailJobs>("other", sharedStore, now);

      const emailJob = await emailQueue.enqueue("email.send", {
        to: "email@example.com",
      });
      await otherQueue.enqueue("email.send", {
        to: "other@example.com",
      });

      const reserved = await emailQueue.reserve({
        names: ["email.send"],
        workerId: "worker-a",
      });

      expect(reserved?.id).toBe(emailJob.id);

      const emailStats = await emailQueue.stats();
      const otherStats = await otherQueue.stats();
      expect(emailStats.running).toBe(1);
      expect(otherStats.queued).toBe(1);
    });
  });
});
