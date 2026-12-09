import { RunEngine } from "@internal/run-engine";
import { setupAuthenticatedEnvironment, setupBackgroundWorker } from "@internal/run-engine/tests";
import { containerTest } from "@internal/testcontainers";
import { trace } from "@internal/tracing";
import { generateFriendlyId } from "@trigger.dev/core/v3/isomorphic";
import { expect, vi } from "vitest";
import { boxServesQueue } from "~/runEngine/concerns/boxQueues.server";
import { dequeueWorkerQueues } from "~/runEngine/concerns/workerQueueDequeue.server";
import { createWorkerQueueConsumer } from "~/runEngine/concerns/workerQueueSubscriptions.server";

vi.setConfig({ testTimeout: 30_000 });

containerTest(
  "a box takes its own pinned runs and pool runs; other boxes never see its pinned runs",
  async ({ prisma, redisOptions }) => {
    const engine = new RunEngine({
      prisma,
      worker: { redis: redisOptions, workers: 1, tasksPerWorker: 10, pollIntervalMs: 100 },
      queue: { redis: redisOptions, masterQueueConsumersDisabled: true },
      runLock: { redis: redisOptions },
      machines: {
        defaultMachine: "small-1x",
        machines: {
          "small-1x": { name: "small-1x", cpu: 0.5, memory: 0.5, centsPerMs: 0.0001 },
        },
        baseCostInCents: 0.0005,
      },
      tracer: trace.getTracer("box-queues-test"),
    });

    try {
      const environment = await setupAuthenticatedEnvironment(prisma, "PRODUCTION");
      const taskIdentifier = "test-task";
      await setupBackgroundWorker(engine, environment, taskIdentifier);

      const consumer = (masterQueue: string) =>
        createWorkerQueueConsumer({
          workerGroupId: `group-${masterQueue}`,
          workerInstanceId: `instance-${masterQueue}`,
          type: "MANAGED",
          masterQueue,
          region: null,
          workloadType: "CONTAINER",
          allowedSubscriptions: [],
        });
      const pool = consumer("pool");
      const boxA = consumer("w-a");
      const boxB = consumer("w-b");

      const trigger = (number: number, workerQueue: string) =>
        engine.trigger(
          {
            number,
            friendlyId: generateFriendlyId("run"),
            environment,
            taskIdentifier,
            payload: "{}",
            payloadType: "application/json",
            context: {},
            traceContext: {},
            traceId: "test-trace",
            spanId: "test-span",
            workerQueue,
            enableFastPath: true,
            queue: `task/${taskIdentifier}`,
            isTest: false,
            tags: [],
          },
          prisma
        );

      const pinnedToA = await trigger(1, "w-a");
      const pooled = await trigger(2, "pool");

      // Every box authenticates with the pool's token; its own box group rides along.
      const dequeue = (box: typeof boxA) =>
        dequeueWorkerQueues({ engine, worker: pool, box: { worker: box, weight: 1 } });

      // Box B serves the pool but not box A's queue: it gets the pooled run, then nothing.
      expect((await dequeue(boxB))[0]?.run.id).toBe(pooled.id);
      expect(await dequeue(boxB)).toHaveLength(0);

      // Box A still has its pinned run waiting for it.
      expect((await dequeue(boxA))[0]?.run.id).toBe(pinnedToA.id);

      // Release and restore reports are accepted for the box's own queue and the pool, only.
      expect(boxServesQueue(pool, boxA, "w-a")).toBe(true);
      expect(boxServesQueue(pool, boxA, "pool")).toBe(true);
      expect(boxServesQueue(pool, boxB, "w-a")).toBe(false);
    } finally {
      await engine.quit();
    }
  }
);
