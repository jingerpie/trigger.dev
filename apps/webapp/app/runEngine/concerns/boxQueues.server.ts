import { z } from "zod";
import { workerServesQueue, type WorkerQueueConsumer } from "./workerQueueSubscriptions.server";

/**
 * Box queues: pin a run to one self-hosted machine ("box") while that box keeps sharing its pool's
 * work. Each box keeps its pool's token; the webapp recognises it by its instance name
 * (TRIGGER_WORKER_INSTANCE_NAME). A box listed here, authenticated to its listed pool, also serves
 * the queue of the worker group named after it, so runs triggered with `region: <box name>` reach
 * only that box, and pool runs stay first come, first served across every box.
 *
 * JSON map of box name (instance name == box group masterQueue) -> pool group masterQueue,
 * e.g. {"w-00007":"default"}.
 */
export const BoxQueuePoolsEnv = z
  .string()
  .default("{}")
  .transform((raw, ctx) => {
    try {
      return JSON.parse(raw) as unknown;
    } catch {
      ctx.addIssue({ code: "custom", message: "Expected a JSON map of box group to pool group" });
      return z.NEVER;
    }
  })
  .pipe(z.record(z.string().min(1), z.string().min(1)))
  .superRefine((pools, ctx) => {
    for (const [box, pool] of Object.entries(pools)) {
      if (box === pool) {
        ctx.addIssue({ code: "custom", message: `Box group "${box}" cannot be its own pool` });
      }
      if (pool in pools) {
        ctx.addIssue({
          code: "custom",
          message: `Pool group "${pool}" is itself listed as a box; pools do not chain`,
        });
      }
    }
  });

/** Whether the worker's own (pool) group, or its box group, serves `workerQueue`. */
export function boxServesQueue(
  worker: WorkerQueueConsumer,
  box: WorkerQueueConsumer | undefined,
  workerQueue: string
): boolean {
  return workerServesQueue(worker, workerQueue) || (!!box && workerServesQueue(box, workerQueue));
}
