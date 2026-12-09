import { z } from "zod";
import { workerServesQueue, type WorkerQueueConsumer } from "./workerQueueSubscriptions.server";

/**
 * Box queues: a "box" is a worker group with a single supervisor, authenticated with that group's
 * own token, so owning the token proves which box is calling. A box group listed here also serves
 * its pool group's queues: the box takes pinned runs (triggered with `region: <box masterQueue>`)
 * and shares the pool's work first come, first served, from one supervisor and one capacity view.
 *
 * JSON map of box group masterQueue -> pool group masterQueue, e.g. {"w-00007":"pool"}.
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

/** Whether the box's own group, or its pool group, serves `workerQueue`. */
export function boxServesQueue(
  box: WorkerQueueConsumer,
  pool: WorkerQueueConsumer | undefined,
  workerQueue: string
): boolean {
  return workerServesQueue(box, workerQueue) || (!!pool && workerServesQueue(pool, workerQueue));
}
