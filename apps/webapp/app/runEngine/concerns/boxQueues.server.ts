import { Prisma, type PrismaClient, type WorkerInstanceGroup } from "@trigger.dev/database";
import { workerServesQueue, type WorkerQueueConsumer } from "./workerQueueSubscriptions.server";

/**
 * Box queues: pin a run to one self-hosted machine ("box") while that box keeps sharing its pool's
 * work. With BOX_QUEUES_ENABLED, every supervisor of a MANAGED group is a box: the webapp finds or
 * creates a worker group named after its instance name (TRIGGER_WORKER_INSTANCE_NAME), and the
 * supervisor serves that group's queue alongside its pool's. Runs triggered with
 * `region: <instance name>` reach only that box; pool runs stay first come, first served. The pool
 * is the group whose token the supervisor uses.
 */

// Instance names become worker queue names, so they must be usable as one. The supervisor defaults
// an unset name to a random UUID that changes on every start; those are never boxes.
const BOX_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$/;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function isBoxName(instanceName: string, pattern?: RegExp): boolean {
  return (
    BOX_NAME.test(instanceName) &&
    !UUID.test(instanceName) &&
    (pattern === undefined || pattern.test(instanceName))
  );
}

type BoxPool = Pick<WorkerInstanceGroup, "masterQueue" | "type" | "workloadType">;

/**
 * The box group for `instanceName`, created on its first connection. Undefined when the instance
 * is not a box: an unusable name, the pool's own name, a non-MANAGED pool, or a name taken by a
 * group that is not MANAGED.
 */
export async function findOrCreateBoxGroup({
  prisma,
  pool,
  instanceName,
  pattern,
  createToken,
}: {
  prisma: Pick<PrismaClient, "workerInstanceGroup" | "workerGroupToken">;
  pool: BoxPool;
  instanceName: string;
  pattern?: RegExp;
  createToken: () => Promise<{ id: string }>;
}): Promise<WorkerInstanceGroup | undefined> {
  if (
    pool.type !== "MANAGED" ||
    instanceName === pool.masterQueue ||
    !isBoxName(instanceName, pattern)
  ) {
    return undefined;
  }

  const existing = await prisma.workerInstanceGroup.findFirst({
    where: { masterQueue: instanceName },
  });
  if (existing) {
    return existing.type === "MANAGED" ? existing : undefined;
  }

  // The group's own token is never used: the box authenticates with its pool's token.
  const token = await createToken();
  try {
    return await prisma.workerInstanceGroup.create({
      data: {
        type: "MANAGED",
        name: instanceName,
        masterQueue: instanceName,
        description: `Box queue for ${instanceName}`,
        workloadType: pool.workloadType,
        tokenId: token.id,
      },
    });
  } catch (error) {
    // Another webapp process created it first.
    if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === "P2002") {
      await prisma.workerGroupToken.delete({ where: { id: token.id } }).catch(() => {});
      const raced = await prisma.workerInstanceGroup.findFirst({
        where: { masterQueue: instanceName },
      });
      return raced?.type === "MANAGED" ? raced : undefined;
    }
    throw error;
  }
}

/** Whether the worker's own (pool) group, or its box group, serves `workerQueue`. */
export function boxServesQueue(
  worker: WorkerQueueConsumer,
  box: WorkerQueueConsumer | undefined,
  workerQueue: string
): boolean {
  return workerServesQueue(worker, workerQueue) || (!!box && workerServesQueue(box, workerQueue));
}
