import { pause } from "./util.ts";
import type { ConsumerFn, TaskMessage, DoneMessage } from "./interface";
import assert from "node:assert";

function addJitter(timeMs: number | null): number | null {
  if (!timeMs) {
    return timeMs;
  }
  return timeMs + Math.floor(Math.random() * timeMs * 0.1);
}

async function processJob<I, O>(
  consumerFn: ConsumerFn<I, O>,
  payload: I,
  timeBudget: number | null,
): Promise<{ ret: O; isOk: true } | { isOk: false; ret: null }> {
  const budgetedP = pause(addJitter(timeBudget));
  try {
    const ret = await consumerFn(payload);
    return { ret, isOk: true };
  } catch (e) {
    return { isOk: false, ret: null };
  } finally {
    await budgetedP;
  }
}

export function startConsumer<I, O>(
  consumerFn: ConsumerFn<I, O>,
  timeBudget: number | null,
) {
  assert(process.send, "should have process.send in a consumer");
  process.on("message", async (event) => {
    assert(process.send, "should have process.send in a consumer");

    const { jobId, payload } = event as TaskMessage<I>;
    process.send({ rpc: "ack" });
    const { isOk, ret } = await processJob(consumerFn, payload, timeBudget);
    process.send({
      rpc: "done",
      jobId,
      ret,
      status: isOk ? "ok" : "error",
    } as DoneMessage<I, O>);
  });
}
