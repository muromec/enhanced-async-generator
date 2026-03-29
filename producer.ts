import cluster, { type Worker } from "node:cluster";
import assert from "node:assert";
import { pause, setupWait, type Wait } from "./util.ts";
import type {
  DoneMessage,
  ProducerFn,
  TaskMessage,
  TaskResult,
} from "./interface.ts";

class ProducerState<I, O> {
  available: Worker[] = [];
  busy: Record<string, Worker> = {};
  resultBuffer: TaskResult<I, O>[] = [];
  waitAvailable: Wait | null = null;
  waitResult: Wait | null = null;
  lifeCycleState: "running" | "draining" | "done" = "running";
}

function shutdownFreeWorkers<I, O>(state: ProducerState<I, O>) {
  state.lifeCycleState = "draining";
  while (state.available.length > 0) {
    const worker = state.available.pop();
    assert(worker, "worker is defined at this point");
    worker.kill();
    console.log("dissmissed available worker", worker.id);
  }
}

async function processLoop<I, O>(
  state: ProducerState<I, O>,
  input: AsyncGenerator<I>,
) {
  let idx = 0;

  while (true) {
    let freeWorker = state.available.pop();
    if (!freeWorker) {
      state.waitAvailable = setupWait();
      await Promise.race([pause(2_000), state.waitAvailable.promise]);
      continue;
    }
    const jobId = `j_${Date.now()}_${idx++}`;
    const { done, value: payload } = await input.next();
    if (done) {
      state.available.unshift(freeWorker);
      break;
    }
    console.log("send message to", freeWorker.id);
    state.busy[jobId] = freeWorker;
    freeWorker.send({
      rpc: "call",
      workerId: freeWorker.id,
      payload,
      jobId,
    } as TaskMessage<I>);
  }

  console.log("consumed all input draining");
  shutdownFreeWorkers(state);
}

async function* produceResults<I, O>(
  state: ProducerState<I, O>,
): AsyncGenerator<TaskResult<O>> {
  while (
    state.lifeCycleState === "running" ||
    state.lifeCycleState === "draining"
  ) {
    while (state.resultBuffer.length > 0) {
      let res = state.resultBuffer.shift() as TaskResult<I, O>;
      yield res;
    }
    state.waitResult = setupWait();
    await Promise.race([pause(2_000), state.waitResult.promise]);
  }
  console.log("produced all output, exiting result producer");
}

function setupOnlineListener<I, O>(state: ProducerState<I, O>, worker: Worker) {
  worker.on("online", () => {
    if (state.lifeCycleState === "running") {
      state.available.push(worker);
      if (state.waitAvailable) {
        state.waitAvailable.signal();
      }
    } else {
      console.log("dissmiss overcapacity worker", worker.id);
      worker.kill();
    }
  });
}

function setupMessageListener<I, O>(
  state: ProducerState<I, O>,
  worker: Worker,
) {
  console.log("setup worker", worker.id);
  worker.on("message", (msg: DoneMessage<I, O>) => {
    // console.log("parent got event", msg, "from", worker.id);
    if (msg.rpc === "done") {
      delete state.busy[msg.jobId];
      if (state.lifeCycleState === "running") {
        state.available.unshift(worker);
        state.waitAvailable?.signal();
      } else {
        console.log("dissmiss fullfilled worker", worker.id);
        worker.kill();
        if (Object.keys(state.busy).length === 0) {
          state.lifeCycleState = "done";
        }
      }

      state.resultBuffer.push({
        status: msg.status,
        value: msg.ret,
      } as TaskResult<O>);
      state.waitResult?.signal();
    }
  });
}

export function startProducer<I, O>(
  inputGenerator: AsyncGenerator<I>,
  workerCount: number,
) {
  const state = new ProducerState();
  for (let workerId = 0; workerId < workerCount; workerId++) {
    const worker = cluster.fork();
    setupOnlineListener(state, worker);
    setupMessageListener(state, worker);
  }
  processLoop(state, inputGenerator);
  return produceResults<I, O>(state);
}
