import { enhanceGenerator } from "./queue.ts";
import { type TaskResult } from "./interface.ts";

async function* producer(): AsyncGenerator<number> {
  let idx = 0;
  await Promise.resolve();
  for (let idx = 0; idx < 7; idx++) {
    yield idx;
  }
}

async function mapFn(payload: number) {
  console.log("consume", payload);
  return payload * 11;
}

async function filterFn(payload: TaskResult<number>): Promise<boolean> {
  return payload.status === "ok" && payload.value > 30;
}

async function main() {
  const producerGenerator = enhanceGenerator(producer());
  const results = producerGenerator.multiThreadMap(mapFn, {
    workerCount: 10,
    jobTimeBudget: 5_000,
  });
  const filtered = enhanceGenerator(results).asyncFilter(filterFn);
  if (!results) {
    return;
  }
  for await (let jobResult of filtered) {
    console.log("result", jobResult);
  }
}

await main();
