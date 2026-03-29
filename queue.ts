import cluster from "node:cluster";
import { startConsumer } from "./consumer.ts";
import { startProducer } from "./producer.ts";
import type {
  AsyncMapFn,
  AsyncFilterFn,
  PipelineOptions,
  AsyncReduceFn,
  TaskResult,
} from "./interface.ts";

function makeMultyThreadMap<I, O>(input: AsyncGenerator<I>) {
  return function multiThreadMap(
    mapFn: AsyncMapFn<I, O>,
    options: PipelineOptions,
  ) {
    if (cluster.isPrimary) {
      return startProducer<I, O>(input, options.workerCount);
    } else {
      return startConsumer(mapFn, options.jobTimeBudget || null) as never;
    }
  };
}

function makeAsyncMap<I, O>(input: AsyncGenerator<I>) {
  return async function* asyncMap(mapFn: AsyncMapFn<I, O>): AsyncGenerator<O> {
    for await (let inputIter of input) {
      yield await mapFn(inputIter);
    }
  };
}

function makeAsyncFilter<I>(input: AsyncGenerator<I>) {
  return async function* asyncFilter(
    filterFn: AsyncFilterFn<I>,
  ): AsyncGenerator<I> {
    for await (let inputIter of input) {
      if (await filterFn(inputIter)) {
        yield inputIter;
      }
    }
  };
}

function makeAsyncReduce<I, O>(input: AsyncGenerator<I>) {
  return async function asyncReduce(
    reduceFn: AsyncReduceFn<I, O>,
    start: O,
  ): Promise<O> {
    let accumulator: O = start;
    for await (let inputIter of input) {
      accumulator = await reduceFn(accumulator, inputIter);
    }
    return accumulator;
  };
}

class WrappedGenerator<T> {
  public asyncMap: <O>(mapFn: AsyncMapFn<T, O>) => AsyncGenerator<O>;
  public multiThreadMap: <O>(
    mapFn: AsyncMapFn<T, O>,
    options: PipelineOptions,
  ) => AsyncGenerator<TaskResult<O>>;
  public asyncFilter: (filterFn: AsyncFilterFn<T>) => AsyncGenerator<T>;
  public asyncReduce: <O>(
    reduceFn: AsyncReduceFn<T, O>,
    start: O,
  ) => Promise<O>;

  constructor(input: AsyncGenerator<T>) {
    this.asyncMap = makeAsyncMap(input);
    this.asyncFilter = makeAsyncFilter(input);
    this.asyncReduce = makeAsyncReduce(input);
    this.multiThreadMap = makeMultyThreadMap(input);
  }
}

export function enhanceGenerator<I>(input: AsyncGenerator<I>) {
  return new WrappedGenerator(input);
}
