export type ConsumerFn<I, O> = (input: I) => O;
export type AsyncMapFn<I, O> = (input: I) => Promise<O>;
export type AsyncFilterFn<I> = (input: I) => Promise<boolean>;
export type AsyncReduceFn<I, O> = (accumulator: O, input: I) => Promise<O>;

export type TaskMessage<T> = {
  rpc: "call";
  workerId: number;
  jobId: string;
  payload: T;
};

export type DoneMessage<I, O> = {
  rpc: "done";
  jobId: string;
  ret: O | null;
  status: "ok" | "error";
  input: I | null;
};

export type PipelineOptions = {
  workerCount: number;
  jobTimeBudget?: number;
};

export type TaskResultOk<O> = {
  status: "ok";
  value: O;
};

export type TaskResultError = {
  status: "error";
};

export type TaskResult<O> = TaskResultOk<O> | TaskResultError;
