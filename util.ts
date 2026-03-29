import assert from "node:assert";

export function pause(timeMs: number | null): Promise<void> {
  // console.log('pause for', timeMs);
  if (!timeMs) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    setTimeout(resolve, timeMs);
  });
}

export type Wait = {
  promise: Promise<void>;
  signal: () => void;
};

export function setupWait(): Wait {
  let signal: Wait["signal"] | null = null;
  const promise = new Promise<void>((resolve) => {
    signal = () => {
      resolve();
    };
  });

  assert(signal, "signal is set");
  return { signal, promise };
}

function toGenerator<T>(input: T): AsyncGenerator<T> {
  return (async function* () {
    yield input as T;
  })();
}

export function ensureGenerator<T>(input: AsyncGenerator<T> | Promise<T>) {
  return "next" in input ? (input as AsyncGenerator<T>) : toGenerator(input);
}
