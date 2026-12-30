// SPDX-License-Identifier: MIT
import { createSignal } from "solid-js";

// One kind of request where the newest wins: a run aborts the one before it.
export function createLatest() {
  let current: AbortController | undefined;
  const [loading, setLoading] = createSignal(false);
  const abort = () => current?.abort();

  async function run<T>(
    request: (signal: AbortSignal) => Promise<T>,
    done: (value: T) => void,
    fail?: (err: Error) => void,
  ): Promise<void> {
    abort();
    const ac = new AbortController();
    current = ac;
    setLoading(true);
    try {
      const value = await request(ac.signal);
      if (!ac.signal.aborted) done(value);
    } catch (err) {
      if ((err as Error).name !== "AbortError") fail?.(err as Error);
    } finally {
      if (current === ac) {
        current = undefined;
        setLoading(false);
      }
    }
  }

  // abort() leaves the loading state to the aborted run; stop() clears it now.
  const stop = () => {
    abort();
    current = undefined;
    setLoading(false);
  };

  return { loading, abort, stop, run };
}
