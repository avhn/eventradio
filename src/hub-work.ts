import { thenable } from "./list.js";
import type { HubOptions } from "./server.js";
import { whole } from "./time.js";
import type { Clock, Stop } from "./types.js";

// Reserve space until the application actually stops, even if it ignores cancellation.
export function work<User>(
  clock: Clock,
  limit: number,
  perUser?: HubOptions<User>["pendingPerUser"],
) {
  const { id, limit: share = 0 } = perUser ?? {};
  if (perUser !== undefined) {
    if (typeof id !== "function") throw new TypeError("createHub: Supply pendingPerUser.id.");
    whole("createHub", "pendingPerUser.limit", share);
    if (share >= limit)
      throw new RangeError("createHub: Set pendingPerUser.limit below limits.pending.");
  }
  const counts = new Map<string, number>();
  let pending = 0;
  return function run<T>(
    user: User,
    controller: AbortController,
    deadline: number,
    start: (live: () => boolean) => T | Promise<T>,
    finish: (result: T | undefined, failure?: 4000 | 4008) => void,
    release: Stop,
  ) {
    const { signal } = controller;
    function reject(failure?: 4000 | 4008) {
      pending--;
      release();
      if (!signal.aborted) finish(undefined, failure);
    }
    // Reserve before calling id. It can start another check or close this socket.
    if (++pending > limit) return reject(4008);
    if (clock.now() >= deadline) return reject(4000);
    let owner: string | undefined;
    if (id) {
      try {
        owner = id(user);
      } catch {
        return reject();
      }
      if (signal.aborted || typeof owner !== "string" || !owner) return reject();
      if (clock.now() >= deadline) return reject(4000);
      const used = counts.get(owner) ?? 0;
      if (used >= share) return reject(4008);
      counts.set(owner, used + 1);
    }
    const live = () => !signal.aborted && clock.now() < deadline;
    let cancel: Stop | undefined;
    function stop() {
      cancel?.();
      signal.removeEventListener("abort", stop, { capture: true });
    }
    function timeout() {
      finish(undefined, 4000);
      controller.abort();
    }
    function expire() {
      if (signal.aborted) return;
      if (live()) cancel = clock.after(deadline - clock.now(), expire);
      else timeout();
    }
    function settle(value?: T) {
      pending--;
      if (owner) {
        const left = counts.get(owner)! - 1;
        if (left) counts.set(owner, left);
        else counts.delete(owner);
      }
      release();
      stop();
      if (signal.aborted) return;
      if (live()) finish(value);
      else timeout();
    }
    let value: T | Promise<T>;
    // Cancel the timer before application listeners can stop the abort event.
    signal.addEventListener("abort", stop, { capture: true });
    try {
      value = start(live);
      if (thenable(value)) {
        if (!signal.aborted) expire();
        void Promise.resolve(value).then(settle, () => settle());
        return;
      }
    } catch {
      settle();
      return;
    }
    settle(value);
  };
}
