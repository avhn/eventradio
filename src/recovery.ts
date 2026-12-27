import type { Order, Position, Recovery, Replay, Snapshot } from "./ordered.js";
import {
  Chain,
  change,
  check,
  compare,
  epoch,
  invalidLink,
  requireValid,
  seq,
  sync,
  type Change,
} from "./position.js";
import { charge, overflow, page, type Cut } from "./replay.js";
import type { Projector, Writer } from "./rules.js";
import { bounded, delay, size, type Settings } from "./time.js";
import type { Stop } from "./types.js";

// Only these facts survive a disconnect. A release also drops the value, not the floors.
export function attach<T, S>(
  order: Order<T, S>,
  key: string | undefined,
  report: (cause: unknown) => void,
  policy: Settings,
  recover: (loss: boolean) => Stop,
): Projector {
  let pair: Snapshot<S> | undefined;
  let floor: Position | undefined, through: Position | undefined;
  let predecessor: number | undefined;
  let seeded = false,
    needSnapshot = false;
  let work: ReturnType<typeof start> | undefined;

  function checkpoint(snapshot: Snapshot<S>) {
    const { at, state } = sync(snapshot);
    return { at: check(at), state: sync(state) };
  }

  function start(writer: Writer, current: boolean) {
    const { clock, limits, trace } = writer;
    const live = new Chain<T>(through);
    let request: AbortController | undefined, cut: Cut | undefined;
    let pages = 0,
      failures = 0,
      retry = Infinity,
      deadline = Infinity;
    let cancel: Stop | undefined,
      wakeAt = Infinity;
    let covered = false;

    function expires() {
      return Math.min(
        deadline,
        cut?.until ?? Infinity,
        live.changes.values().next().value?.until ?? Infinity,
      );
    }
    function valid() {
      if (!writer.live()) return false;
      if (current || clock.now() < expires()) return true;
      writer.lost("overflow");
      return false;
    }
    function schedule() {
      const due = Math.min(retry, expires());
      if (due === wakeAt || writer.signal.aborted) return;
      cancel?.();
      wakeAt = due;
      if (due === Infinity) return;
      cancel = clock.after(Math.max(0, due - clock.now()), () => {
        wakeAt = Infinity;
        if (!valid()) return;
        if (clock.now() < retry) return schedule();
        // Let drained start the request after the wake-up releases its slot.
        writer.run(() => {
          retry = Infinity;
        });
      });
    }
    function clearCut() {
      if (cut) charge(writer, -1, -size(cut.next));
      cut = undefined;
    }
    function cancelRequest() {
      for (const old of live.changes.values()) remove(old);
      const previous = request;
      request = undefined;
      deadline = retry = Infinity;
      clearCut();
      cancel?.();
      wakeAt = Infinity;
      previous?.abort();
    }
    writer.signal.addEventListener("abort", cancelRequest, { once: true });

    function remove(item: Change<T>) {
      live.remove(item);
      charge(writer, -1, -item.bytes);
    }
    function raise(at: Position) {
      if (through === undefined || compare(at, through) > 0) through = at;
    }
    function replace(snapshot: Snapshot<S>) {
      if (floor !== undefined && compare(floor, snapshot.at)) predecessor = undefined;
      floor = snapshot.at;
      pair = snapshot;
      raise(floor);
      writer.publish(pair, "stale");
    }
    function commit(item: Change<T>) {
      const base = pair!;
      let state: S;
      try {
        state = sync(order.apply(base.state, item.event));
      } catch (cause) {
        if (valid()) writer.lost("recovery", cause);
        return false;
      }
      if (!valid() || pair !== base) return false;
      floor = item.at;
      predecessor = item.before;
      pair = { at: floor, state };
      writer.publish(pair, current ? "current" : "stale", item.event);
      return valid();
    }
    function drain(chain: Chain<T>, consume?: (item: Change<T>) => void) {
      while (valid()) {
        const item = chain.successor(floor!);
        if (!item) return true;
        const copy = live.changes.get(seq(item.at));
        if (copy && chain !== live) {
          trace?.("duplicate");
          if (!valid()) return false;
        }
        if (!commit(item)) break;
        if (copy) remove(copy);
        consume?.(item);
      }
      return false;
    }
    function input(value: unknown, bytes: number, until: number): true | void {
      if (!valid()) return;
      const item = change(order, value as T, bytes, until, valid);
      if (!valid()) return;
      const { at, before } = item;
      if (through !== undefined && epoch(at) < epoch(through)) return trace?.("duplicate");
      if (floor !== undefined && compare(at, floor) <= 0) {
        if (!compare(at, floor) && predecessor !== undefined) requireValid(before === predecessor);
        return trace?.("duplicate");
      }
      const reset = through !== undefined && epoch(at) > epoch(through);
      raise(at);
      if (reset) {
        needSnapshot = true;
        covered = false;
        cancelRequest();
        if (!valid()) return;
      }
      const base = floor !== undefined && epoch(floor) === epoch(at) ? seq(floor) : -1;
      requireValid(before >= base);
      const extra = item.bytes - bytes;
      if (extra > limits.bytes - writer.bytes) return writer.lost("overflow");
      if (current && !reset && before === base) {
        writer.bytes += extra;
        commit(item);
        writer.bytes -= extra;
        return;
      }
      if (live.overlaps(item)) return trace?.("duplicate");
      writer.bytes += extra;
      live.add(item);
      // Withdraw proof before observers see the gap, then notify the status readers.
      const notify = current && recover(true);
      current = false;
      if (notify || (live.changes.size === 1 && base >= 0 && before > base)) {
        trace?.("gap", reset || order.mode === "linked" ? undefined : seq(at) - base);
        if (notify) {
          trace?.("loss");
          notify();
        }
        if (!valid()) return true;
      }
      trace?.("buffer");
      schedule();
      return true;
    }

    function restore(raw: unknown) {
      const bytes = size(raw) - 1;
      charge(writer, 0, bytes);
      let snapshot: Snapshot<S>;
      try {
        snapshot = checkpoint(order.readSnapshot(raw));
      } finally {
        charge(writer, 0, -bytes);
      }
      if (!valid()) return;
      const { at } = snapshot;
      requireValid(floor === undefined || compare(at, floor) >= 0);
      if (through !== undefined && compare(at, through) < 0)
        requireValid(epoch(at) === epoch(through) && live.covers(at, through));
      for (const item of live.changes.values()) if (compare(item.at, at) <= 0) remove(item);
      needSnapshot = false;
      covered = true;
      if (!pair || compare(pair.at, at)) {
        replace(snapshot);
        if (valid()) trace?.("restored");
      }
    }
    function replay(reply: Exclude<Replay, string>, asked: Recovery) {
      const head = check(reply.head);
      const after = asked.after!;
      requireValid(
        asked.head !== undefined ? !compare(head, asked.head) : compare(head, asked.through!) >= 0,
      );
      raise(head);
      if (epoch(head) !== epoch(after)) {
        needSnapshot = true;
        cancelRequest();
        return;
      }
      if (order.mode === "linked" && asked.head === undefined && !live.pin(head))
        return writer.lost("recovery", invalidLink());
      const result = page(order, writer, reply, after, head, predecessor, live, valid);
      try {
        if (!valid()) return;
        cut = result.cut;
        pages++;
        if (drain(result.chain, result.consume)) covered = !cut;
      } finally {
        result.release();
      }
    }
    function retryLater(cause: unknown) {
      retry = clock.now() + delay(policy, ++failures, clock);
      trace?.("retry");
      if (valid()) report(cause);
    }
    async function ask() {
      const controller = new AbortController();
      const active = () => request === controller && valid();
      request = controller;
      deadline = clock.now() + limits.ageMs;
      schedule();
      const history = !needSnapshot && pair && order.replay;
      const asked: Recovery = {
        key,
        clock,
        signal: controller.signal,
        after: floor,
        through,
        head: cut?.head,
        next: cut?.next,
        limits: {
          count: limits.count - writer.count,
          bytes: limits.bytes - writer.bytes,
          ageMs: limits.ageMs,
        },
      };
      trace?.(history ? "replay" : "snapshot");
      if (!active()) return;
      let answer: unknown,
        failed = false;
      try {
        answer = await (history || order.snapshot)(asked);
      } catch (cause) {
        failed = true;
        answer = cause;
      }
      if (!active()) return;
      // Refusal ends the lease. It needs no room in a possibly full input queue.
      if (!failed && answer === "refused") return writer.lost("refused");
      writer.run(() => {
        if (!active()) return;
        request = undefined;
        if (failed) {
          deadline = Infinity;
          return retryLater(answer);
        }
        clearCut();
        try {
          if (!history) restore(answer);
          else if (answer === "expired") {
            needSnapshot = true;
            trace?.("expired");
          } else replay(answer as Exclude<Replay, string>, asked);
          failures = 0;
        } catch (cause) {
          if (!valid()) return;
          if (cause === overflow) return writer.lost("overflow");
          needSnapshot = true;
          if (history) report(cause);
          else retryLater(cause);
        }
        deadline = Infinity;
      });
    }
    function settle() {
      if (current || !valid()) return;
      if (request || retry !== Infinity) return schedule();
      if (covered) {
        if (!drain(live)) return;
        // A listener may have sent another event during the last commit.
        if (writer.count > live.changes.size) return;
        if (compare(floor!, through!) >= 0) {
          current = true;
          covered = false;
          pages = 0;
          schedule();
          writer.publish(pair, "current");
          return;
        }
        covered = false;
      }
      // Only current resets the count. A listener can expose a gap even during a snapshot.
      if (!needSnapshot && pages === 256) {
        clearCut();
        needSnapshot = true;
        retryLater(new RangeError("Too many replay pages. Use larger pages or a newer seed."));
        return schedule();
      }
      if (writer.count >= limits.count || writer.bytes >= limits.bytes)
        return writer.lost("overflow");
      void ask();
    }
    function begin() {
      if (current) return;
      recover(false)();
      if (!valid() || seeded) return;
      seeded = true;
      const saved = order.seed?.(key);
      if (saved === undefined) return;
      const snapshot = checkpoint(saved);
      if (valid()) replace(snapshot);
    }
    return { writer, begin, input, settle };
  }

  return {
    get retain() {
      return through !== undefined || (seeded && !!order.seed);
    },
    limits: order.limits && bounded(order.limits, policy.limits),
    joined(writer, _, current) {
      work = start(writer, current);
      writer.run(work.begin);
    },
    input(value, writer, bytes, until) {
      if (writer === work?.writer) return work.input(value, bytes, until);
    },
    drained(writer) {
      if (writer === work?.writer) work.settle();
    },
    invalid() {
      needSnapshot = true;
    },
    stop(reason) {
      if (work?.writer.signal.aborted) work = undefined;
      if (reason === "release" || reason === "end") pair = undefined;
      if (reason === "end") floor = through = predecessor = undefined;
    },
  };
}
