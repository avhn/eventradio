import type { Delivery } from "./channel.js";
import { retryAfter } from "./retry-after.js";
import { source, type InputRule } from "./rules.js";
import { hold } from "./source.js";
import { positive } from "./time.js";
import type {
  Attempt,
  Checked,
  Decision,
  Link,
  Online,
  Policy,
  Scope,
  Sink,
  Source,
  Stop,
} from "./types.js";

/** Read credentials again for each request. Pass the signal to the request and its body reader.
 * @example
 * const headers = ({ cursor }: PollRequest) => cursor ? { "If-None-Match": cursor } : {};
 */
export interface PollRequest extends Scope {
  /** Refresh credentials first if the previous attempt asked for it. */
  readonly refresh: boolean;
  /** This is the last cursor or ETag for this source in this session, if any. */
  readonly cursor: string | undefined;
}

type Change<N extends string> = {
  /** Name one event from the source. */
  readonly event: N;
  /** Give the decoder this input without changing it afterwards. */
  readonly raw: unknown;
  /** Supply the size in bytes if you know it. */
  readonly bytes?: number;
};

/** Return one answer after reading the response. Omit the change when nothing changed.
 * One cursor covers the whole source. Changes for unsubscribed names can be skipped.
 * The cursor advances after the subscribed channels accept their inputs, without waiting
 * for listeners to finish. An ordinary decoder can reject an item without stopping the list.
 * If an `ordered` decoder rejects an item, delivery stops and the retry uses the old stream cursor.
 * A pause or lost subscription during delivery also keeps the old stream cursor.
 * A rejection or interrupted snapshot clears the ETag so the server can send a full response.
 * Accept valid repeats on retry. Check operation ids in the listener before applying side
 * effects. See [Polling](architecture.md#polling).
 * @example
 * const unchanged: Answer<"count"> = { nextMs: 30000, status: 304 };
 * const updated: Answer<"count"> = { nextMs: 5000, cursor: "7", change: { event: "count", raw: 3 } };
 * const batch: Answer<"count" | "note"> = {
 *   nextMs: 5000, cursor: "9",
 *   change: [{ event: "note", raw: "New mail" }, { event: "count", raw: 4 }],
 * };
 */
export type Answer<N extends string> = {
  /** Pass the Retry-After header on success or failure. Its minimum wait is capped at 24 hours. */
  readonly retryAfter?: string | null;
} & (
  | {
      /** Choose how to retry, refuse permanently or stop cleanly with "complete". */
      readonly failure: Decision | "complete";
    }
  | {
      /** Wait this many milliseconds from the end of this request. Use a positive safe integer. */
      readonly nextMs: number;
      /** A 304 skips the change. Other responses outside the 2xx range trigger a retry. */
      readonly status?: number;
      /** Omit this field to keep the cursor or send null to clear it. In conditional mode,
       * a 304 or an answer without change keeps the ETag. A replacement ETag must cover
       * at least one subscribed event. */
      readonly cursor?: string | null;
      /** Send one change or a list in order to channels with listeners. Limit the list to limits.count items. */
      readonly change?: Change<N> | readonly Change<N>[];
    }
);

/** Compare raw inputs before decoding. Without a comparison every change is an event.
 * @example
 * const options: PollOptions = { equal: Object.is, connectTimeoutMs: 5000 };
 */
export interface PollOptions<N extends string = string> extends Policy {
  /** Set this for conditional snapshots such as ETags. A new subscription after release
   * needs a full response. Leave it off for a stream cursor that must survive release. */
  readonly conditional?: boolean;
  /** Compare only with the last raw input delivered for this event in this subscription.
   * Return true to skip the new input before decoding it. */
  readonly equal?: (previous: unknown, next: unknown, event: N) => boolean;
}

type Poller<N extends string> = (input: PollRequest) => Answer<N> | PromiseLike<Answer<N>>;

function isList<N extends string>(
  value: Change<N> | readonly Change<N>[],
): value is readonly Change<N>[] {
  return Array.isArray(value);
}

interface Resume {
  cursor: string | undefined;
  /** A conditional cursor covers only these events. */
  events?: ReadonlySet<string>;
  rejected?: { event: string; until: number };
}

function connect<N extends string>(
  attempt: Attempt,
  request: Poller<N>,
  events: object,
  { equal, conditional, connectTimeoutMs = 10000, retryMaxMs = 30000 }: PollOptions<N>,
  resume: Resume,
): Link {
  const { live, clock, fail } = attempt;
  const routes = new Map<string, Delivery>();
  const previous = equal && new Map<string, unknown>();
  let online: Online | undefined, active: AbortController | undefined, cancel: Stop | undefined;
  let newest = 0;
  let deferred = false,
    rejected = false;
  let interrupted: WeakSet<Delivery> | undefined;

  // A withdrawn or replaced join holds back the cursor, not the other events.
  function interrupt(route: Delivery) {
    (interrupted ??= new WeakSet()).add(route);
  }

  function join(sink: Sink) {
    const { event, id } = sink;
    newest = Math.max(newest, id);
    const route = sink as Delivery;
    routes.set(event, route);
    // Losing the last listener interrupts this answer even if the lease stays open.
    route.demand = (active) => {
      if (!active) interrupt(route);
    };
    // Ask for a rejected value again. A decoder can accept the same answer later.
    route.rejected = () => {
      rejected = true;
      previous?.delete(event);
      if (conditional) resume.cursor = undefined;
    };
    if (resume.rejected?.event === event) delete resume.rejected;
    if (conditional && !resume.events?.has(event)) resume.cursor = undefined;
    sink.joined();
    if (deferred && live()) {
      deferred = false;
      cancel?.();
      schedule(clock.now());
    }
    return () => {
      if (routes.get(event) !== sink) return;
      routes.delete(event);
      previous?.delete(event);
      if (conditional && resume.events?.has(event)) resume.cursor = undefined;
    };
  }

  function schedule(at: number) {
    function wake() {
      if (!live()) return;
      const now = clock.now();
      if (now < at) return schedule(at);
      // Another route must not poll past a revoked sink. Its listener may leave
      // during backoff, so never wait longer than the latest possible rejoin.
      if (resume.rejected && now < resume.rejected.until) {
        deferred = true;
        schedule(resume.rejected.until);
        online?.expect(Number.MAX_SAFE_INTEGER);
        return;
      }
      deferred = false;
      for (const route of routes.values()) {
        if (!route.needed()) continue;
        online?.expect(Math.ceil(now + connectTimeoutMs));
        if (live()) void read();
        return;
      }
      // The first answer can arrive during keepMs. Wait for a join, not a request timeout.
      deferred = true;
    }
    cancel = clock.after(Math.max(0, at - clock.now()), wake);
  }

  function deliver({ event, raw, bytes }: Change<N>, ceiling: number, deadline: number) {
    const sink = routes.get(event);
    if (!sink) return routes.size > 0;
    if (interrupted?.has(sink)) return true;
    if (sink.id > ceiling || !sink.needed()) {
      interrupt(sink);
      return live();
    }
    const same = previous?.has(event) && equal?.(previous.get(event), raw, event);
    // The comparison can replace this join before its input is recorded.
    if (interrupted?.has(sink)) return live();
    if (sink.signal.aborted) return false;
    if (!same) {
      previous?.set(event, raw);
      sink.deliver(raw, bytes, false, deadline);
      if (!live()) return false;
      if (sink.signal.aborted && !interrupted?.has(sink)) {
        resume.rejected = { event, until: clock.now() + retryMaxMs };
        return false;
      }
    } else sink.trace?.("duplicate");
    return true;
  }

  function accept(answer: Answer<N>, ceiling: number) {
    const deadline = clock.now() + attempt.limits.ageMs;
    if (!answer || typeof answer !== "object") return fail("decode");
    const floor = answer.retryAfter ? retryAfter(answer.retryAfter.trim(), clock.now()) : 0;
    if (floor) attempt.retryAfter(floor, "now");
    if ("failure" in answer) {
      const reason = answer.failure;
      if (!["retry", "now", "refresh", "refused", "complete"].includes(reason))
        return fail("decode");
      return fail(reason);
    }
    const { nextMs, status = 200, cursor } = answer;
    if (!Number.isInteger(status)) return fail("decode");
    if (status !== 304 && (status < 200 || status >= 300)) return fail("retry");
    const change = status === 304 ? undefined : answer.change;
    if (!positive(nextMs) || (cursor != null && typeof cursor !== "string")) return fail("decode");
    const changes = change === undefined ? [] : isList(change) ? change : [change];
    if (
      changes.length > attempt.limits.count ||
      (cursor && cursor.length * 3 > attempt.limits.bytes)
    )
      return fail("overflow");
    for (const item of changes) {
      if (
        !item ||
        typeof item.event !== "string" ||
        !Object.hasOwn(events, item.event) ||
        !("raw" in item)
      )
        return fail("decode");
    }

    const wait = Math.max(nextMs, floor);
    // Record the cadence before ready or delivery can synchronously pause the client.
    attempt.retryAfter(wait, "now");
    const at = clock.now() + wait;
    online ??= attempt.ready(join);
    online.expect(Number.MAX_SAFE_INTEGER);
    online.beat();
    if (!live()) return;
    // A listener can replace another join while this answer is being delivered.
    ceiling = Math.min(ceiling, newest);
    rejected = false;
    interrupted = undefined;
    const accepted =
      (!resume.rejected || clock.now() >= resume.rejected.until) &&
      changes.every((item) => deliver(item, ceiling, deadline)) &&
      !interrupted;
    if (!live()) return;
    if (!conditional) {
      if (accepted && cursor !== undefined) resume.cursor = cursor ?? undefined;
    } else if (change) {
      // A partial snapshot can replace values covered by the old ETag.
      if (!accepted || newest !== ceiling || rejected) resume.cursor = undefined;
      else if (cursor !== undefined) {
        resume.events = new Set(
          changes.map((item) => item.event).filter((name) => routes.has(name)),
        );
        resume.cursor = resume.events.size ? (cursor ?? undefined) : undefined;
      }
    }
    schedule(at);
  }

  async function read() {
    // Only the first response can supply data to joins made as the source opens.
    const ceiling = online ? newest : Infinity;
    const release = hold(attempt);
    let answer;
    try {
      if (!live()) return;
      active = new AbortController();
      answer = await request({
        signal: active.signal,
        clock,
        cursor: resume.cursor,
        refresh: !online && attempt.refresh,
      });
    } catch (cause) {
      return fail("retry", cause);
    } finally {
      release();
    }
    if (!live()) return;
    active = undefined;
    try {
      accept(answer, ceiling);
    } catch (cause) {
      fail("decode", cause);
    }
  }
  return {
    start: () => void read(),
    stop() {
      cancel?.();
      routes.clear();
      active?.abort();
    },
  };
}

/** Poll one endpoint while anyone listens. Read a bounded response before returning the answer.
 * Each request has its own connectTimeoutMs. A new request waits for the previous one to settle,
 * even after abort. A client lifecycle can pause polling without losing the next due time.
 * Return a failure to override HTTP handling. Use "refused" only for a permanent denial.
 * @example
 * declare function count(signal: AbortSignal): Promise<number>;
 * const inbox = poll(async ({ signal }) => {
 *   const raw = await count(signal);
 *   return { nextMs: raw ? 5000 : 30000, change: { event: "unread", raw } };
 * }, { unread: latest(Number) }, { equal: Object.is });
 */
export function poll<const E extends Readonly<Record<string, InputRule>>>(
  request: Poller<`${keyof E & (string | number)}`>,
  events: Checked<E>,
  options: PollOptions<`${keyof E & (string | number)}`> = {},
): Source<E> {
  return source(
    {
      owner: "owned",
      create() {
        const resume: Resume = { cursor: undefined };
        return (attempt) => connect(attempt, request, events, options, resume);
      },
    },
    events,
    options,
  );
}
