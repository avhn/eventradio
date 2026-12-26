import { input } from "./input.js";
import { source } from "./rules.js";
import type {
  Adapter,
  Checked,
  Clock,
  Events,
  Failure,
  Keyed,
  Online,
  Payload,
  Policy,
  Rule,
  Sink,
  Source,
  Stop,
} from "./types.js";

/** Move time in a test without waiting for real timers.
 * @example
 * const time: FakeClock = fakeClock();
 * time.advance(100);
 */
export interface FakeClock extends Clock {
  /** Run tasks through this many more milliseconds, including new tasks in that interval. */
  readonly advance: (ms: number) => void;
  /** Change the wall time without running tasks. A negative change sets it back. */
  readonly jump: (ms: number) => void;
  /** Count tasks that have not run or been cancelled. */
  readonly pending: () => number;
  /** Count the random samples used so far. */
  readonly draws: () => number;
}

/** Start at zero unless given a time in milliseconds. Repeat the last sample when the list runs out.
 * @example
 * const clock = fakeClock([0, 0.5]);
 * clock.jump(60000);
 * clock.advance(0);
 */
export function fakeClock(samples: readonly number[] = [0], startMs = 0): FakeClock {
  const tasks = new Set<{ at: number; run: Stop }>();
  let now = startMs,
    draws = 0;
  return {
    now: () => now,
    random: () => samples[Math.min(draws++, samples.length - 1)] ?? 0,
    pending: () => tasks.size,
    draws: () => draws,
    jump(ms) {
      now += ms;
    },
    after(ms, run) {
      const task = { at: now + ms, run };
      tasks.add(task);
      return () => {
        tasks.delete(task);
      };
    },
    advance(ms) {
      if (!Number.isFinite(ms) || ms < 0)
        throw new RangeError("Use a nonnegative delay or call jump to set the clock back.");
      const end = now + ms;
      for (let i = 0; ; i++) {
        let next: { at: number; run: Stop } | undefined;
        for (const task of tasks) if (!next || task.at < next.at) next = task;
        if (!next || next.at > end) break;
        if (i >= 10000)
          throw new Error("Too many tasks ran in one advance. Check for a timer loop.");
        now = Math.max(now, next.at);
        tasks.delete(next);
        next.run();
      }
      now = Math.max(now, end);
    },
  };
}

/** Keep a peer after it stops to send late answers in a test.
 * @example
 * const drop = (peer: Peer) => peer.down();
 */
export interface Peer {
  /** Make this connection ready for subscriptions. */
  readonly open: Stop;
  /** Drop this connection. A borrowed peer can open again. */
  readonly down: Stop;
  /** End this attempt for the given reason. */
  readonly fail: (reason: Failure) => void;
  /** Inspect all join attempts in order, including retired subscriptions. */
  readonly joins: readonly Sink[];
  /** Count released subscriptions. */
  readonly leaves: number;
  /** Count calls to stop this link. */
  readonly stops: number;
}

type Args<D, V> = D extends Keyed<infer A, Rule> ? [keys: Readonly<A>, value: V] : [value: V];

/** Drive a single source without starting a server.
 * @example
 * const wire: TestSource<{ line: typeof String }> = testSource({ line: String });
 * @example
 * const prices = testSource({ quote: keyed(Number) });
 * const live = createClient({ prices: prices.source });
 * live.events.prices.quote("NOVA").on(console.log);
 * prices.at(0).open();
 * prices.raw("quote", ["NOVA"], 13);
 * live.end();
 */
export interface TestSource<E extends Events> {
  /** Pass this source to one client. */
  readonly source: Source<E>;
  /** Count attempts that have started. */
  readonly starts: number;
  /** Choose an attempt by its index, starting at zero. */
  readonly at: (index: number) => Peer;
  /** Send a decoded fixture, with its key arguments if needed. */
  readonly emit: (
    ...args: {
      [K in keyof E & (string | number)]: [`${K}`, ...Args<E[K], Payload<E[K]>>];
    }[keyof E & (string | number)]
  ) => void;
  /** Send input through the decoder. For a keyed event, put the arguments you would
   * pass to the channel, such as quote("NOVA"), in an array before the value. */
  readonly raw: (
    ...args: { [K in keyof E & (string | number)]: [`${K}`, ...Args<E[K], unknown>] }[keyof E &
      (string | number)]
  ) => void;
}

/** Open each connection explicitly. Joins succeed at once unless you hold the answer.
 * @example
 * const wire = testSource({ quote: Number }, { holdAck: true });
 */
export function testSource<const E extends Events>(
  events: Checked<E>,
  options: {
    /** Choose who reconnects. By default the client does. */
    readonly owner?: Adapter["owner"];
    /** Wait for the test to call joined on each sink. */
    readonly holdAck?: boolean;
    /** Override this source's limits and timeouts. */
    readonly policy?: Policy;
  } = {},
): TestSource<E> {
  const bus = input();
  const peers: Peer[] = [];
  const spec = source<E>(
    {
      owner: options.owner ?? "owned",
      create: () => (attempt) => {
        const joins: Sink[] = [];
        let online: Online | undefined,
          opening = false,
          dropped = false;
        const peer = {
          joins,
          leaves: 0,
          stops: 0,
          fail: attempt.fail,
          open() {
            if (opening || (online && !online.signal.aborted)) return;
            opening = true;
            dropped = false;
            online = attempt.ready((sink) => {
              joins.push(sink);
              const leave = bus.join(sink);
              if (!options.holdAck) sink.joined();
              return () => {
                peer.leaves++;
                leave();
              };
            });
            opening = false;
            if (dropped) online.down();
          },
          down() {
            if (opening) dropped = true;
            else online?.down();
          },
        };
        return {
          start() {
            peers.push(peer);
          },
          stop() {
            peer.stops++;
          },
        };
      },
    },
    events,
    options.policy,
  );
  function send(decoded: boolean, event: string, first: unknown, second?: unknown) {
    const rule = events[event];
    if (typeof rule === "object" && "key" in rule)
      bus.send(event, rule.key(...(first as never[])), second, undefined, decoded);
    else bus.send(event, undefined, first, undefined, decoded);
  }
  return {
    source: Object.assign(spec, { claim: bus.claim }),
    get starts() {
      return peers.length;
    },
    at(index) {
      const peer = peers[index];
      if (!peer)
        throw new RangeError(
          `Attempt ${index} has not started. Subscribe first or advance the clock.`,
        );
      return peer;
    },
    emit: (...[event, first, second]) => send(true, event, first, second),
    raw: (...[event, first, second]) => send(false, event, first, second),
  };
}
