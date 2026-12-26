import { createClient } from "./client.js";
import { fakeClock, type FakeClock } from "./fake-clock.js";
import type { Definition } from "./rules.js";
import type { Adapter, Attempt, Decoder, Limits, Problem, Sink, Source } from "./types.js";

type Action = () => void | Promise<void>;

/** Drive a numeric sample through the real adapter. Each action should finish only after
 * the source has processed it. Omit the peer only for a local producer with no connection.
 * @example
 * const sendOne = async (fixture: Harness) => {
 *   await fixture.open();
 *   await fixture.send(1);
 * };
 */
export interface Harness {
  /** Return a fresh source with the supplied limits and a positive keepMs. */
  readonly source: Source<{ readonly sample: Decoder<number> }>;
  /** Complete the current opening, or do nothing for an always ready input. */
  readonly open: Action;
  /** Deliver one sample through the current connection. */
  readonly send: (value: number) => void | Promise<void>;
  /** Send one input larger than the supplied byte limit. */
  readonly overflow: Action;
  /** Expose the other end of the connection, not the client's status. */
  readonly peer?: {
    /** Drop the current connection. A borrowed owner must wait for open to reconnect. */
    readonly down: Action;
    /** Reject an opening before it becomes ready. */
    readonly refuse: Action;
    /** Save a callback that sends a sample on this connection even after detachment. */
    readonly capture: () => Action;
    /** Count connection attempts or attachments since the fixture was made. */
    readonly starts: number;
    /** Count connections or attachments that have not been fully cleaned up. */
    readonly active: number;
    /** Count exactly one credential read per owned attempt and none for a borrowed link. */
    readonly credentials: number;
    /** Count connections closed by the adapter, not by the server. */
    readonly closes: number;
  };
}

function check(ok: boolean, instruction: string) {
  if (!ok) throw new Error(`feed.sample: ${instruction}.`);
}

// Count logical joins too. A broadcast need not send a subscribe message to the peer.
function observe(fixture: Harness) {
  const spec = fixture.source as Harness["source"] & Definition;
  const adapter = spec["eventradio.v1.adapter"];
  const counts = { starts: 0, stops: 0, joins: 0, leaves: 0 };
  let attempt: Attempt, last: Sink;
  const observed: Adapter = {
    owner: adapter.owner,
    create(scope) {
      const make = adapter.create(scope);
      return (next) => {
        counts.starts++;
        attempt = next;
        const link = make({
          ...next,
          ready: (join) =>
            next.ready((sink) => {
              last = sink;
              counts.joins++;
              const leave = join(sink);
              return () => {
                counts.leaves++;
                leave();
              };
            }),
        });
        return {
          start: () => link.start(),
          ...(link.probe && { probe: () => link.probe!() }),
          stop() {
            counts.stops++;
            link.stop();
          },
        };
      };
    },
  };
  return {
    feed: { ...fixture.source, "eventradio.v1.adapter": observed },
    counts,
    owned: adapter.owner === "owned",
    keep: spec.policy.keepMs ?? 100,
    refuse: () => attempt.fail("refused"),
    capture: () => {
      check(!!last, "Finish the join before sending callbacks");
      return last.receive;
    },
  };
}

function setup(make: Parameters<typeof checkAdapter>[0]) {
  const clock = fakeClock();
  const fixture = make(clock, { count: 8, bytes: 1024, ageMs: 1000 });
  const { peer } = fixture;
  const observed = observe(fixture);
  const { feed, counts, owned } = observed;
  const errors: Problem[] = [];
  const live = createClient({ feed }, { clock, onError: (p) => errors.push(p) });
  const { sample } = live.events.feed;
  const seen: number[] = [];
  const listen = () => sample.on((n) => seen.push(n));
  function attempts(n: number) {
    check(
      counts.starts === n && (!peer || peer.starts === n),
      `Check the attempt count. It should be ${n}`,
    );
    check(!peer || peer.credentials === (owned ? n : 0), "Read credentials once per owned attempt");
  }
  function clean() {
    check(
      counts.stops === counts.starts && counts.joins === counts.leaves,
      "Release each link and join once",
    );
    check(!peer || peer.active === 0, "Remove every listener and release the connection");
    check(owned || !peer?.closes, "Leave the borrowed connection open");
    check(!clock.pending(), "Cancel all timers on release");
  }
  return { ...observed, fixture, peer, clock, errors, live, sample, seen, listen, attempts, clean };
}

type Case = (test: ReturnType<typeof setup>) => Promise<void>;
const cases: Record<string, Case> = {
  async "status alone starts nothing and a partial opening can be stopped"(test) {
    const { live, sample, clock, attempts, fixture, errors } = test;
    live.status.feed.subscribe(() => {});
    sample.status.subscribe(() => {});
    sample.value.getSnapshot();
    attempts(0);
    check(
      !clock.pending() && !clock.draws() && !fixture.peer?.active,
      "Wait for a listener before scheduling work",
    );
    sample.on(() => {});
    live.end();
    await fixture.open();
    check(!errors.length && sample.status.getSnapshot().phase === "ended", "Ignore a late opening");
  },
  async "listeners share one join and release it after keepMs"(test) {
    const { fixture, counts, attempts, keep, clock, seen, sample, listen, clean, errors } = test;
    const first = listen(),
      second = listen(),
      read = sample.value.subscribe(() => {});
    await fixture.open();
    attempts(1);
    check(counts.joins === 1, "Join once for all listeners");
    await fixture.send(1);
    first();
    first();
    await fixture.send(2);
    second();
    check(
      seen.join() === "1,1,2" && sample.value.getSnapshot() === 2,
      "Deliver once to each remaining listener",
    );
    read();
    clock.advance(keep - 1);
    check(!counts.leaves && !counts.stops, "Keep the last join until keepMs expires");
    clock.advance(1);
    clean();
    check(!errors.length, "Release without reporting a failure");
  },
  async "only the owner reconnects after a break"(test) {
    const { peer, fixture, owned, live, sample, clock, listen, attempts, seen } = test;
    listen();
    await fixture.open();
    if (peer) await peer.down();
    else live.pause();
    const { phase, retryAt } = live.status.feed.getSnapshot();
    if (owned) {
      check(
        phase === "waiting" && retryAt !== null && retryAt > clock.now(),
        "Back off before reconnecting",
      );
      clock.advance(retryAt! - clock.now());
    } else if (peer) {
      check(phase === "offline" && !clock.pending(), "Wait for the borrowed owner to reconnect");
    } else live.resume();
    await fixture.open();
    attempts(owned || !peer ? 2 : 1);
    await fixture.send(2);
    const health = sample.status.getSnapshot();
    check(
      health.losses === 1 && health.ready === 2 && seen.join() === "2",
      "Rejoin once after a break",
    );
  },
  async "old callbacks are inert after a new attempt and after end"(test) {
    const { fixture, peer, owned, capture, attempts, live, sample, listen, seen, errors } = test;
    listen();
    await fixture.open();
    const old = capture(),
      late = peer?.capture();
    live.pause();
    check(
      !peer || (!peer.active && peer.closes === Number(owned)),
      "Detach on pause and close only an owned connection",
    );
    live.resume();
    await fixture.open();
    attempts(2);
    const current = capture(),
      after = peer?.capture();
    old(3);
    await late?.();
    await fixture.send(4);
    live.end();
    current(5);
    await after?.();
    check(
      !errors.length && seen.join() === "4" && sample.value.getSnapshot() === undefined,
      "Ignore callbacks from retired attempts",
    );
  },
  async "a permanent refusal survives remount and resume"(test) {
    const { peer, refuse, live, listen, sample, attempts, clock, errors } = test;
    const stop = listen();
    if (peer) await peer.refuse();
    else refuse();
    stop();
    listen();
    live.pause();
    live.resume();
    clock.advance(60000);
    attempts(1);
    check(
      sample.status.getSnapshot().phase === "refused" &&
        errors.length === 1 &&
        errors[0]?.code === "refused",
      "Latch a proven refusal and report it once",
    );
  },
  async "oversized input breaks coverage without delivery"(test) {
    const { fixture, listen, seen, sample, errors } = test;
    listen();
    await fixture.open();
    await fixture.overflow();
    const health = sample.status.getSnapshot();
    check(
      !seen.length &&
        health.losses === 1 &&
        health.freshness === "stale" &&
        errors.length === 1 &&
        errors[0]?.code === "overflow",
      "Reject oversized input and report overflow once",
    );
  },
};

/** Get independent cases for any test runner. Each run creates a clock and calls the factory
 * once. Await the run to catch a failed check. Use a peer for a network adapter.
 * The checks require one credential read per owned attempt, even for a public feed.
 * Count calls to a test provider. An owned adapter with no such lookup cannot pass all
 * the checks. A borrowed adapter must not read credentials or close the connection.
 * @example
 * const cases = checkAdapter((_clock, limits) => {
 *   const bus = local({ sample: Number }, limits);
 *   return {
 *     source: bus.source,
 *     open() {},
 *     send: n => bus.emit("sample", n),
 *     overflow: () => bus.emit("sample", 1, limits.bytes + 1),
 *   };
 * });
 * for (const item of cases) await item.run();
 * @example
 * const cases = checkAdapter((_clock, limits) => {
 *   let attempt: Attempt, receive: Sink["receive"];
 *   const peer = {
 *     starts: 0, active: 0, credentials: 0, closes: 0,
 *     down: () => attempt.fail("retry"),
 *     refuse: () => attempt.fail("refused"),
 *     capture() {
 *       const saved = receive;
 *       return () => saved(99);
 *     },
 *   };
 *   function readCredentials() {
 *     peer.credentials++;
 *     return "test";
 *   }
 *   const adapter: Adapter = {
 *     owner: "owned",
 *     create: () => next => ({
 *       start() {
 *         attempt = next;
 *         peer.starts++;
 *         if (readCredentials()) peer.active++;
 *       },
 *       stop() { peer.active--; peer.closes++; },
 *     }),
 *   };
 *   return {
 *     source: source(adapter, { sample: Number }, { limits }),
 *     peer,
 *     open() {
 *       attempt.ready(sink => {
 *         receive = sink.receive;
 *         sink.joined();
 *         return () => {};
 *       });
 *     },
 *     send: n => receive(n),
 *     overflow: () => receive(1, limits.bytes + 1),
 *   };
 * });
 * for (const item of cases) await item.run();
 */
export function checkAdapter(make: (clock: FakeClock, limits: Limits) => Harness): readonly {
  /** Register this name with the test runner. */
  readonly name: string;
  /** Run the case and reject with the rule that failed. */
  readonly run: () => Promise<void>;
}[] {
  return Object.entries(cases).map(([name, exercise]) => ({
    name,
    async run() {
      const test = setup(make);
      try {
        check(!test.owned || !!test.peer, "Supply a controllable peer for an owned source");
        check(test.keep > 0, "Use a positive keepMs to check delayed release");
        await exercise(test);
      } finally {
        test.live.end();
      }
      test.clean();
    },
  }));
}
