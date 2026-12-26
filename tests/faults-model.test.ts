import { expect, test } from "bun:test";
import fc from "fast-check";
import { createClient, latest, type Channel } from "eventradio";
import { ordered } from "eventradio/ordered";
import { fakeClock, faults, testSource, type FakeClock } from "eventradio/testing";

// Each account has a disjoint range of change numbers. Only a new snapshot
// proves a complete prefix after a break. The sum lets us detect a false prefix.
function session(clock: FakeClock, seed: number, base: number, linked: boolean) {
  let head = base,
    known = base,
    proven = -1;
  const step = linked ? 2 : 1;
  const position = (n: number) => step * n;
  const sum = (n: number) => (n * (n + 1) - base * (base + 1)) / 2;
  function decode(raw: unknown) {
    if (typeof raw !== "number") throw new Error("feed.change: Send a change number.");
    return raw;
  }
  const cuts: { signal: AbortSignal; settle: () => Promise<void> }[] = [];
  const change = ordered({
    ...(linked
      ? { mode: "linked" as const, previous: (n: number) => position(n - 1) }
      : { mode: "dense" as const }),
    position,
    decode(raw: unknown) {
      if (raw === null) proven = -1;
      const n = decode(raw);
      known = Math.max(known, n);
      return n;
    },
    snapshot({ signal }) {
      const { promise, resolve } = Promise.withResolvers<number>();
      cuts.push({
        signal,
        async settle() {
          resolve(head);
          await promise;
        },
      });
      return promise;
    },
    readSnapshot(raw) {
      if (ended) errors.push("late snapshot");
      const n = decode(raw);
      proven = live.status.feed.getSnapshot().ready;
      return { at: position(n), state: sum(n) };
    },
    apply: (state: number, n) => state + n,
  });
  // Derive the expected high-water marks from what reached the decoders, not
  // the fault log. A silent drop cannot tell the client that the tail is missing.
  const highs: number[] = [];
  let lastGauge: number | undefined;
  const wire = testSource(
    {
      change,
      rising: ordered({
        mode: "increasing",
        decode(raw) {
          const n = decode(raw);
          if (n > (highs.at(-1) ?? base)) highs.push(n);
          return n;
        },
        position,
      }),
      gauge: latest(
        (raw) => {
          lastGauge = undefined;
          lastGauge = decode(raw);
          return lastGauge;
        },
        (n) => n % 2 === 0,
      ),
      plain: decode,
    },
    { policy: { retryMinMs: 2, retryMaxMs: 2 } },
  );
  const noisy = faults(wire.source, {
    seed,
    drop: 0.11,
    delay: 0.13,
    reorder: 0.13,
    repeat: 0.16,
    corrupt: 0.06,
    cut: 0.05,
    delayMs: 3,
  });
  const errors: string[] = [];
  let ended = false;
  const live = createClient(
    { feed: noisy.source },
    {
      clock,
      onError: ({ code }) => {
        if (ended || (code !== "decode" && code !== "transport")) errors.push(code);
      },
    },
  );
  const feed = live.events.feed;
  const listeners: { first: number[]; second: number[] }[] = [];
  let gaugeReady = -1;
  function evidence() {
    const { phase, ready } = live.status.feed.getSnapshot();
    if (feed.change.status.getSnapshot().freshness === "current") {
      const pair = feed.change.value.getSnapshot();
      const n = Number(pair?.at) / step;
      if (phase !== "open" || proven !== ready || n < known || n > head || pair?.state !== sum(n))
        errors.push("unproved prefix");
    }
    if (feed.gauge.status.getSnapshot().freshness === "current") {
      const gauge = feed.gauge.value.getSnapshot();
      if (
        phase !== "open" ||
        gaugeReady !== ready ||
        gauge === undefined ||
        gauge !== lastGauge ||
        gauge % 2
      )
        errors.push("unproved replacement");
    }
    for (const channel of [feed.plain, feed.rising]) {
      if (channel.status.getSnapshot().freshness === "current") errors.push("unproved stream");
    }
  }
  function listen<S>(channel: Channel<number, S>, ordered: boolean) {
    const first: number[] = [],
      second: number[] = [];
    listeners.push({ first, second });
    function observe() {
      if (ended) errors.push("late notification");
      evidence();
    }
    channel.status.subscribe(observe);
    channel.value.subscribe(observe);
    channel.on((n) => {
      if (channel === feed.gauge) gaugeReady = live.status.feed.getSnapshot().ready;
      if (n <= base || n > head || (ordered && n <= (first.at(-1) ?? base)))
        errors.push("foreign, duplicate or old change");
      first.push(n);
      evidence();
    });
    channel.on((n) => second.push(n));
    return first;
  }
  listen(feed.change, true);
  const rising = listen(feed.rising, true);
  listen(feed.gauge, false);
  listen(feed.plain, false);
  function check() {
    evidence();
    expect(errors).toEqual([]);
    for (const { first, second } of listeners) expect(first).toEqual(second);
    expect(rising).toEqual(highs);
    expect(cuts.filter(({ signal }) => !signal.aborted).length).toBeLessThanOrEqual(1);
  }
  function open() {
    const peer = wire.at(wire.starts - 1);
    peer.open();
    const active = peer.joins.filter(({ signal }) => !signal.aborted);
    expect(new Set(active.map(({ event }) => event)).size).toBe(active.length);
    check();
  }
  async function reply() {
    for (const cut of cuts.splice(0)) {
      await cut.settle();
      check();
    }
  }
  function late() {
    for (const peer of [wire.at(0), wire.at(wire.starts - 1)]) {
      for (const sink of peer.joins) sink.receive(base + 500);
      peer.fail("refused");
    }
  }
  return {
    async exercise(old?: () => void) {
      open();
      await reply();
      expect(feed.change.status.getSnapshot().freshness).toBe("current");
      for (let i = 1; i <= 36; i++) {
        clock.advance(1);
        if (i === 18) {
          live.pause();
          check();
          live.resume();
        }
        open();
        old?.();
        head++;
        for (const event of ["change", "rising", "gauge", "plain"] as const) {
          wire.raw(event, head);
          check();
        }
        if (i % 3 !== 1) await reply();
      }
      expect(noisy.read().length).toBeGreaterThan(0);
      // Leave both a late proof and old transport callbacks to race the next login.
      live.pause();
      clock.advance(2);
      live.resume();
      open();
      expect(cuts.length).toBeGreaterThan(0);
    },
    end() {
      const counts = listeners.map(({ first }) => first.length);
      ended = true;
      live.end();
      expect(clock.pending()).toBe(0);
      return async () => {
        late();
        await reply();
        check();
        expect(listeners.map(({ first }) => first.length)).toEqual(counts);
        for (const channel of Object.values(feed))
          expect(channel.value.getSnapshot()).toBeUndefined();
      };
    },
    late,
  };
}

test("seeded faults preserve each rule's evidence, ordering and session boundary", async () => {
  await fc.assert(
    fc.asyncProperty(fc.integer({ min: 0, max: 2 ** 32 - 1 }), async (seed) => {
      const clock = fakeClock();
      const first = session(clock, seed, 1000, false);
      await first.exercise();
      const retired = first.end();
      const second = session(clock, seed, 0, true);
      const running = second.exercise(first.late);
      await retired();
      await running;
      const ended = second.end();
      clock.advance(60000);
      await ended();
      await retired();
      expect(clock.pending()).toBe(0);
    }),
    { seed: 37681, numRuns: 64 },
  );
});
