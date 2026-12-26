import { expect, test } from "bun:test";
import { createClient, latest, source, type Online, type Stop } from "eventradio";
import { setup } from "./helper.js";

type State = "connected" | "disconnected" | "destroyed";

function owner(initial: State) {
  let state = initial;
  const observers = new Set<Stop>();
  const readers = new Set<(value: number) => void>();
  const history: ((value: number) => void)[] = [];
  const other = () => {};
  observers.add(other);
  readers.add(other);
  let attaches = 0,
    detaches = 0,
    releases = 0;
  const feed = source(
    {
      owner: "borrowed",
      create: () => (attempt) => {
        let online: Online | undefined;
        function changed() {
          if (state === "destroyed") return attempt.fail("complete");
          if (state === "disconnected") return online?.down();
          if (online && !online.signal.aborted) return;
          online = attempt.ready((sink) => {
            history.push(sink.receive);
            readers.add(sink.receive);
            sink.joined();
            return () => {
              releases++;
              readers.delete(sink.receive);
            };
          });
        }
        return {
          start() {
            attaches++;
            observers.add(changed);
            changed();
          },
          stop() {
            detaches++;
            observers.delete(changed);
          },
        };
      },
    },
    { sample: latest(Number) },
    { keepMs: 10, silenceMs: 1 },
  );
  const time = setup();
  const live = createClient({ feed }, time);
  const { sample } = live.events.feed;
  const log: number[] = [];
  const listen = () => sample.on((n) => log.push(n));
  return {
    ...time,
    live,
    sample,
    listen,
    log,
    history,
    set(next: State) {
      state = next;
      for (const observe of observers) observe();
    },
    send(n: number) {
      for (const receive of readers) receive(n);
    },
    counts: () => [attaches, detaches, releases],
    detached() {
      expect(observers).toEqual(new Set([other]));
      expect(readers).toEqual(new Set([other]));
      expect(time.clock.pending()).toBe(0);
    },
  };
}

test("only the owner can replace a borrowed link or set its deadline", () => {
  const time = setup();
  const feed = source(
    {
      owner: "borrowed",
      create: () => (attempt) => ({
        start() {
          const online = attempt.ready((sink) => {
            sink.joined();
            return () => {};
          });
          online.expect(time.clock.now() + 5);
          attempt.rebuild();
        },
        stop() {},
      }),
    },
    { sample: Number },
  );
  const live = createClient({ feed }, time);
  live.events.feed.sample.on(() => {});
  time.clock.advance(1000);
  expect(live.status.feed.getSnapshot()).toMatchObject({ phase: "open", ready: 1 });
  expect(time.errors).toEqual([]);
  live.end();
});

for (const initial of ["connected", "disconnected"] as const) {
  test(`an initially ${initial} owner reconnects without another attachment`, () => {
    const peer = owner(initial);
    const { live, clock, sample, history, log } = peer;
    const stop = peer.listen();
    const status = live.status.feed.getSnapshot;
    expect(status().phase).toBe(initial === "connected" ? "open" : "offline");
    peer.set("connected");
    peer.send(1);
    peer.set("disconnected");
    clock.advance(60000);
    expect(status()).toMatchObject({ phase: "offline", failures: 0, retryAt: null });
    expect(sample.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
    expect(peer.counts()).toEqual([1, 0, 1]);
    peer.set("connected");
    history[0]!(2);
    peer.send(3);
    expect(log).toEqual([1, 3]);
    expect(status().ready).toBe(2);
    stop();
    clock.advance(10);
    peer.detached();
    peer.listen();
    expect(status().ready).toBe(3);
    live.pause();
    peer.detached();
    live.resume();
    expect(status().ready).toBe(4);
    live.end();
    peer.detached();
    expect(peer.counts()).toEqual([3, 3, 4]);
    expect(peer.errors).toEqual([]);
  });
}

test("an owner destroyed before attachment ends cleanly and does not come back on resume", () => {
  const peer = owner("destroyed");
  peer.listen();
  peer.detached();
  peer.live.pause();
  peer.live.resume();
  peer.listen();
  expect(peer.sample.status.getSnapshot().phase).toBe("ended");
  expect(peer.counts()).toEqual([1, 1, 0]);
  expect(peer.errors).toEqual([]);
  peer.live.end();
  peer.detached();
});

test("a disconnect with no listeners releases even the held attachment", () => {
  const peer = owner("connected");
  peer.listen()();
  peer.set("disconnected");
  peer.detached();
  peer.set("connected");
  expect(peer.counts()).toEqual([1, 1, 1]);
  peer.live.end();
});
