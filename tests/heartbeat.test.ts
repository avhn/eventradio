import { expect, test } from "bun:test";
import { createClient, latest } from "eventradio";
import { socketIO, type SocketAcks } from "eventradio/socket-io";
import { setup } from "./helper.js";
import { Peer } from "./socket-io-peer.js";

type Check = NonNullable<SocketAcks["heartbeat"]>;

function callback(peer: Peer, index = 0) {
  const answer = peer.writes[index]?.at(-1);
  if (typeof answer !== "function") throw new Error("Expected a heartbeat callback.");
  return (...args: unknown[]) => {
    Reflect.apply(answer, undefined, args);
  };
}

function fixture(check?: Check, owned = false, immediate = true, peer = new Peer()) {
  const time = setup();
  const samples: number[] = [];
  const answers: (readonly unknown[])[] = [];
  const feed = socketIO(
    owned ? () => peer : peer,
    { sample: latest(Number) },
    {
      answerTimeoutMs: 20,
      protocol: {
        heartbeat: { everyMs: 10, immediate, confirms: true, frame: () => ["ping"] },
        read: ([event, data]) => (event === "pong" ? { type: "pong" } : { event, data }),
      },
      acks: {
        heartbeat: check ?? {
          accept(args) {
            answers.push(args);
            return args[0] === "ok";
          },
          onRoundTrip(ms) {
            samples.push(ms);
          },
        },
      },
    },
  );
  const live = createClient({ feed }, time);
  const seen: number[] = [];
  live.events.feed.sample.on((n) => seen.push(n));
  return { ...time, peer, live, answers, samples, seen, status: live.status.feed.getSnapshot };
}

test("a checked heartbeat requires explicit confirmation before opening a socket", () => {
  let calls = 0;
  for (const protocol of [
    { read: () => undefined },
    { read: () => undefined, heartbeat: { everyMs: 10, frame: () => ["ping"] as const } },
  ]) {
    expect(() =>
      socketIO(
        () => {
          calls++;
          return new Peer();
        },
        { sample: Number },
        { protocol, acks: { heartbeat: { accept: () => true } } },
      ),
    ).toThrow(/acks\.heartbeat.*heartbeat\.confirms.*true/);
  }
  expect(calls).toBe(0);
});

test("a synchronous callback works on the first emit and each new interval", () => {
  class Instant extends Peer {
    override emit(name: string, ...args: unknown[]) {
      super.emit(name, ...args);
      callback(this, this.writes.length - 1)(null, "ok", 2);
      return this;
    }
  }
  const { peer, clock, live, answers, samples, status } = fixture(
    undefined,
    false,
    true,
    new Instant(),
  );
  peer.up();
  expect(samples).toEqual([0]);
  const opened = status();
  clock.advance(10);
  expect(status()).toBe(opened);
  peer.down();
  peer.up();
  peer.up();
  expect(answers).toEqual([
    ["ok", 2],
    ["ok", 2],
    ["ok", 2],
  ]);
  expect(samples).toEqual([0, 0, 0]);
  live.end();
  expect(clock.pending()).toBe(0);
});

for (const args of [[null], [null, "wrong"], [new Error("timeout"), "ok"], [false, "ok"]]) {
  test(`only a valid first answer counts: ${String(args[0])}, ${String(args[1])}`, () => {
    const { peer, clock, live, answers, samples, status, seen } = fixture(undefined, true, false);
    peer.up();
    clock.advance(10);
    const ack = callback(peer);
    ack(...args);
    ack(null, "ok");
    peer.incoming("sample", 4);
    peer.incoming("pong");
    for (const ping of peer.io.listeners("ping")) ping();
    clock.advance(20);
    expect(seen).toEqual([4]);
    expect(status().phase).toBe("waiting");
    expect(answers).toEqual(args[0] === null ? [args.slice(1)] : []);
    expect(samples).toEqual([]);
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

test("accept claims once, excludes validator time and never catches up in a burst", () => {
  const samples: number[] = [];
  const { peer, live, clock } = fixture({
    accept() {
      callback(peer)(null);
      clock.jump(3);
      return true;
    },
    onRoundTrip(ms) {
      samples.push(ms);
    },
  });
  peer.up();
  clock.advance(14);
  expect(peer.writes).toHaveLength(1);
  callback(peer)(null);
  expect(samples).toEqual([14]);
  clock.advance(0);
  expect(peer.writes).toHaveLength(2);
  clock.advance(9);
  expect(peer.writes).toHaveLength(2);
  live.end();
  expect(clock.pending()).toBe(0);
});

for (const when of ["before", "during"]) {
  test(`expiry ${when} validation wins before a suspended timer runs`, () => {
    let calls = 0;
    const samples: number[] = [];
    const { clock, peer, live, status } = fixture({
      accept() {
        calls++;
        clock.jump(20);
        return true;
      },
      onRoundTrip(ms) {
        samples.push(ms);
      },
    });
    peer.up();
    if (when === "before") clock.jump(20);
    callback(peer)(null);
    expect(calls).toBe(when === "before" ? 0 : 1);
    expect(samples).toEqual([]);
    expect(status().phase).toBe("waiting");
    clock.advance(125);
    expect(status().ready).toBe(2);
    expect([peer.starts, peer.closes]).toEqual([0, 0]);
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

for (const action of ["end", "pause", "replace"]) {
  test(`a callback cannot settle after ${action} in accept`, () => {
    const samples: number[] = [];
    const { peer, live, clock } = fixture({
      accept() {
        if (action === "replace") {
          peer.down();
          peer.up();
        } else if (action === "end") live.end();
        else live.pause();
        return true;
      },
      onRoundTrip(ms) {
        samples.push(ms);
      },
    });
    peer.up();
    const old = callback(peer);
    old(null);
    old(null);
    expect(samples).toEqual([]);
    if (action === "replace") expect(peer.writes).toHaveLength(2);
    else expect(clock.pending()).toBe(0);
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

test("old callbacks and negative elapsed time cannot produce a sample", () => {
  const { peer, live, clock, samples, answers } = fixture();
  peer.up();
  const old = callback(peer);
  peer.down();
  peer.up();
  old(null, "ok");
  expect(answers).toEqual([]);
  clock.jump(-1);
  callback(peer, 1)(null, "ok");
  expect(samples).toEqual([]);
  live.end();
  expect(clock.pending()).toBe(0);
});

for (const target of ["accept", "observer"])
  for (const mode of ["throw", "reject"]) {
    test(`${target} errors are reported without changing settlement: ${mode}`, async () => {
      const error = new Error("test");
      function broken(): never {
        if (mode === "throw") throw error;
        return Promise.reject(error) as never;
      }
      const { peer, clock, status, errors, live } = fixture({
        accept: () => (target === "accept" ? broken() : true),
        onRoundTrip: broken,
      });
      peer.up();
      callback(peer)(null);
      await Promise.resolve();
      expect(errors.map((p) => p.cause)).toEqual([error]);
      clock.advance(20);
      expect(status().phase).toBe(target === "accept" ? "waiting" : "open");
      live.end();
      expect(clock.pending()).toBe(0);
    });
  }

test("a resolved promise reports an asynchronous heartbeat check and cannot confirm", async () => {
  const { peer, clock, errors, status, live } = fixture({
    accept: () => Promise.resolve(true) as never,
  });
  peer.up();
  callback(peer)(null);
  await Promise.resolve();
  expect(errors.map((p) => p.code)).toEqual(["listener"]);
  expect(String(errors[0]?.cause)).toMatch(/accept.*synchronous/);
  clock.advance(20);
  expect(status().phase).toBe("waiting");
  live.end();
  expect(clock.pending()).toBe(0);
});

test("the timeout uses the remaining window and the sample starts at emit", () => {
  const time = setup();
  const waits: number[] = [];
  const samples: number[] = [];
  class Slow extends Peer {
    override timeout(ms: number) {
      waits.push(ms);
      time.clock.jump(2);
      return this;
    }
  }
  const peer = new Slow();
  const feed = socketIO(
    peer,
    { sample: Number },
    {
      answerTimeoutMs: 20,
      protocol: {
        read: () => undefined,
        heartbeat: {
          everyMs: 10,
          immediate: true,
          confirms: true,
          frame() {
            time.clock.jump(4);
            return ["beat"];
          },
        },
      },
      acks: {
        heartbeat: {
          accept: () => true,
          onRoundTrip(ms) {
            samples.push(ms);
          },
        },
      },
    },
  );
  const live = createClient({ feed }, time);
  live.events.feed.sample.on(() => {});
  peer.up();
  time.clock.jump(0.5);
  callback(peer)(null);
  expect(waits).toEqual([16]);
  expect(samples).toEqual([0.5]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a truthy nonboolean result does not confirm", () => {
  const { peer, clock, status, live } = fixture({ accept: () => 1 as unknown as boolean });
  peer.up();
  callback(peer)(null);
  clock.advance(20);
  expect(status().phase).toBe("waiting");
  live.end();
});

test("an owned replacement ignores a retired callback and expires before delayed input", () => {
  const { peer, clock, status, live, answers, samples, seen } = fixture(undefined, true);
  peer.up();
  const old = callback(peer);
  clock.jump(20);
  peer.incoming("sample", 5);
  expect(seen).toEqual([]);
  expect(status().phase).toBe("waiting");
  clock.advance(125);
  peer.up();
  old(null, "ok");
  callback(peer, 1)(null, "ok");
  expect(answers).toEqual([["ok"]]);
  expect(samples).toEqual([0]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a throwing validator cannot defer expiry after sleep", () => {
  const { peer, clock, live, status, errors } = fixture({
    accept() {
      clock.jump(20);
      throw new Error("late");
    },
  });
  peer.up();
  callback(peer)(null);
  expect(status().phase).toBe("waiting");
  expect(errors.map((problem) => problem.code)).toContain("listener");
  live.end();
  expect(clock.pending()).toBe(0);
});

test("the first question follows a delayed ready and does not wait for a join reply", () => {
  const peer = new Peer();
  const time = setup();
  const feed = socketIO(
    peer,
    { sample: Number },
    {
      protocol: {
        waitForReady: true,
        confirms: true,
        read: () => ({ type: "ready" }),
        join: () => ["join"],
        heartbeat: { everyMs: 10, immediate: true, confirms: true, frame: () => ["beat"] },
      },
      acks: { heartbeat: { accept: () => true } },
    },
  );
  const live = createClient({ feed }, time);
  live.events.feed.sample.on(() => {});
  peer.up();
  time.clock.advance(50);
  expect(peer.writes).toEqual([]);
  peer.incoming("ready");
  expect(peer.writes.map((frame) => frame[0])).toEqual(["join", "beat"]);
  callback(peer, 1)(null);
  time.clock.advance(10);
  expect(peer.writes.map((frame) => frame[0])).toEqual(["join", "beat", "beat"]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});
