import { heapStats } from "bun:jsc";
import { expect, spyOn, test } from "bun:test";
import { createClient, keyed, source, type Sink, type Stop } from "eventradio";
import { local } from "eventradio/local";
import { testSource } from "eventradio/testing";
import { webSocket } from "eventradio/websocket";
import { identity } from "../src/channel.js";
import { setup } from "./helper.js";
import { network } from "./wire.js";

function rooms(holdAck: boolean) {
  const options = setup();
  const wire = testSource({ room: keyed(Number) }, { holdAck });
  const live = createClient({ feed: wire.source }, options);
  const { room } = live.events.feed;
  for (let i = 0; i < 64; i++) room(String(i)).on(() => {});
  // Count whole-source scans, not wall time on the machine running the test.
  const scan = spyOn(identity(room("0")).host.slots, Symbol.iterator);
  return { ...options, wire, live, room, scan };
}

test("synchronous join answers share a deadline sweep rather than scanning once per key", () => {
  const { live, wire, scan } = rooms(false);
  wire.at(0).open();
  expect(wire.at(0).joins).toHaveLength(64);
  expect(scan.mock.calls.length).toBeGreaterThan(0);
  expect(scan.mock.calls.length).toBeLessThan(8);
  scan.mockRestore();
  live.end();
});

test("a late join after a retry never turns hot deliveries into scans of unrelated keys", () => {
  const { live, room, wire, clock, scan } = rooms(true);
  wire.at(0).fail("retry");
  clock.advance(125);
  const peer = wire.at(1);
  peer.open();
  for (const join of peer.joins) join.joined();
  peer.joins[0]!.receive(1);
  clock.advance(29999);
  room("late").on(() => {});
  clock.advance(1);
  scan.mockClear();
  for (let i = 0; i < 10; i++) peer.joins[0]!.receive(i);
  expect(room("0").value.getSnapshot()).toBe(9);
  expect(scan).not.toHaveBeenCalled();
  expect(live.status.feed.getSnapshot().failures).toBe(1);
  peer.joins.at(-1)!.joined();
  expect(live.status.feed.getSnapshot().failures).toBe(0);
  scan.mockRestore();
  live.end();
});

test("a primitive decoder or listener result needs no promise property lookup", () => {
  const bus = local({ price: Number });
  const live = createClient({ bus: bus.source }, setup());
  let reads = 0;
  const { price } = live.events.bus;
  price.on((n) => n);
  const original = Object.getOwnPropertyDescriptor(Number.prototype, "then");
  try {
    Object.defineProperty(Number.prototype, "then", {
      configurable: true,
      get() {
        reads++;
      },
    });
    bus.raw("price", 42);
  } finally {
    if (original) Object.defineProperty(Number.prototype, "then", original);
    else Reflect.deleteProperty(Number.prototype, "then");
  }
  expect(price.value.getSnapshot()).toBe(42);
  expect(reads).toBe(0);
  live.end();
});

test("a delivered value reads the clock once before its decoder and once after", () => {
  const time = setup();
  const { make, sockets } = network();
  let reads = 0;
  const clock = {
    ...time.clock,
    now: () => {
      reads++;
      return time.clock.now();
    },
  };
  const bus = local({ price: Number });
  const feed = webSocket("wss://example.org/feed", { price: Number }, { make });
  const live = createClient({ bus: bus.source, feed }, { clock });
  live.events.bus.price.on(() => {});
  live.events.feed.price.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message('{"event":"price","data":1}');
  reads = 0;
  bus.raw("price", "1");
  expect(reads).toBe(2);
  reads = 0;
  // The socket checks its attempt before and after it reads the frame.
  socket.message('{"event":"price","data":2}');
  expect(reads).toBe(4);
  live.end();
});

test("a value does not slip past a deadline that a slow cleanup crossed", () => {
  const { clock, errors, onError } = setup();
  const sinks = new Map<string, Sink>();
  const seen: unknown[] = [];
  const feed = source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          attempt.ready((sink) => {
            sinks.set(sink.event, sink);
            sink.joined();
            return () => {
              if (sink.event === "slow") clock.jump(40);
            };
          });
        },
        stop() {},
      }),
    },
    {
      slow: Number,
      price: (raw: unknown) => {
        seen.push(raw);
        return raw;
      },
    },
    { keepMs: 5, silenceMs: 30 },
  );
  const live = createClient({ feed }, { clock, onError });
  const { slow, price } = live.events.feed;
  price.on(() => {});
  slow.on(() => {})();
  clock.jump(5);
  // Receiving runs the cleanup that is due. It takes longer than the silence limit.
  sinks.get("price")!.receive(1);
  expect(seen).toEqual([]);
  expect(errors.map(({ code }) => code)).toEqual(["timeout"]);
  expect(live.status.feed.getSnapshot().phase).toBe("waiting");
  live.end();
});

function captured(subscribe: (fn: (n: number) => void) => Stop) {
  const data = new Uint32Array(64);
  return subscribe((n) => {
    data[0] = n;
  });
}

function retained() {
  Bun.gc(true);
  return heapStats().objectTypeCounts.Uint32Array ?? 0;
}

test("retaining stop functions after end releases the listeners' captures", () => {
  const bus = local({ tick: Number });
  const live = createClient({ bus: bus.source }, setup());
  const before = retained();
  const stops = Array.from({ length: 512 }, () => captured(live.events.bus.tick.on));
  bus.emit("tick", 1);
  expect(retained() - before).toBeGreaterThan(500);
  live.end();
  expect(retained() - before).toBeLessThan(10);
  for (const stop of stops) stop();
});
