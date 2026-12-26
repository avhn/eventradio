import { heapStats } from "bun:jsc";
import { expect, spyOn, test } from "bun:test";
import { createClient, keyed, type Stop } from "eventradio";
import { local } from "eventradio/local";
import { testSource } from "eventradio/testing";
import { identity } from "../src/channel.js";
import { setup } from "./helper.js";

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

test("a joined channel with no silence policy skips disabled clock checks", () => {
  const time = setup();
  let reads = 0;
  const clock = {
    ...time.clock,
    now: () => {
      reads++;
      return time.clock.now();
    },
  };
  const bus = local({ price: Number });
  const live = createClient({ bus: bus.source }, { clock });
  live.events.bus.price.on(() => {});
  reads = 0;
  bus.raw("price", "1");
  expect(reads).toBeLessThanOrEqual(6);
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
