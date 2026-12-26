import { expect, test } from "bun:test";
import { createClient } from "eventradio";
import { chat } from "../examples/recipes/chat.js";
import { counters } from "../examples/recipes/counters.js";
import { prices } from "../examples/recipes/prices.js";
import { setup } from "./helper.js";
import { network } from "./wire.js";

test("prices arrive before room joins, and switching A to B to C needs only one planned reconnect", () => {
  const options = setup();
  const { make, sockets } = network();
  const live = createClient({ prices: prices({ make }) }, options);
  const { quote, snapshot } = live.events.prices;
  const first = quote("A");
  const pricesSeen: number[] = [];
  const writes: number[] = [];
  const offA = first.on((n) => pricesSeen.push(n));
  snapshot.on((row) => {
    writes.push(sockets.at(-1)!.sent.length);
    pricesSeen.push(row["A"]!);
  });
  const one = sockets[0]!;
  one.open();
  expect(one.sent).toEqual(["snapshot"]);
  one.message('{"snapshot":{"A":12}}');
  expect(one.sent).toEqual(["snapshot", "A"]);
  one.message('{"A":13,"B":0}');
  expect(first.status.getSnapshot().freshness).toBe("current");
  offA();
  options.clock.advance(20);
  const offB = quote("B").on((n) => pricesSeen.push(n));
  options.clock.advance(20);
  offB();
  quote("C").on((n) => pricesSeen.push(n));
  options.clock.advance(60);
  expect(live.status.prices.getSnapshot()).toMatchObject({ phase: "rebuilding", failures: 0 });
  options.clock.advance(100);
  expect(one.closes).toBe(1);
  const two = sockets[1]!;
  two.open();
  two.message('{"snapshot":{"A":14,"C":30}}');
  expect(two.sent).toEqual(["snapshot", "C"]);
  two.message('{"B":99,"C":31}');
  expect(writes).toEqual([1, 1]);
  expect(pricesSeen).toEqual([12, 13, 14, 31]);
  expect(live.status.prices.getSnapshot()).toMatchObject({ phase: "open", ready: 2, failures: 0 });
  expect(options.errors).toEqual([]);
  live.end();
  expect(options.clock.pending()).toBe(0);
});

test("prices send a heartbeat every ten seconds, even while data is coming in", () => {
  const options = setup();
  const { make, sockets } = network();
  const live = createClient({ prices: prices({ make, answerTimeoutMs: 1000 }) }, options);
  live.events.prices.quote("NOVA").on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message('{"snapshot":{"NOVA":11}}');
  options.clock.advance(9999);
  socket.message('{"NOVA":12}');
  options.clock.advance(1);
  expect(socket.sent).toEqual(["snapshot", "NOVA", "ping"]);
  socket.message('{"NOVA":13}');
  options.clock.advance(10000);
  expect(socket.sent).toEqual(["snapshot", "NOVA", "ping", "ping"]);
  socket.message("pong");
  options.clock.advance(11000);
  expect(options.errors.map((problem) => problem.code)).toEqual(["timeout"]);
  live.end();
  expect(options.clock.pending()).toBe(0);
});

test("chat reads a token per connection, holds early messages, refreshes on expiry and stops on revocation", async () => {
  const options = setup();
  const { make, sockets } = network();
  const reads: boolean[] = [];
  const signals: AbortSignal[] = [];
  let token = "first";
  let opened!: () => void;
  function next() {
    return new Promise<void>((resolve) => {
      opened = resolve;
    });
  }
  const feed = chat(
    (signal, refresh) => {
      signals.push(signal);
      reads.push(refresh);
      return Promise.resolve(refresh ? "fresh" : token);
    },
    {
      make(url) {
        opened();
        return make(url);
      },
    },
  );
  const live = createClient({ chat: feed }, options);
  const log: string[] = [];
  const first = next();
  live.events.chat.message.on((line) => log.push(line));
  await first;
  const one = sockets[0]!;
  one.open();
  expect(one.sent).toEqual(['{"login":"first"}']);
  one.message("one");
  one.message("two");
  expect(log).toEqual([]);
  one.message("session.ready");
  expect(log).toEqual(["one", "two"]);
  token = "second";
  options.clock.advance(5000);
  expect(reads).toEqual([false]);
  const second = next();
  one.drop();
  options.clock.advance(125);
  await second;
  const two = sockets[1]!;
  two.open();
  expect(two.sent).toEqual(['{"login":"second"}']);
  two.message("discard");
  const third = next();
  two.message("TOKEN_EXPIRED");
  options.clock.advance(0);
  await third;
  const three = sockets[2]!;
  three.open();
  expect(three.sent).toEqual(['{"login":"fresh"}']);
  three.message("session.ready");
  three.message("three");
  three.message("SESSION_REVOKED");
  options.clock.advance(60000);
  expect(log).toEqual(["one", "two", "three"]);
  expect(reads).toEqual([false, false, true]);
  expect(signals.every((signal) => signal.aborted)).toBe(true);
  expect(live.status.chat.getSnapshot().phase).toBe("refused");
  expect(live.events.chat.message.value.getSnapshot()).toBeUndefined();
  expect(options.errors.map((problem) => problem.code)).toEqual([
    "transport",
    "transport",
    "refused",
  ]);
  live.end();
  expect(options.clock.pending()).toBe(0);
});

test("counters ask for one snapshot per connection and refetch each changed key", () => {
  const options = setup();
  const { make, sockets } = network();
  const keys: string[] = [];
  const live = counters((key) => keys.push(key), { ...options, make });
  const one = sockets[0]!;
  one.open();
  one.message('["stars","reads"]');
  one.message('["stars"]');
  expect(one.sent).toEqual(["snapshot"]);
  one.drop();
  options.clock.advance(125);
  const two = sockets[1]!;
  two.open();
  expect(two.sent).toEqual(["snapshot"]);
  two.message('["stars","reads"]');
  expect(keys).toEqual(["stars", "reads", "stars", "stars", "reads"]);
  expect(options.errors.map((problem) => problem.code)).toEqual(["transport"]);
  live.end();
  expect(options.clock.pending()).toBe(0);
});

test("an invalid first price list does not allow a join, even without a snapshot listener", () => {
  const options = setup();
  const { make, sockets } = network();
  const live = createClient({ prices: prices({ make }) }, options);
  live.events.prices.quote("NOVA").on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message('{"snapshot":{"NOVA":"unknown"}}');
  expect(socket.sent).toEqual(["snapshot"]);
  expect(live.status.prices.getSnapshot().ready).toBe(0);
  expect(options.errors.map((problem) => problem.code)).toEqual(["decode"]);
  live.end();
});
