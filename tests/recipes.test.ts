import { expect, test } from "bun:test";
import { createClient, latest } from "eventradio";
import { local } from "eventradio/local";
import { alerts } from "../examples/recipes/alerts.js";
import { saveUnread } from "../examples/recipes/cache.js";
import { switchUser } from "../examples/recipes/session.js";
import { chat } from "../examples/recipes/chat.js";
import { counters } from "../examples/recipes/counters.js";
import { prices, watchPrice } from "../examples/recipes/prices.js";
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

test("the shown price never comes from an earlier connection, even when that one had a newer change", () => {
  const options = setup();
  const { make, sockets } = network();
  const live = createClient({ prices: prices({ make }) }, options);
  const { quote, snapshot } = live.events.prices;
  const nova = quote("NOVA");
  const displayed: (number | undefined)[] = [];
  const stop = watchPrice("NOVA", nova, snapshot, (n) => displayed.push(n));
  const shown = () => displayed.at(-1);
  const one = sockets[0]!;
  one.open();
  expect(shown()).toBeUndefined();
  one.message('{"snapshot":{"NOVA":12}}');
  expect(shown()).toBe(12);
  one.message('{"NOVA":13}');
  expect(shown()).toBe(13);
  one.drop();
  expect(shown()).toBeUndefined();
  options.clock.advance(125);
  const two = sockets[1]!;
  two.open();
  two.message('{"snapshot":{"NOVA":20}}');
  expect(nova.value.getSnapshot()).toBe(13);
  expect(shown()).toBe(20);
  two.message('{"NOVA":21}');
  expect(shown()).toBe(21);
  stop();
  live.end();
});

test("a lost quote or a late room never falls back to the opening list", () => {
  const options = setup();
  const { make, sockets } = network();
  const live = createClient({ prices: prices({ make }) }, options);
  const { quote, snapshot } = live.events.prices;
  const nova = quote("NOVA");
  const seen: (number | undefined)[] = [];
  const stop = watchPrice("NOVA", nova, snapshot, (n) => seen.push(n));
  const socket = sockets[0]!;
  socket.open();
  socket.message('{"snapshot":{"NOVA":12,"LIME":8}}');
  const late: (number | undefined)[] = [];
  watchPrice("LIME", quote("LIME"), snapshot, (n) => late.push(n));
  expect(late).toEqual([undefined]);
  socket.message('{"NOVA":13,"LIME":9}');
  expect(late).toEqual([undefined, 9]);
  socket.message('{"NOVA":"bad"}');
  expect(nova.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  expect(snapshot.status.getSnapshot().freshness).toBe("current");
  expect(seen).toEqual([undefined, 12, 13, undefined]);
  socket.message('{"NOVA":14}');
  expect(seen.at(-1)).toBe(14);
  expect(sockets).toHaveLength(1);
  socket.drop();
  options.clock.advance(125);
  expect(seen.at(-1)).toBeUndefined();
  const next = sockets[1]!;
  next.open();
  next.message('{"snapshot":{"NOVA":14,"LIME":10}}');
  expect(late.at(-1)).toBe(10);
  stop();
  next.message('{"NOVA":15}');
  expect(seen.at(-1)).toBe(14);
  live.end();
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

test("chat stops without opening a socket when there is no login left", async () => {
  const options = setup();
  const { make, sockets } = network();
  const live = createClient({ chat: chat(() => Promise.resolve(null), { make }) }, options);
  const refused = new Promise<void>((resolve) => {
    live.status.chat.subscribe(() => {
      if (live.status.chat.getSnapshot().phase === "refused") resolve();
    });
  });
  live.events.chat.message.on(() => {});
  await refused;
  expect(sockets).toHaveLength(0);
  expect(options.clock.pending()).toBe(0);
  live.end();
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

test("a user switch retires the old token request before the new chat starts", async () => {
  const options = { ...setup(), ...network() };
  const old = Promise.withResolvers<string>();
  const first = switchUser(undefined, () => old.promise, options);
  const log: string[] = [];
  first.events.chat.message.on((line) => log.push(line));
  const connected = Promise.withResolvers<void>();
  const second = switchUser(first, () => Promise.resolve("second"), {
    ...options,
    make(url) {
      connected.resolve();
      return options.make(url);
    },
  });
  expect(first.signal.aborted).toBe(true);
  second.events.chat.message.on((line) => log.push(line));
  await connected.promise;
  const socket = options.sockets[0]!;
  socket.open();
  socket.message("session.ready");
  old.resolve("first");
  await old.promise;
  await Promise.resolve();
  socket.message("welcome");
  expect(options.sockets).toHaveLength(1);
  expect(socket.sent).toEqual(['{"login":"second"}']);
  expect(log).toEqual(["welcome"]);
  second.end();
  expect(options.clock.pending()).toBe(0);
});

test("the alerts recipe uses the supplied fetch, refreshes once and routes both names", async () => {
  const options = setup();
  const headers: string[] = [];
  const retry = Promise.withResolvers<void>();
  const delivered = Promise.withResolvers<void>();
  const feed = alerts(
    (_, init) => {
      headers.push(init.headers.Authorization!);
      if (headers.length === 1) return Promise.resolve(new Response(null, { status: 401 }));
      const body = new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode("event: alert\ndata: rain\n\ndata: sun\n\n"));
        },
      });
      return Promise.resolve(
        new Response(body, { headers: { "Content-Type": "text/event-stream" } }),
      );
    },
    (_, refresh) => Promise.resolve(refresh ? "fresh" : "first"),
  );
  const live = createClient(
    { feed },
    {
      clock: options.clock,
      onError(problem) {
        options.onError(problem);
        retry.resolve();
      },
    },
  );
  const log: string[] = [];
  live.events.feed.alert.on((line) => log.push(`alert: ${line}`));
  live.events.feed.message.on((line) => {
    log.push(line);
    delivered.resolve();
  });
  await retry.promise;
  options.clock.advance(0);
  await delivered.promise;
  expect(headers).toEqual(["Bearer first", "Bearer fresh"]);
  expect(log).toEqual(["alert: rain", "sun"]);
  expect(options.errors.map((p) => p.code)).toEqual(["transport"]);
  live.end();
  expect(options.clock.pending()).toBe(0);
});

test("a cache gets only current counts, for this user and while subscribed", () => {
  const options = setup();
  const input = local({ unread: latest(Number, (n) => n >= 0) });
  const live = createClient({ mail: input.source }, options);
  const writes: unknown[] = [];
  const stop = saveUnread(
    { setQueryData: (key, n) => writes.push([key, n]) },
    "lee",
    live.events.mail.unread,
  );
  input.emit("unread", 3);
  input.emit("unread", -1);
  input.emit("unread", 0);
  stop();
  input.emit("unread", 2);
  expect(writes).toEqual([
    [["unread", "lee"], 3],
    [["unread", "lee"], 0],
  ]);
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
