import { expect, spyOn, test } from "bun:test";
import { createClient, keyed, latest } from "eventradio";
import { pusher, type PusherOptions } from "eventradio/pusher";
import { fakeClock } from "eventradio/testing";
import { identity } from "../src/channel.js";
import { setup } from "./helper.js";
import { network } from "./wire.js";

const endpoint = "wss://feed.example/app/key?region=west";
const connected = (socket_id = "7.21", activity_timeout = 30) =>
  JSON.stringify({
    event: "pusher:connection_established",
    data: JSON.stringify({ socket_id, activity_timeout }),
  });
const frame = (event: string, channel?: string, data?: unknown) =>
  JSON.stringify({ event, channel, data });
const success = "pusher_internal:subscription_succeeded";
const added = "pusher_internal:member_added";
const joined = (channel: string, data?: unknown) => frame(success, channel, data);
const roster = { presence: { count: 1, ids: ["42"], hash: { "42": {} } } };

function parse(message: unknown): unknown {
  if (typeof message !== "string") throw new Error("Pusher: Send JSON text.");
  return JSON.parse(message);
}

function fixture(options: PusherOptions = {}, url = endpoint) {
  const { sockets, make } = network();
  const time = setup();
  const feed = pusher(
    url,
    { price: keyed(latest(Number)), note: keyed(String), headline: String },
    { make, ...options },
  );
  const live = createClient({ feed }, time);
  return {
    ...time,
    live,
    sockets,
    ...live.events.feed,
    status: live.status.feed.getSnapshot,
    open: () => {
      const socket = sockets.at(-1)!;
      socket.open();
      return socket;
    },
  };
}

test("Pusher uses a socket factory from the options prototype", () => {
  const { make, sockets } = network();
  class Options {
    #make = make;
    make(url: string) {
      return this.#make(url);
    }
  }
  const native = Object.getOwnPropertyDescriptor(globalThis, "WebSocket")!;
  Object.defineProperty(globalThis, "WebSocket", { value: undefined, configurable: true });
  const live = createClient({ feed: pusher(endpoint, { note: String }, new Options()) }, setup());
  try {
    live.events.feed.note.on(() => {});
    expect(sockets).toHaveLength(1);
    sockets[0]!.open();
    sockets[0]!.message(connected());
    expect(live.status.feed.getSnapshot().phase).toBe("open");
  } finally {
    live.end();
    Object.defineProperty(globalThis, "WebSocket", native);
  }
});

test("the handshake starts one subscription for all events of a channel, until the last leaves", () => {
  const { live, sockets, open, status, clock, errors, price, note, headline } = fixture({
    channel: "news",
  });
  const seen: unknown[] = [];
  const nova = price("NOVA");
  expect(sockets).toHaveLength(0);
  const stop = nova.on((value) => seen.push(value));
  const off = note("NOVA").on((text) => seen.push(text));
  headline.on((text) => seen.push(text));
  const peer = open();
  const url = new URL(peer.url);
  expect(url.pathname).toBe("/app/key");
  expect(url.searchParams.get("region")).toBe("west");
  expect(url.searchParams.get("protocol")).toBe("7");
  expect(status().phase).toBe("connecting");
  expect(peer.sent).toEqual([]);
  peer.message(connected());
  expect(status().phase).toBe("open");
  expect(nova.status.getSnapshot().phase).toBe("joining");
  expect(peer.sent.map(parse)).toEqual([
    { event: "pusher:subscribe", data: { channel: "NOVA", auth: "" } },
    { event: "pusher:subscribe", data: { channel: "news", auth: "" } },
  ]);
  peer.message(joined("NOVA"));
  peer.message(joined("news", "{}"));
  peer.message(frame("price", "NOVA", "21"));
  peer.message(frame("note", "NOVA", "not JSON"));
  peer.message(frame("headline", "news", '"first"'));
  expect(seen).toEqual([21, "not JSON", "first"]);
  expect(nova.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "current" });
  stop();
  clock.advance(100);
  expect(peer.sent).toHaveLength(2);
  price("NOVA").on((value) => seen.push(value))();
  expect(price("NOVA").status.getSnapshot().phase).toBe("active");
  off();
  clock.advance(100);
  expect(parse(peer.sent[2])).toEqual({
    event: "pusher:unsubscribe",
    data: { channel: "NOVA" },
  });
  expect(peer.sent).toHaveLength(3);
  live.end();
  expect(errors).toEqual([]);
  expect(clock.pending()).toBe(0);
});

test("a Reverb cache miss without data reaches its listener and leaves the channel open", () => {
  const time = setup();
  const { make, sockets } = network();
  const channel = "cache-news";
  const feed = pusher(
    endpoint,
    { "pusher:cache_miss": () => "miss", note: String },
    { make, channel },
  );
  const live = createClient({ feed }, time);
  const seen: string[] = [];
  live.events.feed["pusher:cache_miss"].on((value) => seen.push(value));
  live.events.feed.note.on((value) => seen.push(value));
  const peer = sockets[0]!;
  peer.open();
  peer.message(connected());
  peer.message(joined(channel, "{}"));
  peer.message(frame("pusher:cache_miss", channel));
  peer.message(frame("note", channel, "update"));
  expect(seen).toEqual(["miss", "update"]);
  expect(time.errors).toEqual([]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("one expired login refreshes before sign-in, joins wait and every socket gets fresh signatures", async () => {
  const log: string[] = [];
  const user_data = '{"id":"member"}';
  const channel_data = '{"user_id":"member"}';
  const { price, note, open, live, status, clock, errors } = fixture({
    signIn({ refresh, socketId }) {
      log.push(`${socketId}:${refresh}`);
      return socketId === "1.1" ? "refresh" : { auth: `user:${socketId}`, user_data };
    },
    authorize({ socketId, channel, refresh }) {
      log.push(`${socketId}:${channel}:${refresh}`);
      return { auth: `channel:${socketId}`, channel_data, ignored: "do not forward" };
    },
  });
  const channel = "presence-deck";
  const value = price(channel);
  const seen: number[] = [];
  value.on((n) => seen.push(n));
  note(channel).on(() => {});
  note("public").on(() => {});
  const first = open();
  first.message(connected("1.1"));
  await Promise.resolve();
  expect(first.sent).toEqual([]);
  expect(status().retryAt).toBe(0);
  clock.advance(0);
  for (const socketId of ["2.2", "3.3"]) {
    const peer = open();
    peer.message(connected(socketId));
    await Promise.resolve();
    expect(status().phase).toBe("connecting");
    expect(peer.sent.map(parse)).toEqual([
      { event: "pusher:signin", data: { auth: `user:${socketId}`, user_data } },
    ]);
    peer.message(frame("pusher:signin_success", undefined, { user_data }));
    await Promise.resolve();
    expect(peer.sent.slice(1).map(parse)).toEqual([
      { event: "pusher:subscribe", data: { channel: "public", auth: "" } },
      { event: "pusher:subscribe", data: { channel, auth: `channel:${socketId}`, channel_data } },
    ]);
    expect(value.status.getSnapshot().phase).toBe("joining");
    peer.message(joined(channel, roster));
    peer.message(joined("public"));
    if (socketId === "3.3") expect(value.status.getSnapshot().freshness).toBe("stale");
    peer.message(frame("price", channel, 42));
    expect(value.status.getSnapshot().freshness).toBe("current");
    if (socketId === "2.2") {
      peer.drop();
      expect(value.status.getSnapshot().freshness).toBe("stale");
      clock.advance(250);
    }
  }
  expect(seen).toEqual([42, 42]);
  expect(log).toEqual([
    "1.1:false",
    "2.2:true",
    "2.2:presence-deck:false",
    "3.3:false",
    "3.3:presence-deck:false",
  ]);
  expect(errors.map((problem) => problem.code)).toEqual(["transport", "transport"]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("one presence subscription carries the initial roster and the raw membership events", async () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = pusher(
    endpoint,
    {
      "pusher_internal:subscription_succeeded": (value: unknown) => value,
      "pusher_internal:member_added": (value: unknown) => value,
      "pusher_internal:member_removed": (value: unknown) => value,
    },
    {
      make,
      channel: "presence-room",
      authorize: () => ({ auth: "signed", channel_data: '{"user_id":"42"}' }),
    },
  );
  const live = createClient({ feed }, time);
  const seen: unknown[] = [];
  for (const event of Object.values(live.events.feed)) event.on((value) => seen.push(value));
  const peer = sockets[0]!;
  peer.open();
  peer.message(connected());
  await Promise.resolve();
  expect(peer.sent).toHaveLength(1);
  peer.message(joined("presence-room", JSON.stringify(roster)));
  peer.message(frame("pusher_internal:member_added", "presence-room", '{"user_id":"17"}'));
  peer.message(frame("pusher_internal:member_removed", "presence-room", { user_id: "17" }));
  expect(seen).toEqual([roster, { user_id: "17" }, { user_id: "17" }]);
  expect(time.errors).toEqual([]);
  live.end();
});

async function presence(decode: (value: unknown) => unknown, samples?: number[]) {
  const { make, sockets } = network();
  const time = { ...setup(), clock: fakeClock(samples) };
  const channel = "presence-room";
  const requests: AbortSignal[] = [];
  const feed = pusher(
    endpoint,
    { [success]: latest(decode), [added]: (n: unknown) => n },
    {
      channel,
      make,
      authorize({ signal }) {
        requests.push(signal);
        return { auth: `signature:${requests.length}`, channel_data: '{"user_id":"42"}' };
      },
    },
  );
  const live = createClient({ feed }, time);
  const seen: unknown[] = [];
  const baseline = live.events.feed[success];
  const changes = live.events.feed[added];
  changes.on((value) => seen.push(value));
  baseline.on((value) => seen.push(value));
  const peer = sockets[0]!;
  peer.open();
  peer.message(connected());
  await Promise.resolve();
  return { ...time, live, peer, channel, baseline, changes, seen, requests };
}

test("a presence room needs a roster before it can publish member changes", async () => {
  for (const data of [
    undefined,
    {},
    { presence: { count: 1 } },
    { presence: { hash: {}, count: -1 } },
  ]) {
    const { peer, live, channel, seen, errors, baseline, changes, clock } = await presence(
      (n) => n,
    );
    peer.message(joined(channel, data));
    peer.message(frame(added, channel, { user_id: "25" }));
    expect(seen).toEqual([]);
    expect(errors.map(({ code, event }) => [code, event])).toEqual([["decode", success]]);
    for (const sink of [baseline, changes])
      expect(sink.status.getSnapshot()).toMatchObject({ phase: "waiting", losses: 1 });
    clock.advance(125);
    await Promise.resolve();
    peer.message(joined(channel, roster));
    expect(seen).toEqual([roster]);
    live.end();
    expect(clock.pending()).toBe(0);
  }
});

test("a rejected roster leaves a confirmed presence room and its member listener active", async () => {
  const rejected = new Error("The member has no display name.");
  const { live, peer, channel, baseline, changes, seen, requests, errors, clock } = await presence(
    (value) => {
      const person = (value as typeof roster).presence.hash["42"];
      if (!("name" in person)) throw rejected;
      return value;
    },
    [0.999, 0],
  );
  peer.message(joined(channel, JSON.stringify(roster)));
  expect(errors.map(({ code, cause }) => [code, cause])).toEqual([["decode", rejected]]);
  peer.message(frame(added, channel, { user_id: "25" }));
  expect(seen).toEqual([{ user_id: "25" }]);
  expect(requests[0]?.aborted).toBe(false);
  expect(changes.status.getSnapshot().phase).toBe("active");
  expect(baseline.status.getSnapshot()).toMatchObject({
    phase: "active",
    freshness: "stale",
    losses: 1,
  });
  clock.advance(250);
  await Promise.resolve();
  expect(requests).toHaveLength(1);
  expect(peer.sent).toHaveLength(1);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a missing or malformed signature never reaches a protected channel", async () => {
  for (const options of [
    {},
    { authorize: () => ({ auth: "" }) },
    { authorize: () => ({ auth: "signed" }) },
    { authorize: () => ({ auth: "signed", channel_data: "not JSON" }) },
    { authorize: () => ({ auth: "signed", channel_data: "{}" }) },
  ]) {
    const { price, note, open, live, errors } = fixture(options);
    const room = price("presence-club");
    note("news").on(() => {});
    room.on(() => {});
    const peer = open();
    peer.message(connected());
    await Promise.resolve();
    expect(peer.sent).toHaveLength(1);
    expect(room.status.getSnapshot().phase).toBe("refused");
    expect(errors[0]?.message).toContain("feed.price");
    live.end();
  }
});

test("a pending signature belongs to its exact subscription, not to a later join of that name", async () => {
  const first = Promise.withResolvers<{ auth: string }>();
  const signals: AbortSignal[] = [];
  const { price, note, open, live, errors } = fixture({
    keepMs: 0,
    authorize({ signal }) {
      signals.push(signal);
      return signals.length === 1 ? first.promise : { auth: "new" };
    },
  });
  const name = "private-club";
  const off = price(name).on(() => {});
  const stop = note(name).on(() => {});
  note("other").on(() => {});
  const peer = open();
  peer.message(connected());
  off();
  expect(signals[0]?.aborted).toBe(false);
  stop();
  expect(signals[0]?.aborted).toBe(true);
  const value = price(name);
  value.on(() => {});
  peer.message(joined(name));
  expect(value.status.getSnapshot().phase).toBe("joining");
  first.resolve({ auth: "old" });
  await first.promise;
  expect(peer.sent.map(parse)).toEqual([
    { event: "pusher:subscribe", data: { channel: "other", auth: "" } },
    { event: "pusher:subscribe", data: { channel: name, auth: "new" } },
  ]);
  peer.message(joined(name));
  expect(value.status.getSnapshot().phase).toBe("active");
  live.end();
  expect(signals[1]?.aborted).toBe(true);
  expect(errors).toEqual([]);
});

test("an abandoned authorization cannot subscribe or refresh on behalf of an idle channel", async () => {
  for (const result of ["refresh", { auth: "late" }] as const) {
    const signed = Promise.withResolvers<typeof result>();
    const { live, price, note, open, status, clock, errors } = fixture({
      authorize: () => signed.promise,
    });
    const stop = price("private-club").on(() => {});
    const news = note("news");
    news.on(() => {});
    const peer = open();
    peer.message(connected());
    peer.message(joined("news"));
    stop();
    // Authorization finishes during keepMs, before the last lease has been released.
    signed.resolve(result);
    await signed.promise;
    clock.advance(300);
    expect(peer.sent).toHaveLength(1);
    expect(status()).toMatchObject({ phase: "open", ready: 1, failures: 0 });
    expect(news.status.getSnapshot().losses).toBe(0);
    expect(errors).toEqual([]);
    live.end();
  }
});

test("a second event can still use a shared signature after the first listener stops", async () => {
  const { live, price, note, open, errors } = fixture({ authorize: () => ({ auth: "ok" }) });
  const stop = price("private-club").on(() => {});
  const member = note("private-club");
  member.on(() => {});
  const peer = open();
  peer.message(connected());
  stop();
  await Promise.resolve();
  expect(peer.sent).toHaveLength(1);
  peer.message(joined("private-club"));
  peer.message(frame("note", "private-club", "welcome"));
  expect(member.value.getSnapshot()).toBe("welcome");
  expect(errors).toEqual([]);
  live.end();
});

test("a channel refusal from the app or server leaves other subscriptions intact", async () => {
  const { live, price, note, open, status, errors, clock } = fixture({
    authorize: ({ channel }) => (channel === "private-app" ? "refused" : { auth: "allowed" }),
  });
  const app = price("private-app");
  const remote = price("private-server");
  const other = note("private-server");
  const good = price("public");
  for (const value of [app, remote, other, good]) value.on(() => {});
  const peer = open();
  peer.message(connected());
  await Promise.resolve();
  peer.message(
    frame("pusher:subscription_error", "private-server", { type: "AuthError", status: 401 }),
  );
  peer.message(joined("public"));
  peer.message(frame("price", "public", "9"));
  clock.advance(15000);
  for (const value of [app, remote, other])
    expect(value.status.getSnapshot().phase).toBe("refused");
  expect(status()).toMatchObject({ phase: "open", failures: 0 });
  expect(good.value.getSnapshot()).toBe(9);
  expect(peer.sent).toHaveLength(2);
  expect(errors.map(({ code }) => code)).toEqual(["refused", "refused", "refused"]);
  peer.message(frame("pusher:error", undefined, '{"code":4009,"message":"Unauthorized"}'));
  expect(status().phase).toBe("refused");
  expect(good.value.getSnapshot()).toBeUndefined();
  expect(clock.pending()).toBe(0);
  live.end();
});

test("a refusal clears all protected values before cleanup or an observer can pause", async () => {
  for (const active of [true, false]) {
    const channel = "private-club";
    const requests: string[] = [];
    const observed: unknown[] = [];
    const { price, note, open, live, status } = fixture({
      authorize({ socketId, signal }) {
        requests.push(socketId);
        signal.addEventListener("abort", inspect);
        return { auth: "ok" };
      },
    });
    const first = note(channel);
    const second = price(channel);
    function inspect() {
      const { phase, freshness } = second.status.getSnapshot();
      observed.push([phase, freshness, second.value.getSnapshot()]);
    }
    first.on(() => {});
    second.on(() => {});
    price("news").on(() => {});
    const peer = open();
    peer.message(connected());
    await Promise.resolve();
    if (active) {
      peer.message(joined(channel));
      peer.message(frame("price", channel, 42));
      expect(second.status.getSnapshot().freshness).toBe("current");
    }
    first.status.subscribe(() => {
      if (first.status.getSnapshot().phase === "refused") {
        inspect();
        live.pause();
      }
    });
    peer.message(
      active
        ? frame("pusher:error", channel, { code: 4009 })
        : frame("pusher:subscription_error", channel, { status: 403 }),
    );
    expect(status().phase).toBe("paused");
    live.resume();
    open().message(connected("1.2"));
    await Promise.resolve();
    expect(observed).toEqual([
      ["refused", "unknown", undefined],
      ["refused", "unknown", undefined],
    ]);
    expect(requests).toEqual(["7.21"]);
    live.end();
  }
});

test("a denied room also erases a sibling in decoder backoff and blocks new events", async () => {
  const { make, sockets } = network();
  const time = setup();
  const channel = "private-club";
  const feed = pusher(
    endpoint,
    {
      price: keyed(
        latest(Number, (n) => {
          if (n < 0) throw new Error("The price cannot be negative.");
          return true;
        }),
      ),
      note: keyed(String),
      count: keyed(Number),
    },
    { make, authorize: () => ({ auth: "ok" }) },
  );
  const live = createClient({ feed }, time);
  const { price, note, count } = live.events.feed;
  price(channel).on(() => {});
  note(channel).on(() => {});
  count("public").on(() => {});
  const peer = sockets[0]!;
  peer.open();
  peer.message(connected());
  await Promise.resolve();
  peer.message(joined(channel));
  peer.message(frame("price", channel, 42));
  peer.message(frame("price", channel, -1));
  expect(price(channel).status.getSnapshot().phase).toBe("waiting");
  peer.message(frame("pusher:error", channel, { code: 4009 }));
  count(channel).on(() => {});
  time.clock.advance(250);
  await Promise.resolve();
  expect(price(channel).value.getSnapshot()).toBeUndefined();
  expect(price(channel).status.getSnapshot().phase).toBe("refused");
  expect(count(channel).status.getSnapshot().phase).toBe("refused");
  expect(peer.sent).toHaveLength(2);
  live.end();
});

test("an active observer can immediately send another event in the confirmed room", () => {
  const { live, note, price, open, status, errors } = fixture();
  const first = note("news");
  const other = price("news");
  first.on(() => {});
  other.on(() => {});
  const peer = open();
  peer.message(connected());
  first.status.subscribe(() => {
    if (first.status.getSnapshot().phase === "active") peer.message(frame("price", "news", 42));
  });
  peer.message(joined("news"));
  expect(other.value.getSnapshot()).toBe(42);
  expect(status().phase).toBe("open");
  expect(errors).toEqual([]);
  live.end();
});

test("a synchronous join reply still covers all the events requested before opening", () => {
  const { live, price, note, open } = fixture();
  const first = price("news");
  const other = note("news");
  first.on(() => {});
  other.on(() => {});
  const peer = open();
  first.status.subscribe(() => {
    if (first.status.getSnapshot().phase === "active") peer.message(frame("note", "news", "first"));
  });
  peer.send = () => peer.message(joined("news"));
  peer.message(connected());
  expect(other.value.getSnapshot()).toBe("first");
  live.end();
});

test("a stalled signer retries locally but an unanswered subscribe still rebuilds the socket", async () => {
  const pending = Promise.withResolvers<{ auth: string }>();
  const requests: AbortSignal[] = [];
  const { live, price, note, open, sockets, clock, status, errors } = fixture({
    joinTimeoutMs: 200,
    authorize({ signal }) {
      requests.push(signal);
      return requests.length === 1 ? pending.promise : { auth: "new" };
    },
  });
  const news = price("news");
  news.on(() => {});
  price("private-club").on(() => {});
  note("private-club").on(() => {});
  const peer = open();
  peer.message(connected());
  peer.message(joined("news"));
  peer.message(frame("price", "news", 42));
  clock.advance(200);
  expect(requests[0]?.aborted).toBe(true);
  pending.resolve({ auth: "old" });
  await pending.promise;
  expect(peer.sent).toHaveLength(1);
  clock.advance(125);
  await Promise.resolve();
  expect(sockets).toHaveLength(1);
  expect(status().phase).toBe("open");
  expect(news.status.getSnapshot()).toMatchObject({ freshness: "current", losses: 0 });
  expect(parse(peer.sent[1])).toMatchObject({ event: "pusher:subscribe", data: { auth: "new" } });
  expect(errors[0]?.code).toBe("timeout");
  clock.advance(300);
  expect(sockets).toHaveLength(2);
  expect(news.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a later event cannot keep an expired shared signer alive", async () => {
  const pending = Promise.withResolvers<{ auth: string }>();
  const requests: AbortSignal[] = [];
  const { live, note, price, open, clock, errors } = fixture({
    joinTimeoutMs: 200,
    authorize({ signal }) {
      requests.push(signal);
      return requests.length === 1 ? pending.promise : { auth: "ok" };
    },
  });
  const name = "private-news";
  price(name).on(() => {});
  const peer = open();
  peer.message(connected());
  clock.advance(180);
  note(name).on(() => {});
  clock.advance(20);
  expect(requests[0]?.aborted).toBe(true);
  expect(note(name).status.getSnapshot().phase).toBe("waiting");
  pending.resolve({ auth: "expired" });
  await pending.promise;
  expect(peer.sent).toHaveLength(0);
  clock.advance(125);
  await Promise.resolve();
  peer.message(joined(name));
  expect(requests).toHaveLength(2);
  expect(note(name).status.getSnapshot().phase).toBe("active");
  expect(price(name).status.getSnapshot().phase).toBe("active");
  expect(errors.map(({ code }) => code)).toEqual(["timeout"]);
  live.end();
});

test("a failed authorization retries its channel without interrupting a public subscription", async () => {
  const cause = new Error("The signing endpoint is busy.");
  let attempts = 0;
  const { live, price, open, status, clock, errors } = fixture({
    authorize() {
      if (++attempts === 1) throw cause;
      return { auth: "signed" };
    },
  });
  const club = price("private-club");
  const news = price("news");
  news.on(() => {});
  club.on(() => {});
  const peer = open();
  peer.message(connected());
  peer.message(joined("news"));
  peer.message(frame("price", "news", 42));
  expect(errors).toHaveLength(1);
  expect(errors[0]).toMatchObject({ source: "feed", event: "price", cause });
  expect(status()).toMatchObject({ phase: "open", failures: 0 });
  expect(club.status.getSnapshot().phase).toBe("waiting");
  clock.advance(125);
  await Promise.resolve();
  expect(attempts).toBe(2);
  expect(parse(peer.sent[1])).toEqual({
    event: "pusher:subscribe",
    data: { channel: "private-club", auth: "signed" },
  });
  peer.message(joined("private-club"));
  expect(club.status.getSnapshot().phase).toBe("active");
  expect(news.status.getSnapshot()).toMatchObject({ freshness: "current", losses: 0 });
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a fresh signature replaces an expired one and a late denial cannot cancel it", async () => {
  const requests: string[] = [];
  const { live, price, open, clock, errors } = fixture({
    authorize({ socketId, refresh }) {
      requests.push(`${socketId}:${refresh}`);
      return refresh ? { auth: "renewed" } : "refresh";
    },
  });
  const club = price("private-club");
  club.on(() => {});
  const first = open();
  first.message(connected());
  await Promise.resolve();
  expect(first.sent).toEqual([]);
  clock.advance(0);
  const next = open();
  next.message(connected("1.4"));
  next.message(frame("pusher:error", "private-club", { code: 4009 }));
  await Promise.resolve();
  expect(requests).toEqual(["7.21:false", "1.4:true"]);
  expect(parse(next.sent[0])).toEqual({
    event: "pusher:subscribe",
    data: { channel: "private-club", auth: "renewed" },
  });
  next.message(joined("private-club"));
  expect(club.status.getSnapshot().phase).toBe("active");
  expect(errors.map((e) => e.code)).toEqual(["transport"]);
  live.end();
});

test("one initial signer refreshes the login before other signers, never on later joins", async () => {
  const renewed = Promise.withResolvers<{ auth: string }>();
  const calls: string[] = [];
  const { price, open, clock, status, live } = fixture({
    keepMs: 0,
    authorize({ socketId, channel, refresh }) {
      calls.push(`${socketId}:${channel}:${refresh}`);
      if (socketId === "1.1") return "refresh";
      return refresh ? renewed.promise : { auth: "ok" };
    },
  });
  const club = price("private-club");
  const stop = club.on(() => {});
  open().message(connected("1.1"));
  await Promise.resolve();
  price("private-room").on(() => {});
  clock.advance(0);
  const peer = open();
  peer.message(connected("2.2"));
  expect(calls).toEqual(["1.1:private-club:false", "2.2:private-club:true"]);
  renewed.resolve({ auth: "fresh" });
  await renewed.promise;
  await Promise.resolve();
  peer.message(joined("private-club"));
  peer.message(joined("private-room"));
  clock.advance(31000);
  expect(status().failures).toBe(0);
  stop();
  club.on(() => {});
  price("private-later").on(() => {});
  await Promise.resolve();
  expect(calls.slice(2)).toEqual([
    "2.2:private-room:false",
    "2.2:private-club:false",
    "2.2:private-later:false",
  ]);
  live.end();
});

test("a transient channel error retries all its events together on the same socket", async () => {
  const { live, note, price, open, clock, status } = fixture({ authorize: () => ({ auth: "ok" }) });
  const room = "private-club";
  const first = note(room);
  const second = price(room);
  first.on(() => {});
  second.on(() => {});
  const peer = open();
  peer.message(connected());
  await Promise.resolve();
  peer.message(frame("pusher:subscription_error", room, '{"type":"LimitReached","status":4300}'));
  expect(first.status.getSnapshot().phase).toBe("waiting");
  expect(second.status.getSnapshot().phase).toBe("waiting");
  clock.advance(125);
  await Promise.resolve();
  expect(peer.sent).toEqual([peer.sent[0]!, peer.sent[0]!]);
  peer.message(joined(room));
  expect(first.status.getSnapshot().phase).toBe("active");
  expect(second.status.getSnapshot().phase).toBe("active");
  expect(status()).toMatchObject({ phase: "open", ready: 1 });
  live.end();
});

test("a channel server error retries only that subscription and a denial ends it", async () => {
  const { live, price, open, status, clock } = fixture({
    authorize: () => ({ auth: "ok", channel_data: '{"user_id":17}' }),
  });
  const name = "presence-club";
  const club = price(name);
  price("news").on(() => {});
  club.on(() => {});
  const peer = open();
  peer.message(connected());
  peer.message(joined("news"));
  await Promise.resolve();
  peer.message(frame("pusher:error", name, { type: "ServerError", code: 4302 }));
  expect(club.status.getSnapshot().phase).toBe("waiting");
  clock.advance(125);
  await Promise.resolve();
  expect(peer.sent).toHaveLength(3);
  peer.message(frame("pusher:error", name, { code: 4009 }));
  expect(club.status.getSnapshot().phase).toBe("refused");
  expect(status()).toMatchObject({ phase: "open", ready: 1 });
  live.end();
});

test("a channel message or the wrong user cannot confirm a login", async () => {
  const user_data = '{"id":"user"}';
  for (const response of [
    frame("pusher:signin_success", "news", { user_data }),
    frame("pusher:signin_success", undefined, { user_data: { id: "user" } }),
    frame("pusher:signin_success", undefined, { user_data: '{"id":"other"}' }),
  ]) {
    const { live, note, open, errors, status } = fixture({
      signIn: () => ({ auth: "user:signature", user_data }),
    });
    note("news").on(() => {});
    const peer = open();
    peer.message(connected());
    await Promise.resolve();
    peer.message(response);
    expect(status().phase).toBe("waiting");
    expect(peer.sent).toHaveLength(1);
    expect(errors.map((e) => e.code)).toEqual(["decode"]);
    live.end();
  }
});

test("a sign-in that never finishes times out and its late answer cannot join a new login", async () => {
  const pending = Promise.withResolvers<{ auth: string; user_data: string }>();
  const { price, live, open, clock, errors } = fixture({ signIn: () => pending.promise });
  price("room").on(() => {});
  const peer = open();
  peer.message(connected());
  clock.jump(10000);
  pending.resolve({ auth: "expired", user_data: '{"id":"old"}' });
  await pending.promise;
  expect(peer.sent).toEqual([]);
  expect(errors.map((e) => e.code)).toEqual(["timeout"]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("activity checks start with the greeting even when sign-in takes longer", async () => {
  const signing = Promise.withResolvers<{ auth: string; user_data: string }>();
  const { live, open, note, status, clock, errors } = fixture({
    signIn: () => signing.promise,
    answerTimeoutMs: 300,
  });
  note("room").on(() => {});
  const peer = open();
  peer.message(connected("7.4", 1));
  clock.advance(1000);
  expect(parse(peer.sent[0])).toEqual({ event: "pusher:ping", data: {} });
  peer.message(frame("pusher:pong"));
  clock.advance(500);
  peer.message(frame("pusher:ping"));
  expect(parse(peer.sent[1])).toEqual({ event: "pusher:pong", data: {} });
  clock.advance(999);
  expect(peer.sent).toHaveLength(2);
  clock.advance(1);
  expect(peer.sent[2]).toBe(peer.sent[0]);
  clock.jump(300);
  signing.resolve({ auth: "too late", user_data: '{"id":"42"}' });
  await signing.promise;
  expect(peer.sent).toHaveLength(3);
  expect(status().phase).toBe("waiting");
  expect(errors).toHaveLength(1);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a server ping gets an immediate pong and traffic postpones our idle check", () => {
  const { price, live, open, status, clock, errors } = fixture({ answerTimeoutMs: 500 });
  price("news").on(() => {});
  const peer = open();
  peer.message(connected("4.3", 2));
  peer.message(joined("news"));
  clock.advance(1500);
  peer.message(frame("pusher:ping"));
  expect(parse(peer.sent[1])).toEqual({ event: "pusher:pong", data: {} });
  clock.advance(1999);
  expect(peer.sent).toHaveLength(2);
  clock.advance(1);
  expect(parse(peer.sent[2])).toEqual({ event: "pusher:ping", data: {} });
  clock.advance(499);
  peer.message(frame("pusher:pong"));
  clock.advance(2000);
  expect(peer.sent[3]).toBe(peer.sent[2]);
  clock.jump(500);
  peer.message(frame("pusher:pong"));
  expect(status().phase).toBe("waiting");
  expect(errors.map((e) => e.code)).toEqual(["timeout"]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a heartbeat answer counts on arrival even when decoding crosses the old deadline", () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = pusher(
    endpoint,
    {
      price(raw: unknown) {
        time.clock.jump(2);
        return Number(raw);
      },
    },
    { make, answerTimeoutMs: 500 },
  );
  const live = createClient({ feed }, time);
  const seen: number[] = [];
  live.events.feed.price.on((n) => seen.push(n));
  const peer = sockets[0]!;
  peer.open();
  peer.message(connected("1.1", 1));
  peer.message(joined("price"));
  time.clock.advance(1499);
  expect(peer.sent.at(-1)).toContain("pusher:ping");
  peer.message(frame("price", "price", 42));
  expect(seen).toEqual([42]);
  expect(time.errors).toEqual([]);
  time.clock.advance(998);
  expect(peer.sent).toHaveLength(3);
  time.clock.jump(500);
  peer.message(frame("price", "price", 43));
  expect(seen).toEqual([42]);
  expect(time.errors.map(({ code }) => code)).toEqual(["timeout"]);
  live.end();
});

test("busy traffic slides the deadline without scanning unrelated rooms or replacing timers", () => {
  const { live, clock, price, open, status } = fixture({ answerTimeoutMs: 500 });
  for (let i = 0; i < 16; i++) price(String(i)).on(() => {});
  const peer = open();
  peer.message(connected("1.1", 1));
  for (let i = 0; i < 16; i++) peer.message(joined(String(i)));
  const scans = spyOn(identity(price("0")).host.slots, Symbol.iterator);
  const timers = spyOn(clock, "after");
  try {
    for (let i = 0; i < 100; i++) {
      clock.advance(1);
      peer.message(frame("price", "0", i));
    }
    expect(price("0").value.getSnapshot()).toBe(99);
    expect(scans).not.toHaveBeenCalled();
    expect(timers).not.toHaveBeenCalled();
  } finally {
    scans.mockRestore();
    timers.mockRestore();
  }
  clock.advance(999);
  expect(peer.sent).toHaveLength(16);
  clock.advance(1);
  expect(peer.sent.at(-1)).toContain("pusher:ping");
  clock.advance(499);
  expect(status().phase).toBe("open");
  clock.advance(1);
  expect(status().phase).toBe("waiting");
  live.end();
  expect(clock.pending()).toBe(0);
});

test("the local timeout caps a long greeting and the next greeting can shorten it again", () => {
  const { note, open, live, clock } = fixture({ silenceMs: 1200 });
  note("room").on(() => {});
  const peer = open();
  peer.message(connected());
  peer.message(joined("room"));
  clock.advance(1200);
  expect(peer.sent[1]).toContain("pusher:ping");
  peer.drop(4201);
  clock.advance(0);
  const next = open();
  next.message(connected("4.1", 1));
  next.message(joined("room"));
  clock.advance(1000);
  expect(next.sent[1]).toContain("pusher:ping");
  live.end();
  expect(clock.pending()).toBe(0);
});

test("code 4000 upgrades plain sockets once without changing another session", () => {
  const { make, sockets } = network();
  const source = pusher("ws://feed.example/app/key", { line: String }, { make });
  const time = setup();
  const a = createClient({ source }, time);
  const b = createClient({ source }, time);
  a.events.source.line.on(() => {});
  sockets[0]!.drop(4000);
  time.clock.advance(0);
  expect(sockets[1]!.url).toStartWith("wss:");
  sockets[1]!.drop(4000);
  expect(a.status.source.getSnapshot().phase).toBe("refused");
  b.events.source.line.on(() => {});
  expect(sockets[2]!.url).toStartWith("ws:");
  a.end();
  b.end();
  expect(time.clock.pending()).toBe(0);
});

test("close codes and handshake errors obey all three retry ranges, including their boundaries", () => {
  for (const code of [
    1006, 3999, 4000, 4001, 4002, 4003, 4004, 4005, 4006, 4007, 4008, 4009, 4099, 4100, 4199, 4200,
    4201, 4202, 4299, 4300,
  ]) {
    for (const asMessage of [true, false]) {
      if (asMessage && (code < 4000 || code >= 4300)) continue;
      const { price, open, sockets, status, live, clock } = fixture();
      price("room").on(() => {});
      const peer = open();
      if (asMessage)
        peer.message(frame("pusher:error", undefined, { code, message: "Not available" }));
      else peer.drop(code);
      if (code >= 4000 && code < 4100) {
        expect(status().phase, String(code)).toBe("refused");
        clock.advance(10000);
        expect(sockets).toHaveLength(1);
      } else {
        const wait = code >= 4100 && code < 4200 ? 1000 : code >= 4200 && code < 4300 ? 0 : 125;
        expect(status().retryAt, String(code)).toBe(wait);
        live.pause();
        live.resume();
        clock.advance(wait);
        expect(sockets).toHaveLength(2);
      }
      live.end();
      expect(clock.pending()).toBe(0);
    }
  }
});

test("a quick retry cannot spin and a one-second minimum only applies to the requested retry", () => {
  const { live, note, open, clock, status } = fixture();
  note("news").on(() => {});
  open().drop(4100);
  expect(status().retryAt).toBe(1000);
  clock.advance(1000);
  open().drop(4200);
  expect(status().retryAt).toBe(1000);
  clock.advance(0);
  open().drop(4201);
  expect(status().retryAt).toBe(1500);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("an event before the join answer breaks coverage instead of disappearing silently", () => {
  const { live, price, open, errors } = fixture();
  const room = price("room");
  room.on(() => {});
  const peer = open();
  peer.message(connected());
  peer.message(frame("price", "room", 9));
  peer.message(joined("room"));
  expect(room.value.getSnapshot()).toBeUndefined();
  expect(room.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  expect(errors.map((error) => error.code)).toEqual(["loss"]);
  live.end();
});

test("an unanswered join cannot confirm a subscription after its last listener leaves", () => {
  const { live, price, note, open, clock, status } = fixture({ keepMs: 0 });
  note("other").on(() => {});
  const room = price("room");
  const off = room.on(() => {});
  const peer = open();
  peer.message(connected());
  peer.message(joined("other"));
  off();
  room.on(() => {});
  peer.message(joined("room"));
  expect(room.status.getSnapshot().phase).toBe("waiting");
  clock.advance(0);
  const next = open();
  next.message(connected("5.4"));
  expect(next.sent).toHaveLength(2);
  expect(room.status.getSnapshot().phase).toBe("joining");
  next.message(joined("room"));
  expect(status()).toMatchObject({ phase: "open", failures: 0, ready: 2 });
  expect(room.status.getSnapshot().phase).toBe("active");
  live.end();
});

test("unknown events, reserved metadata and retired sockets cannot inject application data", () => {
  const { price, live, open, clock, errors } = fixture();
  const seen: number[] = [];
  price("__proto__").on((n) => seen.push(n));
  const peer = open();
  peer.message(connected());
  peer.message(joined("__proto__"));
  for (const event of ["pusher_internal:future", "pusher:future", "constructor", "other"]) {
    peer.message(frame(event, "__proto__", "3"));
  }
  peer.message(frame("pusher:error", undefined, { code: 4302, message: "Limit" }));
  peer.message(frame("price", "constructor", 8));
  peer.message(frame("price", "__proto__", 9));
  expect(seen).toEqual([9]);
  expect(errors).toEqual([]);
  const late = peer.listeners.get("message")!;
  peer.drop(4200);
  clock.advance(0);
  const next = open();
  next.message(connected("3.4"));
  next.message(joined("__proto__"));
  late({ data: frame("price", "__proto__", "12") });
  expect(seen).toEqual([9]);
  live.end();
});

test("a greeting before the socket opens cannot trigger a signing request", () => {
  let calls = 0;
  const { sockets, price, live, errors } = fixture({
    authorize() {
      calls++;
      return { auth: "unexpected" };
    },
  });
  price("private-room").on(() => {});
  sockets[0]!.message(connected());
  expect(calls).toBe(0);
  expect(errors.map((e) => e.code)).toEqual(["decode"]);
  live.end();
});

test("an error without a code cannot hide a later connection refusal", () => {
  const { price, open, status, live, errors } = fixture();
  price("club").on(() => {});
  const peer = open();
  peer.message(frame("pusher:error", undefined, { message: "Connection is unauthorized" }));
  peer.drop(4009);
  expect(status().phase).toBe("refused");
  expect(errors.map((e) => e.code)).toEqual(["refused"]);
  live.end();
});

test("malformed frames, forged handshakes and oversized input never authorize a channel", () => {
  for (const invalid of [
    "null",
    "{",
    "[]",
    new ArrayBuffer(2),
    '{"event":1}',
    frame("pusher:connection_established", undefined, { socket_id: "1.2", activity_timeout: "3" }),
    connected("not an id"),
    connected("2.3", 0),
    connected("2.3", -1),
    frame("pusher:signin_success", undefined, { user_data: '{"id":"4"}' }),
    frame("pusher_internal:subscription_succeeded", "private-club"),
    "x".repeat(1000),
  ]) {
    const { price, live, open, errors } = fixture({
      limits: { bytes: 512, count: 3, ageMs: 1000 },
    });
    price("private-club").on(() => {});
    const peer = open();
    peer.message(invalid);
    expect(peer.sent).toEqual([]);
    expect(errors.map((e) => e.code)).toEqual([
      typeof invalid === "string" && invalid.length === 1000 ? "overflow" : "decode",
    ]);
    live.end();
  }
});

test("a second greeting and malformed event routes cannot replace active data", () => {
  for (const invalid of [
    connected("2.2"),
    '{"event":"price","channel":[],"data":99}',
    frame("price", "room"),
    frame("", "room", 99),
  ]) {
    const { price, live, open, errors } = fixture();
    const value = price("room");
    value.on(() => {});
    const peer = open();
    peer.message(connected());
    peer.message(joined("room"));
    peer.message(frame("price", "room", 7));
    peer.message(invalid);
    expect(value.value.getSnapshot()).toBe(7);
    expect(value.status.getSnapshot().freshness).toBe("stale");
    expect(errors.map((e) => e.code)).toEqual(["decode"]);
    live.end();
  }
});

test("a private signature that would exceed the socket write budget is never sent", async () => {
  const { live, price, open, errors } = fixture({
    limits: { count: 2, bytes: 512, ageMs: 100 },
    authorize: () => ({ auth: "x".repeat(512) }),
  });
  price("private-room").on(() => {});
  const peer = open();
  peer.message(connected());
  await Promise.resolve();
  expect(peer.sent).toEqual([]);
  expect(errors.map((problem) => problem.code)).toEqual(["overflow"]);
  live.end();
});

test("an encrypted channel fails clearly without exposing its name or refusing public events", () => {
  const { live, price, open, errors } = fixture();
  const encrypted = price("private-encrypted-red");
  const publicPrice = price("green");
  encrypted.on(() => {});
  publicPrice.on(() => {});
  const peer = open();
  peer.message(connected());
  peer.message(joined("green"));
  expect(encrypted.status.getSnapshot().phase).toBe("refused");
  expect(publicPrice.status.getSnapshot().phase).toBe("active");
  expect(errors[0]?.message).toContain("feed.price");
  expect(String(errors[0]?.cause)).toContain("Encrypted channels are not supported");
  expect(String(errors[0]?.cause)).not.toContain("private-encrypted-red");
  live.end();
});

test("a fractional Pusher activity deadline keeps the link open", () => {
  const { price, clock, open, status, live } = fixture();
  clock.jump(0.5);
  price("A").on(() => {});
  const socket = open();
  socket.message(connected());
  expect(status().phase).toBe("open");
  live.end();
});
