import { expect, test } from "bun:test";
import { createClient } from "eventradio";
import { createHub, type HubOptions, type ServerPosition, type HubStore } from "eventradio/server";
import { fakeClock } from "eventradio/testing";
import { channels, webSocket } from "eventradio/websocket";
import { balanceEvents } from "../examples/recipes/server-history.js";
import { network } from "./wire.js";

const events = { quote: balanceEvents.delta };
const allow = () => true;
const failure = (cause: unknown) => cause;
const at = (seq: number) => ({ epoch: 3, seq });
const item = (seq: number, data: number) => ({ at: at(seq), data });
function request(
  key = events.quote.key("NOVA"),
  after?: ServerPosition | number,
  head?: ServerPosition,
  next?: string,
) {
  const url = new URL("https://example.org/history");
  url.searchParams.set("event", "quote");
  url.searchParams.set("key", key);
  if (after !== undefined) url.searchParams.set("after", JSON.stringify(after));
  if (head) url.searchParams.set("head", JSON.stringify(head));
  if (next !== undefined) url.searchParams.set("next", next);
  return new Request(url);
}

test("a post-join replay pins its head while the client decodes the next numbered event live", async () => {
  const clock = fakeClock();
  const options: HubOptions<string> = {
    clock,
    authorize: allow,
    history: {
      epoch: 3,
      count: 4,
      pageSize: 1,
      reduce: (state, data) => Number(state) + Number(data),
    },
  };
  const hub = createHub<typeof events, string>(options);
  const read = async (...args: Parameters<typeof request>): Promise<unknown> =>
    (await hub.respond(request(...args), "reader")).json();
  await hub.publish("quote", "NOVA", 100);
  await hub.publish("quote", "LIME", 10);
  expect(await read()).toEqual({ at: at(1), state: 100 });
  await hub.publish("quote", "NOVA", 25);
  await hub.publish("quote", "NOVA", 0);
  const { make, sockets } = network();
  const client = createClient(
    { feed: webSocket("wss://example.org", events, { make, protocol: channels }) },
    { clock },
  );
  const quote = client.events.feed.quote("NOVA");
  const live: ReturnType<typeof item>[] = [];
  quote.on((change) => live.push(change));
  const socket = sockets[0]!;
  socket.open();
  const connection = hub.open(
    { send: (text) => socket.message(text), close: (code) => socket.drop(code) },
    "reader",
  );
  try {
    for (const frame of socket.sent) connection.message(frame);
    expect(quote.status.getSnapshot().phase).toBe("active");
    const first = await read("NOVA", at(1));
    expect(first).toEqual({ head: at(3), end: at(2), next: "2", items: [item(2, 25)] });
    await hub.publish("quote", "NOVA", 8);
    const second = await read("NOVA", at(2), at(3), "2");
    expect(second).toEqual({ head: at(3), end: at(3), items: [item(3, 0)] });
    expect(live).toEqual([item(4, 8)]);
    expect(await read("NOVA", at(3))).toEqual({ head: at(4), end: at(4), items: live });
    expect(await read("NOVA", at(4))).toEqual({ head: at(4), end: at(4), items: [] });
    expect(await read()).toEqual({ at: at(4), state: 133 });
    expect(await read("LIME")).toEqual({ at: at(1), state: 10 });
  } finally {
    client.end();
    connection.close();
  }
  expect(clock.pending()).toBe(0);
});

test("numbered joins and publications reject names and keys that change in an HTTP query", async () => {
  let checks = 0;
  const hub = createHub<Record<string, number>>({
    history: { epoch: 3 },
    authorize: () => ++checks > 0,
  });
  const codes: number[] = [];
  for (const [event, key] of [
    ["\ud800", "NOVA"],
    ["quote", "x\udfff"],
    ["\ud800", "\udfff"],
  ] as const) {
    const connection = hub.open({ send() {}, close: (code) => codes.push(code) }, null);
    connection.message(channels.join!({ event, key, id: 1 }));
    connection.close();
    expect(await hub.publish(event, key, 12).catch(failure)).toBeInstanceOf(TypeError);
  }
  expect(codes).toEqual([4002, 4002, 4002]);
  expect(checks).toBe(0);
  const keys = ["\ud834\udd1e", "\ufffd", "é", "e\u0301"];
  const frames: string[] = [];
  const connection = hub.open(
    {
      send: (text) => {
        frames.push(text);
      },
      close() {},
    },
    null,
  );
  for (const [index, key] of keys.entries()) {
    connection.message(channels.join!({ event: "quote", key, id: index + 1 }));
    await hub.publish("quote", key, index);
    expect(channels.read(frames.at(-1)!)).toEqual({ event: "quote", key, data: item(1, index) });
  }
  connection.close();
  for (const [index, key] of keys.entries()) {
    const response = await hub.respond(request(key), null);
    expect(await response.json()).toEqual({ at: at(1), state: index });
  }
});

test("a missing prefix, an older epoch and a future head expire instead of pretending to be complete", async () => {
  const hub = createHub<typeof events>({ authorize: allow, history: { epoch: 3, count: 2 } });
  const read = async (...args: Parameters<typeof request>): Promise<unknown> =>
    (await hub.respond(request(...args), null)).json();
  for (let seq = 1; seq <= 4; seq++) await hub.publish("quote", "NOVA", seq);
  expect(await read("NOVA", at(1))).toBe("expired");
  expect(await read("NOVA", 4)).toBe("expired");
  expect(await read("NOVA", at(4), at(5), "4")).toBe("expired");
  expect(await read("NOVA", at(2))).toEqual({
    head: at(4),
    end: at(4),
    items: [item(3, 3), item(4, 4)],
  });
  expect(await read()).toEqual({ at: at(4), state: 4 });
});

test("readers cannot allocate history channels, reuse positions, or obtain state across users", async () => {
  const hub = createHub<typeof events, string>({
    authorize: (user, event, key) => Promise.resolve(event === "quote" && key === user),
    history: { epoch: 0, channels: 1, bytes: 3, initial: 0 },
  });
  expect(await (await hub.respond(request("LIME"), "LIME")).json()).toEqual({
    at: { epoch: 0, seq: 0 },
    state: 0,
  });
  await hub.publish("quote", "NOVA", 100);
  await hub.publish("quote", "NOVA", 101);
  const denied = await hub.respond(request(), "LIME");
  expect(denied.status).toBe(403);
  expect(await denied.json()).toBe("refused");
  expect(denied.headers.get("cache-control")).toContain("no-store");
  expect(await (await hub.respond(request("NOVA", 0), "NOVA")).json()).toBe("expired");
  expect(await hub.publish("quote", "LIME", 1).catch(failure)).toBeInstanceOf(RangeError);
  expect(await hub.publish("quote", "NOVA", 1000).catch(failure)).toBeInstanceOf(RangeError);
  expect(await (await hub.respond(request(), "NOVA")).json()).toEqual({
    at: { epoch: 0, seq: 2 },
    state: 101,
  });
});

test("age expires replay at the deadline without resetting a quiet channel's position or snapshot", async () => {
  const clock = fakeClock();
  const hub = createHub<typeof events>({
    authorize: allow,
    clock,
    history: { epoch: 3, ageMs: 50 },
  });
  const read = async (seq?: number): Promise<unknown> =>
    (await hub.respond(request("NOVA", seq === undefined ? undefined : at(seq)), null)).json();
  await hub.publish("quote", "NOVA", 10);
  clock.jump(49);
  await hub.publish("quote", "NOVA", 11);
  expect(await read(0)).toEqual({ head: at(2), end: at(2), items: [item(1, 10), item(2, 11)] });
  clock.jump(1);
  expect(await read(0)).toBe("expired");
  expect(await read(1)).toEqual({ head: at(2), end: at(2), items: [item(2, 11)] });
  clock.jump(49);
  expect(await read(1)).toBe("expired");
  expect(await read()).toEqual({ at: at(2), state: 11 });
  await hub.publish("quote", "NOVA", 12);
  expect(await read(2)).toEqual({ head: at(3), end: at(3), items: [item(3, 12)] });
  expect(clock.pending()).toBe(0);
});

test("a clock rollback cannot leave a pinned page available before an expired successor", async () => {
  const clock = fakeClock([], 1000);
  const hub = createHub<typeof events>({
    clock,
    authorize: allow,
    history: { epoch: 3, ageMs: 100, pageSize: 1 },
  });
  const read = async (after: number): Promise<unknown> =>
    (await hub.respond(request("NOVA", at(after)), null)).json();
  await hub.publish("quote", "NOVA", 1);
  clock.jump(-50);
  await hub.publish("quote", "NOVA", 2);
  clock.advance(99);
  await hub.publish("quote", "NOVA", 3);
  expect(await read(0)).toMatchObject({ end: at(1), next: "1" });
  clock.advance(1);
  expect(await read(0)).toBe("expired");
  expect(await read(1)).toBe("expired");
  expect(await read(2)).toMatchObject({ items: [item(3, 3)] });
});

test("a reducer cannot overfill history by creating another channel during a write", async () => {
  let nested: Promise<void> | undefined;
  const hub = createHub<typeof events>({
    authorize: allow,
    history: {
      epoch: 3,
      channels: 1,
      reduce: (_, data, _event, key) => {
        if (key === "NOVA") nested = hub.publish("quote", "LIME", 2);
        return data;
      },
    },
  });
  expect(await hub.publish("quote", "NOVA", 1).catch(failure)).toBeInstanceOf(RangeError);
  await nested;
  expect(await (await hub.respond(request(), null)).json()).toEqual({ at: at(0), state: null });
  expect(await (await hub.respond(request("LIME"), null)).json()).toEqual({ at: at(1), state: 2 });
});

test("a rejected change cannot run a reducer or overwrite a nested commit to the same channel", async () => {
  let calls = 0;
  let nested: Promise<void> | undefined;
  const hub = createHub<typeof events>({
    authorize: allow,
    history: {
      epoch: 3,
      bytes: 2,
      channels: 1,
      initial: 0,
      reduce: (state, data) => {
        calls++;
        if (data === 2) nested = hub.publish("quote", "NOVA", 3);
        return Number(state) + Number(data);
      },
    },
  });
  await hub.publish("quote", "NOVA", 1);
  expect(await hub.publish("quote", "LIME", 1).catch(failure)).toBeInstanceOf(RangeError);
  expect(await hub.publish("quote", "NOVA", 100).catch(failure)).toBeInstanceOf(RangeError);
  expect(calls).toBe(1);
  expect(await hub.publish("quote", "NOVA", 2).catch(failure)).toBeInstanceOf(RangeError);
  await nested;
  expect(await (await hub.respond(request(), null)).json()).toEqual({ at: at(2), state: 4 });
});

test("a promise from the snapshot reducer cannot be committed as an empty object", async () => {
  const hub = createHub<typeof events>({
    authorize: allow,
    history: { epoch: 3, reduce: () => Promise.resolve(42) },
  });
  expect(await hub.publish("quote", "NOVA", 1).catch(failure)).toBeInstanceOf(TypeError);
  expect(await (await hub.respond(request(), null)).json()).toEqual({ at: at(0), state: null });
});

test("a peer receives only the committed position, not store metadata, and does not append it again", async () => {
  let writes = 0;
  const store: HubStore = {
    append(event, key, data) {
      expect([event, key, data]).toEqual(["quote", "NOVA", "9"]);
      return Promise.resolve({ ...at(++writes), region: "local" });
    },
    read() {
      return Promise.resolve({ at: at(writes), state: 9 });
    },
  };
  const options = { history: store, authorize: allow };
  const other = createHub<typeof events>({
    ...options,
    broadcast() {
      throw new Error("Cannot echo.");
    },
  });
  const origin = createHub<typeof events>({ ...options, broadcast: other.receive });
  const frames: string[] = [];
  const socket = other.open(
    {
      send(text) {
        frames.push(text);
      },
      close() {},
    },
    null,
  );
  socket.message('{"join":"quote","key":"NOVA","id":1}');
  const extra = { at: { ...at(1), region: "local" }, data: 9 };
  other.receive(JSON.stringify({ event: "quote", key: "NOVA", data: extra }));
  expect(frames).toHaveLength(1);
  await origin.publish("quote", "NOVA", 9);
  expect(writes).toBe(1);
  expect(channels.read(frames[1]!)).toEqual({ event: "quote", key: "NOVA", data: item(1, 9) });
  expect(await (await other.respond(request(), null)).json()).toEqual({ at: at(1), state: 9 });
  socket.close();
});

test("a slow permission check has a deadline even if the reader stays connected", async () => {
  const clock = fakeClock();
  const hub = createHub<typeof events>({
    clock,
    limits: { ageMs: 20 },
    history: { epoch: 0 },
    authorize: () => new Promise<boolean>(() => {}),
  });
  const pending = hub.respond(request(), null);
  clock.advance(20);
  expect((await pending).status).toBe(503);
  expect(clock.pending()).toBe(0);
});

test("joins and history share a user's limit until even an aborted store read settles", async () => {
  const clock = fakeClock();
  const job = Promise.withResolvers<"expired">();
  const controller = new AbortController();
  const checks: string[] = [];
  const hub = createHub<typeof events, string>({
    clock,
    limits: { pending: 2 },
    pendingPerUser: { id: (user) => user, limit: 1 },
    authorize(user) {
      checks.push(user);
      return true;
    },
    history: {
      append: () => at(1),
      read: (_, key) => (key === "slow" ? job.promise : "expired"),
    },
  });
  const slow = new Request(request("slow").url, { signal: controller.signal });
  const pending = hub.respond(slow, "reader");
  await Promise.resolve();
  controller.abort();
  expect((await pending).status).toBe(503);
  const codes: number[] = [];
  const client = hub.open({ send() {}, close: (code) => codes.push(code) }, "reader");
  client.message(channels.join!({ event: "quote", key: "NOVA", id: 1 }));
  expect(codes).toEqual([4008]);
  expect((await hub.respond(request(), "reader")).status).toBe(503);
  expect((await hub.respond(request(), "")).status).toBe(503);
  expect((await hub.respond(request(), "other")).status).toBe(200);
  expect(checks).toEqual(["reader", "other"]);
  job.resolve("expired");
  await job.promise;
  await Promise.resolve();
  expect((await hub.respond(request(), "reader")).status).toBe(200);
  expect(clock.pending()).toBe(0);
});

test("invalid recovery parameters and duplicate fields fail before authorization", async () => {
  let checks = 0;
  const hub = createHub<typeof events>({
    history: { epoch: 1 },
    authorize: () => {
      checks++;
      return true;
    },
  });
  for (const query of [
    "",
    "event=",
    "event=a&event=b",
    "event=a&after=1&after=2",
    "event=a&after=-1",
    "event=a&after=1.5",
    "event=a&after=%7B%7D",
    `event=a&after=${JSON.stringify({ epoch: 3, seq: 1, region: "local" })}`,
    "event=a&head=2",
    "event=a&next=1",
    "event=a&after=0&head=1&next=",
    "event=a&key=" + "x".repeat(4096),
  ]) {
    const response = await hub.respond(new Request(`https://example.org/?${query}`), null);
    expect(response.status).toBe(400);
    expect(await response.text()).toBe("");
  }
  expect(checks).toBe(0);
});

test("another abort listener cannot keep a history read alive after sign-out", async () => {
  const clock = fakeClock();
  const login = new AbortController();
  const input = new Request(request().url, { signal: login.signal });
  input.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), true);
  let reads = 0;
  const hub = createHub<typeof events>({
    clock,
    authorize: allow,
    history: {
      append: () => at(1),
      read: () => ({ at: at(1), state: ++reads }),
    },
  });
  const reply = hub.respond(input, null);
  login.abort();
  expect((await reply).status).toBe(503);
  expect(reads).toBe(0);
  expect(clock.pending()).toBe(0);
});

test("a disconnected reader aborts its work and a transient failure never becomes a refusal", async () => {
  const clock = fakeClock();
  const job = Promise.withResolvers<boolean>();
  const controller = new AbortController();
  const checks: AbortSignal[] = [];
  const hub = createHub<typeof events>({
    clock,
    history: { epoch: 0 },
    authorize: (_, _event, _key, signal) => {
      checks.push(signal);
      return job.promise;
    },
  });
  const pending = hub.respond(new Request(request().url, { signal: controller.signal }), null);
  controller.abort();
  expect((await pending).status).toBe(503);
  expect(checks[0]?.aborted).toBe(true);
  expect(clock.pending()).toBe(0);
  job.reject(new Error("Private failure."));
  const reply = await hub.respond(request(), null);
  expect(reply.status).toBe(503);
  expect(await reply.text()).toBe("");
  expect(clock.pending()).toBe(0);
});

test("failed writes cannot consume a position, and neither a publisher nor a reader can mutate history", async () => {
  const hub = createHub<{ change: () => { delta: number } }>({
    authorize: allow,
    history: {
      epoch: 0,
      reduce: (_, value) => {
        if (JSON.stringify(value) === '{"delta":0}') throw new Error("Invalid change.");
        return value;
      },
    },
  });
  const posted = { delta: 1 };
  await hub.publish("change", posted);
  posted.delta = 0;
  expect(await hub.publish("change", posted).catch(failure)).toBeInstanceOf(Error);
  await hub.publish("change", { delta: 2 });
  const get = async (): Promise<unknown> =>
    (await hub.respond(new Request("https://example.org/?event=change&after=0"), null)).json();
  const first = await get();
  expect(first).toEqual({
    head: { epoch: 0, seq: 2 },
    end: { epoch: 0, seq: 2 },
    items: [
      { at: { epoch: 0, seq: 1 }, data: { delta: 1 } },
      { at: { epoch: 0, seq: 2 }, data: { delta: 2 } },
    ],
  });
});
