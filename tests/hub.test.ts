import { expect, test } from "bun:test";
import { createClient, keyed, latest } from "eventradio";
import { createHub, type HubConnection, type HubOptions, type HubSocket } from "eventradio/server";
import { fakeClock } from "eventradio/testing";
import { channels, webSocket } from "eventradio/websocket";
import { notesAt, serveNotes } from "../examples/recipes/server-ws.js";
import { network } from "./wire.js";

const events = { quote: keyed(latest(Number)), note: String };
const allow = () => true;
const route = { event: "quote", key: events.quote.key("NOVA"), id: 1 };
const join = channels.join!(route);
function wire() {
  const sent: string[] = [];
  const codes: number[] = [];
  return {
    sent,
    codes,
    bufferedAmount: 0,
    send(this: void, frame: string) {
      sent.push(frame);
    },
    close(this: void, code: number) {
      codes.push(code);
    },
  };
}

test("the channels codec sees the answer before data, and a late leave cannot undo a new join", async () => {
  const calls: unknown[] = [];
  const hub = createHub<typeof events, string>({
    authorize(user, event, key) {
      calls.push([user, event, key]);
      return event === "quote" && key === "NOVA";
    },
  });
  const socket = wire();
  const client = hub.open(socket, "reader");
  client.message(join);
  client.message(channels.join!({ ...route, id: 2 }));
  client.message(channels.leave!(route));
  client.message(channels.join!({ event: "note", id: 3 }));
  await hub.publish("quote", "NOVA", 42);
  await hub.publish("quote", "LIME", 7);
  await hub.publish("note", "private");
  client.message(channels.leave!({ ...route, id: 2 }));
  await hub.publish("quote", "NOVA", 43);
  expect(calls).toEqual([
    ["reader", "quote", "NOVA"],
    ["reader", "quote", "NOVA"],
    ["reader", "note", undefined],
  ]);
  expect(socket.sent.map(channels.read)).toEqual([
    { type: "joined", id: 1 },
    { type: "joined", id: 2 },
    { type: "denied", id: 3 },
    { event: "quote", key: "NOVA", data: 42 },
  ]);
  client.close();
  client.close();
});

test("joining from a status listener can put a later ticket on the wire first", async () => {
  const { sockets, make } = network();
  const clock = fakeClock();
  const client = createClient(
    { feed: webSocket("wss://example.org", events, { make, protocol: channels }) },
    { clock },
  );
  const { quote, note } = client.events.feed;
  const prices = quote("NOVA");
  const values: unknown[] = [];
  const stop = prices.status.subscribe(() => {
    if (prices.status.getSnapshot().phase === "joining") note.on((value) => values.push(value));
  });
  prices.on((value) => values.push(value));
  const socket = sockets[0]!;
  socket.open();
  const hub = createHub<typeof events>({ authorize: allow });
  const server = wire();
  const connection = hub.open({ ...server, send: (text) => socket.message(text) }, null);
  try {
    for (const frame of socket.sent) connection.message(frame);
    expect(server.codes).toEqual([]);
    await hub.publish("quote", "NOVA", 1);
    await hub.publish("note", "ok");
    expect(values).toEqual([1, "ok"]);
  } finally {
    stop();
    client.end();
    connection.close();
  }
  expect(clock.pending()).toBe(0);
});

test("leaving, replacing a pending join and reconnecting the same user retire the old answers", async () => {
  const clock = fakeClock();
  const jobs: { resolve: (ok: boolean) => void; signal: AbortSignal }[] = [];
  const hub = createHub<typeof events>({
    clock,
    authorize: (_, _event, _key, signal) =>
      new Promise<boolean>((resolve) => jobs.push({ resolve, signal })),
  });
  const old = wire();
  const first = hub.open(old, 7);
  first.message(join);
  first.message(channels.leave!(route));
  first.message(channels.join!({ ...route, id: 2 }));
  first.message(channels.join!({ ...route, id: 3 }));
  first.close();
  const socket = wire();
  const client = hub.open(socket, 7);
  client.message(join);
  await hub.publish("quote", "NOVA", 1);
  expect(jobs.map((job) => job.signal.aborted)).toEqual([true, true, true, false]);
  for (const job of jobs.reverse()) job.resolve(true);
  await Promise.resolve();
  await hub.publish("quote", "NOVA", 2);
  expect(old.sent).toEqual([]);
  expect(socket.sent.map(channels.read)).toEqual([
    { type: "joined", id: 1 },
    { event: "quote", key: "NOVA", data: 2 },
  ]);
  client.close();
  expect(clock.pending()).toBe(0);
});

test("switching accounts while reading the queue cannot write the previous user's data", async () => {
  const hub = createHub<typeof events, string>({ authorize: (user, _, key) => user === key });
  const socket = wire();
  let client: HubConnection;
  let switchUser = false;
  const transport = {
    send: socket.send,
    close: socket.close,
    getBufferedAmount() {
      if (switchUser) {
        switchUser = false;
        client.close();
        client = hub.open(transport, "LIME");
        client.message(channels.join!({ ...route, id: 2 }));
      }
      return 0;
    },
  };
  client = hub.open(transport, "NOVA");
  client.message(join);
  switchUser = true;
  await hub.publish("quote", "NOVA", 42);
  client.close();
  expect(socket.sent.map(channels.read)).toEqual([
    { type: "joined", id: 1 },
    { type: "denied", id: 2 },
  ]);
});

test("a replacement during a queue read retires both the old answer and its publications", async () => {
  const hub = createHub<typeof events>({ authorize: allow });
  const socket = wire();
  let replace = 2;
  const client = hub.open(
    {
      ...socket,
      get bufferedAmount() {
        const id = replace;
        replace = 0;
        if (id) client.message(channels.join!({ ...route, id }));
        return 0;
      },
    },
    null,
  );
  client.message(join);
  replace = 3;
  await hub.publish("quote", "NOVA", 1);
  await hub.publish("quote", "NOVA", 2);
  client.close();
  expect(socket.sent.map(channels.read)).toEqual([
    { type: "joined", id: 2 },
    { type: "joined", id: 3 },
    { event: "quote", key: "NOVA", data: 2 },
  ]);
});

function interruptDenial(command: typeof join, delay = 0, during: "read" | "write" = "read") {
  const clock = fakeClock();
  const socket = wire();
  let first = true;
  const hub = createHub<typeof events>({
    clock,
    limits: { channels: 1, ageMs: 20 },
    authorize: () => !first,
  });
  function interrupt() {
    if (!first) return;
    first = false;
    clock.jump(delay);
    client.message(command);
  }
  const client = hub.open(
    {
      close: socket.close,
      get bufferedAmount() {
        if (during === "read") interrupt();
        return 0;
      },
      send(text) {
        socket.send(text);
        if (during === "write") interrupt();
      },
    },
    null,
  );
  client.message(join);
  return { hub, client, socket, clock };
}

test("a replacement during the queue read retires the denial and its deadline", async () => {
  const replace = channels.join!({ ...route, id: 2 });
  for (const delay of [0, 20]) {
    const { hub, client, socket, clock } = interruptDenial(replace, delay);
    await hub.publish("quote", "NOVA", 42);
    client.close();
    expect(socket.codes).toEqual([]);
    expect(socket.sent.map(channels.read)).toEqual([
      { type: "joined", id: 2 },
      { event: "quote", key: "NOVA", data: 42 },
    ]);
    expect(clock.pending()).toBe(0);
  }
});

test("a leave during the queue read retires a denial", () => {
  const { client, socket } = interruptDenial(channels.leave!(route));
  client.close();
  expect(socket.sent).toEqual([]);
  expect(socket.codes).toEqual([]);
});

test("a denial does not occupy a channel when the transport starts a different join", () => {
  const note = channels.join!({ event: "note", id: 2 });
  for (const during of ["read", "write"] as const) {
    const { client, socket } = interruptDenial(note, 0, during);
    client.close();
    expect(socket.codes).toEqual([]);
    const denied = { type: "denied", id: 1 } as const;
    const joined = { type: "joined", id: 2 } as const;
    expect(socket.sent.map(channels.read)).toEqual(
      during === "read" ? [joined, denied] : [denied, joined],
    );
  }
});

test("a join covers publications from the answer write, not the preceding queue read", async () => {
  const hub = createHub<typeof events>({ authorize: allow });
  const socket = wire();
  let checking = true;
  const writes: Promise<void>[] = [];
  const client = hub.open(
    {
      close: socket.close,
      getBufferedAmount() {
        if (checking) {
          checking = false;
          writes.push(hub.publish("quote", "NOVA", 1));
        }
        return 0;
      },
      send(text) {
        socket.send(text);
        if (text.includes("joined")) writes.push(hub.publish("quote", "NOVA", 2));
      },
    },
    null,
  );
  client.message(join);
  await Promise.all(writes);
  client.close();
  expect(socket.sent.map(channels.read)).toEqual([
    { type: "joined", id: 1 },
    { event: "quote", key: "NOVA", data: 2 },
  ]);
});

test("a heartbeat can expire during the queue read even if its timer has not run", async () => {
  const clock = fakeClock();
  const hub = createHub<typeof events>({ clock, heartbeatMs: 50, authorize: allow });
  const socket = wire();
  const client = hub.open(
    {
      ...socket,
      get bufferedAmount() {
        if (socket.sent.length) clock.jump(50);
        return 0;
      },
    },
    null,
  );
  client.message(join);
  await hub.publish("quote", "NOVA", 42);
  expect(socket.sent.map(channels.read)).toEqual([{ type: "joined", id: 1 }]);
  expect(socket.codes).toEqual([4000]);
  expect(clock.pending()).toBe(0);
});

test("a join cannot answer after its deadline passes while checking the socket queue", async () => {
  for (const allowed of [true, false]) {
    const clock = fakeClock();
    const hub = createHub<typeof events>({
      clock,
      limits: { ageMs: 20 },
      authorize: () => allowed,
    });
    const socket = wire();
    const client = hub.open(
      {
        ...socket,
        get bufferedAmount() {
          clock.jump(20);
          return 0;
        },
      },
      null,
    );
    client.message(join);
    await hub.publish("quote", "NOVA", 42);
    expect(socket.codes).toEqual([4000]);
    expect(socket.sent).toEqual([]);
    expect(clock.pending()).toBe(0);
  }
});

test("a queued write keeps its socket until too much is waiting", async () => {
  const hub = createHub<typeof events>({ authorize: allow, limits: { bytes: 128 } });
  const socket = wire();
  let queued = 0;
  const slow = {
    close: socket.close,
    getBufferedAmount: () => queued,
    send(text: string) {
      socket.send(text);
      return -1;
    },
  };
  hub.open(slow, null).message(join);
  await hub.publish("quote", "NOVA", 1);
  queued = 64;
  await hub.publish("quote", "NOVA", 2);
  expect(socket.sent).toHaveLength(3);
  expect(socket.codes).toEqual([]);
  queued = 120;
  await hub.publish("quote", "NOVA", 3);
  expect(socket.sent).toHaveLength(3);
  expect(socket.codes).toEqual([4008]);
});

test("slow, broken or full sockets cannot block a healthy member or grow a send queue", async () => {
  const hub = createHub<typeof events>({ authorize: allow, limits: { bytes: 64 } });
  for (const result of [-2, 0, false, NaN]) {
    const socket = wire();
    hub.open({ ...socket, send: () => result }, null).message(join);
    expect(socket.codes).toEqual([4008]);
  }
  const full = wire();
  const broken = wire();
  const healthy = wire();
  hub.open(full, null).message(join);
  hub.open(broken, null).message(join);
  const connection = hub.open(healthy, null);
  connection.message(join);
  full.bufferedAmount = 60;
  broken.send = () => {
    throw new Error("Failed to write.");
  };
  broken.close = () => {
    throw new Error("Already closed.");
  };
  await hub.publish("quote", "NOVA", 2);
  expect(full.codes).toEqual([4008]);
  expect(full.sent).toHaveLength(1);
  expect(healthy.sent).toHaveLength(2);
  connection.close();
});

test("one publication serializes once for all sockets and not at all for an empty channel", async () => {
  const hub = createHub<{ item: () => { toJSON: () => number } }>({ authorize: allow });
  let output = 0,
    encodes = 0;
  const data = { toJSON: () => ++encodes };
  await hub.publish("item", data);
  expect(encodes).toBe(0);
  const clients = Array.from({ length: 8 }, () => {
    const socket: HubSocket = {
      send(text) {
        if (text === '{"event":"item","data":1}') output++;
      },
      close() {},
    };
    const client = hub.open(socket, null);
    client.message('{"join":"item","id":1}');
    return client;
  });
  await hub.publish("item", data);
  expect([output, encodes]).toEqual([clients.length, 1]);
  for (const client of clients) client.close();
  await hub.publish("item", data);
  expect(encodes).toBe(1);
});

test("bad commands are closed without quoting the input or consulting the application", () => {
  let checks = 0;
  const hub = createHub<typeof events>({
    authorize() {
      checks++;
      return true;
    },
    limits: { frameBytes: 64 },
  });
  for (const input of [
    {},
    null,
    new ArrayBuffer(0),
    "{",
    "[]",
    '"ping"',
    '{"join":"note"}',
    '{"join":"note","id":0}',
    '{"join":"note","id":1.5}',
    '{"join":"note","id":1e300}',
    '{"join":"note","id":"1"}',
    '{"join":"","id":2}',
    '{"join":["note"],"id":2}',
    '{"join":"note","id":1,"key":null}',
    '{"join":"note","leave":"note","id":1}',
    '{"join":"note","id":1,"__proto__":{}}',
    '{"event":"note","data":7}',
    JSON.stringify({ join: "note", id: 1, key: "é".repeat(30) }),
  ]) {
    const socket = wire();
    const client = hub.open(socket, null);
    client.message(input);
    client.message(join);
    expect(socket.codes).toEqual([4002]);
    expect(socket.sent).toEqual([]);
  }
  expect(checks).toBe(0);
});

test("only an explicit false denies a channel; an error or an invalid result closes just its socket", async () => {
  for (const authorize of [
    () => {
      throw new Error("Do not send this error.");
    },
    () => Promise.reject(new Error("Do not log this error.")),
    () => "yes" as unknown as boolean,
  ]) {
    const socket = wire();
    const hub = createHub<typeof events>({ authorize });
    hub.open(socket, null).message(join);
    await Promise.resolve();
    expect(socket.codes).toEqual([4011]);
    expect(socket.sent).toEqual([]);
  }
});

test("a missed heartbeat closes before delivery even if the timer runs late", async () => {
  const clock = fakeClock();
  const hub = createHub<typeof events>({ authorize: allow, heartbeatMs: 50, clock });
  const socket = wire();
  const client = hub.open(socket, null);
  client.message(join);
  clock.advance(40);
  client.message("ping");
  expect(socket.sent.at(-1)).toBe("pong");
  clock.advance(49);
  expect(socket.codes).toEqual([]);
  clock.jump(1);
  await hub.publish("quote", "NOVA", 8);
  expect(socket.sent).toHaveLength(2);
  expect(socket.codes).toEqual([4000]);
  expect(clock.pending()).toBe(0);
  const idle = wire();
  hub.open(idle, null);
  clock.advance(50);
  expect(idle.codes).toEqual([4000]);
});

test("a ping after clock rollback frees the idle socket's slot at the new deadline", () => {
  const clock = fakeClock([], 10000);
  const hub = createHub<typeof events>({
    clock,
    authorize: allow,
    heartbeatMs: 100,
    limits: { maxClients: 1 },
  });
  const idle = wire();
  const client = hub.open(idle, null);
  clock.jump(-5000);
  client.message("ping");
  expect(idle.sent).toEqual(["pong"]);
  clock.advance(99);
  expect(idle.codes).toEqual([]);
  expect(clock.pending()).toBe(1);
  clock.advance(1);
  const replacement = wire();
  hub.open(replacement, null).close();
  expect(idle.codes).toEqual([4000]);
  expect(replacement.codes).toEqual([]);
  expect(clock.pending()).toBe(0);
});

test("an authorization cannot win by finishing after its deadline", async () => {
  for (const late of [true, false]) {
    const clock = fakeClock();
    const job = Promise.withResolvers<boolean>();
    const hub = createHub<typeof events>({
      authorize: () => job.promise,
      clock,
      limits: { ageMs: 20 },
    });
    const socket = wire();
    hub.open(socket, null).message(join);
    if (late) clock.jump(20);
    else clock.advance(20);
    job.resolve(true);
    await Promise.resolve();
    expect(socket.codes).toEqual([4000]);
    expect(socket.sent).toEqual([]);
    expect(clock.pending()).toBe(0);
  }
});

test("cancelling a check that ignores abort does not free unlimited work", async () => {
  const clock = fakeClock();
  const job = Promise.withResolvers<boolean>();
  let calls = 0;
  const hub = createHub<typeof events>({
    authorize: () => {
      calls++;
      return job.promise;
    },
    clock,
    limits: { channels: 2 },
  });
  const socket = wire();
  const client = hub.open(socket, null);
  for (let id = 1; id <= 5; id++) {
    client.message(channels.join!({ ...route, id }));
    client.message(channels.leave!({ ...route, id }));
  }
  expect(calls).toBe(2);
  expect(socket.codes).toEqual([4008]);
  expect(clock.pending()).toBe(0);
  job.resolve(true);
  await Promise.resolve();
  expect(socket.sent).toHaveLength(0);
});

test("a pending permission check cannot keep its timer when a socket closes", async () => {
  const clock = fakeClock();
  const job = Promise.withResolvers<boolean>();
  const hub = createHub<typeof events>({
    clock,
    authorize(_, _event, _key, signal) {
      signal.addEventListener("abort", (event) => event.stopImmediatePropagation());
      return job.promise;
    },
  });
  const socket = wire();
  const client = hub.open(socket, null);
  client.message(join);
  client.close();
  expect(clock.pending()).toBe(0);
  job.resolve(true);
  await job.promise;
  expect(socket.sent).toEqual([]);
});

test("aborting an old join cannot spend the replacement's last permission check", async () => {
  const clock = fakeClock();
  const job = Promise.withResolvers<boolean>();
  const other = { ...route, key: "LIME", id: 2 };
  const socket = wire();
  let checks = 0;
  const hub = createHub<typeof events>({
    clock,
    limits: { channels: 2 },
    authorize(_, _event, _key, signal) {
      if (++checks > 1) return job.promise;
      signal.addEventListener("abort", () => {
        client.message(channels.leave!(other));
        client.message(channels.join!({ ...other, id: 4 }));
      });
      return true;
    },
  });
  const client = hub.open(socket, null);
  client.message(join);
  client.message(channels.join!(other));
  client.message(channels.join!({ ...route, id: 3 }));
  job.resolve(true);
  await Promise.resolve();
  expect(checks - 1).toBeLessThanOrEqual(2);
  expect(socket.codes).toEqual([4008]);
  expect(clock.pending()).toBe(0);
});

test("retiring an old join cannot restart the deadline for its replacement", () => {
  const clock = fakeClock();
  const socket = wire();
  let checks = 0;
  const hub = createHub<typeof events>({
    clock,
    limits: { ageMs: 20 },
    authorize(_, _event, _key, signal) {
      checks++;
      signal.addEventListener("abort", () => clock.jump(20));
      return true;
    },
  });
  const client = hub.open(socket, null);
  client.message(join);
  client.message(channels.join!({ ...route, id: 2 }));
  expect(checks).toBe(1);
  expect(socket.codes).toEqual([4000]);
  expect(socket.sent).toHaveLength(1);
  expect(clock.pending()).toBe(0);
});

test("a leave during replacement returns the unused permission slot", () => {
  const replacement = { ...route, id: 2 };
  const hub = createHub<typeof events>({
    limits: { channels: 1 },
    authorize(_, _event, _key, signal) {
      signal.addEventListener("abort", () => client.message(channels.leave!(replacement)));
      return true;
    },
  });
  const socket = wire();
  const client = hub.open(socket, null);
  client.message(join);
  client.message(channels.join!(replacement));
  client.message(channels.join!({ ...route, id: 3 }));
  client.close();
  expect(socket.codes).toEqual([]);
  expect(socket.sent.map(channels.read)).toEqual([
    { type: "joined", id: 1 },
    { type: "joined", id: 3 },
  ]);
});

test("the pending limit also covers disconnected clients until their checks actually finish", async () => {
  const clock = fakeClock();
  const job = Promise.withResolvers<boolean>();
  let checks = 0;
  const hub = createHub<typeof events>({
    clock,
    limits: { pending: 1 },
    authorize: () => (++checks === 2 ? job.promise : true),
  });
  const healthy = wire();
  const active = hub.open(healthy, null);
  active.message(join);
  const first = hub.open(wire(), null);
  first.message(join);
  first.close();
  const busy = wire();
  hub.open(busy, null).message(join);
  expect(busy.codes).toEqual([4008]);
  expect(checks).toBe(2);
  await hub.publish("quote", "NOVA", 1);
  expect(healthy.sent).toHaveLength(2);
  job.resolve(true);
  await Promise.resolve();
  const next = hub.open(wire(), null);
  next.message(join);
  expect(checks).toBe(3);
  next.close();
  active.close();
  expect(clock.pending()).toBe(0);
});

test("one login cannot take every check by closing sockets or waiting for timeouts", async () => {
  const clock = fakeClock();
  const first = Promise.withResolvers<boolean>();
  const second = Promise.withResolvers<boolean>();
  const other = Promise.withResolvers<boolean>();
  const checks: string[] = [];
  const hub = createHub<typeof events, { id: string }>({
    clock,
    limits: { pending: 3, ageMs: 20 },
    pendingPerUser: { id: (user) => user.id, limit: 2 },
    authorize({ id }) {
      checks.push(id);
      if (id === "other") return other.promise;
      return [first, second][checks.length - 1]?.promise ?? true;
    },
  });
  function connect(id: string) {
    const socket = wire();
    const client = hub.open(socket, { id });
    client.message(join);
    return { ...socket, client };
  }
  connect("busy").client.close();
  const late = connect("busy");
  clock.advance(20);
  expect(late.codes).toEqual([4000]);
  expect(connect("busy").codes).toEqual([4008]);
  const healthy = connect("other");
  expect(healthy.codes).toEqual([]);
  expect(connect("third").codes).toEqual([4008]);
  expect(checks).toEqual(["busy", "busy", "other"]);
  second.reject(new Error("Stopped."));
  await Promise.resolve();
  const again = connect("busy");
  expect(again.sent.map(channels.read)).toEqual([{ type: "joined", id: 1 }]);
  first.resolve(true);
  other.resolve(true);
  await Promise.resolve();
  expect(healthy.sent.map(channels.read)).toEqual([{ type: "joined", id: 1 }]);
  expect(late.sent).toEqual([]);
  again.client.close();
  healthy.client.close();
  expect(clock.pending()).toBe(0);
});

test("a user lookup can close its socket but cannot spend the last slot twice", async () => {
  const clock = fakeClock();
  const job = Promise.withResolvers<boolean>();
  const nested = wire();
  const checks: string[] = [];
  const hub = createHub<typeof events, string>({
    clock,
    limits: { pending: 2 },
    pendingPerUser: {
      limit: 1,
      id(user) {
        if (user === "closing") {
          hub.open(nested, "nested").message(join);
          closing.close();
        }
        return user;
      },
    },
    authorize(user) {
      checks.push(user);
      return job.promise;
    },
  });
  const first = hub.open(wire(), "first");
  first.message(join);
  const closing = hub.open(wire(), "closing");
  closing.message(join);
  expect(nested.codes).toEqual([4008]);
  const next = hub.open(wire(), "next");
  next.message(join);
  expect(checks).toEqual(["first", "next"]);
  job.resolve(true);
  await Promise.resolve();
  first.close();
  next.close();
  expect(clock.pending()).toBe(0);
});

test("a failed or late user lookup cannot bypass the limit or call authorize", () => {
  const clock = fakeClock();
  let checks = 0;
  const hub = createHub<typeof events, string>({
    clock,
    limits: { ageMs: 20, pending: 2 },
    pendingPerUser: {
      id(user) {
        if (user === "failed") throw new Error("Unavailable.");
        if (user === "late") clock.jump(20);
        return user;
      },
      limit: 1,
    },
    authorize: () => ++checks > 0,
  });
  for (const user of ["failed", "", "late"]) {
    const socket = wire();
    hub.open(socket, user).message(join);
    expect(socket.codes).toEqual([user === "late" ? 4000 : 4011]);
  }
  expect(checks).toBe(0);
  expect(clock.pending()).toBe(0);
});

test("a burst of pings or repeated joins is limited before calling the application", () => {
  const clock = fakeClock();
  let checks = 0;
  const hub = createHub<typeof events>({
    clock,
    authorize: () => ++checks > 0,
    limits: { commandsPerSecond: 2 },
  });
  const socket = wire();
  const client = hub.open(socket, null);
  client.message(join);
  client.message("ping");
  clock.advance(1000);
  client.message("ping");
  client.message(channels.join!({ ...route, id: 2 }));
  expect(socket.codes).toEqual([]);
  client.message(channels.join!({ ...route, id: 3 }));
  expect(socket.codes).toEqual([4008]);
  expect(checks).toBe(2);
});

test("a clock rollback neither clears the command limit nor stretches it beyond another second", () => {
  const clock = fakeClock([], 10000);
  const hub = createHub<typeof events>({
    clock,
    authorize: allow,
    limits: { commandsPerSecond: 2 },
  });
  const steady = wire();
  const burst = wire();
  const one = hub.open(steady, null);
  const two = hub.open(burst, null);
  one.message("ping");
  two.message("ping");
  clock.jump(-5000);
  one.message("ping");
  two.message("ping");
  two.message("ping");
  expect(burst.codes).toEqual([4008]);
  clock.advance(1000);
  one.message("ping");
  expect(steady.sent).toEqual(["pong", "pong", "pong"]);
  expect(steady.codes).toEqual([]);
  one.close();
});

test("a closed socket frees its slot and bad or duplicate tickets never move membership", () => {
  const hub = createHub<typeof events>({
    authorize: allow,
    limits: { maxClients: 1, channels: 1 },
  });
  const socket = wire();
  const first = hub.open(socket, null);
  first.message(join);
  const extra = wire();
  hub.open(extra, null).message(join);
  expect(extra.codes).toEqual([4008]);
  first.message(channels.join!({ event: "note", id: 2 }));
  expect(socket.codes).toEqual([4008]);
  const again = wire();
  const next = hub.open(again, null);
  next.message(join);
  next.message(join);
  expect(again.codes).toEqual([4002]);
});

test("keys and events cannot collide and a socket added during a write waits for the next event", async () => {
  const hub = createHub<{
    note: typeof Number;
    "note:": typeof Number;
    quote: typeof events.quote;
  }>({ authorize: allow });
  const first = wire();
  const late = wire();
  const lateClient = hub.open(late, null);
  const current = hub.open(first, null);
  current.message(join);
  const witness = hub.open(wire(), null);
  witness.message(join);
  first.send = () => {
    current.close();
    lateClient.message(join);
  };
  await hub.publish("quote", "NOVA", 1);
  expect(late.sent).toHaveLength(1);
  lateClient.message('{"join":"note","key":"","id":2}');
  await hub.publish("note:", 2);
  await hub.publish("note", 2);
  await hub.publish("quote", "NOVA", 3);
  expect(late.sent).toHaveLength(3);
  expect(channels.read(late.sent[2]!)).toEqual({ event: "quote", key: "NOVA", data: 3 });
  witness.close();
  lateClient.close();
});

test("a newer permission check withdraws existing access and wins against an older answer", async () => {
  const pending = Promise.withResolvers<boolean>();
  let checks = 0;
  const hub = createHub<typeof events>({
    authorize: () => (++checks === 2 ? pending.promise : checks === 1),
  });
  const socket = wire();
  const client = hub.open(socket, null);
  client.message(join);
  client.message(channels.join!({ ...route, id: 2 }));
  await hub.publish("quote", "NOVA", 500);
  client.message(channels.join!({ ...route, id: 3 }));
  pending.resolve(true);
  await Promise.resolve();
  await hub.publish("quote", "NOVA", 600);
  expect(socket.sent.map(channels.read)).toEqual([
    { type: "joined", id: 1 },
    { type: "denied", id: 3 },
  ]);
  client.close();
});

test("the notes client can receive an ASCII frame that fills the server's byte budget", async () => {
  const { hub } = serveNotes();
  const { make, sockets } = network();
  const clock = fakeClock();
  const errors: string[] = [];
  const client = createClient(
    { feed: notesAt("wss://example.org", make) },
    { clock, onError: (problem) => errors.push(problem.code) },
  );
  const sizes: number[] = [];
  client.events.feed.note.on((note) => sizes.push(note.length));
  const socket = sockets[0]!;
  socket.open();
  const connection = hub.open(
    { send: (text) => socket.message(text), close: (code) => socket.drop(code) },
    null,
  );
  const size = 262144 - JSON.stringify({ event: "note", data: "" }).length;
  try {
    for (const frame of socket.sent) connection.message(frame);
    await hub.publish("note", "x".repeat(size));
    expect({ sizes, errors }).toEqual({ sizes: [size], errors: [] });
  } finally {
    client.end();
    connection.close();
  }
  expect(clock.pending()).toBe(0);
});

test("the queue limit includes the UTF-8 bytes of the next write and works with a native counter", async () => {
  const hub = createHub<typeof events>({ authorize: allow, limits: { bytes: 40 } });
  let queued = 0;
  const socket = wire();
  hub
    .open({ send: socket.send, close: socket.close, getBufferedAmount: () => queued }, null)
    .message('{"join":"note","id":1}');
  const text = '{"event":"note","data":"é"}';
  queued = 40 - new TextEncoder().encode(text).length;
  await hub.publish("note", "é");
  queued++;
  await hub.publish("note", "é");
  expect(socket.sent.slice(1)).toEqual([text]);
  expect(socket.codes).toEqual([4008]);
});

test("configuration refuses ineffective bounds or separate authorities for numbered broadcasts", () => {
  for (const n of [0, -1, 1.2, Infinity, NaN, 2 ** 53]) {
    expect(() => createHub<typeof events>({ authorize: allow, limits: { bytes: n } })).toThrow();
    expect(() =>
      createHub<typeof events>({ authorize: allow, pendingPerUser: { id: String, limit: n } }),
    ).toThrow();
    expect(() =>
      createHub<typeof events>({ authorize: allow, history: { epoch: 0, count: n } }),
    ).toThrow();
  }
  const incomplete: HubOptions<string, false> = {
    authorize: allow,
    // @ts-expect-error A per-user limit needs a way to identify the same user again.
    pendingPerUser: { limit: 1 },
  };
  expect(() => createHub<typeof events, string>(incomplete)).toThrow(TypeError);
  expect(() =>
    createHub<typeof events>({
      authorize: allow,
      limits: { pending: 2 },
      pendingPerUser: { id: String, limit: 2 },
    }),
  ).toThrow();
  expect(() =>
    createHub<typeof events>({ authorize: allow, history: { epoch: 1 }, broadcast() {} }),
  ).toThrow();
});
