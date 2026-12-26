import { afterEach, expect, test } from "bun:test";
import { createClient, type Channel, type Limits } from "eventradio";
import { push, serviceWorker, type Hint } from "eventradio/push";
import { watchActivity } from "../examples/recipes/push.js";
import { setup } from "./helper.js";

const audience = "login_7";
const first = { audience, id: "D7" };

function inbox(limits?: Limits) {
  const time = setup();
  const readers: ((raw: unknown) => void)[] = [];
  let removed = 0;
  const feed = push(
    (read) => {
      readers.push(read);
      return () => removed++;
    },
    { audience, ...(limits && { limits }) },
  );
  const live = createClient({ alerts: feed }, time);
  const channel: Channel<Hint> = live.events.alerts.hint;
  const log: Hint[] = [];
  const listen = () => channel.on((hint) => log.push(hint));
  const send = (raw: unknown) => readers.at(-1)!(raw);
  return { ...time, live, channel, feed, log, listen, send, readers, removed: () => removed };
}

test("push has just one shared hint channel and never certifies data", () => {
  const { channel, live, listen, log, readers, removed, send, clock } = inbox();
  channel.status.subscribe(() => {});
  expect(readers).toHaveLength(0);
  const stop = listen();
  const other = listen();
  expect(readers).toHaveLength(1);
  const raw = { ...first };
  send(raw);
  raw.id = "changed";
  send(first);
  expect(log).toEqual([first, first]);
  expect(channel.value.getSnapshot()).toEqual(first);
  expect(channel.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "unknown" });
  stop();
  other();
  clock.advance(100);
  expect(removed()).toBe(1);
  listen();
  send(first);
  expect(log).toHaveLength(2);
  live.end();
  expect(removed()).toBe(2);
  expect(channel.value.getSnapshot()).toBeUndefined();
  expect(clock.pending()).toBe(0);
});

test("a new login rejects the old audience before loss, refresh and deduplication", () => {
  const callbacks: ((raw: unknown) => void)[] = [];
  const log: string[] = [];
  const time = setup();
  function login(name: string) {
    const alerts = push(
      (receive) => {
        callbacks.push(receive);
        return () => {};
      },
      { audience: name },
    );
    const live = createClient({ alerts }, time);
    live.events.alerts.hint.on(({ id }) => log.push(id));
    return live;
  }
  const previous = login(audience);
  previous.end();
  const current = login("login_8");
  const next = { ...first, audience: "login_8" };
  callbacks[0]!(first);
  callbacks[0]!(next);
  callbacks[1]!(first);
  callbacks[1]!({ ...first, id: "" });
  expect(log).toEqual([]);
  expect(current.events.alerts.hint.status.getSnapshot().losses).toBe(0);
  expect(time.errors).toEqual([]);
  callbacks[1]!(next);
  expect(log).toEqual(["D7"]);
  current.end();
});

test("only two own identifiers are admitted, even for a native listener", () => {
  const { listen, send, log, live } = inbox();
  listen();
  for (const invalid of [
    null,
    42,
    {},
    Object.create(first),
    { ...first, audience: null, title: "ignored" },
    { ...first, id: "" },
    { ...first, id: "D7\n" },
    { ...first, id: "x".repeat(129) },
    { ...first, id: "Ü" },
    {
      audience,
      get id() {
        throw new Error("Do not call a getter.");
      },
    },
  ])
    send(invalid);
  expect(log).toEqual([]);
  send({ audience, id: "a".repeat(128) });
  expect(log).toHaveLength(1);
  live.end();
  for (const bad of ["", "x".repeat(129), "hello world"])
    expect(() => push(() => () => {}, { audience: bad })).toThrow();
});

test("a native notification contributes only its two identifiers without reading other fields", () => {
  const { listen, log, send, live, channel } = inbox();
  listen();
  send({
    ...first,
    title: "New activity",
    [Symbol()]: true,
    get link() {
      throw new Error("Do not read notification links.");
    },
  });
  expect(log).toEqual([first]);
  expect(channel.value.getSnapshot()).toEqual(first);
  live.end();
});

test("the ten minute duplicate window is per session and survives a pause", () => {
  const { listen, log, readers, send, clock, live, feed } = inbox();
  listen();
  send(first);
  live.pause();
  live.resume();
  readers[0]!({ audience, id: "late" });
  clock.jump(599999);
  send(first);
  expect(log).toEqual([first]);
  const second = createClient({ alerts: feed }, { clock });
  const own: Hint[] = [];
  second.events.alerts.hint.on((hint) => own.push(hint));
  send(first);
  expect(own).toEqual([first]);
  clock.jump(1);
  readers[1]!(first);
  expect(log).toEqual([first, first]);
  live.end();
  second.end();
  expect(clock.pending()).toBe(0);
});

test("a full duplicate window signals a refresh instead of silently forgetting or replaying", () => {
  const bytes = first.audience.length + first.id.length;
  for (const limits of [
    { count: 1, bytes: 100 },
    { count: 10, bytes },
  ]) {
    const { listen, channel, send, clock, live, errors, log } = inbox({ ...limits, ageMs: 500 });
    listen();
    send(first);
    send(first);
    expect(errors).toEqual([]);
    send({ ...first, id: "D8" });
    expect(channel.status.getSnapshot()).toMatchObject({ losses: 1, freshness: "stale" });
    expect(errors).toMatchObject([{ source: "alerts", event: "hint" }]);
    clock.advance(125);
    send(first);
    expect(log).toEqual([first]);
    clock.advance(375);
    send({ ...first, id: "D8" });
    expect(log.map(({ id }) => id)).toEqual(["D7", "D8"]);
    live.end();
    expect(clock.pending()).toBe(0);
  }
});

test("the default window holds 256 different hints and reports the next one as a loss", () => {
  const { listen, send, channel, errors, log, live } = inbox();
  listen();
  for (let id = 0; id < 256; id++) send({ audience, id: String(id) });
  send({ audience, id: "0" });
  expect(errors).toEqual([]);
  send({ audience, id: "256" });
  expect(errors).toMatchObject([{ code: "overflow", source: "alerts", event: "hint" }]);
  expect(channel.status.getSnapshot().losses).toBe(1);
  expect(log).toHaveLength(256);
  live.end();
});

test("synchronous delivery during setup can end the client and still remove the listener", () => {
  const time = setup();
  let removed = 0;
  const alerts = push(
    (receive) => {
      receive(first);
      return () => removed++;
    },
    { audience },
  );
  const live = createClient({ alerts }, time);
  live.events.alerts.hint.on(live.end);
  expect(removed).toBe(1);
  expect(time.errors).toEqual([]);
  expect(time.clock.pending()).toBe(0);
});

const original = Object.getOwnPropertyDescriptor(navigator, "serviceWorker");
afterEach(() => {
  if (original) Object.defineProperty(navigator, "serviceWorker", original);
  else Reflect.deleteProperty(navigator, "serviceWorker");
});

test("stopping the page recipe aborts the login signal for an outstanding lookup", async () => {
  const controller = {};
  const port = Object.assign(new EventTarget(), { controller });
  Object.defineProperty(navigator, "serviceWorker", { value: port, configurable: true });
  const reply = Promise.withResolvers<void>();
  const signals: AbortSignal[] = [];
  const writes: string[] = [];
  const stop = watchActivity(audience, async (id, signal) => {
    signals.push(signal);
    await reply.promise;
    if (!signal.aborted) writes.push(id);
  });
  function send(id: string) {
    port.dispatchEvent(
      Object.assign(new Event("message"), {
        data: { audience, id },
        source: controller,
        origin: location.origin,
      }),
    );
  }
  send("D7");
  expect(signals[0]?.aborted).toBe(false);
  stop();
  send("D8");
  reply.resolve();
  await reply.promise;
  expect(signals).toHaveLength(1);
  expect(signals[0]?.aborted).toBe(true);
  expect(writes).toEqual([]);
});

test("a first visit checks the active registration and drops late lookups after stop or takeover", async () => {
  const worker = {},
    other = {};
  const port = Object.assign(new EventTarget(), {
    controller: null as object | null,
    getRegistration: () => Promise.resolve({ active: worker }),
  });
  Object.defineProperty(navigator, "serviceWorker", { value: port, configurable: true });
  const log: unknown[] = [];
  const stop = serviceWorker((raw) => log.push(raw));
  function message(source: object, origin = location.origin) {
    const data = { ...first, title: "For the notification only" };
    port.dispatchEvent(Object.assign(new Event("message"), { data, source, origin }));
  }
  message(other);
  message(worker, "https://elsewhere.example");
  message(worker);
  await Promise.resolve();
  expect(log).toEqual([first]);
  message(worker);
  port.controller = other;
  await Promise.resolve();
  port.controller = null;
  message(worker);
  stop();
  await Promise.resolve();
  expect(log).toEqual([first]);
});

test("a page checks the current controller and origin on every message", () => {
  const worker = {},
    replacement = {};
  const port: EventTarget & { controller: object | null } = Object.assign(new EventTarget(), {
    controller: worker,
  });
  Object.defineProperty(navigator, "serviceWorker", { value: port, configurable: true });
  const log: unknown[] = [];
  const stop = serviceWorker((raw) => log.push(raw));
  function message(source: object | null, origin = location.origin) {
    const data = { ...first, title: "For the notification only" };
    port.dispatchEvent(Object.assign(new Event("message"), { data, source, origin }));
  }
  message(worker, "https://elsewhere.example");
  message(replacement);
  port.controller = null;
  message(null);
  port.controller = replacement;
  message(worker);
  expect(log).toEqual([]);
  message(replacement);
  stop();
  message(replacement);
  expect(log).toEqual([first]);
});

test("a clock rollback cannot strand newer ids or their byte charges", () => {
  const { listen, send, clock, log, live, errors } = inbox({ count: 2, bytes: 18, ageMs: 500 });
  listen();
  send(first);
  clock.jump(-3600000);
  live.resume();
  clock.advance(125);
  send({ ...first, id: "D8" });
  clock.advance(501);
  send({ ...first, id: "D9" });
  expect(log.map((hint) => hint.id)).toEqual(["D7", "D8", "D9"]);
  expect(errors.map((error) => error.code)).toEqual(["timeout"]);
  live.end();
});
