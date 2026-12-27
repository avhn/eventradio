import { expect, test } from "bun:test";
import { createClient, keyed, latest, type Problem } from "eventradio";
import { phoenix, type PhoenixOptions } from "eventradio/phoenix";
import { fakeClock } from "eventradio/testing";
import { network } from "./wire.js";

const topic = "realtime:notes";
const denied = {
  extension: "system",
  status: "error",
  message: "You no longer have permission to read from this Channel topic: notes",
};
const notice = { type: "broadcast", event: "notice", payload: "private" };
const cause = { reason: "worker terminated" };
const noop = () => {};

function setup(options: PhoenixOptions = {}, report?: (error: Problem) => void) {
  const { sockets, make } = network();
  const clock = fakeClock([0, 0.999]);
  const errors: Problem[] = [];
  const feed = phoenix(
    "wss://example.org/socket/websocket?vsn=2.0.0",
    {
      broadcast: latest((raw: unknown) => {
        if (!raw || typeof raw !== "object" || !("payload" in raw) || !raw.payload)
          throw Error("Expected a notice.");
        return raw.payload;
      }),
      presence_state: latest(Object),
      system: Object,
      count: keyed(Number),
    },
    { make, topic, keepMs: 0, ...options },
  );
  const live = createClient(
    { feed },
    {
      clock,
      onError(error) {
        errors.push(error);
        report?.(error);
      },
    },
  );
  const { broadcast, presence_state: roster, system, count } = live.events.feed;
  broadcast.on(noop);
  const socket = sockets[0]!;
  function send(event: string, body: unknown, ref: string | null = null) {
    socket.message(JSON.stringify([ref, null, topic, event, body]));
  }
  function answer(ref: string, error = false) {
    const body = error
      ? { status: "error", response: { reason: "unauthorized" } }
      : { status: "ok", response: {} };
    socket.message(JSON.stringify([ref, ref, topic, "phx_reply", body]));
  }
  function start() {
    roster.on(noop);
    socket.open();
    answer("1");
    send("broadcast", notice);
    send("presence_state", { online: 1 });
  }
  function done() {
    live.end();
    expect(clock.pending()).toBe(0);
    for (const wire of sockets) expect(wire.listeners.size).toBe(0);
  }
  return {
    live,
    socket,
    sockets,
    broadcast,
    roster,
    system,
    count,
    clock,
    errors,
    start,
    send,
    answer,
    done,
  };
}

for (const callback of ["system", "status", "report"]) {
  test(`the whole topic is refused before a ${callback} listener can pause or send more data`, () => {
    const seen: unknown[] = [];
    const snapshots: unknown[] = [];
    function observe() {
      snapshots.push([
        f.broadcast.status.getSnapshot().phase,
        f.broadcast.value.getSnapshot(),
        f.roster.status.getSnapshot().phase,
        f.roster.value.getSnapshot(),
        f.system.status.getSnapshot().phase,
        f.system.value.getSnapshot(),
      ]);
      f.send("broadcast", notice);
      f.live.pause();
    }
    const f = setup({}, (problem) => {
      if (callback === "report" && problem.code === "refused" && !snapshots.length) observe();
    });
    f.start();
    f.broadcast.on((value) => seen.push(value));
    f.system.on((value) => {
      if (callback === "system") {
        seen.push(value);
        observe();
      }
    });
    f.broadcast.status.subscribe(() => {
      if (callback === "status" && f.broadcast.status.getSnapshot().phase === "refused") observe();
    });
    f.send("system", denied, "1");
    f.live.resume();
    f.clock.advance(500);
    expect(snapshots).toEqual([["refused", undefined, "refused", undefined, "refused", undefined]]);
    expect(seen).toEqual(callback === "system" ? [denied] : []);
    expect(f.sockets).toHaveLength(1);
    f.done();
  });
}

test("revocation also clears a stale event after a rejected message", () => {
  const f = setup();
  f.start();
  f.send("broadcast", { ...notice, payload: null });
  expect(f.broadcast.status.getSnapshot()).toMatchObject({ phase: "active", losses: 1 });
  f.send("system", denied, "1");
  f.clock.advance(500);
  expect(f.broadcast.value.getSnapshot()).toBeUndefined();
  expect(f.broadcast.status.getSnapshot().phase).toBe("refused");
  expect(f.socket.sent).toHaveLength(1);
  f.done();
});

test("a different event on a refused topic cannot reopen it on this socket or the next one", () => {
  const f = setup();
  const stop = f.count("room:healthy").on(noop);
  f.socket.open();
  f.answer("1", true);
  f.roster.on(noop);
  expect(f.roster.status.getSnapshot().phase).toBe("refused");
  expect(f.socket.sent).toHaveLength(2);
  stop();
  f.system.on(noop);
  f.live.pause();
  f.live.resume();
  expect(f.system.status.getSnapshot().phase).toBe("refused");
  expect(f.sockets).toHaveLength(1);
  f.done();
});

for (const outcome of ["active", "refused", "ended"] as const) {
  test(`all wanted events share one jitter draw and a synchronous ${outcome} answer on rejoin`, () => {
    const f = setup();
    f.start();
    const seen: unknown[] = [];
    f.roster.on((value) => seen.push(value));
    f.send("phx_error", cause, "1");
    const send = f.socket.send.bind(f.socket);
    f.socket.send = (frame) => {
      send(frame);
      f.answer("3", outcome === "refused");
      if (outcome === "ended") f.send("phx_close", {}, "3");
      else f.send("presence_state", { online: 2 }, "3");
    };
    f.clock.advance(125);
    expect(f.roster.status.getSnapshot().phase).toBe(outcome);
    expect(f.roster.value.getSnapshot()).toEqual(outcome === "active" ? { online: 2 } : undefined);
    expect(seen).toEqual(outcome === "active" ? [{ online: 2 }] : []);
    f.clock.advance(500);
    expect(f.socket.sent).toHaveLength(2);
    expect(f.clock.draws()).toBe(1);
    f.done();
  });
}

test("a new event waits for the existing topic retry and inherits its failure count", () => {
  const f = setup();
  f.socket.open();
  f.answer("1");
  f.send("phx_error", cause, "1");
  f.roster.on(noop);
  f.clock.advance(124);
  expect(f.socket.sent).toHaveLength(1);
  f.clock.advance(1);
  expect(f.socket.sent).toHaveLength(2);
  f.send("phx_error", cause, "2");
  f.system.on(noop);
  f.clock.advance(499);
  expect(f.socket.sent).toHaveLength(2);
  f.clock.advance(1);
  expect(f.socket.sent).toHaveLength(3);
  f.done();
});

test("a passive watcher cannot bypass a refusal or a pending retry by acquiring later", () => {
  const f = setup();
  f.socket.open();
  f.roster.status.subscribe(noop);
  f.system.status.subscribe(noop);
  f.send("phx_error", cause, "1");
  f.roster.on(noop);
  expect(f.socket.sent).toHaveLength(1);
  f.clock.advance(125);
  f.answer("2", true);
  f.system.on(noop);
  expect(f.system.status.getSnapshot().phase).toBe("refused");
  expect(f.socket.sent).toHaveLength(2);
  f.done();
});

test("a join can request a second topic from params without repeating either lookup", () => {
  const calls: string[] = [];
  const f = setup({
    params(name) {
      calls.push(name);
      if (calls.length === 1) f.count("room:other").on(noop);
      return {};
    },
  });
  f.socket.open();
  expect(calls).toEqual([topic, "room:other"]);
  expect(f.socket.sent).toHaveLength(2);
  f.done();
});

test("a join timeout retries the topic together without rebuilding a healthy sibling", () => {
  const f = setup({ joinTimeoutMs: 500 });
  f.roster.on(noop);
  const other = f.count("room:other");
  other.on(noop);
  f.socket.open();
  f.socket.message('["3","3","room:other","phx_reply",{"status":"ok","response":{}}]');
  f.clock.advance(625);
  expect(f.clock.draws()).toBe(1);
  expect(f.socket.sent).toHaveLength(4);
  expect(f.sockets).toHaveLength(1);
  expect(other.status.getSnapshot().phase).toBe("active");
  f.done();
});

test("one failed parameter lookup schedules one retry for the entire topic", () => {
  let calls = 0;
  const f = setup({
    params() {
      calls++;
      throw Error("Try later.");
    },
  });
  f.roster.on(noop);
  f.system.on(noop);
  f.socket.open();
  f.clock.advance(124);
  expect(calls).toBe(1);
  f.clock.advance(1);
  expect(calls).toBe(2);
  expect(f.clock.draws()).toBe(2);
  f.done();
});

test("ending the session in params prevents access to the returned object", () => {
  let reads = 0;
  const f = setup({
    params() {
      f.live.end();
      return {
        toJSON() {
          reads++;
          return {};
        },
      };
    },
  });
  f.socket.open();
  expect(f.socket.sent).toEqual([]);
  expect(reads).toBe(0);
  f.done();
});

test("the answer cannot arrive from inside params before the request is sent", () => {
  const f = setup({
    params() {
      f.answer("1");
      return {};
    },
  });
  f.socket.open();
  expect(f.broadcast.status.getSnapshot().phase).toBe("joining");
  f.answer("1");
  expect(f.broadcast.status.getSnapshot().phase).toBe("active");
  f.done();
});

test("leaving inside params prevents serialization, even during the grace period", () => {
  const { sockets, make } = network();
  const clock = fakeClock();
  let reads = 0;
  const feed = phoenix(
    "wss://example.org/socket/websocket?vsn=2.0.0",
    { line: String },
    {
      make,
      params() {
        stop();
        return {
          toJSON() {
            reads++;
            return {};
          },
        };
      },
    },
  );
  const live = createClient({ feed }, { clock });
  const stop = live.events.feed.line.on(noop);
  sockets[0]!.open();
  expect(reads).toBe(0);
  expect(sockets[0]!.sent).toEqual([]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a second reply inside the join error callback cannot activate a rejected topic", () => {
  const seen: unknown[] = [];
  const f = setup({
    joinError() {
      f.answer("1");
      f.send("broadcast", notice);
      return "refused";
    },
  });
  f.broadcast.on((value) => seen.push(value));
  f.socket.open();
  f.answer("1", true);
  expect(seen).toEqual([]);
  expect(f.broadcast.status.getSnapshot().phase).toBe("refused");
  f.done();
});

test("a close inside a rate warning listener cannot turn the retry into a clean end", () => {
  const f = setup();
  f.system.on(() => f.send("phx_close", {}, "1"));
  f.start();
  f.send(
    "system",
    { extension: "system", status: "error", message: "Too many messages per second" },
    "1",
  );
  expect(f.broadcast.status.getSnapshot()).toMatchObject({ phase: "waiting", losses: 1 });
  f.clock.advance(125);
  expect(f.socket.sent).toHaveLength(2);
  f.done();
});

test("a permission denial during a rate warning erases the topic instead of retrying", () => {
  const f = setup();
  f.system.on(() => f.send("system", denied, "1"));
  f.start();
  expect(f.broadcast.value.getSnapshot()).toBe("private");
  f.send("system", { ...denied, message: "Too many messages per second" }, "1");
  f.clock.advance(125);
  expect(f.broadcast.status.getSnapshot().phase).toBe("refused");
  expect(f.broadcast.value.getSnapshot()).toBeUndefined();
  expect(f.socket.sent).toHaveLength(1);
  f.done();
});

test("a channel crash reports the server payload as the original cause", () => {
  const f = setup();
  f.socket.open();
  f.answer("1");
  f.send("phx_error", cause, "1");
  expect(f.errors).toMatchObject([{ event: "broadcast", code: "loss", cause }]);
  f.done();
});

test("a topic denial reaches status watchers installed before the first connection", () => {
  const { sockets, make } = network();
  const clock = fakeClock();
  const feed = phoenix(
    "wss://example.org/socket/websocket?vsn=2.0.0",
    { line: String, count: Number },
    { make, topic },
  );
  const live = createClient({ feed }, { clock, onError: noop });
  const { line, count } = live.events.feed;
  const phases: string[] = [];
  count.status.subscribe(() => phases.push(count.status.getSnapshot().phase));
  expect(sockets).toHaveLength(0);
  line.on(noop);
  const socket = sockets[0]!;
  socket.open();
  socket.message(
    JSON.stringify([
      "1",
      "1",
      topic,
      "phx_reply",
      { status: "error", response: { reason: "unauthorized" } },
    ]),
  );
  expect(phases).toEqual(["refused"]);
  live.end();
  expect(clock.pending()).toBe(0);
});
