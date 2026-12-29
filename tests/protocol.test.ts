import { expect, test } from "bun:test";
import { createClient, keyed, source, type Adapter, type Stop } from "eventradio";
import type { Protocol } from "eventradio/websocket";
import { protocol } from "../src/protocol.js";
import { setup } from "./helper.js";

type Frame = readonly [name: string, ...args: unknown[]];

// The transport only knows how to attach, pass tuples in both directions and detach.
function tuples(codec: Protocol<Frame>, owner: Adapter["owner"] = "owned", bytes = 16384) {
  const options = setup();
  const sent: Frame[] = [];
  const answers: Stop[] = [];
  const sockets: ReturnType<typeof protocol<Frame>>[] = [];
  const feed = source(
    {
      owner,
      create: () => (attempt) => {
        const socket = protocol(
          attempt,
          codec,
          (frame, acknowledge) => {
            sent.push(frame);
            if (acknowledge) answers.push(acknowledge);
          },
          2000,
          owner,
        );
        return {
          start: () => {
            sockets.push(socket);
          },
          stop: () => socket.stop(),
        };
      },
    },
    { price: keyed(Number), initial: Number },
    { keepMs: 0, limits: { count: 4, bytes, ageMs: 50 } },
  );
  const live = createClient({ feed }, options);
  const { price, initial } = live.events.feed;
  const log: number[] = [];
  const a = price("A");
  const off = a.on((n) => log.push(n));
  return {
    ...options,
    sockets,
    sent,
    answers,
    a,
    price,
    log,
    off,
    initial,
    live,
    status: live.status.feed.getSnapshot,
  };
}

const rooms: Protocol<Frame> = {
  hello: () => [["initial"]],
  waitForReady: true,
  join: ({ key }) => (key === undefined ? undefined : ["join", key]),
  leave: ({ key }) => ["leave", key],
  confirms: true,
  read([name, data]) {
    if (name === "start") return [{ event: "initial", data }, { type: "ready" }];
    if (name === "initial") return { event: "initial", data };
    if (name === "yes" || name === "no")
      return { type: name === "yes" ? "joined" : "denied", event: "price", key: "A" };
    return { event: "price", key: name, data };
  },
};

test("tuples received before connect and through the ready packet arrive before the first join", () => {
  const { sockets, live, sent, initial, log, a, price, errors, clock } = tuples(rooms, "borrowed");
  const socket = sockets[0]!;
  const writes: number[] = [];
  initial.on((n) => {
    log.push(n);
    writes.push(sent.length);
  });
  socket.receive(["initial", 1]);
  socket.open();
  socket.receive(["initial", 2]);
  expect(log).toEqual([]);
  expect(sent).toEqual([["initial"]]);
  socket.receive(["start", 3]);
  expect(log).toEqual([1, 2, 3]);
  expect(writes).toEqual([1, 1, 1]);
  expect(sent).toEqual([["initial"], ["join", "A"]]);
  expect(a.status.getSnapshot().phase).toBe("joining");
  socket.receive(["yes"]);
  socket.receive(["A", 4]);
  expect(log).toEqual([1, 2, 3, 4]);
  const off = price("B").on(() => {});
  off();
  expect(sent.slice(2)).toEqual([
    ["join", "B"],
    ["leave", "B"],
  ]);
  socket.stop();
  socket.receive(["A", 5]);
  expect(log).toEqual([1, 2, 3, 4]);
  expect(live.status.feed.getSnapshot().phase).toBe("offline");
  expect(errors).toEqual([]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a join dropped by the snapshot handler sends neither join nor leave", () => {
  const { sockets, initial, off, sent, live } = tuples(rooms);
  initial.on(off);
  const socket = sockets[0]!;
  socket.open();
  socket.receive(["start", 1]);
  expect(sent).toEqual([["initial"]]);
  live.end();
});

test("an answer by name belongs to the newest membership of that name and key", () => {
  const { sockets, initial, off, sent, live, a, log } = tuples(rooms);
  initial.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.receive(["start", 1]);
  off();
  a.on((n) => log.push(n));
  socket.receive(["yes"]);
  socket.receive(["A", 2]);
  expect(log).toEqual([2]);
  socket.receive(["no"]);
  expect(a.status.getSnapshot().phase).toBe("refused");
  expect(sent).toEqual([["initial"], ["join", "A"], ["leave", "A"], ["join", "A"]]);
  live.end();
});

test("the rest of a batch cannot leak into a channel rejoined from its first handler", () => {
  const { sockets, initial, off, live, a, log } = tuples({
    read: () => [
      { event: "initial", data: 1 },
      { event: "price", key: "A", data: 2 },
    ],
  });
  let replaced = false;
  initial.on(() => {
    if (replaced) return;
    replaced = true;
    off();
    a.on((n) => log.push(n));
  });
  const socket = sockets[0]!;
  socket.open();
  socket.receive(["batch"]);
  expect(log).toEqual([]);
  socket.receive(["batch"]);
  expect(log).toEqual([2]);
  live.end();
});

test("a failed barrier discards its whole queue and a saved listener cannot answer for the next one", () => {
  const { sockets, initial, log, live, clock } = tuples({
    ...rooms,
    read: (frame) => (frame[0] === "fail" ? { type: "fail", how: "retry" } : rooms.read(frame)),
  });
  initial.on((n) => log.push(n));
  const first = sockets[0]!;
  first.open();
  first.receive(["initial", 1]);
  first.receive(["fail"]);
  clock.advance(125);
  sockets[1]!.open();
  first.receive(["start", 2]);
  sockets[1]!.receive(["start", 3]);
  expect(log).toEqual([3]);
  live.end();
  expect(clock.pending()).toBe(0);
});

for (const limit of ["count", "bytes", "timer", "jump"] as const) {
  test(`early data cannot cross the ${limit} limit, even in the message that makes it ready`, () => {
    const { sockets, initial, log, live, clock, errors, status, a } = tuples(
      rooms,
      "owned",
      limit === "bytes" ? 2048 : 16384,
    );
    initial.on((n) => log.push(n));
    const socket = sockets[0]!;
    socket.open();
    socket.receive(["initial", 1]);
    socket.receive(["initial", 2]);
    if (limit === "count") {
      socket.receive(["initial", 3]);
      socket.receive(["initial", 4]);
    }
    if (limit === "timer") clock.advance(50);
    if (limit === "jump") clock.jump(50);
    if (limit !== "timer") socket.receive(["start", 5]);
    expect(status().ready).toBe(0);
    expect(log).toEqual([]);
    expect(errors.map((problem) => problem.code)).toEqual(["overflow"]);
    for (const channel of [initial, a])
      expect(channel.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

const pulse: Protocol<Frame> = {
  heartbeat: { everyMs: 5000, frame: () => ["beat"], confirms: true },
  read: ([name, data]) =>
    name === "pong" ? { type: "pong" } : { event: "price", key: name, data },
};

test("busy traffic cannot replace a heartbeat answer, and an old acknowledgement cannot answer twice", () => {
  const { sockets, clock, answers, sent, errors, live, log } = tuples(pulse);
  const socket = sockets[0]!;
  socket.open();
  clock.advance(5000);
  expect(sent).toEqual([["beat"]]);
  clock.advance(1999);
  answers[0]!();
  clock.advance(3001);
  expect(sent).toEqual([["beat"], ["beat"]]);
  answers[0]!();
  for (let i = 0; i < 20; i++) {
    socket.receive(["A", i]);
    clock.advance(100);
  }
  expect(log).toHaveLength(20);
  expect(errors).toMatchObject([{ code: "timeout" }]);
  clock.advance(125);
  sockets[1]!.open();
  clock.advance(5000);
  answers[1]!();
  clock.advance(2000);
  expect(errors.map((problem) => problem.code)).toEqual(["timeout", "timeout"]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a pong keeps the next heartbeat on schedule, but one at its deadline is too late", () => {
  const { sockets, clock, sent, live, errors } = tuples(pulse);
  const socket = sockets[0]!;
  socket.open();
  clock.advance(6000);
  socket.receive(["pong"]);
  clock.advance(4000);
  expect(sent).toEqual([["beat"], ["beat"]]);
  clock.jump(2000);
  socket.receive(["pong"]);
  expect(errors).toMatchObject([{ code: "timeout" }]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a borrowed disconnect during the first join still retires the interval", () => {
  const { sockets, a, status, clock, live } = tuples(pulse, "borrowed");
  const socket = sockets[0]!;
  a.status.subscribe(() => {
    if (a.status.getSnapshot().phase === "active") socket.stop();
  });
  socket.open();
  expect(status().phase).toBe("offline");
  expect(a.status.getSnapshot()).toMatchObject({ phase: "waiting", losses: 1 });
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a borrowed socket retries only the attachment when its heartbeat goes unanswered", () => {
  const { sockets, clock, answers, errors, live } = tuples(pulse, "borrowed");
  const socket = sockets[0]!;
  socket.open();
  clock.advance(5100);
  answers[0]!();
  clock.advance(5000);
  socket.beat();
  clock.advance(1900);
  expect(errors.map((problem) => problem.code)).toEqual(["transport"]);
  clock.advance(125);
  expect(sockets).toHaveLength(2);
  answers[1]!();
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a slow answer within the timeout still belongs to the only outstanding heartbeat", () => {
  const { sockets, clock, answers, live, errors } = tuples({
    ...pulse,
    heartbeat: { everyMs: 1000, frame: () => ["beat"], confirms: true },
  });
  sockets[0]!.open();
  clock.advance(2500);
  expect(answers).toHaveLength(1);
  answers[0]!();
  clock.advance(500);
  expect(answers).toHaveLength(2);
  expect(errors).toEqual([]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a single frame can hold data on both sides of ready and stop the source mid-batch", () => {
  const { sockets, log, live, status, errors } = tuples({
    waitForReady: true,
    read: () => [
      { event: "price", key: "A", data: 1 },
      { type: "ready" },
      { event: "price", key: "A", data: 2 },
      { type: "fail", how: "refused" },
    ],
  });
  sockets[0]!.open();
  sockets[0]!.receive(["several"]);
  expect(log).toEqual([1, 2]);
  expect(status()).toMatchObject({ ready: 1, phase: "refused" });
  expect(errors.map((problem) => problem.code)).toEqual(["refused"]);
  live.end();
});

test("a heartbeat delayed by an outstanding answer still gets its full timeout", () => {
  const { sockets, clock, answers, status, errors, live } = tuples({
    ...pulse,
    heartbeat: { everyMs: 1000, frame: () => ["beat"], confirms: true },
  });
  sockets[0]!.open();
  clock.advance(2500);
  answers[0]!();
  clock.advance(0);
  expect(answers).toHaveLength(2);
  clock.advance(1750);
  answers[1]!();
  expect(status().phase).toBe("open");
  expect(errors).toEqual([]);
  live.end();
});

test("a delayed heartbeat timer cannot shorten the answer window or revive an expired link", () => {
  const { sockets, clock, answers, status, errors, live } = tuples(pulse);
  sockets[0]!.open();
  clock.jump(6000);
  clock.advance(0);
  clock.advance(1500);
  answers[0]!();
  expect(status().phase).toBe("open");
  clock.jump(5500);
  clock.advance(0);
  expect(answers).toHaveLength(1);
  expect(errors.map((p) => p.code)).toEqual(["timeout"]);
  live.end();
});

test("1.0.1 waits a full period for the first heartbeat and accepts a callback", () => {
  const { sockets, clock, answers, sent, live } = tuples(pulse);
  sockets[0]!.open();
  clock.advance(4999);
  expect(sent).toEqual([]);
  clock.advance(1);
  answers[0]!();
  clock.advance(4999);
  expect(sent).toEqual([["beat"]]);
  clock.advance(1);
  expect(sent).toEqual([["beat"], ["beat"]]);
  clock.advance(2000);
  expect(live.status.feed.getSnapshot().retryAt).toBe(12125);
  live.end();
  expect(clock.pending()).toBe(0);
});

for (const owner of ["owned", "borrowed"] as const) {
  for (const confirms of [true, false]) {
    test(`fractional heartbeat for ${owner} with confirms ${confirms}`, () => {
      const { clock, sockets, sent, live, status } = tuples(
        { ...pulse, heartbeat: { ...pulse.heartbeat!, confirms } },
        owner,
      );
      clock.jump(0.5);
      sockets[0]!.open();
      clock.advance(5000);
      expect(sent).toEqual([["beat"]]);
      sockets[0]!.receive(["pong"]);
      expect(status().phase).toBe("open");
      live.end();
    });
  }
}

test("borrowed readiness uses the default timeout from a fractional start", () => {
  const { clock, sockets, live, status } = tuples(rooms, "borrowed");
  clock.jump(0.5);
  sockets[0]!.open();
  clock.advance(9999);
  sockets[0]!.receive(["start", 1]);
  expect(status().phase).toBe("open");
  live.end();
});
