import { runInNewContext } from "node:vm";
import { expect, spyOn, test } from "bun:test";
import { createClient, keyed, latest } from "eventradio";
import { ordered } from "eventradio/ordered";
import {
  channels,
  webSocket,
  type Protocol,
  type SocketOptions,
  type SocketPlan,
} from "eventradio/websocket";
import { setup } from "./helper.js";
import { network } from "./wire.js";

const url = "wss://market.example/live";
function market(options: SocketOptions = {}, endpoint: Parameters<typeof webSocket>[0] = url) {
  const time = setup();
  const { make, sockets } = network();
  const feed = webSocket(
    endpoint,
    { trade: latest(Number), quote: keyed(Number) },
    { make, ...options },
  );
  const live = createClient({ feed }, time);
  const { trade, quote } = live.events.feed;
  const log: number[] = [];
  const stop = trade.on((n) => log.push(n));
  return { ...time, sockets, live, trade, quote, stop, log, status: live.status.feed.getSnapshot };
}

test("the default socket sends nothing and parses and decodes once for all listeners", () => {
  const { make, sockets } = network();
  const options = setup();
  let decodes = 0;
  const feed = webSocket(
    url,
    {
      quote: keyed((raw: unknown) => {
        decodes++;
        return { last: Number(raw) };
      }),
    },
    { make },
  );
  const live = createClient({ feed }, options);
  const quote = live.events.feed.quote("");
  quote.status.subscribe(() => {});
  expect(sockets).toHaveLength(0);
  const log: { last: number }[] = [];
  quote.on((price) => log.push(price));
  quote.on((price) => log.push(price));
  const socket = sockets[0]!;
  socket.open();
  expect(socket.binaryType).toBe("arraybuffer");
  expect(socket.sent).toEqual([]);
  socket.message('{"event":"quote","data":0}');
  socket.message('{"event":"quote","key":"__proto__","data":0}');
  socket.message('{"event":"toString","data":0}');
  const parse = spyOn(JSON, "parse");
  try {
    socket.message('{"event":"quote","key":"","length":2,"data":7}');
    expect(parse).toHaveBeenCalledTimes(1);
  } finally {
    parse.mockRestore();
  }
  expect(decodes).toBe(1);
  expect(log).toEqual([{ last: 7 }, { last: 7 }]);
  expect(log[0]).toBe(log[1]);
  options.clock.advance(90000);
  expect(live.status.feed.getSnapshot().phase).toBe("open");
  live.end();
  expect(socket.listeners.size).toBe(0);
  expect(socket.closes).toBe(1);
  expect(options.clock.pending()).toBe(0);
  expect(options.errors).toEqual([]);
});

test("socket and probe methods run on the options instance", () => {
  const { make, sockets } = network();
  class Options {
    #make = make;
    #probe = "probe";
    silenceMs = 50;
    make(url: string) {
      return this.#make(url);
    }
    ping() {
      return this.#probe;
    }
  }
  const time = setup();
  const feed = webSocket(url, { trade: Number }, new Options());
  const live = createClient({ feed }, time);
  live.events.feed.trade.on(() => {});
  expect(sockets).toHaveLength(1);
  const socket = sockets[0]!;
  socket.open();
  time.clock.advance(50);
  expect(socket.sent).toEqual(["probe"]);
  live.end();
});

test("ending during registration removes the exact listeners without adding more", () => {
  const time = setup();
  const { make, sockets } = network();
  const calls: string[] = [];
  const feed = webSocket(
    url,
    { trade: Number },
    {
      make(url) {
        const socket = make(url);
        const add = socket.addEventListener.bind(socket);
        const remove = socket.removeEventListener.bind(socket);
        socket.addEventListener = function (name, listener) {
          expect(this).toBe(socket);
          calls.push(`add ${name}`);
          if (name === "error") live.end();
          add(name, listener);
        };
        socket.removeEventListener = function (name, listener) {
          expect(this).toBe(socket);
          calls.push(`remove ${name}`);
          remove(name, listener);
        };
        return socket;
      },
    },
  );
  const live = createClient({ feed }, time);
  live.events.feed.trade.on(() => {});
  expect(calls).toEqual(["add message", "add error", "remove message", "remove error"]);
  expect(sockets[0]!.listeners.size).toBe(0);
  expect(sockets[0]!.closes).toBe(1);
  expect(time.errors).toEqual([]);
});

test("a binary message arrives before the next text message without a conversion or copy", () => {
  const bytes = new Uint8Array([8]).buffer;
  const { sockets, log, live } = market({
    protocol: {
      read: (frame) => ({ event: "trade", data: frame === bytes ? 8 : frame }),
    },
  });
  const socket = sockets[0]!;
  socket.open();
  socket.message(bytes);
  socket.message("9");
  expect(log).toEqual([8, 9]);
  live.end();
});

test("channels shares each join, ignores retired ids and refuses only the denied key", () => {
  const { sockets, trade, quote, log, live, clock, errors } = market({ protocol: channels });
  const nova = quote("NOVA");
  const first = nova.on(() => {});
  const second = nova.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  expect(socket.sent).toEqual(['{"join":"trade","id":1}', '{"join":"quote","key":"NOVA","id":2}']);
  expect(trade.status.getSnapshot().phase).toBe("joining");
  socket.message('{"type":"joined","id":1}');
  socket.message('{"type":"joined","id":2}');
  first();
  second();
  clock.advance(100);
  expect(socket.sent[2]).toBe('{"leave":"quote","key":"NOVA","id":2}');
  nova.on(() => {});
  expect(socket.sent[3]).toBe('{"join":"quote","key":"NOVA","id":3}');
  socket.message('{"type":"denied","id":2}');
  socket.message('{"type":"joined","id":2}');
  expect(nova.status.getSnapshot().phase).toBe("joining");
  socket.message('{"type":"denied","id":3}');
  socket.message('{"event":"trade","data":7}');
  expect(nova.status.getSnapshot().phase).toBe("refused");
  expect(log).toEqual([7]);
  expect(errors).toMatchObject([{ code: "refused", source: "feed", event: "quote" }]);
  live.end();
  expect(socket.sent).toHaveLength(4);
});

test("data before a join answer is a break in coverage, not a confirmation", () => {
  const { sockets, trade, log, live, errors } = market({ protocol: channels });
  sockets[0]!.open();
  sockets[0]!.message('{"event":"trade","data":7}');
  expect(log).toEqual([]);
  expect(trade.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  expect(errors).toMatchObject([{ code: "loss", event: "trade" }]);
  live.end();
});

for (const data of [
  null,
  new ArrayBuffer(8),
  "{",
  "null",
  '{"event":"trade"}',
  '{"event":"trade","key":0,"data":1}',
  '{"type":"joined","id":0}',
  '{"type":"joined","id":1,"key":0,"data":true}',
  '{"type":"denied","event":"trade"}',
]) {
  test(`channels rejects a malformed frame (${data instanceof ArrayBuffer ? "binary" : String(data)}) before routing`, () => {
    const { sockets, live, errors, trade } = market({ protocol: channels });
    sockets[0]!.open();
    sockets[0]!.message(data);
    expect(errors).toMatchObject([{ source: "feed", code: "decode" }]);
    expect(errors[0]?.message).toContain("Check the input");
    expect(errors[0]?.message).not.toContain("promise");
    expect(trade.status.getSnapshot().freshness).toBe("stale");
    live.end();
  });
}

test("an error waits for a close code, but a missing close still starts one retry", () => {
  const codes: number[] = [];
  const { sockets, status, errors, live, clock } = market({
    close(code) {
      codes.push(code);
      return "refused";
    },
  });
  const first = sockets[0]!;
  const late = first.listeners.get("close")!;
  first.error();
  first.error();
  clock.advance(999);
  expect(errors).toHaveLength(0);
  first.drop(1006);
  clock.advance(125);
  late({ code: 4403 });
  expect(codes).toEqual([]);
  sockets[1]!.open();
  sockets[1]!.error();
  clock.advance(1000);
  expect(sockets[1]!.closes).toBe(1);
  clock.advance(250);
  sockets[2]!.error();
  sockets[2]!.drop(4403);
  clock.advance(30000);
  expect(codes).toEqual([4403]);
  expect(status().phase).toBe("refused");
  expect(errors.map((problem) => problem.code)).toEqual(["transport", "transport", "refused"]);
  expect(clock.pending()).toBe(0);
  live.end();
});

test("a saved message listener cannot deliver while the close code is classified", () => {
  const { sockets, status, live, log, clock } = market({
    close() {
      late({ data: '{"event":"trade","data":5}' });
      return "refused";
    },
  });
  const socket = sockets[0]!;
  socket.open();
  const late = socket.listeners.get("message")!;
  socket.drop(4403);
  expect(log).toEqual([]);
  expect(status().phase).toBe("refused");
  live.end();
  expect(clock.pending()).toBe(0);
});

test("releasing a joined channel during close cannot replace refusal with a write failure", () => {
  const { sockets, quote, stop, live, status, errors, clock } = market({
    protocol: channels,
    keepMs: 0,
    close() {
      stop();
      return "refused";
    },
  });
  quote("red").on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message('{"type":"joined","id":1}');
  socket.message('{"type":"joined","id":2}');
  socket.drop(4403);
  clock.advance(125);
  expect(status().phase).toBe("refused");
  expect(sockets).toHaveLength(1);
  expect(errors.map((problem) => problem.code)).toEqual(["refused"]);
  live.end();
});

test("the opening deadline includes credentials, login and the ready message", async () => {
  let resolve!: (plan: SocketPlan) => void;
  const credentials = new Promise<SocketPlan>((done) => {
    resolve = done;
  });
  const { sockets, live, errors, clock, status } = market(
    {
      connectTimeoutMs: 10,
      protocol: {
        hello: () => ["intro", "start"],
        read: () => ({ type: "ready" }),
      },
    },
    () => credentials,
  );
  clock.advance(9);
  resolve({ url, protocols: ["fast"], login: "login" });
  await credentials;
  const socket = sockets[0]!;
  socket.open();
  expect(socket.protocols).toEqual(["fast"]);
  expect(socket.sent).toEqual(["login", "intro", "start"]);
  expect(status().phase).toBe("connecting");
  clock.jump(1);
  socket.message("ready");
  expect(status().ready).toBe(0);
  expect(errors).toMatchObject([{ code: "timeout" }]);
  live.end();
});

test("a provider that ignores abort cannot open a retired connection", async () => {
  let finish!: (plan: SocketPlan) => void;
  const pending = new Promise<SocketPlan>((done) => {
    finish = done;
  });
  const signals: AbortSignal[] = [];
  const { sockets, live, errors } = market({}, ({ signal }) => {
    signals.push(signal);
    return pending;
  });
  live.end();
  expect(signals[0]?.aborted).toBe(true);
  finish({ url });
  await pending;
  expect(sockets).toHaveLength(0);
  expect(errors).toEqual([]);
});

test("provider errors keep their cause and only an explicit refusal stops retrying", () => {
  const cause = new Error("Unavailable.");
  let reads = 0;
  const { sockets, status, errors, clock, live } = market({}, () => {
    if (++reads === 1) throw cause;
    return "refused";
  });
  expect(errors[0]?.cause).toBe(cause);
  clock.advance(125);
  expect(status().phase).toBe("refused");
  expect(sockets).toHaveLength(0);
  expect(errors.map((problem) => problem.code)).toEqual(["transport", "refused"]);
  live.end();
});

test("a write error keeps its cause, detaches every callback and retries once", () => {
  const { sockets, live, errors, clock } = market({ protocol: channels });
  const cause = new Error("Disconnected.");
  const socket = sockets[0]!;
  socket.send = () => {
    throw cause;
  };
  socket.open();
  expect(errors.map((problem) => problem.cause)).toEqual([cause]);
  expect(socket.listeners.size).toBe(0);
  expect(socket.closes).toBe(1);
  clock.advance(125);
  expect(sockets).toHaveLength(2);
  live.end();
});

for (const queued of [undefined, 126, -1, NaN]) {
  test(`a write is bounded even with bufferedAmount ${String(queued)}`, () => {
    const { sockets, live, errors } = market({
      limits: { bytes: 128, count: 4, ageMs: 10 },
      protocol: { ...channels, hello: () => [queued === undefined ? "x".repeat(1024) : "x"] },
    });
    const socket = sockets[0]!;
    socket.bufferedAmount = queued;
    socket.open();
    expect(socket.sent).toEqual([]);
    expect(errors).toMatchObject([{ code: "overflow" }]);
    live.end();
  });
}

test("an idle probe is answered by incoming traffic but cannot extend its own deadline", () => {
  const { sockets, live, errors, clock } = market({
    silenceMs: 20,
    answerTimeoutMs: 5,
    ping: () => "ping",
  });
  const socket = sockets[0]!;
  socket.open();
  clock.advance(24);
  expect(socket.sent).toEqual(["ping"]);
  socket.message('{"event":"other","data":0}');
  clock.advance(25);
  expect(socket.sent).toEqual(["ping", "ping"]);
  expect(errors).toMatchObject([{ code: "timeout" }]);
  live.end();
});

test("a frame one byte too large stops the attempt before the protocol reads it", () => {
  let reads = 0;
  const { sockets, errors, live, log } = market({
    limits: { bytes: 6, count: 1, ageMs: 100 },
    protocol: { read: () => ({ event: "trade", data: ++reads }) },
  });
  const socket = sockets[0]!;
  socket.open();
  socket.message("12");
  socket.message(new ArrayBuffer(6));
  socket.message(new ArrayBuffer(7));
  expect(reads).toBe(2);
  expect(log).toEqual([1, 2]);
  expect(errors.map((problem) => problem.code)).toEqual(["overflow"]);
  live.end();
});

test("a socket returned after the session ends is closed without attaching listeners", () => {
  const options = setup();
  const { make, sockets } = network();
  const feed = webSocket(
    url,
    { trade: Number },
    {
      make(address) {
        live.end();
        return make(address);
      },
    },
  );
  const live = createClient({ feed }, options);
  live.events.feed.trade.on(() => {});
  expect(sockets[0]!.closes).toBe(1);
  expect(sockets[0]!.listeners.size).toBe(0);
  expect(options.errors).toHaveLength(0);
  expect(options.clock.pending()).toBe(0);
});

test("an invalid heartbeat interval reports the setting without sending a login or a join", () => {
  const { sockets, live, errors, clock, status } = market(
    {
      protocol: { ...channels, heartbeat: { everyMs: 0, frame: () => "ping" } },
    },
    () => ({ url, login: "login" }),
  );
  sockets[0]!.open();
  expect(sockets[0]!.sent).toEqual([]);
  expect(status()).toMatchObject({ phase: "ended", ready: 0 });
  expect(errors.map((problem) => problem.code)).toEqual(["unsupported"]);
  expect(errors[0]?.message).toContain("heartbeat.everyMs");
  expect(clock.pending()).toBe(0);
  live.end();
});

test("a resume from credential cleanup cannot start the replacement before the old socket closes", () => {
  const { make, sockets } = network();
  const time = setup();
  const openAtStart: number[] = [];
  const feed = webSocket(
    ({ signal }): SocketPlan => {
      signal.addEventListener("abort", () => live.resume());
      return { url };
    },
    { price: Number },
    {
      make(address) {
        openAtStart.push(sockets.filter((socket) => socket.readyState === 1).length);
        return make(address);
      },
      protocol: { read: () => ({ type: "fail", how: "refresh" }) },
    },
  );
  const live = createClient({ feed }, time);
  live.events.feed.price.on(() => {});
  sockets[0]!.open();
  sockets[0]!.message("expired");
  time.clock.advance(0);
  expect(sockets[0]!.closes).toBe(1);
  live.end();
  expect(openAtStart).toEqual([0, 0]);
});

test("an early event must stay inside the age budget until its decoder finishes", () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = webSocket(
    url,
    {
      price: latest((raw: unknown) => {
        time.clock.jump(1);
        return Number(raw);
      }),
    },
    {
      make,
      protocol: {
        waitForReady: true,
        join: () => "join",
        read: (frame) => (frame === "ready" ? { type: "ready" } : { event: "price", data: frame }),
      },
      limits: { bytes: 256, count: 8, ageMs: 10 },
    },
  );
  const live = createClient({ feed }, time);
  const seen: number[] = [];
  const { price } = live.events.feed;
  price.on((n) => seen.push(n));
  const socket = sockets[0]!;
  socket.open();
  socket.message("1");
  time.clock.jump(9);
  socket.message("ready");
  time.clock.advance(0);
  const freshness = price.status.getSnapshot().freshness;
  expect(price.status.getSnapshot().losses).toBe(1);
  expect(socket.sent).toEqual([]);
  expect(socket.closes).toBe(1);
  live.end();
  expect({ seen, freshness, errors: time.errors.map((p) => p.code) }).toEqual({
    seen: [],
    freshness: "stale",
    errors: ["overflow"],
  });
});

test("removing the only room from an early snapshot skips its unsent join and a needless reconnect", () => {
  const { make, sockets } = network();
  const time = setup();
  const protocol: Protocol = {
    waitForReady: true,
    join: (route) => (route.event === "room" ? "join room" : undefined),
    read: () => [{ event: "snapshot", data: 1 }, { type: "ready" }],
  };
  const feed = webSocket(url, { room: Number, snapshot: Number }, { make, protocol });
  const live = createClient({ feed }, time);
  const { room, snapshot } = live.events.feed;
  const off = room.on(() => {});
  snapshot.on(off);
  sockets[0]!.open();
  sockets[0]!.message("data");
  time.clock.advance(200);
  live.end();
  expect({ sent: sockets[0]!.sent, opens: sockets.length }).toEqual({ sent: [], opens: 1 });
});

test("replacing a channel in an early handler does not route the same batch to its replacement", () => {
  const { make, sockets } = network();
  const time = setup();
  const protocol: Protocol = {
    waitForReady: true,
    read: (frame) =>
      frame === "batch"
        ? [{ event: "snapshot", data: 1 }, { type: "ready" }, { event: "price", data: 2 }]
        : { event: "price", data: 3 },
  };
  const feed = webSocket(url, { price: Number, snapshot: Number }, { make, protocol, keepMs: 0 });
  const live = createClient({ feed }, time);
  const { price, snapshot } = live.events.feed;
  const seen: number[] = [];
  const off = price.on(() => {});
  snapshot.on(() => {
    off();
    price.on((n) => seen.push(n));
  });
  sockets[0]!.open();
  sockets[0]!.message("batch");
  sockets[0]!.message("next");
  live.end();
  expect(seen).toEqual([3]);
});

test("an observer added by a channel after the connection dropped waits for a new transition", () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = webSocket(url, { price: Number }, { make });
  const live = createClient({ feed }, time);
  const { price } = live.events.feed;
  const seen: string[] = [];
  price.on(() => {});
  sockets[0]!.open();
  price.status.subscribe(() => {
    if (price.status.getSnapshot().phase === "waiting") {
      live.status.feed.subscribe(() => seen.push(live.status.feed.getSnapshot().phase));
    }
  });
  sockets[0]!.drop();
  time.clock.advance(125);
  live.end();
  expect(seen).toEqual(["connecting"]);
});

for (const rooms of [false, true]) {
  test(`login completes with the built-in ${rooms ? "channels" : "broadcast"} reader`, () => {
    const { sockets, live, status, log, errors } = market(
      rooms ? { protocol: channels } : {},
      () => ({ url, login: "hello" }),
    );
    const socket = sockets[0]!;
    socket.open();
    expect(socket.sent).toEqual(["hello"]);
    socket.message('{"type":"ready"}');
    if (rooms) socket.message('{"type":"joined","id":1}');
    socket.message('{"event":"trade","data":42}');
    expect(status().phase).toBe("open");
    expect(log).toEqual([42]);
    expect(errors).toEqual([]);
    live.end();
  });
}

test("binary frames from another window use the same byte limit", () => {
  const { sockets, live, log, errors } = market({
    limits: { bytes: 1, count: 2, ageMs: 100 },
    protocol: {
      read: (data) => ({
        event: "trade",
        data: typeof data === "string" ? 0 : new DataView(data).getUint8(0),
      }),
    },
  });
  const socket = sockets[0]!;
  socket.open();
  const data: unknown = runInNewContext("Uint8Array.of(42).buffer");
  expect(data instanceof ArrayBuffer).toBe(false);
  socket.message(data);
  socket.message(runInNewContext("new ArrayBuffer(2)"));
  expect(log).toEqual([42]);
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  live.end();
});

test("an explicit refusal with extra fields never enters the early data queue", () => {
  const { sockets, live, status, clock, errors } = market({
    protocol: {
      waitForReady: true,
      // @ts-expect-error A control packet cannot be an event, even if the wire carries details.
      read: () => ({ type: "fail", how: "refused", data: "no access" }),
    },
  });
  sockets[0]!.open();
  sockets[0]!.message("denied");
  clock.advance(11000);
  expect(status().phase).toBe("refused");
  expect(sockets).toHaveLength(1);
  expect(errors.map((p) => p.code)).toEqual(["refused"]);
  live.end();
});

test("a ready message before open cannot acknowledge a login or release private data", () => {
  const { sockets, live, log, status, clock } = market({}, () => ({ url, login: "login" }));
  const socket = sockets[0]!;
  socket.message('{"type":"ready"}');
  socket.message('{"event":"trade","data":1}');
  socket.open();
  expect(status().phase).toBe("connecting");
  expect(socket.sent).toEqual(["login"]);
  socket.message('{"type":"ready"}');
  socket.message('{"event":"trade","data":2}');
  expect(log).toEqual([2]);
  live.end();
  expect(clock.pending()).toBe(0);
});

for (const early of [false, true]) {
  test(`time in the protocol reader counts toward ${early ? "an early" : "a live"} event's age`, () => {
    const { sockets, live, clock, log, errors } = market({
      limits: { ageMs: 10 },
      protocol: {
        waitForReady: early,
        read(frame) {
          if (frame === "ready") return { type: "ready" };
          clock.jump(10);
          return { event: "trade", data: 1 };
        },
      },
    });
    sockets[0]!.open();
    sockets[0]!.message("trade");
    if (early) sockets[0]!.message("ready");
    expect(log).toEqual([]);
    expect(errors.map((problem) => problem.code)).toEqual(["overflow"]);
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

for (const ping of [false, true]) {
  test(`a callback that runs before a frame is read counts toward its age, ping=${ping}`, () => {
    const { make, sockets } = network();
    const time = setup();
    const feed = webSocket(
      "wss://example.org",
      { old: String, price: Number },
      {
        make,
        keepMs: 10,
        limits: { ageMs: 5 },
        silenceMs: 1000,
        ...(ping && { ping: () => "ping" }),
      },
    );
    const live = createClient({ feed }, time);
    const { old, price } = live.events.feed;
    const seen: number[] = [];
    price.on((n) => seen.push(n));
    const stop = old.on(() => {});
    sockets[0]!.open();
    old.status.subscribe(() => {
      if (old.status.getSnapshot().phase === "idle") time.clock.jump(6);
    });
    stop();
    time.clock.jump(10);
    sockets[0]!.message('{"event":"price","data":12}');
    expect(seen).toEqual([]);
    expect(time.errors.map((e) => e.code)).toEqual(["overflow"]);
    live.end();
  });
}

for (const early of [false, true]) {
  test(`an ordered change keeps the ${early ? "opening" : "channel"} age limit while waiting for a snapshot`, async () => {
    const { make, sockets } = network();
    const time = setup();
    const snapshot = Promise.withResolvers<number>();
    const trade = ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      snapshot: () => snapshot.promise,
      readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
      apply: (total) => total + 1,
      limits: { ageMs: 100 },
    });
    const endpoint = early ? () => ({ url, login: "login" }) : url;
    const feed = webSocket(endpoint, { trade }, { make, limits: { ageMs: 10 } });
    const live = createClient({ feed }, time);
    const seen: number[] = [];
    live.events.feed.trade.on((n) => seen.push(n));
    const socket = sockets[0]!;
    socket.open();
    socket.message('{"event":"trade","data":1}');
    if (early) socket.message('{"type":"ready"}');
    time.clock.advance(11);
    snapshot.resolve(0);
    await snapshot.promise;
    await Promise.resolve();
    time.clock.advance(0);
    expect(time.errors.map((problem) => problem.code)).toEqual(early ? ["overflow"] : []);
    expect(seen).toEqual(early ? [] : [1]);
    expect(live.events.feed.trade.value.getSnapshot()).toEqual(
      early ? undefined : { at: 1, state: 1 },
    );
    live.end();
    expect(time.clock.pending()).toBe(0);
  });
}

test("the last event in a batch keeps the age of its frame", () => {
  const { sockets, trade, live, clock, log, errors } = market({
    limits: { ageMs: 10 },
    protocol: {
      read: () => [
        { event: "trade", data: 1 },
        { event: "trade", data: 2 },
      ],
    },
  });
  trade.on(() => clock.jump(10));
  sockets[0]!.open();
  sockets[0]!.message("batch");
  expect(log).toEqual([1]);
  expect(errors.map((problem) => problem.code)).toEqual(["overflow"]);
  expect(trade.status.getSnapshot().freshness).toBe("stale");
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a slow batch cannot postpone the silence deadline of its own frame", () => {
  const { sockets, trade, live, clock, log, errors } = market({
    silenceMs: 10,
    protocol: { read: () => [1, 2, 3].map((data) => ({ event: "trade", data })) },
  });
  trade.on(() => clock.jump(9));
  sockets[0]!.open();
  sockets[0]!.message("batch");
  expect(log).toEqual([1, 2]);
  expect(errors.map((problem) => problem.code)).toEqual(["timeout"]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("one slow frame cannot answer its own silence probe or extend the answer window", () => {
  const { sockets, trade, live, clock, log, errors } = market({
    silenceMs: 10,
    answerTimeoutMs: 5,
    ping: () => "ping",
    protocol: { read: () => [1, 2, 3, 4].map((data) => ({ event: "trade", data })) },
  });
  trade.on((n) => {
    if (n === 1) clock.jump(10);
  });
  const socket = sockets[0]!;
  socket.open();
  socket.message("batch");
  clock.advance(4);
  expect(log).toEqual([1, 2, 3, 4]);
  expect(socket.sent).toEqual(["ping"]);
  expect(errors).toEqual([]);
  clock.advance(1);
  expect(errors.map((problem) => problem.code)).toEqual(["timeout"]);
  live.end();
});

test("a frame arriving before a delayed probe timer still answers and allows the next probe", () => {
  const { sockets, live, clock, errors } = market({
    silenceMs: 10,
    answerTimeoutMs: 5,
    ping: () => "ping",
  });
  const socket = sockets[0]!;
  socket.open();
  clock.jump(11);
  socket.message('{"event":"trade","data":1}');
  expect(socket.sent).toEqual(["ping"]);
  clock.advance(10);
  expect(socket.sent).toEqual(["ping", "ping"]);
  expect(errors).toEqual([]);
  live.end();
});

test("a snapshot reaches a keyed reader before asking for its live updates", () => {
  const { sockets, live, quote, errors } = market({
    protocol: {
      waitForReady: true,
      hello: () => ["snapshot"],
      join: (route) => route.key,
      read: () => [{ event: "quote", key: "ELM", data: 12 }, { type: "ready" }],
    },
  });
  const socket = sockets[0]!;
  const seen: unknown[] = [];
  quote("ELM").on((n) => seen.push(n, ...socket.sent));
  socket.open();
  socket.message("board");
  expect(seen).toEqual([12, "snapshot"]);
  expect(socket.sent).toEqual(["snapshot", "ELM"]);
  expect(errors).toEqual([]);
  live.end();
});

test("a table held before ready counts its bytes once, not once per symbol", () => {
  const table = Array.from({ length: 128 }, (_, i) => ({
    event: "quote",
    key: `room-${i}`,
    data: i,
  }));
  const { sockets, live, quote, log, errors } = market({
    protocol: {
      waitForReady: true,
      read: (frame) => (frame === "ready" ? { type: "ready" } : table),
    },
  });
  for (const { key } of table) quote(key).on((n) => log.push(n));
  const socket = sockets[0]!;
  socket.open();
  socket.message(JSON.stringify(table));
  socket.message("ready");
  expect(log).toEqual(table.map((row) => row.data));
  expect(errors).toEqual([]);
  live.end();
});

test("values in a list share the size of their frame, and text counts in full", () => {
  for (const { value, bytes, kept } of [
    // Forty small values in one frame fit. Forty times the whole frame would not.
    { value: 1, bytes: 1000, kept: 41 },
    // A large text cannot hide behind the small values and answers in its frame.
    { value: "x".repeat(300), bytes: 1000, kept: 1 },
  ]) {
    const options = setup();
    const { sockets, make } = network();
    const feed = webSocket(
      "wss://example.org/list",
      { price: (raw: unknown) => raw },
      {
        make,
        limits: { bytes, count: 64, ageMs: 100 },
        protocol: {
          read: (data) => {
            if (data === "open") return { event: "price", data: 0 };
            const small = Array.from({ length: 39 }, () => ({ event: "price", data: 1 }));
            return [{ event: "price", data: value }, ...small, { type: "pong" }];
          },
        },
      },
    );
    const live = createClient({ feed }, options);
    let seen = 0;
    live.events.feed.price.on(() => {
      if (!seen++) sockets[0]!.message("y".repeat(100));
    });
    sockets[0]!.open();
    sockets[0]!.message("open");
    options.clock.advance(0);
    expect(seen).toBe(kept);
    expect(options.errors.map(({ code }) => code)).toEqual(kept === 1 ? ["overflow"] : []);
    live.end();
  }
});

for (const codec of [undefined, channels]) {
  test(`${codec ? "Channels" : "The default socket"} accepts type as a data event name`, () => {
    const time = setup();
    const { make, sockets } = network();
    const live = createClient(
      {
        feed: webSocket(
          url,
          { quote: keyed(Number), trade: keyed(Number), denied: keyed(Number) },
          { make, ...(codec && { protocol: { ...codec, waitForReady: true } }) },
        ),
      },
      time,
    );
    const { quote, trade, denied } = live.events.feed;
    const values: number[] = [];
    quote("A").on((n) => values.push(n));
    trade("A").on((n) => values.push(n));
    denied("A").on((n) => values.push(n));
    const socket = sockets[0]!;
    socket.open();
    if (codec) {
      socket.message('{"type":"ready"}');
      socket.message('{"type":"joined","id":1}');
      socket.message('{"type":"joined","id":2}');
      socket.message('{"type":"denied","id":3}');
      expect(denied("A").status.getSnapshot().phase).toBe("refused");
    }
    socket.message('{"type":"quote","key":"A","data":1}');
    socket.message('{"event":"trade","type":"ready","key":"A","data":2}');
    expect(values).toEqual([1, 2]);
    expect(time.errors.map(({ code }) => code)).toEqual(codec ? ["refused"] : []);
    live.end();
  });
}

test("an immediate heartbeat follows early input and pending joins without waiting for answers", () => {
  const order: string[] = [];
  const { sockets, live, clock, log } = market({
    protocol: {
      waitForReady: true,
      read: (frame) => (frame === "start" ? { type: "ready" } : { event: "trade", data: 7 }),
      join: () => "join",
      heartbeat: {
        immediate: true,
        everyMs: 10,
        frame: () => {
          order.push("beat");
          return "beat";
        },
      },
    },
  });
  live.events.feed.trade.on(() => order.push("early"));
  const socket = sockets[0]!;
  socket.open();
  socket.message("early");
  clock.advance(40);
  expect(socket.sent).toEqual([]);
  socket.message("start");
  expect(log).toEqual([7]);
  expect(order).toEqual(["early", "beat"]);
  expect(socket.sent).toEqual(["join", "beat"]);
  socket.message("data");
  clock.advance(10);
  expect(socket.sent).toEqual(["join", "beat", "beat"]);
  live.end();
  expect(clock.pending()).toBe(0);
});
