import { expect, test } from "bun:test";
import { createServer } from "node:http";
import { createClient } from "eventradio";
import { socketIO } from "eventradio/socket-io";
import { Server, type Socket } from "socket.io";
import { io } from "socket.io-client";
import { setup } from "./helper.js";

async function listen() {
  const http = createServer();
  const server = new Server(http, { serveClient: false });
  await new Promise<void>((resolve, reject) => {
    http.once("error", reject);
    http.listen(0, "127.0.0.1", resolve);
  });
  const address = http.address();
  if (!address || typeof address === "string") throw new Error("Check the local server port.");
  return { server, url: `http://127.0.0.1:${address.port}` };
}

const dedicated = { autoConnect: false, forceNew: true, transports: ["websocket"] };

test("a server disconnect retries only its namespace with fresh credentials", async () => {
  const { server, url } = await listen();
  const time = setup();
  const log: unknown[] = [];
  const reasons: unknown[] = [];
  const first = Promise.withResolvers<Socket>();
  server.of("/chat").on("connection", (peer) => {
    log.push(peer.handshake.auth.token);
    first.resolve(peer);
    peer.emit("sample", log.length, 99);
  });
  server.of("/counters").on("connection", (peer) => peer.emit("sample", 42));
  let token = "first";
  const chat = socketIO(
    () => io(`${url}/chat`, { ...dedicated, auth: (send) => send({ token }) }),
    { sample: Number },
    {
      classify(reason) {
        reasons.push(reason);
        return "retry";
      },
    },
  );
  const counters = socketIO(() => io(`${url}/counters`, dedicated), { sample: Number });
  const live = createClient({ chat, counters }, time);
  try {
    const connected = Promise.withResolvers<number>();
    const count = Promise.withResolvers<number>();
    const dropped = Promise.withResolvers<void>();
    const next = Promise.withResolvers<number>();
    live.status.chat.subscribe(() => {
      if (live.status.chat.getSnapshot().phase === "waiting") dropped.resolve();
    });
    live.events.chat.sample.on((n) => (n === 1 ? connected : next).resolve(n));
    live.events.counters.sample.on(count.resolve);
    expect(await connected.promise).toBe(1);
    expect(await count.promise).toBe(42);
    token = "second";
    (await first.promise).disconnect();
    await dropped.promise;
    expect(reasons).toEqual(["io server disconnect"]);
    expect(time.errors[0]?.cause).toBe("io server disconnect");
    time.clock.advance(124);
    expect(log).toEqual(["first"]);
    time.clock.advance(1);
    expect(await next.promise).toBe(2);
    expect(log).toEqual(["first", "second"]);
    expect(live.status.chat.getSnapshot().ready).toBe(2);
    expect(live.status.counters.getSnapshot()).toMatchObject({
      phase: "open",
      ready: 1,
      failures: 0,
    });
    expect(time.errors.map((p) => p.code)).toEqual(["transport"]);
  } finally {
    live.end();
    await server.close();
  }
  expect(time.clock.pending()).toBe(0);
});

test("a middleware error keeps its data and a classified refusal never retries", async () => {
  const { server, url } = await listen();
  const time = setup();
  let attempts = 0;
  server.use((_, next) => {
    attempts++;
    next(Object.assign(new Error("Sign in again."), { data: { code: "revoked" } }));
  });
  const feed = socketIO(
    () => io(url, dedicated),
    { sample: Number },
    {
      classify: (reason) => (typeof reason !== "string" && reason.data ? "refused" : "retry"),
    },
  );
  const failed = Promise.withResolvers<void>();
  const live = createClient(
    { feed },
    {
      clock: time.clock,
      onError(problem) {
        time.onError(problem);
        failed.resolve();
      },
    },
  );
  try {
    live.events.feed.sample.on(() => {});
    await failed.promise;
    time.clock.advance(60000);
    expect(time.errors[0]?.cause).toMatchObject({ data: { code: "revoked" } });
    expect(live.status.feed.getSnapshot().phase).toBe("refused");
    expect(attempts).toBe(1);
    expect(time.clock.pending()).toBe(0);
  } finally {
    live.end();
    await server.close();
  }
});

test("a borrowed writer survives detachment with its own listeners and acknowledgements intact", async () => {
  const { server, url } = await listen();
  const time = setup();
  const writer = io(url, dedicated);
  const other = () => {};
  writer.onAny(other).on("connect", other).on("disconnect", other).on("connect_error", other);
  server.on("connection", (peer) => {
    peer.on("post", (n: number, ack: (n: number) => void) => {
      peer.emit("sample", n);
      ack(n + 1);
    });
  });
  const feed = socketIO(writer, { sample: Number });
  const live = createClient({ feed }, time);
  const seen: number[] = [];
  try {
    await new Promise<void>((resolve, reject) => {
      writer.once("connect", resolve).once("connect_error", reject).connect();
    });
    live.events.feed.sample.on((n) => seen.push(n));
    expect(await writer.timeout(2000).emitWithAck("post", 1)).toBe(2);
    live.end();
    expect(writer.connected).toBe(true);
    expect(writer.io.reconnection()).toBe(true);
    expect(writer.listenersAny()).toEqual([other]);
    expect(writer.listeners("connect")).toEqual([other]);
    expect(writer.listeners("disconnect")).toEqual([other]);
    expect(writer.listeners("connect_error")).toContain(other);
    expect(await writer.timeout(2000).emitWithAck("post", 2)).toBe(3);
    expect(seen).toEqual([1]);
    expect(time.errors).toEqual([]);
  } finally {
    live.end();
    writer.disconnect();
    await server.close();
  }
});

test("the borrowed owner can reconnect after a server disconnect and acknowledge another heartbeat", async () => {
  const { server, url } = await listen();
  const time = setup();
  const writer = io(url, dedicated);
  const first = Promise.withResolvers<Socket>();
  let beats = 0;
  server.on("connection", (peer) => {
    first.resolve(peer);
    peer.on("pulse", (answer: () => void) => {
      answer();
      peer.emit("sample", ++beats);
    });
  });
  const stopped = Promise.withResolvers<string | Error>();
  const feed = socketIO(
    writer,
    { sample: Number },
    {
      needsOwner: stopped.resolve,
      protocol: {
        heartbeat: { frame: () => ["pulse"], everyMs: 100, confirms: true },
        read: ([event, data]) => ({ event, data }),
      },
      answerTimeoutMs: 2000,
    },
  );
  const live = createClient({ feed }, time);
  try {
    let received = Promise.withResolvers<number>();
    const connect = () =>
      new Promise<void>((resolve, reject) => {
        writer.once("connect", resolve).once("connect_error", reject).connect();
      });
    const connecting = connect();
    live.events.feed.sample.on((n) => received.resolve(n));
    await connecting;
    for (let n = 1; n <= 2; n++) {
      time.clock.advance(100);
      expect(await received.promise).toBe(n);
      received = Promise.withResolvers<number>();
    }
    (await first.promise).disconnect();
    expect(await stopped.promise).toBe("io server disconnect");
    time.clock.advance(60000);
    expect(writer.active).toBe(false);
    expect(live.status.feed.getSnapshot().phase).toBe("offline");
    await connect();
    time.clock.advance(100);
    expect(await received.promise).toBe(3);
    expect(live.status.feed.getSnapshot().ready).toBe(2);
    expect(time.errors).toEqual([]);
  } finally {
    live.end();
    writer.disconnect();
    await server.close();
  }
  expect(time.clock.pending()).toBe(0);
});

test("a shared writer with packet retries can post when the server acknowledges joins and leaves", async () => {
  const { server, url } = await listen();
  const time = setup();
  const writer = io(url, { ...dedicated, retries: 1, ackTimeout: 1000 });
  server.on("connection", (peer) => {
    peer.on("enter", (ack: () => void) => {
      void peer.join("prices");
      ack();
    });
    peer.on("exit", (ack: () => void) => {
      void peer.leave("prices");
      ack();
    });
    peer.on("post", (ack: (joined: boolean) => void) => ack(peer.rooms.has("prices")));
  });
  const feed = socketIO(
    writer,
    { sample: Number },
    {
      protocol: { join: () => ["enter"], leave: () => ["exit"], read: () => undefined },
    },
  );
  const live = createClient({ feed }, time);
  try {
    await new Promise<void>((resolve, reject) => {
      writer.once("connect", resolve).once("connect_error", reject).connect();
    });
    live.events.feed.sample.on(() => {});
    expect(await writer.emitWithAck("post")).toBe(true);
    live.pause();
    expect(await writer.emitWithAck("post")).toBe(false);
    live.resume();
    expect(await writer.emitWithAck("post")).toBe(true);
    live.end();
    expect(await writer.emitWithAck("post")).toBe(false);
    expect(time.errors).toEqual([]);
  } finally {
    live.end();
    writer.disconnect();
    await server.close();
  }
});
