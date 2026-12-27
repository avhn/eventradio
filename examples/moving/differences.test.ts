// The differences the guide states that a transcript does not show.
import { describe, expect, test } from "bun:test";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { fetchEventSource } from "@microsoft/fetch-event-source";
import { createClient, latest, type Problem } from "eventradio";
import { local } from "eventradio/local";
import { socketIO } from "eventradio/socket-io";
import { sse } from "eventradio/sse";
import { fakeClock } from "eventradio/testing";
import { webSocket } from "eventradio/websocket";
import { EventSource } from "eventsource";
import { io } from "socket.io-client";
import { Server } from "socket.io";
import * as sseAfter from "./eventsource/after.ts";
import * as sseBefore from "./eventsource/before.ts";
import * as fesAfter from "./fetch-event-source/after.ts";
import * as fesBefore from "./fetch-event-source/before.ts";
import * as onceAfter from "./fetch-event-source/once-after.ts";
import * as onceBefore from "./fetch-event-source/once-before.ts";
import { notices } from "./reconnecting-websocket/notices.ts";
import { count } from "./shared/inbox.ts";
import * as ioAfter from "./socket-io/after.ts";

test("a decoder that throws skips only that message", () => {
  const input = local({ unread: latest(count) });
  const problems: Problem[] = [];
  const live = createClient(
    { inbox: input.source },
    { clock: fakeClock(), onError: (problem) => problems.push(problem) },
  );
  const seen: number[] = [];
  live.events.inbox.unread.on((n) => seen.push(n));
  const { value, status } = live.events.inbox.unread;
  input.raw("unread", 3);
  input.raw("unread", "many");
  expect(problems.map((problem) => [problem.code, problem.event])).toEqual([["decode", "unread"]]);
  // The last good value stays, marked out of date until the next one.
  expect(value.getSnapshot()).toBe(3);
  expect(status.getSnapshot().freshness).toBe("stale");
  input.raw("unread", 4);
  expect(seen).toEqual([3, 4]);
  expect(status.getSnapshot().freshness).not.toBe("stale");
  live.end();
});

// A stream endpoint that answers every request with one status and counts the requests.
function counting(status: number, body = "") {
  const count = { requests: 0 };
  const server = Bun.serve({
    port: 0,
    fetch() {
      count.requests++;
      return new Response(body, { status, headers: { "Content-Type": "text/event-stream" } });
    },
  });
  return { count, url: `http://localhost:${server.port}/`, stop: () => server.stop(true) };
}

describe("streams", () => {
  test("after HTTP 500 EventSource gives up and eventradio tries again", async () => {
    const old = counting(500);
    const source = new EventSource(old.url);
    await Bun.sleep(700);
    expect(source.readyState).toBe(EventSource.CLOSED);
    expect(old.count.requests).toBe(1);
    source.close();
    await old.stop();

    const next = counting(500);
    const live = createClient({ inbox: sse(next.url, { mail: String }) }, { onError: () => {} });
    live.events.inbox.mail.on(() => {});
    await Bun.sleep(700);
    expect(next.count.requests).toBeGreaterThan(1);
    live.end();
    await next.stop();
  });

  test("eventradio needs an absolute address", () => {
    const problems: Problem[] = [];
    const live = createClient(
      { inbox: sse("/events", { mail: String }) },
      { onError: (problem) => problems.push(problem) },
    );
    live.events.inbox.mail.on(() => {});
    expect(problems.map((problem) => problem.code)).toEqual(["unsupported"]);
    live.end();
  });

  test("without onclose, fetch-event-source stops where eventradio asks again", async () => {
    Object.assign(globalThis, {
      window: globalThis,
      document: Object.assign(new EventTarget(), { hidden: false }),
    });
    const old = counting(200, "retry: 20\n\n");
    try {
      await fetchEventSource(old.url, {});
      await Bun.sleep(300);
      expect(old.count.requests).toBe(1);
    } finally {
      Reflect.deleteProperty(globalThis, "window");
      Reflect.deleteProperty(globalThis, "document");
      await old.stop();
    }

    const next = counting(200, "retry: 20\n\n");
    const live = createClient({ inbox: sse(next.url, { mail: String }) }, { onError: () => {} });
    live.events.inbox.mail.on(() => {});
    await Bun.sleep(700);
    expect(next.count.requests).toBeGreaterThan(1);
    live.end();
    await next.stop();
  });
});

test("webSocket takes the event name from type only when a frame has no event", async () => {
  const server = Bun.serve({
    port: 0,
    fetch: (request, host) =>
      host.upgrade(request, { data: undefined }) ? undefined : new Response(),
    websocket: {
      open(socket) {
        socket.send('{"type":"mail","data":"first"}');
        socket.send('{"type":"new","event":"mail","data":"second"}');
        // Without data a frame is still refused.
        socket.send('{"type":"mail"}');
      },
      message() {},
    },
  });
  const codes: string[] = [];
  const seen: string[] = [];
  const live = createClient(
    {
      inbox: webSocket(`ws://localhost:${server.port}/`, { mail: String }, { retryMinMs: 5000 }),
    },
    { onError: (problem) => codes.push(problem.code) },
  );
  live.events.inbox.mail.on((text) => seen.push(text));
  await Bun.sleep(200);
  live.end();
  await server.stop(true);
  expect(seen).toEqual(["first", "second"]);
  expect(codes).toEqual(["decode"]);
});

test("only an owned socket reconnects after the server disconnects it", async () => {
  const http = createServer();
  const server = new Server(http, { serveClient: false });
  let connections = 0;
  let kick = true;
  server.on("connection", (socket) => {
    connections++;
    if (kick) setTimeout(() => socket.disconnect(), 20);
  });
  await new Promise<void>((done) => http.listen(0, done));
  const url = `http://localhost:${(http.address() as AddressInfo).port}`;

  async function connectionsFor(endpoint: Parameters<typeof socketIO>[0]) {
    connections = 0;
    const live = createClient(
      { inbox: socketIO(endpoint, { mail: String }) },
      { onError: () => {} },
    );
    live.events.inbox.mail.on(() => {});
    await Bun.sleep(700);
    live.end();
    return connections;
  }

  const borrowed = io(url, { transports: ["websocket"], reconnectionDelay: 20 });
  expect(await connectionsFor(borrowed)).toBe(1);
  borrowed.disconnect();
  const owned = await connectionsFor(() =>
    io(url, { transports: ["websocket"], forceNew: true, autoConnect: false }),
  );
  expect(owned).toBeGreaterThan(1);
  kick = false;
  await server.close();
});

// Answer each request with the next text and end the response. Note where each one resumes.
function scripted(texts: readonly string[]) {
  const resumed: (string | null)[] = [];
  const server = Bun.serve({
    port: 0,
    fetch(request) {
      resumed.push(request.headers.get("last-event-id"));
      return new Response(texts[resumed.length - 1] ?? "", {
        headers: { "Content-Type": "text/event-stream", "Access-Control-Allow-Origin": "*" },
      });
    },
  });
  return { resumed, url: `http://localhost:${server.port}/`, stop: () => server.stop(true) };
}

function page() {
  const document = Object.assign(new EventTarget(), { hidden: false });
  const before = globalThis.EventSource;
  Object.assign(globalThis, { window: globalThis, document, EventSource });
  return {
    document,
    remove() {
      Reflect.deleteProperty(globalThis, "window");
      Reflect.deleteProperty(globalThis, "document");
      Object.assign(globalThis, { EventSource: before });
    },
  };
}

describe("a reconnect that brings no new ID", () => {
  const programs = {
    "EventSource, before": sseBefore,
    "EventSource, step two": sseAfter,
    "fetch-event-source, before": fesBefore,
    "fetch-event-source, step two": fesAfter,
  };
  for (const [name, program] of Object.entries(programs))
    test(`${name}: still resumes from the last ID`, async () => {
      const globals = page();
      const server = scripted([
        "retry: 20\nid: mailbox:17\nevent: unread\ndata: 1\n\n",
        "retry: 20\n\n",
      ]);
      const app = program.start(server.url, () => {}, "example-token");
      try {
        const end = Date.now() + 4000;
        while (server.resumed.length < 3 && Date.now() < end) await Bun.sleep(5);
        expect(server.resumed.slice(0, 3)).toEqual([null, "mailbox:17", "mailbox:17"]);
      } finally {
        app.stop();
        await server.stop();
        globals.remove();
      }
    });
});

describe("one answer", () => {
  for (const [name, program] of Object.entries({ before: onceBefore, after: onceAfter })) {
    for (const status of [307, 308]) {
      test(`${name}: HTTP ${status} cannot repeat the question`, async () => {
        const globals = page();
        const requests: string[] = [];
        const server = Bun.serve({
          port: 0,
          async fetch(request) {
            const path = new URL(request.url).pathname;
            requests.push(`${request.method} ${path} ${await request.text()}`);
            if (path === "/ask")
              return new Response(null, { status, headers: { Location: "/reply" } });
            return new Response("event: done\ndata: ok\n\n", {
              headers: { "Content-Type": "text/event-stream" },
            });
          },
        });
        try {
          const answer = await program
            .ask(`http://localhost:${server.port}/ask`, "Hello")
            .catch(() => "failed");
          expect(requests).toEqual(["POST /ask Hello"]);
          expect(answer).toBe("failed");
        } finally {
          await server.stop(true);
          globals.remove();
        }
      });
    }
  }

  for (const [name, program] of Object.entries({ before: onceBefore, after: onceAfter }))
    test(`${name}: a hidden page does not send the question again`, async () => {
      const globals = page();
      let requests = 0;
      const answer = Promise.withResolvers<Response>();
      const server = Bun.serve({
        port: 0,
        fetch() {
          requests++;
          return answer.promise;
        },
      });
      try {
        const asked = program.ask(`http://localhost:${server.port}/`, "what is new?");
        await Bun.sleep(50);
        for (const hidden of [true, false]) {
          globals.document.hidden = hidden;
          globals.document.dispatchEvent(new Event("visibilitychange"));
          await Bun.sleep(50);
        }
        expect(requests).toBe(1);
        answer.resolve(
          new Response("event: done\ndata: ok\n\n", {
            headers: { "Content-Type": "text/event-stream" },
          }),
        );
        expect(await asked).toBe("");
      } finally {
        await server.stop(true);
        globals.remove();
      }
    });

  for (const [name, program] of Object.entries({ before: onceBefore, after: onceAfter }))
    test(`${name}: HTTP 204 fails the question`, async () => {
      const globals = page();
      const server = Bun.serve({ port: 0, fetch: () => new Response(null, { status: 204 }) });
      try {
        const asked = program.ask(`http://localhost:${server.port}/`, "what is new?").then(
          () => "answered",
          () => "failed",
        );
        expect(await Promise.race([asked, Bun.sleep(1000).then(() => "pending")])).toBe("failed");
      } finally {
        await server.stop(true);
        globals.remove();
      }
    });
});

test("stopping the Socket.IO program fails the commands that were never sent", async () => {
  const server = Bun.serve({ port: 0, fetch: () => new Response(null, { status: 503 }) });
  const app = ioAfter.start(`http://localhost:${server.port}`, () => {});
  const outcome = (command: Promise<unknown>) =>
    Promise.race([
      command.then(
        () => "sent",
        () => "failed",
      ),
      Bun.sleep(1000).then(() => "pending"),
    ]);
  const queued = outcome(app.seen(1));
  app.stop();
  expect(await queued).toBe("failed");
  expect(await outcome(app.seen(2))).toBe("failed");
  await server.stop(true);
});

test("a notice without data breaks the default frames, and a reader can skip it", async () => {
  const server = Bun.serve({
    port: 0,
    fetch: (request, host) =>
      host.upgrade(request, { data: undefined }) ? undefined : new Response(),
    websocket: {
      open(socket) {
        socket.send('{"event":"unread","data":3}');
        socket.send('{"event":"notice"}');
        socket.send('{"event":"unread","data":4}');
      },
      message() {},
    },
  });
  async function play(options: Parameters<typeof webSocket>[2]) {
    const seen: number[] = [];
    const codes: string[] = [];
    const live = createClient(
      { inbox: webSocket(`ws://localhost:${server.port}/`, { unread: count }, options) },
      { onError: (problem) => codes.push(problem.code) },
    );
    live.events.inbox.unread.on((n) => seen.push(n));
    await Bun.sleep(80);
    live.end();
    return { seen, codes };
  }
  expect(await play({})).toEqual({ seen: [3], codes: ["decode"] });
  expect(await play({ protocol: notices })).toEqual({ seen: [3, 4], codes: [] });
  await server.stop(true);
});
