import { expect, test } from "bun:test";
import type { TypedDocumentNode } from "@graphql-typed-document-node/core";
import { createClient } from "eventradio";
import { graphql, subscription } from "eventradio/graphql";
import { buildSchema, GraphQLError, parse, print } from "graphql";
import { createClient as reference } from "graphql-ws";
import { handleProtocols, makeHandler } from "graphql-ws/use/bun";
import { setup } from "./helper.js";

const query = "subscription Count($room: ID!) { count(room: $room) }";
const document: TypedDocumentNode<{ count: number }, { room: string }> = parse(query, {
  noLocation: true,
});
const room = subscription(document, { print, variables: (room) => ({ room }) });

function listen(wait?: Promise<void>) {
  const tokens: unknown[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, server) {
      const protocol = handleProtocols(request.headers.get("sec-websocket-protocol") ?? "");
      if (
        !protocol ||
        !server.upgrade(request, { headers: { "Sec-WebSocket-Protocol": protocol } })
      )
        return new Response(null, { status: 400 });
    },
    // graphql-ws omits the type argument for the socket data. This server sets none.
    websocket: makeHandler({
      schema: buildSchema("type Query { total: Int } type Subscription { count(room: ID!): Int! }"),
      roots: {
        subscription: {
          count({ room }: { room: string }) {
            return new ReadableStream({
              start(stream) {
                if (room === "lobby") stream.enqueue({ count: null });
                stream.enqueue({ count: room.length });
                stream.enqueue({ count: room.length + 1 });
                stream.close();
              },
            });
          },
        },
      },
      onConnect({ connectionParams }) {
        tokens.push(connectionParams?.token);
        return connectionParams?.token === "member";
      },
      onSubscribe(_context, _id, { variables }) {
        if (variables?.room === "staff") return [new GraphQLError("That room is private.")];
        return wait;
      },
    }) as Bun.WebSocketHandler<undefined>,
  });
  return { server, tokens, url: `ws://127.0.0.1:${server.port}/graphql` };
}

test("the official client and the typed source receive the same stream from graphql-ws", async () => {
  const { server, url, tokens } = listen();
  const connectionParams = () => ({ token: "member" });
  const client = reference({ url, connectionParams, retryAttempts: 0 });
  const time = setup();
  const live = createClient({ feed: graphql(url, { room }, { connectionParams }) }, time);
  try {
    const expected: unknown[] = [];
    for await (const result of client.iterate({ query, variables: { room: "hall" } })) {
      expected.push(result.data);
    }
    expect(expected).toEqual([{ count: 4 }, { count: 5 }]);
    const seen: { count: number }[] = [];
    const hall = live.events.feed.room("hall");
    const staff = live.events.feed.room("staff");
    const complete = Promise.withResolvers<void>();
    const refused = Promise.withResolvers<void>();
    hall.status.subscribe(() => {
      if (hall.status.getSnapshot().phase === "ended") complete.resolve();
    });
    staff.status.subscribe(() => {
      if (staff.status.getSnapshot().phase === "refused") refused.resolve();
    });
    staff.on((value) => seen.push(value));
    hall.on((value) => seen.push(value));
    await Promise.all([refused.promise, complete.promise]);
    expect(tokens).toEqual(["member", "member"]);
    expect(expected).toEqual(seen);
    expect(time.errors).toMatchObject([
      {
        source: "feed",
        event: "room",
        code: "refused",
        cause: [{ message: "That room is private." }],
      },
    ]);
    expect(live.status.feed.getSnapshot()).toMatchObject({ phase: "idle", ready: 1, failures: 0 });
  } finally {
    live.end();
    await client.dispose();
    await server.stop(true);
  }
  expect(time.clock.pending()).toBe(0);
});

test("a renewed login receives later results even after GraphQL reports a non-null field error", async () => {
  const { server, url, tokens } = listen();
  const time = setup();
  const retry = Promise.withResolvers<void>();
  const complete = Promise.withResolvers<void>();
  const feed = graphql(
    url,
    { room },
    {
      connectionParams: ({ refresh }) => Promise.resolve({ token: refresh ? "member" : "expired" }),
      close: (code) => (code === 4403 ? "refresh" : undefined),
    },
  );
  const live = createClient({ feed }, time);
  try {
    const lobby = live.events.feed.room("lobby");
    const counts: number[] = [];
    live.status.feed.subscribe(() => {
      if (live.status.feed.getSnapshot().phase === "waiting") retry.resolve();
    });
    lobby.status.subscribe(() => {
      if (lobby.status.getSnapshot().phase === "ended") complete.resolve();
    });
    lobby.on(({ count }) => counts.push(count));
    await retry.promise;
    time.clock.advance(0);
    await complete.promise;
    expect(tokens).toEqual(["expired", "member"]);
    expect(counts).toEqual([5, 6]);
    expect(time.errors).toMatchObject([
      { source: "feed", code: "transport" },
      { source: "feed", event: "room", code: "decode", cause: [{ path: ["count"] }] },
    ]);
  } finally {
    live.end();
    await server.stop(true);
  }
  expect(time.clock.pending()).toBe(0);
});

test("the server can answer a heartbeat while the operation is still waiting for its first result", async () => {
  const wait = Promise.withResolvers<void>();
  const { server, url } = listen(wait.promise);
  const time = setup();
  const active = Promise.withResolvers<void>();
  const pong = Promise.withResolvers<void>();
  const done = Promise.withResolvers<void>();
  const feed = graphql(
    url,
    { room },
    {
      heartbeatMs: 10,
      answerTimeoutMs: 5,
      connectionParams: () => ({ token: "member" }),
      make(url, protocols) {
        const socket = new WebSocket(url, protocols);
        socket.addEventListener("message", ({ data }) => {
          if (data === '{"type":"pong"}') pong.resolve();
        });
        return socket;
      },
    },
  );
  const live = createClient({ feed }, time);
  try {
    const hall = live.events.feed.room("hall");
    hall.status.subscribe(() => {
      const { phase } = hall.status.getSnapshot();
      if (phase === "active") active.resolve();
      if (phase === "ended") done.resolve();
    });
    const seen: number[] = [];
    hall.on(({ count }) => seen.push(count));
    await active.promise;
    time.clock.advance(10);
    await pong.promise;
    time.clock.advance(5);
    expect(live.status.feed.getSnapshot().phase).toBe("open");
    expect(seen).toEqual([]);
    wait.resolve();
    await done.promise;
    expect(seen).toEqual([4, 5]);
    expect(time.errors).toEqual([]);
  } finally {
    wait.resolve();
    live.end();
    await server.stop(true);
  }
  expect(time.clock.pending()).toBe(0);
});

test("the official server can refuse a login before it receives a subscription", async () => {
  const { server, url, tokens } = listen();
  const time = setup();
  const denied = Promise.withResolvers<void>();
  const feed = graphql(url, { room }, { connectionParams: () => ({ token: "revoked" }) });
  const live = createClient({ feed }, time);
  try {
    live.status.feed.subscribe(() => {
      if (live.status.feed.getSnapshot().phase === "refused") denied.resolve();
    });
    const hall = live.events.feed.room("hall");
    hall.on(() => {});
    await denied.promise;
    time.clock.advance(60000);
    expect(tokens).toEqual(["revoked"]);
    expect(hall.status.getSnapshot().phase).toBe("refused");
    expect(live.status.feed.getSnapshot().ready).toBe(0);
    expect(time.errors).toHaveLength(1);
    expect(time.errors[0]?.event).toBeUndefined();
  } finally {
    live.end();
    await server.stop(true);
  }
  expect(time.clock.pending()).toBe(0);
});
