import { REALTIME_SUBSCRIBE_STATES, RealtimeClient } from "@supabase/realtime-js";
import { expect, test } from "bun:test";
import { createClient, keyed } from "eventradio";
import { phoenix } from "eventradio/phoenix";
import { Socket } from "phoenix";
import { setup } from "./helper.js";

const filter = { event: "INSERT", schema: "public", table: "notes" } as const;
const config = {
  broadcast: { ack: false, self: false },
  presence: { key: "", enabled: false },
  private: true,
  postgres_changes: [filter],
};
const record = { text: "hello" };
const insert = {
  ids: [42],
  data: {
    ...filter,
    type: "INSERT",
    commit_timestamp: "2025-07-01T12:00:00Z",
    columns: [{ name: "text", type: "text" }],
    record,
    errors: null,
  },
};

// The server half of Phoenix.Socket.V2.JSONSerializer and the Realtime protocol guide.
// Run each exchange first with the official client, then with the same server and eventradio.
function listen() {
  const joins: unknown[] = [];
  const beats: unknown[] = [];
  const logins: string[][] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, server) {
      const url = new URL(request.url);
      if (url.pathname !== "/socket/websocket" || url.searchParams.get("vsn") !== "2.0.0")
        return new Response(null, { status: 400 });
      const protocols = request.headers.get("sec-websocket-protocol");
      if (protocols) logins.push(protocols.split(/,\s*/));
      const headers = protocols ? { "Sec-WebSocket-Protocol": "phoenix" } : {};
      if (!server.upgrade(request, { headers })) return new Response(null, { status: 400 });
    },
    websocket: {
      message(socket, message) {
        const [join, ref, topic, event, params] = JSON.parse(String(message)) as unknown[];
        function reply(response: object, status = "ok") {
          socket.send(JSON.stringify([join, ref, topic, "phx_reply", { status, response }]));
        }
        if (event === "heartbeat") {
          beats.push([join, topic, params]);
          reply({});
          socket.send('[null,null,"room:A","line",{"text":"after heartbeat"}]');
        }
        if (event === "phx_leave") reply({});
        if (event !== "phx_join") return;
        if (typeof ref !== "string" || ref !== join) return socket.close(1002);
        joins.push([topic, params]);
        if (topic === "room:A") {
          reply({});
          socket.send(JSON.stringify([join, null, topic, "line", record]));
          socket.send(new Uint8Array([2, 6, 5, ...new TextEncoder().encode("room:Abytes"), 7]));
        } else if (topic === "room:denied") {
          reply({ reason: "unauthorized" }, "error");
        } else if (topic === "realtime:notes") {
          reply({ postgres_changes: [{ ...filter, id: 42 }] });
          const deletion = {
            ids: insert.ids,
            data: { ...insert.data, type: "DELETE", old_record: record },
          };
          socket.send(JSON.stringify([null, null, topic, "postgres_changes", deletion]));
          socket.send(JSON.stringify([null, null, topic, "postgres_changes", insert]));
          const body = new TextEncoder().encode('realtime:notesline{"id":5}{"text":"hello"}');
          socket.send(new Uint8Array([4, 14, 4, 8, 1, ...body]));
        }
      },
    },
  });
  const base = `ws://127.0.0.1:${server.port}/socket`;
  return { base, url: `${base}/websocket?vsn=2.0.0`, server, joins, beats, logins };
}

test("the Phoenix client and this source share the same join, push, binary broadcast and heartbeat exchange", async () => {
  const { base, url, server, joins, beats, logins } = listen();
  const params = { limit: 1 };
  const protocols = ["phoenix", "base64url.bearer.phx.c2FtcGxl"];
  const peer = new Socket(base, { transport: WebSocket, authToken: "sample" });
  const time = setup();
  const live = createClient(
    {
      chat: phoenix(
        () => ({ url, protocols }),
        { line: Object, bytes: Object },
        { topic: "room:A", params: () => params },
      ),
    },
    time,
  );
  try {
    const first = Promise.withResolvers<unknown>();
    const second = Promise.withResolvers<unknown>();
    const pong = Promise.withResolvers<void>();
    const channel = peer.channel("room:A", params);
    channel.on("line", first.resolve);
    channel.on("bytes", second.resolve);
    channel.join().receive("error", first.reject);
    peer.connect();
    expect(await first.promise).toEqual(record);
    expect(await second.promise).toEqual(new Uint8Array([7]).buffer);
    expect(peer.ping(() => pong.resolve())).toBe(true);
    await pong.promise;
    const line = Promise.withResolvers<unknown>();
    const bytes = Promise.withResolvers<unknown>();
    live.events.chat.line.on(line.resolve);
    live.events.chat.bytes.on(bytes.resolve);
    expect(await line.promise).toEqual(record);
    expect(await bytes.promise).toEqual(new Uint8Array([7]).buffer);
    expect(joins).toEqual([
      ["room:A", params],
      ["room:A", params],
    ]);
    expect(logins).toEqual([protocols, protocols]);
    const afterBeat = Promise.withResolvers<unknown>();
    live.events.chat.line.on(afterBeat.resolve);
    time.clock.advance(25000);
    expect(await afterBeat.promise).toEqual({ text: "after heartbeat" });
    time.clock.advance(10000);
    expect(beats).toEqual([
      [null, "phoenix", {}],
      [null, "phoenix", {}],
    ]);
    expect(time.errors).toEqual([]);
  } finally {
    live.end();
    await new Promise<void>((resolve) => peer.disconnect(resolve));
    await server.stop(true);
  }
});

test("a Phoenix join rejection carries the same reason and leaves another topic connected", async () => {
  const { base, url, server } = listen();
  const peer = new Socket(base, { transport: WebSocket });
  const denied = peer.channel("room:denied");
  const time = setup();
  const live = createClient({ chat: phoenix(url, { line: keyed(Object) }) }, time);
  try {
    const error = Promise.withResolvers<unknown>();
    const line = Promise.withResolvers<unknown>();
    denied.join().receive("error", error.resolve);
    const room = peer.channel("room:A");
    room.on("line", line.resolve);
    room.join().receive("error", line.reject);
    peer.connect();
    const reason = await error.promise;
    expect(reason).toEqual({ reason: "unauthorized" });
    expect(await line.promise).toEqual(record);

    const next = Promise.withResolvers<unknown>();
    const refused = live.events.chat.line("room:denied");
    refused.on(next.reject);
    live.events.chat.line("room:A").on(next.resolve);
    expect(await next.promise).toEqual(record);
    expect(refused.status.getSnapshot().phase).toBe("refused");
    expect(time.errors).toMatchObject([{ code: "refused", cause: reason }]);
    expect(live.status.chat.getSnapshot().phase).toBe("open");
  } finally {
    live.end();
    denied.leave();
    await new Promise<void>((resolve) => peer.disconnect(resolve));
    await server.stop(true);
  }
});

test("Realtime and this source receive one Postgres insert and a binary JSON broadcast on one private join", async () => {
  const { base, url, server, joins } = listen();
  const peer = new RealtimeClient(base, { params: { apikey: "public" }, vsn: "2.0.0" });
  const params = { config, access_token: "sample" };
  const time = setup();
  const post = Promise.withResolvers<unknown>();
  const live = createClient(
    {
      db: phoenix(
        url + "&apikey=public",
        { broadcast: Object, postgres_changes: Object },
        {
          topic: "realtime:notes",
          params: () => ({
            ...params,
            config: { ...config, postgres_changes: [filter, { ...filter }] },
          }),
        },
      ),
    },
    {
      clock: time.clock,
      onError(error) {
        time.onError(error);
        post.reject(error);
      },
    },
  );
  const broadcast = { event: "line", type: "broadcast", payload: record, meta: { id: 5 } };
  try {
    await peer.setAuth("sample");
    const fromDb = Promise.withResolvers<unknown>();
    const fromRoom = Promise.withResolvers<unknown>();
    peer
      .channel("notes", { config: { private: true } })
      .on("postgres_changes", filter, (value) => fromDb.resolve(value.new))
      .on("postgres_changes", { ...filter }, fromDb.reject)
      .on("broadcast", { event: "line" }, fromRoom.resolve)
      .subscribe((status, error) => {
        if (status === REALTIME_SUBSCRIBE_STATES.CHANNEL_ERROR) fromDb.reject(error);
      });
    expect(await fromDb.promise).toEqual(record);
    expect(await fromRoom.promise).toEqual(broadcast);
    const line = Promise.withResolvers<unknown>();
    live.events.db.postgres_changes.on(post.resolve);
    live.events.db.broadcast.on(line.resolve);
    expect(await post.promise).toEqual(insert);
    expect(await line.promise).toEqual(broadcast);
    expect(joins).toEqual([
      ["realtime:notes", params],
      ["realtime:notes", params],
    ]);
    expect(time.errors).toEqual([]);
  } finally {
    live.end();
    await peer.removeAllChannels();
    await server.stop(true);
  }
});
