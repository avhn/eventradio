import { expect, test } from "bun:test";
import { createClient, keyed, latest } from "eventradio";
import { phoenix } from "eventradio/phoenix";
import { readRoom } from "../examples/recipes/phoenix.js";
import { setup } from "./helper.js";
import { network } from "./wire.js";

const url = "wss://example.org/socket/websocket?vsn=2.0.0";

function rooms() {
  const time = setup();
  const { make, sockets } = network();
  const feed = phoenix(
    url,
    { count: keyed(latest(Number), (name: string) => `room:${name}`) },
    {
      make,
      params: () => ({ limit: 5 }),
      keepMs: 0,
      answerTimeoutMs: 100,
    },
  );
  const live = createClient({ feed }, time);
  const a = live.events.feed.count("A");
  const b = live.events.feed.count("B");
  const seen: number[] = [];
  const off = a.on((n) => seen.push(n));
  b.on((n) => seen.push(n));
  const socket = sockets[0]!;
  socket.open();
  return { ...time, live, a, b, seen, off, sockets, socket, status: live.status.feed.getSnapshot };
}

const ok = { status: "ok", response: {} };
const reply = (topic: string, id: string, body: unknown = ok) =>
  JSON.stringify([id, id, topic, "phx_reply", body]);

test("a reply needs the right topic, join ref and message ref, even after leaving and joining again", () => {
  const { socket, a, off, seen, errors, live, clock } = rooms();
  expect(socket.sent).toEqual([
    '["1","1","room:A","phx_join",{"limit":5}]',
    '["2","2","room:B","phx_join",{"limit":5}]',
  ]);
  for (const [join, ref] of [
    ["1", "2"],
    ["2", "1"],
    ["2", "2"],
    [null, "1"],
  ]) {
    socket.message(JSON.stringify([join, ref, "room:A", "phx_reply", ok]));
  }
  expect(a.status.getSnapshot().phase).toBe("joining");
  socket.message(reply("room:A", "1"));
  socket.message('[null,null,"room:A","count",1]');
  socket.message('[null,null,"room:A","unknown",2]');
  socket.message('[null,null,"room:C","count",3]');
  off();
  expect(socket.sent[2]).toMatch(/^\["1","(?!1")[^"]+","room:A","phx_leave",\{\}\]$/);
  a.on((n) => seen.push(n));
  socket.message(reply("room:A", "1"));
  expect(a.status.getSnapshot().phase).toBe("joining");
  socket.message(reply("room:A", "3"));
  socket.message('["1","1","room:A","phx_close",{}]');
  socket.message('["1",null,"room:A","count",4]');
  socket.message('["3",null,"room:A","count",5]');
  expect(seen).toEqual([1, 5]);
  expect(errors).toEqual([]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a crash backs off just its topic, including a second crash before the rejoin succeeds", () => {
  const { socket, sockets, clock, a, b, seen, status, live } = rooms();
  socket.message(reply("room:A", "1"));
  socket.message(reply("room:B", "2"));
  socket.message('["1",null,"room:A","count",1]');
  socket.message('["1","1","room:A","phx_error",{}]');
  expect(a.status.getSnapshot()).toMatchObject({ phase: "waiting", freshness: "stale", losses: 1 });
  socket.message('[null,null,"room:B","count",2]');
  clock.advance(124);
  expect(socket.sent).toHaveLength(2);
  clock.advance(1);
  expect(socket.sent[2]).toBe('["3","3","room:A","phx_join",{"limit":5}]');
  socket.message('["3","3","room:A","phx_error",{}]');
  clock.advance(249);
  expect(socket.sent).toHaveLength(3);
  clock.advance(1);
  socket.message(reply("room:A", "4"));
  socket.message('["4",null,"room:A","count",3]');
  socket.message('["4","4","room:A","phx_close",{}]');
  clock.advance(1000);
  expect(a.status.getSnapshot().phase).toBe("ended");
  expect(a.value.getSnapshot()).toBeUndefined();
  expect(socket.sent).toHaveLength(4);
  expect(sockets).toHaveLength(1);
  expect(status()).toMatchObject({ phase: "open", failures: 0 });
  expect(b.status.getSnapshot().freshness).toBe("current");
  expect(seen).toEqual([1, 2, 3]);
  live.end();
});

test("one shared join outlives its first event and refuses only its topic, not the login", () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = phoenix(url, { line: keyed(String), count: keyed(Number) }, { make, keepMs: 0 });
  const live = createClient({ feed }, time);
  const { line, count } = live.events.feed;
  const stop = line("room:A").on(() => {});
  const a = count("room:A");
  const b = line("room:B");
  const off = a.on(() => {});
  b.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  stop();
  expect(socket.sent).toHaveLength(2);
  socket.message(reply("room:A", "1"));
  socket.message(reply("room:B", "3", { status: "error", response: { reason: "unauthorized" } }));
  socket.message('[null,null,"room:A","count",11]');
  expect(a.value.getSnapshot()).toBe(11);
  expect(b.status.getSnapshot().phase).toBe("refused");
  expect(time.errors).toMatchObject([
    { source: "feed", event: "line", code: "refused", cause: { reason: "unauthorized" } },
  ]);
  line("room:A").on(() => {})();
  expect(socket.sent).toHaveLength(2);
  off();
  expect(socket.sent[2]).toBe('["1","l1","room:A","phx_leave",{}]');
  live.end();
});

test("a failed parameter lookup retries only that topic and reads its parameters again", () => {
  const time = setup();
  const { make, sockets } = network();
  const cause = new Error("No room ticket yet.");
  let ready = false;
  const feed = phoenix(
    url,
    { line: keyed(String) },
    {
      make,
      params(topic) {
        if (topic === "room:A" && !ready) throw cause;
        return { ticket: topic };
      },
    },
  );
  const live = createClient({ feed }, time);
  const a = live.events.feed.line("room:A");
  const b = live.events.feed.line("room:B");
  a.on(() => {});
  b.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  expect(time.errors).toMatchObject([{ source: "feed", event: "line", code: "loss", cause }]);
  socket.message(reply("room:B", "2"));
  socket.message('[null,null,"room:B","line","hello"]');
  expect(b.value.getSnapshot()).toBe("hello");
  ready = true;
  time.clock.advance(124);
  expect(socket.sent).toHaveLength(1);
  time.clock.advance(1);
  expect(socket.sent[1]).toBe('["3","3","room:A","phx_join",{"ticket":"room:A"}]');
  socket.message(reply("room:A", "3"));
  expect(a.status.getSnapshot().phase).toBe("active");
  expect(sockets).toHaveLength(1);
  live.end();
});

test("a server heartbeat is answered but only the latest client heartbeat reply counts", () => {
  const { socket, clock, status, errors, live } = rooms();
  socket.message(reply("room:A", "1"));
  socket.message(reply("room:B", "2"));
  clock.advance(25000);
  expect(socket.sent[2]).toBe('[null,"h1","phoenix","heartbeat",{}]');
  const pong = JSON.stringify([null, "h1", "phoenix", "phx_reply", ok]);
  socket.message(pong);
  clock.advance(25000);
  expect(socket.sent[3]).toBe('[null,"h2","phoenix","heartbeat",{}]');
  socket.message('[null,"s1","phoenix","heartbeat",{}]');
  expect(socket.sent[4]).toBe(JSON.stringify([null, "s1", "phoenix", "phx_reply", ok]));
  socket.message(pong);
  socket.message(JSON.stringify(["h2", "h2", "phoenix", "phx_reply", ok]));
  socket.message('[null,"h2","phoenix","phx_reply",{"status":"error","response":{}}]');
  socket.message('[null,null,"room:B","count",10]');
  clock.advance(100);
  expect(status().phase).toBe("waiting");
  expect(errors).toMatchObject([{ code: "timeout" }]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("an overdue reply cannot keep the socket alive while the heartbeat timer is suspended", () => {
  const { socket, clock, status, live } = rooms();
  socket.message(reply("room:A", "1"));
  socket.message(reply("room:B", "2"));
  clock.advance(25000);
  clock.jump(100);
  socket.message(JSON.stringify([null, "h1", "phoenix", "phx_reply", ok]));
  expect(status().phase).toBe("waiting");
  live.end();
  expect(clock.pending()).toBe(0);
});

test("duplicate replies cannot schedule a second heartbeat or keep a retired session running", () => {
  const { socket, clock, live } = rooms();
  socket.message(reply("room:A", "1"));
  socket.message(reply("room:B", "2"));
  clock.advance(25000);
  const pong = JSON.stringify([null, "h1", "phoenix", "phx_reply", ok]);
  socket.message(pong);
  socket.message(pong);
  clock.advance(25000);
  expect(socket.sent).toHaveLength(4);
  socket.message(JSON.stringify([null, "h2", "phoenix", "phx_reply", ok]));
  live.end();
  expect(clock.pending()).toBe(0);
});

// Neither protocol reserves application close codes. Even 1000 can come from a proxy.
for (const code of [
  1000, 1001, 1002, 1003, 1005, 1006, 1007, 1008, 1009, 1010, 1011, 1012, 1013, 1014, 1015,
]) {
  test(`a remote ${code} close retries all topics after backoff with new refs`, () => {
    const { clock, socket, sockets, status, live, seen } = rooms();
    socket.message(reply("room:A", "1"));
    socket.message(reply("room:B", "2"));
    const late = socket.listeners.get("message")!;
    socket.drop(code);
    expect(status()).toMatchObject({ phase: "waiting", failures: 1, retryAt: 125 });
    clock.advance(125);
    const next = sockets[1]!;
    next.open();
    expect(next.sent).toEqual([
      '["3","3","room:A","phx_join",{"limit":5}]',
      '["4","4","room:B","phx_join",{"limit":5}]',
    ]);
    next.message(reply("room:A", "3"));
    next.message(reply("room:B", "4"));
    late({ data: '[null,null,"room:A","count",1]' });
    next.message('[null,null,"room:B","count",2]');
    expect(seen).toEqual([2]);
    live.end();
    expect(clock.pending()).toBe(0);
  });
}

test("a login refusal is permanent for the whole connection", () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = phoenix(() => "refused", { line: String, count: Number }, { make });
  const live = createClient({ feed }, time);
  live.events.feed.line.on(() => {});
  time.clock.advance(60000);
  expect(live.status.feed.getSnapshot().phase).toBe("refused");
  expect(live.events.feed.count.status.getSnapshot().phase).toBe("refused");
  expect(sockets).toHaveLength(0);
  live.end();
});

test("a login write failure retires the attempt before it can send a join or arm a heartbeat", () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = phoenix(() => ({ url, login: "hello" }), { line: String }, { make });
  const live = createClient({ feed }, time);
  live.events.feed.line.on(() => {});
  const socket = sockets[0]!;
  const cause = new Error("Write failed.");
  socket.send = () => {
    throw cause;
  };
  socket.open();
  expect(time.errors).toMatchObject([{ code: "transport", cause }]);
  expect(live.status.feed.getSnapshot()).toMatchObject({ ready: 0, phase: "waiting" });
  expect(socket.listeners.size).toBe(0);
  time.clock.advance(125);
  sockets[1]!.open();
  expect(sockets[1]!.sent).toEqual(["hello", '["1","1","line","phx_join",{}]']);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a Realtime expiry during join or later asks for fresh credentials and backs off repeated failures", () => {
  const { make, sockets } = network();
  const time = setup();
  const reads: boolean[] = [];
  const topic = "realtime:private";
  const feed = phoenix(
    ({ refresh }) => {
      reads.push(refresh);
      return {
        url,
        protocols: [
          "phoenix",
          `base64url.bearer.phx.${btoa(`user${reads.length}`).replaceAll("=", "")}`,
        ],
      };
    },
    { broadcast: Object },
    {
      make,
      topic,
      params: () => ({ config: { private: true }, access_token: `user${reads.length}` }),
    },
  );
  const live = createClient({ feed }, time);
  live.events.feed.broadcast.on(() => {});
  const one = sockets[0]!;
  one.open();
  one.message(
    reply(topic, "1", {
      status: "error",
      response: { reason: "InvalidJWTExpiration: Token has expired 300 seconds ago" },
    }),
  );
  time.clock.advance(0);
  const two = sockets[1]!;
  two.open();
  expect(reads).toEqual([false, true]);
  expect(two.protocols).not.toEqual(one.protocols);
  expect(two.sent[0]).toContain('"access_token":"user2"');
  two.message(reply(topic, "2"));
  two.message(
    '[null,null,"realtime:private","system",{"extension":"system","status":"error","message":"Token has expired"}]',
  );
  time.clock.advance(249);
  expect(reads).toHaveLength(2);
  time.clock.advance(1);
  expect(reads).toEqual([false, true, true]);
  live.end();
});

test("Realtime rate limits retry one join, while an invalid token latches its refusal", () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = phoenix(url, { broadcast: keyed(Object) }, { make });
  const live = createClient({ feed }, time);
  const a = live.events.feed.broadcast("realtime:A");
  const b = live.events.feed.broadcast("realtime:B");
  a.on(() => {});
  b.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(
    reply("realtime:A", "1", {
      status: "error",
      response: { reason: "ChannelRateLimitReached: Too many channels" },
    }),
  );
  socket.message(
    reply("realtime:B", "2", {
      status: "error",
      response: { reason: "MalformedJWT: Invalid JWT" },
    }),
  );
  time.clock.advance(125);
  expect(socket.sent[2]).toBe('["3","3","realtime:A","phx_join",{}]');
  expect(b.status.getSnapshot().phase).toBe("refused");
  expect(live.status.feed.getSnapshot().phase).toBe("open");
  live.end();
});

test("a Realtime permission revocation clears protected values without retrying or closing other topics", () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = phoenix(url, { broadcast: keyed(Object), presence_state: keyed(Object) }, { make });
  const live = createClient({ feed }, time);
  const a = live.events.feed.broadcast("realtime:A");
  const roster = live.events.feed.presence_state("realtime:A");
  const b = live.events.feed.broadcast("realtime:B");
  for (const channel of [a, roster, b]) channel.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(reply("realtime:A", "1"));
  socket.message(reply("realtime:B", "3"));
  const line = { type: "broadcast", event: "line", payload: "hello" };
  socket.message(JSON.stringify([null, null, "realtime:A", "broadcast", line]));
  socket.message(
    '[null,null,"realtime:A","presence_state",{"reader":{"metas":[{"phx_ref":"1"}]}}]',
  );
  expect(a.value.getSnapshot()).toEqual(line);
  expect(roster.value.getSnapshot()).toBeDefined();
  const denied = {
    extension: "system",
    status: "error",
    message: "You no longer have permission to read from this Channel topic: A",
    channel: "A",
  };
  socket.message(JSON.stringify(["1", null, "realtime:A", "system", denied]));
  socket.message('["1","1","realtime:A","phx_close",{}]');
  time.clock.advance(1000);
  for (const channel of [a, roster]) {
    expect(channel.status.getSnapshot().phase).toBe("refused");
    expect(channel.value.getSnapshot()).toBeUndefined();
  }
  socket.message(JSON.stringify([null, null, "realtime:B", "broadcast", line]));
  expect(b.value.getSnapshot()).toEqual(line);
  expect(socket.sent).toHaveLength(2);
  live.end();
});

test("an unsolicited Realtime subscription cannot authorize changes for an unrequested filter", () => {
  const time = setup();
  const { make, sockets } = network();
  const topic = "realtime:notes";
  const feed = phoenix(url, { postgres_changes: Object }, { make, topic });
  const live = createClient({ feed }, time);
  const changes = live.events.feed.postgres_changes;
  changes.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(
    reply(topic, "1", {
      status: "ok",
      response: { postgres_changes: [{ event: "*", id: 7 }] },
    }),
  );
  socket.message('[null,null,"realtime:notes","postgres_changes",{"ids":[7],"data":{}}]');
  expect(changes.value.getSnapshot()).toBeUndefined();
  expect(changes.status.getSnapshot().phase).toBe("waiting");
  expect(socket.sent[1]).toBe('["1","l1","realtime:notes","phx_leave",{}]');
  live.end();
});

test("only acknowledged changes and matching pushes are delivered, with text or binary broadcasts", () => {
  const { make, sockets } = network();
  const time = setup();
  const topic = "realtime:A";
  const filter = { schema: "public", table: "lines", event: "*" };
  const feed = phoenix(
    url,
    { broadcast: Object, postgres_changes: Object },
    { make, topic, params: () => ({ config: { postgres_changes: [filter] } }) },
  );
  const live = createClient({ feed }, time);
  const seen: unknown[] = [];
  live.events.feed.broadcast.on((v) => seen.push(v));
  live.events.feed.postgres_changes.on((v) => seen.push(v));
  const socket = sockets[0]!;
  socket.open();
  socket.message(
    reply(topic, "1", { status: "ok", response: { postgres_changes: [{ ...filter, id: 2 }] } }),
  );
  const data = { type: "DELETE", old_record: { id: 1 } };
  socket.message(JSON.stringify([null, null, topic, "postgres_changes", { ids: [2], data }]));
  const broadcast = { type: "broadcast", event: "line", payload: { text: "hey" } };
  socket.message(JSON.stringify([null, null, topic, "broadcast", broadcast]));
  socket.message(
    new Uint8Array([4, 10, 2, 0, 0, ...new TextEncoder().encode("realtime:Aé"), 10, 11]).buffer,
  );
  expect(seen).toEqual([
    { ids: [2], data },
    broadcast,
    { type: "broadcast", event: "é", payload: new Uint8Array([10, 11]).buffer },
  ]);
  live.end();
});

test("a Realtime binary broadcast cannot supply a native Phoenix event", () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = phoenix(url, { broadcast: Object }, { topic: "room:A", make });
  const live = createClient({ feed }, time);
  const seen: unknown[] = [];
  live.events.feed.broadcast.on((value) => seen.push(value));
  const socket = sockets[0]!;
  socket.open();
  socket.message(reply("room:A", "1"));
  socket.message(
    new Uint8Array([4, 6, 4, 0, 1, ...new TextEncoder().encode('room:Anote{"id":1}')]).buffer,
  );
  expect(seen).toEqual([]);
  live.end();
});

test("a binary push and reply have byte lengths, a join ref and different headers", () => {
  const { socket, seen, live } = rooms();
  const bytes = (header: number[], fields: string) =>
    new Uint8Array([...header, ...new TextEncoder().encode(fields)]).buffer;
  socket.message(bytes([1, 1, 1, 6, 2], "11room:Aok"));
  socket.message(bytes([0, 1, 6, 5], "2room:Acount"));
  socket.message(bytes([0, 1, 6, 5], "1room:Acount"));
  expect(seen).toHaveLength(1);
  live.end();
});

for (const [name, frame] of Object.entries({
  json: "{",
  tuple: "{}",
  ref: '[[],"1","room:A","phx_reply",{}]',
  length: '[null,null,"room:A","count",1,2]',
  topic: '[null,null,[],"count",12]',
  event: '[null,null,"room:A",{},0]',
  reply: '["1","1","room:A","phx_reply",{"status":"ok"}]',
  close: '["1","1","room:A","phx_close",null]',
  heartbeat: '[null,"s1","phoenix","heartbeat",false]',
  short: new Uint8Array([0, 1, 6, 5, 1]).buffer,
  encoding: new Uint8Array([4, 1, 1, 0, 2, 65, 66]).buffer,
  utf8: new Uint8Array([2, 1, 1, 255, 65]).buffer,
})) {
  test(`a malformed ${name} frame fails the attempt without delivering data`, () => {
    const { socket, status, errors, live, seen } = rooms();
    socket.message(frame);
    expect(status().phase).toBe("waiting");
    expect(seen).toEqual([]);
    expect(errors).toMatchObject([{ code: "decode" }]);
    live.end();
  });
}

test("the room recipe validates the payload and releases the socket", () => {
  const { make, sockets } = network();
  const lines: string[] = [];
  const stop = readRoom("lobby", (line) => lines.push(line), { make });
  const socket = sockets[0]!;
  socket.open();
  expect(socket.sent[0]).toBe('["1","1","room:lobby","phx_join",{}]');
  socket.message(reply("room:lobby", "1"));
  socket.message('[null,null,"room:lobby","message",{"text":"hello"}]');
  expect(lines).toEqual(["hello"]);
  stop();
  expect(socket.closes).toBe(1);
});

function realtime() {
  const time = setup();
  const { make, sockets } = network();
  const topic = "realtime:notes";
  const filter = { event: "*", schema: "public", table: "notes" };
  const feed = phoenix(
    url,
    { postgres_changes: Object, broadcast: Object, system: Object },
    {
      make,
      topic,
      params: () => ({ config: { postgres_changes: [filter] } }),
    },
  );
  const live = createClient({ feed }, time);
  const { postgres_changes: notes, broadcast, system } = live.events.feed;
  for (const channel of [notes, broadcast, system]) channel.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  function confirm(ref: string, table = "notes") {
    socket.message(
      reply(topic, ref, {
        status: "ok",
        response: { postgres_changes: [{ ...filter, table, id: 2 }] },
      }),
    );
  }
  function change(ids: unknown[]) {
    socket.message(
      JSON.stringify([null, null, topic, "postgres_changes", { ids, data: { type: "UPDATE" } }]),
    );
  }
  return { ...time, socket, live, notes, broadcast, system, confirm, change };
}

test("a database outage marks changes stale but leaves broadcasts and system messages flowing", () => {
  const { socket, live, notes, broadcast, system, confirm, change, errors } = realtime();
  confirm("1");
  const outage = {
    extension: "postgres_changes",
    status: "error",
    message: "Database unavailable",
  };
  socket.message(JSON.stringify(["1", null, "realtime:notes", "system", outage]));
  expect(system.value.getSnapshot()).toEqual(outage);
  expect(notes.status.getSnapshot()).toMatchObject({
    phase: "active",
    freshness: "stale",
    losses: 1,
  });
  expect(errors).toMatchObject([{ event: "postgres_changes" }]);
  socket.message(
    '[null,null,"realtime:notes","broadcast",{"type":"broadcast","event":"line","payload":5}]',
  );
  expect(broadcast.value.getSnapshot()).toMatchObject({ payload: 5 });
  change([2]);
  expect(notes.value.getSnapshot()).toMatchObject({ ids: [2] });
  expect(socket.sent).toHaveLength(1);
  live.end();
});

test("a malformed broadcast envelope is not forwarded to the application", () => {
  const { socket, live, broadcast, confirm, errors } = realtime();
  confirm("1");
  socket.message(
    '[null,null,"realtime:notes","broadcast",{"type":"broadcast","event":[],"payload":1}]',
  );
  expect(broadcast.value.getSnapshot()).toBeUndefined();
  expect(errors).toMatchObject([{ code: "decode" }]);
  live.end();
});

test("an error on a retired join or an unknown extension cannot refresh the current login", () => {
  const { socket, live, confirm, clock, notes } = realtime();
  confirm("1");
  socket.message('["1","1","realtime:notes","phx_error",{}]');
  clock.advance(125);
  confirm("4");
  socket.message(
    '["1",null,"realtime:notes","system",{"extension":"system","status":"error","message":"Token has expired"}]',
  );
  socket.message(
    '["4",null,"realtime:notes","system",{"extension":"unknown","status":"error","message":"Token has expired"}]',
  );
  expect(notes.status.getSnapshot().phase).toBe("active");
  expect(live.status.feed.getSnapshot()).toMatchObject({ phase: "open", failures: 0 });
  live.end();
});

for (const mismatch of ["filter", "ids", "partial"]) {
  test(`a Postgres ${mismatch} mismatch releases the invalid subscription and rejoins with backoff`, () => {
    const { socket, live, notes, confirm, change, clock } = realtime();
    confirm("1", mismatch === "filter" ? "wrong" : "notes");
    change(mismatch === "filter" ? [2] : mismatch === "partial" ? [2, 3] : [3]);
    expect(notes.value.getSnapshot()).toBeUndefined();
    expect(notes.status.getSnapshot()).toMatchObject({ phase: "waiting", freshness: "stale" });
    expect(socket.sent[1]).toBe('["1","l1","realtime:notes","phx_leave",{}]');
    clock.advance(124);
    expect(socket.sent).toHaveLength(2);
    clock.advance(1);
    expect(socket.sent[2]).toContain('["4","4","realtime:notes","phx_join",');
    confirm("4");
    change([2]);
    expect(notes.value.getSnapshot()).toMatchObject({ ids: [2] });
    live.end();
  });
}

test("a Realtime rate warning and the close following it are one loss, not a clean end", () => {
  const { socket, live, notes, confirm, clock } = realtime();
  confirm("1");
  socket.message(
    '["1",null,"realtime:notes","system",{"extension":"system","status":"error","message":"Too many messages per second"}]',
  );
  socket.message('["1","1","realtime:notes","phx_close",{}]');
  expect(notes.status.getSnapshot()).toMatchObject({ phase: "waiting", losses: 1 });
  clock.advance(125);
  expect(socket.sent[1]).toContain('["4","4","realtime:notes","phx_join",');
  live.end();
});

test("a server-requested Realtime disconnect replaces the socket after backoff", () => {
  const { socket, live, notes, confirm, clock } = realtime();
  confirm("1");
  socket.message(
    '["1",null,"realtime:notes","system",{"extension":"system","status":"error","message":"Server requested disconnect"}]',
  );
  expect(live.status.feed.getSnapshot()).toMatchObject({ phase: "waiting", retryAt: 125 });
  expect(socket.closes).toBe(1);
  expect(notes.status.getSnapshot().freshness).toBe("stale");
  clock.advance(125);
  expect(live.status.feed.getSnapshot().phase).toBe("connecting");
  live.end();
});

test("a topic that is stopped by its own warning still passes on the server's disconnect", () => {
  const { make, sockets } = network();
  const time = setup();
  const feed = phoenix(url, { system: keyed((raw) => raw) }, { make, keepMs: 0 });
  const live = createClient({ feed }, time);
  const { system } = live.events.feed;
  const stop = system("realtime:a").on(() => stop());
  system("realtime:b").on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(reply("realtime:a", "1"));
  socket.message(reply("realtime:b", "2"));
  socket.message(
    '["1",null,"realtime:a","system",{"extension":"system","status":"error","message":"Server requested disconnect"}]',
  );
  expect(live.status.feed.getSnapshot()).toMatchObject({ phase: "waiting", retryAt: 125 });
  expect(socket.closes).toBe(1);
  live.end();
});

test("a bare control without its join ref cannot stop a replacement topic", () => {
  const { socket, a, live, errors } = rooms();
  socket.message(reply("room:A", "1"));
  socket.message('[null,null,"room:A","phx_close",{}]');
  socket.message('[null,"1","room:A","phx_error",{}]');
  socket.message('["1","9","room:A","phx_error",{}]');
  expect(a.status.getSnapshot().phase).toBe("active");
  expect(errors).toEqual([]);
  live.end();
});

test("Phoenix retries a busy join but not an unmatched topic, even if it has no join ref", () => {
  const { socket, a, b, clock, live } = rooms();
  socket.message(
    reply("room:A", "1", { status: "error", response: { reason: "too many channels joined" } }),
  );
  socket.message(
    '[null,"2","room:B","phx_reply",{"status":"error","response":{"reason":"unmatched topic"}}]',
  );
  expect(b.status.getSnapshot().phase).toBe("refused");
  expect(a.status.getSnapshot().phase).toBe("waiting");
  clock.advance(125);
  expect(socket.sent[2]).toContain('["3","3","room:A","phx_join"');
  live.end();
});

for (const ref of [null, "1"])
  test(`an event with join ref ${ref} before its reply is a loss only for that topic`, () => {
    const { socket, a, b, seen, clock, live } = rooms();
    socket.message(reply("room:B", "2"));
    socket.message(JSON.stringify([ref, null, "room:A", "count", 1]));
    socket.message(reply("room:A", "1"));
    socket.message('[null,null,"room:B","count",2]');
    expect(a.status.getSnapshot()).toMatchObject({
      phase: "waiting",
      freshness: "stale",
      losses: 1,
    });
    expect(b.status.getSnapshot().phase).toBe("active");
    expect(seen).toEqual([2]);
    clock.advance(125);
    expect(socket.sent[3]).toContain('["3","3","room:A","phx_join"');
    live.end();
  });

test("a throwing join error classifier backs off just the rejected topic", () => {
  const time = setup();
  const { make, sockets } = network();
  const cause = new Error("Cannot read the answer.");
  const feed = phoenix(
    url,
    { line: keyed(String) },
    {
      make,
      joinError() {
        throw cause;
      },
    },
  );
  const live = createClient({ feed }, time);
  const b = live.events.feed.line("room:B");
  live.events.feed.line("room:A").on(() => {});
  b.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(reply("room:A", "1", { status: "error", response: {} }));
  socket.message(reply("room:B", "2"));
  expect(b.status.getSnapshot().phase).toBe("active");
  expect(time.errors).toMatchObject([{ event: "line", code: "loss", cause }]);
  time.clock.advance(125);
  expect(socket.sent[2]).toContain('["3","3","room:A","phx_join"');
  live.end();
});

test("a custom Phoenix join rejection can refresh the login, and a classified close stops the source", () => {
  const { make, sockets } = network();
  const time = setup();
  const reads: boolean[] = [];
  const feed = phoenix(
    ({ refresh }) => {
      reads.push(refresh);
      return { url };
    },
    { message: String },
    {
      make,
      topic: "room:A",
      joinError: (response, topic) =>
        topic === "room:A" && response === "expired" ? "refresh" : "retry",
      close: (code) => (code === 4403 ? "refused" : "retry"),
    },
  );
  const live = createClient({ feed }, time);
  live.events.feed.message.on(() => {});
  sockets[0]!.open();
  sockets[0]!.message(reply("room:A", "1", { status: "error", response: "expired" }));
  time.clock.advance(0);
  expect(reads).toEqual([false, true]);
  sockets[1]!.drop(4403);
  time.clock.advance(60000);
  expect(live.status.feed.getSnapshot().phase).toBe("refused");
  expect(sockets).toHaveLength(2);
  live.end();
});

test("the size limit applies before any binary or JSON decoding", () => {
  const { socket, live, errors } = rooms();
  socket.message(new ArrayBuffer(262145));
  expect(errors).toMatchObject([{ code: "overflow" }]);
  live.end();
});

test("a custom heartbeat interval applies again after each matching reply", () => {
  const time = setup();
  const { make, sockets } = network();
  const feed = phoenix(
    url,
    { count: Number },
    { make, heartbeatIntervalMs: 500, answerTimeoutMs: 100 },
  );
  const live = createClient({ feed }, time);
  live.events.feed.count.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(reply("count", "1"));
  time.clock.advance(499);
  expect(socket.sent).toHaveLength(1);
  time.clock.advance(1);
  expect(socket.sent[1]).toBe('[null,"h1","phoenix","heartbeat",{}]');
  socket.message(JSON.stringify([null, "h1", "phoenix", "phx_reply", ok]));
  time.clock.advance(500);
  expect(socket.sent[2]).toBe('[null,"h2","phoenix","heartbeat",{}]');
  time.clock.advance(100);
  expect(time.errors).toMatchObject([{ code: "timeout" }]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a fractional Phoenix heartbeat waits for its answer", () => {
  const time = setup();
  time.clock.jump(0.5);
  const { make, sockets } = network();
  const feed = phoenix(url, { count: keyed(Number) }, { make, heartbeatMs: 20 });
  const live = createClient({ feed }, time);
  live.events.feed.count("A").on(() => {});
  sockets[0]!.open();
  time.clock.advance(20);
  expect(sockets[0]!.sent.at(-1)).toContain("heartbeat");
  expect(live.status.feed.getSnapshot().phase).toBe("open");
  live.end();
});
