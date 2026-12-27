import { expect, test } from "bun:test";
import { createClient, latest } from "eventradio";
import { phoenix } from "eventradio/phoenix";
import { setup } from "./helper.js";
import { network } from "./wire.js";

const topic = "realtime:notes";
const filter = { event: "INSERT", schema: "public", table: "notes" };
const row = { type: "INSERT", schema: "public", table: "notes" };

function changes(filters: object[] = [filter]) {
  const time = setup();
  const { make, sockets } = network();
  const feed = phoenix(
    "wss://example.org/socket/websocket?vsn=2.0.0",
    { postgres_changes: latest(Object) },
    { make, topic, params: () => ({ config: { private: true, postgres_changes: filters } }) },
  );
  const live = createClient({ feed }, time);
  const channel = live.events.feed.postgres_changes;
  const seen: unknown[] = [];
  channel.on((value) => seen.push(value));
  const socket = sockets[0]!;
  socket.open();
  function ack(...bindings: object[]) {
    const postgres_changes = bindings.map((item, index) => ({ ...item, id: index + 1 }));
    socket.message(
      JSON.stringify([
        "1",
        "1",
        topic,
        "phx_reply",
        { status: "ok", response: { postgres_changes } },
      ]),
    );
  }
  function push(data: object, ids = [1]) {
    socket.message(JSON.stringify([null, null, topic, "postgres_changes", { ids, data }]));
  }
  return { channel, seen, socket, push, ack, live };
}

test("a known id covers only its requested operation, schema and table", () => {
  const f = changes();
  f.ack(filter);
  f.push({ ...row, type: "DELETE" });
  f.push({ ...row, schema: "private" });
  f.push({ ...row, table: "archive" });
  f.push(row);
  expect(f.seen).toEqual([{ ids: [1], data: row }]);
  f.live.end();
});

test("a wildcard or one matching filter among several ids delivers a change once", () => {
  const all = { schema: "public", event: "*" };
  const f = changes([filter, all]);
  f.ack(filter, all);
  f.push({ ...row, type: "DELETE" }, [1, 2]);
  f.push({ ...row, table: "archive" }, [2]);
  f.push(row, [1, 2]);
  f.push({ ...row, schema: "private" }, [1, 2]);
  expect(f.seen).toHaveLength(3);
  f.live.end();
});

for (const echo of ["original", "changed", "other projection", "omitted projection"]) {
  test(`the reply (${echo}) is checked against the exact filters on the wire`, () => {
    const request = { ...filter, select: ["id"] };
    const f = changes([request]);
    if (echo !== "other projection") request.table = "archive";
    request.select[0] = "text";
    f.ack(
      echo === "changed"
        ? request
        : echo === "omitted projection"
          ? filter
          : { ...filter, select: [echo === "original" ? "id" : "text"] },
    );
    const accepted = echo === "original" || echo === "omitted projection";
    expect(f.channel.status.getSnapshot().phase).toBe(accepted ? "active" : "waiting");
    f.live.end();
  });
}

test("two confirmed filters with the same server id both cover their matching changes", () => {
  const update = { ...filter, event: "UPDATE" };
  const f = changes([filter, update]);
  const postgres_changes = [filter, update].map((item) => ({ ...item, id: 7 }));
  f.socket.message(
    JSON.stringify([
      "1",
      "1",
      topic,
      "phx_reply",
      { status: "ok", response: { postgres_changes } },
    ]),
  );
  f.push(row, [7]);
  f.push({ ...row, type: "UPDATE" }, [7, 7]);
  f.push({ ...row, type: "DELETE" }, [7]);
  expect(f.seen).toEqual([
    { ids: [7], data: row },
    { ids: [7, 7], data: { ...row, type: "UPDATE" } },
  ]);
  f.live.end();
});

test("the wire and reply use first occurrences without merging different select lists", () => {
  const first = { ...filter, select: ["id"] };
  const second = { ...filter, select: ["text"] };
  const filters = [first, { select: ["id"], ...filter }, second, first];
  const f = changes(filters);
  expect(f.socket.sent).toEqual([
    JSON.stringify([
      "1",
      "1",
      topic,
      "phx_join",
      { config: { private: true, postgres_changes: [first, second] } },
    ]),
  ]);
  expect(filters).toHaveLength(4);
  f.ack(first, second);
  f.push(row, [2]);
  expect(f.seen).toHaveLength(1);
  f.live.end();
});

test("an unaddressed change before confirmation is a break, not subscription evidence", () => {
  const f = changes();
  f.push(row);
  f.ack(filter);
  expect(f.channel.status.getSnapshot()).toMatchObject({
    phase: "waiting",
    losses: 1,
    freshness: "stale",
  });
  expect(f.seen).toEqual([]);
  f.live.end();
});
