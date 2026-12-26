import { expect, test } from "bun:test";
import { createClient, latest } from "eventradio";
import { webSocket } from "eventradio/websocket";
import { pollInbox, streamInbox } from "../examples/recipes/poll.js";
import { setup } from "./helper.js";
import { request } from "./stream.js";
import { network } from "./wire.js";

function endpoint() {
  const calls: RequestInit[] = [];
  let response: ReturnType<typeof Promise.withResolvers<Response>>;
  const inbox = pollInbox((_url, init) => {
    calls.push(init);
    response = Promise.withResolvers<Response>();
    return response.promise;
  });
  async function reply(status: number, headers: Record<string, string> = {}) {
    response.resolve(new Response(null, { status, headers }));
    await response.promise;
  }
  return { inbox, calls, reply };
}

test("one inbox consumer receives the same sequence over polling, SSE and WebSocket", async () => {
  const time = setup();
  const seen: number[] = [];
  function screen(inbox: ReturnType<typeof pollInbox>) {
    const live = createClient({ inbox }, time);
    live.events.inbox.unread.on((n) => seen.push(n));
    return live.end;
  }

  const server = endpoint();
  const stopPolling = screen(server.inbox);
  await server.reply(200, { "X-Unread": "4, 7, 5", ETag: '"batch"' });
  stopPolling();

  let stream: ReturnType<typeof request>;
  const stopStream = screen(
    streamInbox((url, init) => (stream = request(url, init)).response.promise),
  );
  await stream!.reply();
  for (const count of [4, 7, 5]) await stream!.push(`event: unread\ndata: ${count}\n\n`);
  stopStream();

  const { sockets, make } = network();
  const stopSocket = screen(
    webSocket("wss://inbox.example/count", { unread: latest(Number) }, { make }),
  );
  sockets[0]!.open();
  for (const count of [4, 7, 5]) sockets[0]!.message(`{"event":"unread","data":${count}}`);
  stopSocket();
  expect(seen).toEqual([4, 7, 5, 4, 7, 5, 4, 7, 5]);
  expect(time.errors).toEqual([]);
  expect(time.clock.pending()).toBe(0);
});

test("the recipe sends the ETag back, slows down on 304 and stops on permanent denial", async () => {
  const time = setup();
  const { inbox, calls, reply } = endpoint();
  const live = createClient({ inbox }, time);
  const seen: number[] = [];
  live.events.inbox.unread.on((n) => seen.push(n));
  expect(calls[0]).toMatchObject({ method: "HEAD", cache: "no-store", headers: {} });
  await reply(200, { "X-Unread": "3", ETag: '"a"' });
  time.clock.advance(5000);
  expect(calls[1]!.headers).toEqual({ "If-None-Match": '"a"' });
  await reply(304);
  time.clock.advance(29999);
  expect(calls).toHaveLength(2);
  time.clock.advance(1);
  expect(calls[2]!.headers).toEqual({ "If-None-Match": '"a"' });
  await reply(200, { "X-Unread": "3", ETag: '"b"' });
  time.clock.advance(5000);
  expect(calls[3]!.headers).toEqual({ "If-None-Match": '"b"' });
  await reply(429, { "Retry-After": "60" });
  time.clock.advance(59999);
  expect(calls).toHaveLength(4);
  time.clock.advance(1);
  await reply(403);
  expect(live.status.inbox.getSnapshot().phase).toBe("refused");
  expect(time.errors.map(({ code }) => code)).toEqual(["transport", "refused"]);
  expect(seen).toEqual([3]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

for (const stage of ["during the first request", "after release", "without an ETag"]) {
  test(`a new reader receives a full count ${stage}`, async () => {
    const time = setup();
    const { inbox, calls, reply } = endpoint();
    const live = createClient({ inbox }, time);
    const { unread } = live.events.inbox;
    const stop = unread.value.subscribe(() => {});
    const headers: Record<string, string> = { "X-Unread": "42", "Retry-After": "10" };
    if (stage !== "without an ETag") headers.ETag = '"a"';
    if (stage === "during the first request") stop();
    await reply(200, headers);
    stop();
    time.clock.advance(stage === "during the first request" ? 50 : 100);
    unread.value.subscribe(() => {});
    expect(unread.value.getSnapshot()).toBeUndefined();
    time.clock.advance(9999 - time.clock.now());
    expect(calls).toHaveLength(1);
    time.clock.advance(1);
    expect(calls[1]!.headers).toEqual({});
    await reply(200, headers);
    expect(unread.value.getSnapshot()).toBe(42);
    expect(unread.status.getSnapshot().freshness).toBe("current");
    live.end();
  });
}
