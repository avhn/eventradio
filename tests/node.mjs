// Run `node --test tests/node.mjs` after a build. Node resolves the published entry points
// and supplies both clients. Neither server needs a route off this computer.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { createClient, keyed, latest } from "eventradio";
import { createStream } from "eventradio/server/sse";
import { sse } from "eventradio/sse";
import { fakeClock } from "eventradio/testing";
import { webSocket } from "eventradio/websocket";

test("each binding loads with its own peer in a server process", async () => {
  for (const [entry, prefix] of Object.entries({
    angular: "inject",
    react: "use",
    solid: "create",
    svelte: "use",
    vue: "use",
  })) {
    const binding = await import(`eventradio/${entry}`);
    for (const name of ["Event", "Status", "Value"]) {
      assert.equal(typeof binding[prefix + name], "function", `${entry}: ${prefix}${name}`);
    }
  }
});

async function listen(t, server) {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  return `127.0.0.1:${server.address().port}`;
}

test(
  "a real WebSocket delivers the requested key through the built client",
  { timeout: 5000 },
  async (t) => {
    const server = createServer();
    server.on("upgrade", ({ headers }, socket) => {
      // Upgraded connections no longer belong to the HTTP server.
      t.after(() => socket.destroy());
      const key = headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
      const accept = createHash("sha1").update(key).digest("base64");
      socket.write(
        `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`,
      );
      for (const [key, data] of [
        ["ELM", 10],
        ["NOVA", 24],
      ]) {
        const text = Buffer.from(JSON.stringify({ event: "quote", key, data }));
        // One final text frame with a payload shorter than 126 bytes.
        socket.write(Buffer.concat([Buffer.from([0x81, text.length]), text]));
      }
      socket.once("data", () => socket.end(Buffer.from([0x88, 0])));
    });
    const host = await listen(t, server);
    const market = webSocket(`ws://${host}/prices`, { quote: keyed(latest(Number)) });
    const clock = fakeClock();
    const received = Promise.withResolvers();
    const client = createClient({ market }, { clock, onError: received.reject });
    t.after(client.end);
    const price = client.events.market.quote("NOVA");
    price.on(received.resolve);
    assert.equal(await received.promise, 24);
    assert.equal(price.status.getSnapshot().freshness, "current");
    client.end();
    assert.equal(clock.pending(), 0);
  },
);

test("Node fetch delivers a named event before the response ends", { timeout: 5000 }, async (t) => {
  const server = createServer((request, response) => {
    response.writeHead(200, { "Content-Type": "text/event-stream; charset=utf-8" });
    response.write(`event: notice\r\ndata: ${request.headers.accept}\r\n`);
    response.write("data: café\r\n\r\n");
  });
  const host = await listen(t, server);
  const news = sse(`http://${host}/news`, { notice: String });
  const clock = fakeClock();
  const received = Promise.withResolvers();
  const client = createClient({ news }, { clock, onError: received.reject });
  t.after(client.end);
  client.events.news.notice.on(received.resolve);
  assert.equal(await received.promise, "text/event-stream\ncafé");
  assert.equal(client.status.news.getSnapshot().ready, 1);
  client.end();
  assert.equal(clock.pending(), 0);
});

test("a stream still ends with its login after Node collects unused requests", async () => {
  setFlagsFromString("--expose_gc");
  const collect = runInNewContext("gc");
  const login = new AbortController();
  const stream = createStream();
  // Node forwards an abort to a request only while something refers to that request.
  const open = () =>
    stream.respond(new Request("http://localhost/notices", { signal: login.signal }));
  const reader = open().body.getReader();
  await reader.read();
  const next = reader.read();
  for (let i = 0; i < 5; i++) {
    await wait(1);
    collect();
  }
  login.abort();
  stream.publish("note", "private");
  const { done } = await next;
  await reader.cancel();
  assert.equal(done, true);
});
