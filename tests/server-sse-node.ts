import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer, get, type IncomingMessage, type ServerResponse } from "node:http";
import { createStream } from "eventradio/server/sse";
import { fakeClock } from "eventradio/testing";
import { notices, write } from "../examples/recipes/server-sse.js";

const { server, publish } = notices(4);
const clock = fakeClock();
const feed = createStream<{ count: number }>({ clock });
const disconnected = Promise.withResolvers<void>();
const idle = createServer((_, target) => {
  const response = feed.respond(new Request("http://localhost/feed"));
  void write(target, response)
    .catch(() => {})
    .finally(disconnected.resolve);
});

try {
  for (const host of [server, idle]) {
    host.listen(0, "127.0.0.1");
    await once(host, "listening");
    const address = host.address();
    assert.ok(address && typeof address !== "string");
    const url = `http://127.0.0.1:${address.port}`;
    if (host === server) {
      publish("note", "one");
      publish("note", "two");
      const response = await fetch(url, { headers: { "Last-Event-ID": "4:1" } });
      assert.equal(response.headers.get("content-type"), "text/event-stream; charset=utf-8");
      const reader = response.body!.getReader();
      const decoder = new TextDecoder();
      let text = "";
      while (!text.includes('"two"')) {
        const part = await reader.read();
        assert.ok(!part.done);
        text += decoder.decode(part.value);
      }
      assert.ok(!text.includes('"one"'));
      assert.match(text, /id: 4:2\nevent: note\n/);
      await reader.cancel();
    } else {
      const response = await fetch(url);
      assert.equal(clock.pending(), 1);
      await response.body!.cancel();
      await disconnected.promise;
      assert.equal(clock.pending(), 0);
    }
  }
} finally {
  for (const host of [server, idle]) {
    host.close();
    host.closeAllConnections();
  }
}

// Keep a real socket above its high water mark without filling the OS receive buffer.
const request = new Request("http://localhost/feed");
const small = createStream<{ note: string }>({
  clock,
  limits: { count: 2, bytes: 8192, maxClients: 1 },
});
for (const action of ["disconnect", "expire", "drain"]) {
  let pulls = 0;
  const flushed = Promise.withResolvers<void>();
  const stream = small.respond(request, () => {
    if (++pulls === 3) flushed.resolve();
    return true;
  });
  const ready = Promise.withResolvers<ServerResponse>();
  const finished = Promise.withResolvers<void>();
  const slow = createServer({ highWaterMark: 1024 }, (_, target) => {
    ready.resolve(target);
    void write(target, stream)
      .catch(() => target.destroy())
      .finally(finished.resolve);
  });
  try {
    slow.listen(0, "127.0.0.1");
    await once(slow, "listening");
    const address = slow.address();
    assert.ok(address && typeof address !== "string");
    const client = await new Promise<IncomingMessage>((resolve, reject) => {
      get(`http://127.0.0.1:${address.port}`, resolve).once("error", reject);
    });
    client.pause();
    const target = await ready.promise;
    target.socket!.cork();
    for (let i = 0; i < 3; i++) {
      small.publish("note", "a".repeat(2048));
      await new Promise<void>((resolve) => setImmediate(resolve));
      assert.equal(target.writableNeedDrain, true);
    }
    assert.equal(clock.pending(), 1);
    assert.equal(pulls, 1);
    if (action === "drain") {
      client.resume();
      target.socket!.uncork();
      await flushed.promise;
    }
    if (action === "expire") clock.advance(30000);
    else client.destroy();
    await finished.promise;
    assert.equal(target.listenerCount("drain"), 0);
    assert.equal(stream.body!.locked, false);
    assert.equal(clock.pending(), 0);
    const next = small.respond(request);
    assert.equal(next.status, 200);
    await next.body?.cancel();
  } finally {
    slow.close();
    slow.closeAllConnections();
  }
}
