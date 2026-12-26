// Run with `bun tests/server-sse-browser.ts` and installed Chrome.
import assert from "node:assert/strict";
import { createStream } from "eventradio/server/sse";
import { fakeClock } from "eventradio/testing";
import { chromium } from "playwright-core";

const clock = fakeClock();
const stream = createStream<{ note: string }>({ history: { epoch: 7 }, retryMs: 25, clock });
const first = new AbortController();
const ids: (string | null)[] = [];
const data = ["one\r\n\nevent: forged\nid: bad\n\0", "two", "three"];
const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  routes: {
    "/": () => new Response("<title>Waiting</title>", { headers: { "Content-Type": "text/html" } }),
    "/feed": (request) => {
      ids.push(request.headers.get("Last-Event-ID"));
      if (ids.length === 1) {
        const response = stream.respond(new Request(request.url, { signal: first.signal }));
        stream.publish("note", data[0]!);
        return response;
      }
      const response = stream.respond(request);
      stream.publish("note", data[2]!);
      return response;
    },
    "/drop": () => {
      first.abort();
      stream.publish("note", data[1]!);
      return new Response(null, { status: 204 });
    },
  },
});
try {
  const browser = await chromium.launch({ channel: "chrome" });
  try {
    const page = await browser.newPage();
    await page.goto(server.url.href);
    await page.evaluate(() => {
      const messages: unknown[] = [];
      const source = new EventSource("/feed");
      source.addEventListener("forged", () => {
        document.title = "Injected";
      });
      source.addEventListener("note", (event: MessageEvent<string>) => {
        messages.push({ id: event.lastEventId, value: JSON.parse(event.data) as unknown });
        if (messages.length === 1) void fetch("/drop");
        if (messages.length === 3) {
          source.close();
          document.title = JSON.stringify(messages);
        }
      });
    });
    await page.waitForFunction(() => document.title !== "Waiting", undefined, { timeout: 10000 });
    assert.deepEqual(ids, [null, "7:1"]);
    assert.deepEqual(
      JSON.parse(await page.title()),
      data.map((value, index) => ({
        id: `7:${index + 1}`,
        value: { at: { epoch: 7, seq: index + 1 }, event: "note", data: value },
      })),
    );
    console.log(`Chrome ${browser.version()}: EventSource resumed from the last complete event.`);
  } finally {
    await browser.close();
  }
} finally {
  await server.stop(true);
}
assert.equal(clock.pending(), 0);
