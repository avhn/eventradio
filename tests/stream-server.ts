// Use Bun's own Response and AbortSignal, not the DOM test environment's replacements.
import { createClient } from "eventradio";
import { sse } from "eventradio/sse";
import { fakeClock } from "eventradio/testing";

const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  fetch(request) {
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        const accept = request.headers.get("accept");
        controller.enqueue(new TextEncoder().encode(`event: note\r\ndata: ${accept}\r\n\r\n`));
      },
    });
    return new Response(body, { headers: { "Content-Type": "text/event-stream" } });
  },
});
const clock = fakeClock();
const received = Promise.withResolvers<string>();
const feed = sse(server.url.href, { note: String });
const live = createClient(
  { feed },
  { clock, onError: (problem) => received.reject(problem.cause ?? problem.message) },
);
try {
  live.events.feed.note.on(received.resolve);
  console.log(await received.promise);
} finally {
  live.end();
  await server.stop(true);
}
if (clock.pending()) throw new Error("The stream left a timer running. Check cleanup.");
