import { createStream } from "eventradio/server/sse";
import { fakeClock } from "eventradio/testing";
import { same } from "./check.js";

const clock = fakeClock();
const notices = createStream<{ note: string }>({
  clock,
  heartbeatMs: 25,
  history: { epoch: 3, count: 100 },
});
const last = notices.publish("note", "Starting");
notices.publish("note", "Ready");
const response = notices.respond(
  new Request("https://example.org/live", {
    headers: { "Last-Event-ID": `${last.epoch}:${last.seq}` },
  }),
);
same(response.headers.get("content-type")?.split(";")[0], "text/event-stream");
const reader = response.body!.getReader();
try {
  const decode = new TextDecoder();
  same(
    decode.decode((await reader.read()).value).includes(`id: ${last.epoch}:${last.seq}\n`),
    true,
  );
  clock.advance(25);
  const chunk = decode.decode((await reader.read()).value);
  same(chunk.includes('"data":"Ready"'), true);
  same(chunk.includes("Starting"), false);
} finally {
  await reader.cancel();
}
same(clock.pending(), 0);
