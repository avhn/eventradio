import { createClient } from "eventradio";
import { local } from "eventradio/local";
import { serveTrace } from "eventradio/mcp";
import { createRecorder } from "eventradio/trace";

// Capture the decisions, not the payload, and end the session before serving the report.
const recorder = createRecorder();
const desk = local({ quote: Number });
const client = createClient({ desk: desk.source }, { trace: recorder.trace });
const stop = client.events.desk.quote.on(() => {});
desk.emit("quote", 42);
stop();
client.end();

const report = recorder.read();
await serveTrace(() => report);
