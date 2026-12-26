import { createClient, type Trace, type TraceEntry } from "eventradio";
import { local } from "eventradio/local";
import { createRecorder, type Recorder, type Report, type Row } from "eventradio/trace";

const recorder: Recorder = createRecorder({ limits: { count: 20 } });
const trace: Trace = recorder.trace;
const client = createClient({ news: local({ count: Number }).source }, { trace });
client.events.news.count.on((n) => n.toFixed());
// @ts-expect-error Tracing does not extend the event map.
void client.events.news.more;
const report: Report = recorder.read();
const version: 1 = report.version;
const row: Row = report.rows[0]!;
const entry: TraceEntry = row;
trace(entry);
// @ts-expect-error A row is not a recording of an input.
void row.data;
// @ts-expect-error Only the channel number is public.
void entry.key;
// @ts-expect-error The recorder does not accept arbitrary messages.
trace({ code: "message", source: "news" });
// @ts-expect-error Rows are immutable.
row.channel = version;
// @ts-expect-error A read cannot add a row to the report.
report.rows[0] = row;
client.end();
