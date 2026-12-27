import { input } from "./input.js";
import { encode, field, maximum, type RecordedInput, type Recording } from "./recording.js";
import { source } from "./rules.js";
import type { Checked, Clock, Decoder, Events, Source, Stop } from "./types.js";

function check(recording: unknown) {
  try {
    const evicted = field(recording, "evicted");
    const rows = field(recording, "rows");
    if (
      field(recording, "version") !== 1 ||
      typeof evicted !== "number" ||
      !Number.isSafeInteger(evicted) ||
      evicted < 0 ||
      !Array.isArray(rows)
    )
      throw new TypeError();
    const count = rows.length;
    if (!Number.isSafeInteger(count) || count < 0 || count > maximum.count) throw new RangeError();
    const result: { ms: number; text: string }[] = [];
    let last = 0,
      bytes = maximum.bytes;
    for (let i = 0; i < count; i++) {
      const row = field(rows, String(i));
      const ms = field(row, "ms");
      if (typeof ms !== "number" || ms < last) throw new TypeError();
      const text = encode(row, ms, bytes);
      result.push({ ms, text });
      bytes -= text.length * 3;
      last = ms;
    }
    return result;
  } catch {
    throw new TypeError(
      "Cannot replay this recording. Use a version 1 recording with ordered times and plain JSON inputs.",
    );
  }
}

/** Play a saved recording once per client, starting when the playback source first opens.
 * With no event map, listen to input for every row. Supply rules to route by name and key and
 * decode each stored value as raw input instead. For decoded fixtures, use a decoder that accepts
 * the saved shape. Time keeps running while paused. Overdue rows are skipped on reattachment.
 * Advance the client's fake clock to deliver rows. Ordinary timers at the same time run first.
 * @example
 * const clock = fakeClock();
 * const saved = { version: 1, evicted: 0, rows: [{ ms: 10, event: "n", data: 4 }] };
 * const live = createClient({ feed: replay(saved, { n: Number }) }, { clock });
 * live.events.feed.n.on(console.log);
 * clock.advance(10);
 * live.end();
 */
export function replay(recording: unknown): Source<{
  /** Listen to every stored input in order. */
  readonly input: Decoder<Recording["rows"][number]>;
}>;
export function replay<const E extends Events>(recording: unknown, events: Checked<E>): Source<E>;
export function replay(recording: unknown, events?: Events): Source<Events> {
  const rows = check(recording);
  return source(
    {
      owner: "borrowed",
      create({ clock }) {
        let opened: number | undefined;
        const bus = input();
        // Only the simulated clock gives a playback task lower priority than a timer.
        const time: Clock & { "eventradio.v1.play"?: Clock["after"] } = clock;
        const after = time["eventradio.v1.play"] ?? clock.after.bind(clock);
        let index = 0;
        return (attempt) => {
          let start: number;
          let cancel: Stop | undefined;
          function schedule() {
            const row = rows[index];
            if (!row || !attempt.live()) return;
            cancel = after(Math.max(0, start + row.ms - clock.now()), () => {
              if (!attempt.live()) return;
              if (clock.now() < start + row.ms) return schedule();
              index++;
              const next = JSON.parse(row.text) as RecordedInput;
              if (events) bus.send(next.event, next.key, next.data, undefined, false);
              else bus.send("input", undefined, next, undefined, false);
              schedule();
            });
          }
          return {
            start() {
              const now = clock.now();
              opened ??= now;
              start = opened;
              while (rows[index] && rows[index]!.ms < now - start) index++;
              attempt.ready((sink) => {
                const leave = bus.join(sink);
                sink.joined();
                return leave;
              });
              schedule();
            },
            stop: () => cancel?.(),
          };
        };
      },
    },
    events ?? { input: (raw: unknown) => raw ?? undefined },
    { limits: { count: 256, bytes: maximum.bytes, ageMs: 5000 } },
  );
}
