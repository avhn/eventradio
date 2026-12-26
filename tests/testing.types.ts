import { createClient, keyed, latest, type Channel } from "eventradio";
import { faults, record, replay, testSource, type Recording } from "eventradio/testing";

const events = { price: keyed(latest(Number), (name: string, n: number) => `${name}:${n}`) };
const wire = testSource(events);
const tape = record(wire.source, { redact: ({ event, data }) => ({ event, data }) });
const broken = faults(tape.source, { seed: 0 });
const saved: Recording = tape.read();
const live = createClient({
  noisy: broken.source,
  playback: replay(saved, events),
  all: replay(saved),
});
const typed: Channel<number> = live.events.playback.price("room", 1);
typed.on((n) => n.toFixed());
live.events.noisy.price("room", 1).on((value) => value.toFixed());
// @ts-expect-error Both arguments are still required.
live.events.noisy.price("room");
// @ts-expect-error The recording cannot introduce another event into this map.
void live.events.playback.extra;
// @ts-expect-error The payload has not been decoded.
live.events.all.input.on((row: { data: number }) => row.data.toFixed());
// @ts-expect-error The saved event name is part of the redaction decision.
record(wire.source, { redact: ({ data }) => ({ data }) });
// @ts-expect-error A fault script cannot run without a seed.
faults(wire.source, { drop: 0.5 });
// @ts-expect-error Replaying still needs a synchronous decoder.
replay(saved, { price: () => Promise.resolve(1) });
// @ts-expect-error The log cannot expose an input or the subscription key.
void broken.read()[0]?.key;
live.end();
