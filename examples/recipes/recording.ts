import { createClient, keyed } from "eventradio";
import { fakeClock, faults, record, replay, testSource } from "eventradio/testing";

/** Keep prices but replace the room name. Run the recording again with the same fault seed.
 * @example
 * const { seen, log } = repeatPrices(7);
 */
export function repeatPrices(seed: number) {
  const events = { quote: keyed(Number) };
  const wire = testSource(events);
  const tape = record(wire.source, {
    redact({ event, data }) {
      if (typeof data === "number") return { event, key: "demo", data };
    },
  });
  const clock = fakeClock();
  const live = createClient({ prices: tape.source }, { clock });
  live.events.prices.quote("NOVA").on(() => {});
  wire.at(0).open();
  wire.raw("quote", ["NOVA"], 23);
  clock.advance(10);
  wire.raw("quote", ["NOVA"], 24);
  live.end();

  const saved = JSON.stringify(tape.read());
  const feed = replay(JSON.parse(saved), events);
  const trial = faults(feed, { seed, repeat: 0.5 });
  const time = fakeClock();
  const next = createClient({ prices: trial.source }, { clock: time });
  const seen: { ms: number; price: number }[] = [];
  next.events.prices.quote("demo").on((price) => seen.push({ ms: time.now(), price }));
  time.advance(10);
  next.end();
  return { seen, log: trial.read() };
}
