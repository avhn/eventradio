// Compare the same valid input, including one local delivery but no network or JSON parsing.
import { type } from "arktype";
import { createClient, type Decoder } from "eventradio";
import { local } from "eventradio/local";
import { schema } from "eventradio/schema";
import * as v from "valibot";
import { z } from "zod";

const sends = 100_000;
const warmups = 2;
const rounds = 9;

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new TypeError("market.quote: Send a finite price.");
  return raw;
}

function measure(name: string, decode: Decoder<number>) {
  const bus = local({ quote: decode });
  const live = createClient({ market: bus.source });
  const samples: number[] = [];
  let sum = 0;
  live.events.market.quote.on((value) => {
    sum += value;
  });
  try {
    for (let round = -warmups; round < rounds; round++) {
      sum = 0;
      const start = performance.now();
      for (let i = 0; i < sends; i++) bus.raw("quote", i);
      const elapsed = performance.now() - start;
      if (sum !== (sends * (sends - 1)) / 2)
        throw new Error(`market.quote: Check the ${name} delivery count and values.`);
      if (round >= 0) samples.push((elapsed * 1e6) / sends);
    }
  } finally {
    live.end();
  }
  samples.sort((a, b) => a - b);
  const median = samples[Math.floor(rounds / 2)]!;
  console.log(
    `${name}: ${median.toFixed(1)} ns/event (${samples[0]!.toFixed(1)} to ${samples.at(-1)!.toFixed(1)}), sum ${sum}`,
  );
}

measure("Hand-written", price);
measure("Zod", schema(z.number()));
measure("Valibot", schema(v.pipe(v.number(), v.finite())));
measure("ArkType", schema(type("number")));
