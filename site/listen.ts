import type { Channel } from "eventradio";

// Pass live.events.prices.quote("NOVA") to draw its last 24 prices.
export function listen(quote: Channel<number>, draw: (line: number[]) => void) {
  let line: number[] = [];
  const stop = quote.on((price) => {
    line = [...line.slice(-23), price];
    draw(line);
  });
  return stop;
}
