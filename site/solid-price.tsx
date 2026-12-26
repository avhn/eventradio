/** @jsxImportSource @solidjs/web */
// Compile this with a Solid 2 JSX transform and install @solidjs/web in the app.
import type { Channel } from "eventradio";
import { createStatus, createValue } from "eventradio/solid";

export function Price(props: { quote: Channel<number> }) {
  const value = createValue(() => props.quote);
  const status = createStatus(() => props.quote.status);
  return (
    <>
      <strong>{value()?.toFixed(2) ?? "..."}</strong>
      <span data-state={status().freshness}>{status().freshness}</span>
    </>
  );
}
