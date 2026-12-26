import type { Channel } from "eventradio";
import { useStatus, useValue } from "eventradio/react";

// This component and the chart listen to the same quote.
export function Price({ quote }: { quote: Channel<number> }) {
  const value = useValue(quote);
  const { freshness } = useStatus(quote.status);
  return (
    <>
      <strong>{value?.toFixed(2) ?? "..."}</strong>
      <span data-state={freshness}>{freshness}</span>
    </>
  );
}
