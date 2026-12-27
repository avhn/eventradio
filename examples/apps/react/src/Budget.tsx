import type { Channel } from "eventradio";
import type { Snapshot } from "eventradio/ordered";
import { useStatus, useValue } from "eventradio/react";
import type { Numbered } from "../shared/events.js";

export const money = new Intl.NumberFormat("en-IE", { style: "currency", currency: "EUR" });

export function Budget({
  channel,
}: {
  channel: Channel<Numbered<{ cents: number }>, Snapshot<number>>;
}) {
  const value = useValue(channel);
  const { freshness } = useStatus(channel.status);
  return (
    <section aria-labelledby="budget-title" className="budget">
      <h2 id="budget-title">Courier budget</h2>
      <p className="amount" data-freshness={freshness} aria-live="polite">
        {value ? money.format(value.state / 100) : "Loading"}
      </p>
      {value && freshness !== "current" && (
        <p className="hint">Last known amount. It may have changed.</p>
      )}
    </section>
  );
}
