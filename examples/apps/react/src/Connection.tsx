import { useQueryClient } from "@tanstack/react-query";
import type { Connection as State } from "eventradio";
import { useStatus } from "eventradio/react";
import { useCallback, useEffect, useRef, useState, useSyncExternalStore } from "react";
import type { Live } from "./live.js";

function describe({ phase, ready }: State) {
  switch (phase) {
    case "open":
      return "Live";
    case "paused":
      return "Paused while in the background.";
    case "refused":
      return "Your session ended.";
    default:
      // The phase tells where the connection stands. Only the browser knows about the network.
      if (!navigator.onLine) return "You are offline. The board shows what it last received.";
      // Before the first connection there is nothing that could have been lost.
      return ready ? "Connection lost. Trying again." : "Connecting.";
  }
}

export function Connection({ live, depot }: { live: Live; depot: string }) {
  const status = useRef<HTMLDivElement>(null);
  const state = useStatus(live.status.board);
  const budget = useStatus(live.events.board.budget(depot).status);
  // The order list is loaded over HTTP, after the connection is back.
  const cache = useQueryClient();
  const listed = useSyncExternalStore(
    useCallback((notify: () => void) => cache.getQueryCache().subscribe(notify), [cache]),
    () => cache.getQueryState(["orders"])?.dataUpdatedAt ?? 0,
  );
  const openSince = useRef<number>(undefined);
  // "away" and "lost" stay until the data is current again, then the note says so.
  const [gap, setGap] = useState<"away" | "lost">();
  const [note, setNote] = useState("");

  useEffect(() => {
    if (state.phase !== "open") openSince.current = undefined;
    else openSince.current ??= Date.now();
    if (state.phase === "paused") setGap("away");
    else if (state.phase !== "open" && state.ready) setGap((before) => before ?? "lost");
  }, [state]);
  useEffect(() => {
    if (!gap || state.phase !== "open" || budget.freshness !== "current") return;
    if (listed < openSince.current!) return;
    setNote(
      gap === "away"
        ? "Updates were paused while you were away. The board is up to date again."
        : "Reconnected. The board is up to date again.",
    );
    setGap(undefined);
  }, [gap, state, budget, listed]);

  return (
    <section className="connection" aria-label="Connection">
      <div ref={status} role="status" tabIndex={-1}>
        <p data-phase={state.phase}>{describe(state)}</p>
        {note && !gap && state.phase === "open" && (
          <p className="note">
            {note}{" "}
            <button
              type="button"
              onClick={() => {
                setNote("");
                status.current?.focus();
              }}
            >
              Dismiss
            </button>
          </p>
        )}
      </div>
    </section>
  );
}
