import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { refetch } from "eventradio/query";
import { useStatus } from "eventradio/react";
import { useEffect, useRef } from "react";
import { rushCents, type Order } from "../shared/model.js";
import { money } from "./Budget.js";
import type { Live } from "./live.js";
import type { Grant } from "./sessions.js";

const next = { new: "Start packing", packing: "Mark ready", ready: "Mark sent", sent: "" };

// A successful rush or the last stage removes the button, but not its order.
function keepOrderFocus(button: HTMLButtonElement | null) {
  if (!button) return;
  return () => {
    if (document.activeElement === button) button.closest("li")?.focus();
  };
}

export function Orders({
  live,
  grant,
  depot,
  rush,
}: {
  live: Live;
  grant: Grant;
  depot: string;
  rush: boolean;
}) {
  const title = useRef<HTMLHeadingElement>(null);
  const cache = useQueryClient();
  // A notification has no value that could prove itself current, so ask whether it is heard.
  const heard = useStatus(live.events.board["order.changed"](depot).status);
  const orders = useQuery({
    queryKey: ["orders"],
    async queryFn({ signal }) {
      const response = await grant.api("/api/orders", { signal });
      if (!response.ok) throw new Error("The orders could not be loaded.");
      return (await response.json()) as Order[];
    },
  });
  // The event only says that something changed. The list is loaded again, also after a gap.
  // Each lookup gives a new channel object, so the effect depends on what names the channel.
  useEffect(
    () => refetch(live.events.board["order.changed"](depot), cache, ["orders"]),
    [live, depot, cache],
  );

  const act = useMutation({
    // Try once now. A delayed click could advance a different stage after reconnect.
    networkMode: "always",
    async mutationFn({ id, action }: { id: string; action: "rush" | "advance" }) {
      const response = await grant.api(`/api/orders/${id}/${action}`, { method: "POST" });
      if (!response.ok) throw new Error("The order could not be updated.");
    },
  });

  return (
    <section aria-labelledby="orders-title">
      <h2 id="orders-title" ref={title} tabIndex={-1}>
        Orders
      </h2>
      {rush && <p className="hint">Rush handling is on: {money.format(rushCents / 100)} each.</p>}
      {(orders.isError || (orders.data && heard.ready > 0 && heard.phase !== "active")) && (
        <p className="hint">This list may be out of date.</p>
      )}
      {act.isError && (
        <p role="alert">
          Could not confirm the change to {act.variables.id}. Check the order before trying again.{" "}
          <button
            type="button"
            onClick={() => {
              act.reset();
              title.current?.focus();
            }}
          >
            Dismiss<span className="visually-hidden"> order error</span>
          </button>
        </p>
      )}
      {!orders.data && !orders.isError && <p>Loading orders.</p>}
      <ul className="orders" aria-live="polite">
        {[...(orders.data ?? [])].reverse().map((order) => (
          <li key={order.id} tabIndex={-1}>
            <div>
              <strong>{order.id}</strong> {order.customer}
              <span className="hint">
                {order.items} {order.items === 1 ? "item" : "items"}, {order.stage}
                {order.rush ? ", rush" : ""}
              </span>
            </div>
            <div className="actions">
              {rush && !order.rush && order.stage !== "sent" && (
                <button
                  type="button"
                  ref={keepOrderFocus}
                  onClick={() => act.mutate({ id: order.id, action: "rush" })}
                >
                  Rush <span className="visually-hidden">{order.id}</span>
                </button>
              )}
              {order.stage !== "sent" && (
                <button
                  type="button"
                  ref={keepOrderFocus}
                  onClick={() => act.mutate({ id: order.id, action: "advance" })}
                >
                  {next[order.stage]} <span className="visually-hidden">{order.id}</span>
                </button>
              )}
            </div>
          </li>
        ))}
      </ul>
    </section>
  );
}
