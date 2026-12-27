import { keyed } from "eventradio";
import { createHub } from "eventradio/server";

function natural(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

/** Use Number for an unnumbered amount. With history the client receives { at, data } instead.
 * Check both fields on live events and replay items before using them.
 * @example
 * const change = numberedAmount({ at: { epoch: 3, seq: 1 }, data: 25 });
 */
export function numberedAmount(raw: unknown) {
  if (raw && typeof raw === "object" && "at" in raw && "data" in raw) {
    const { at, data } = raw;
    if (
      at &&
      typeof at === "object" &&
      "epoch" in at &&
      "seq" in at &&
      natural(at.epoch) &&
      natural(at.seq) &&
      at.seq > 0 &&
      typeof data === "number" &&
      Number.isFinite(data)
    )
      return { at: { epoch: at.epoch, seq: at.seq }, data };
  }
  throw new TypeError("balances.delta: Check the position and the numeric amount.");
}

/** Share this event map with the WebSocket client. The hub supplies the position.
 * @example
 * const account = balanceEvents.delta.key("NOVA");
 */
export const balanceEvents = { delta: keyed(numberedAmount) };

/** Start a new epoch after losing the in-memory log. Pass the authenticated account to
 * both open and respond. Never take it from the requested key. This short log shows
 * how a reader can fall behind and need a new snapshot.
 * @example
 * const hub = balances(3);
 * await hub.publish("delta", "NOVA", 25);
 * const url = new URL("https://example.org/history?event=delta&key=NOVA");
 * const snapshot = await hub.respond(new Request(url), "NOVA");
 * url.searchParams.set("after", JSON.stringify({ epoch: 3, seq: 0 }));
 * const replay = await hub.respond(new Request(url), "NOVA");
 */
export function balances(epoch: number) {
  return createHub<typeof balanceEvents, string>({
    authorize: (account, event, key) => event === "delta" && key === account,
    pendingPerUser: { id: (account) => account, limit: 64 },
    history: {
      epoch,
      pageSize: 1,
      count: 2,
      initial: 0,
      reduce: (balance, change) => Number(balance) + Number(change),
    },
  });
}
