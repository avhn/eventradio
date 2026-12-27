import { createClient, type Clock, type Lifecycle, type Stop } from "eventradio";
import { push } from "eventradio/push";
import { createApi, type Credentials } from "./api";
import { market } from "./market";
import { value } from "./value";
import { object, readOrder, type Instrument, type Order, type Side } from "./wire";

/** Subscribe to the data of incoming notifications. */
export type Listen = (receive: (raw: unknown) => void) => Stop;

export interface Platform {
  readonly lifecycle: Lifecycle;
  readonly hints: Listen;
  readonly clock?: Clock;
}

function describe(order: Order) {
  const { side, quantity, symbol, filled } = order;
  const what = `${side === "buy" ? "Buy" : "Sell"} ${quantity} ${symbol}`;
  return filled >= quantity ? `${what} is filled.` : `${what}: ${filled} of ${quantity} filled.`;
}

function instruments(raw: unknown): readonly Instrument[] {
  if (!Array.isArray(raw)) throw new TypeError("The list of instruments is not a list.");
  return raw.map((item: unknown) => {
    if (
      !object(item) ||
      typeof item.symbol !== "string" ||
      typeof item.name !== "string" ||
      typeof item.price !== "number"
    )
      throw new TypeError("Check the instrument returned by the server.");
    return { symbol: item.symbol, name: item.name, price: item.price };
  });
}

/** Everything that belongs to one sign-in. end() drops all of it, and a new sign-in starts
 * from nothing. */
export function createSession(
  options: Platform & {
    readonly server: string;
    readonly credentials: Credentials;
    readonly access?: string;
    readonly expired: () => void;
  },
) {
  const { server, credentials, access, lifecycle, hints, clock, expired } = options;
  const { account, audience, refresh } = credentials;
  const controller = new AbortController();
  const { signal } = controller;
  const over = () => {
    if (!signal.aborted) expired();
  };
  const api = createApi({ server, refresh, access, signal, expired: over });
  const live = createClient(
    { market: market(api), alerts: push(hints, { audience }) },
    {
      lifecycle,
      ...(clock && { clock }),
      onError: (problem) => console.warn(problem.message),
    },
  );
  const list = value<readonly Instrument[] | null>(null);
  const watch = value<ReadonlySet<string>>(new Set());
  const notice = value("");
  const loadFailed = value(false);

  async function load() {
    loadFailed.set(false);
    try {
      const [items, symbols] = await Promise.all([api.json("/instruments"), api.json("/watch")]);
      if (signal.aborted) return;
      confirmed = new Set(Array.isArray(symbols) ? symbols.map(String) : []);
      watch.set(confirmed);
      list.set(instruments(items));
    } catch {
      if (!signal.aborted) loadFailed.set(true);
    }
  }

  // The last list that the server is known to have.
  let confirmed: ReadonlySet<string> = new Set();
  let edits = 0;
  let saving = Promise.resolve();
  /** Show the change at once. If the latest change cannot be saved, show the saved list. */
  function toggle(symbol: string) {
    const next = new Set(watch.get());
    if (!next.delete(symbol)) next.add(symbol);
    watch.set(next);
    const edit = ++edits;
    // One write at a time, so that an older list never arrives last.
    saving = saving.then(async () => {
      if (signal.aborted) return;
      const sent = watch.get();
      try {
        await api.json("/watch", { method: "PUT", body: JSON.stringify({ symbols: [...sent] }) });
        confirmed = sent;
      } catch {
        // A newer change sends the whole list again, so only the latest failure counts.
        if (signal.aborted || edit !== edits) return;
        watch.set(confirmed);
        notice.set("The watch list was not saved. Try again when you are connected.");
      }
    });
    return saving;
  }

  /** The same reference is used for a retry, so the server never takes an order twice. */
  async function place(symbol: string, side: Side, quantity: number, ref: string) {
    const body = JSON.stringify({ symbol, side, quantity, ref });
    const order = readOrder(await api.json("/orders", { method: "POST", body }));
    if (signal.aborted) return;
    const now = latest(order);
    notice.set(now.filled >= now.quantity ? describe(now) : `Order sent: ${describe(now)}`);
  }

  const orders = live.events.market.order(account.id);
  /** An answer to a request can be older than what the connection has already delivered. */
  function latest(order: Order): Order {
    const live = orders.value.getSnapshot()?.state.find((known) => known.id === order.id);
    return live && live.filled > order.filled ? live : order;
  }
  orders.on(({ data }) => {
    if (data.filled >= data.quantity) notice.set(describe(data));
  });
  // A hint proves nothing. Ask the server what happened.
  async function check(id: string) {
    try {
      const order = readOrder(await api.json(`/orders/${encodeURIComponent(id)}`));
      if (!signal.aborted) notice.set(describe(latest(order)));
    } catch {
      // The order list is brought up to date by the connection itself.
    }
  }
  live.events.alerts.hint.on(({ id }) => void check(id));
  // Permanent refusal of the login ends the sign-in.
  live.status.market.subscribe(() => {
    if (live.status.market.getSnapshot().phase === "refused") over();
  });
  void load();

  return {
    account,
    audience,
    api,
    live,
    orders,
    instruments: list,
    watch,
    notice,
    loadFailed,
    load,
    toggle,
    place,
    end() {
      controller.abort();
      live.end();
    },
  };
}

export type Session = ReturnType<typeof createSession>;
