// The messages shared by the app and the local server. Both sides check what they read.

/** A trading code and name with the price at the time of the request. */
export interface Instrument {
  readonly symbol: string;
  readonly name: string;
  readonly price: number;
}

export type Side = "buy" | "sell";

export interface Order {
  readonly id: string;
  readonly symbol: string;
  readonly side: Side;
  readonly quantity: number;
  readonly filled: number;
}

/** The most recent orders that the server keeps for one account. */
export const keptOrders = 20;

export function upsert(orders: readonly Order[], order: Order): readonly Order[] {
  const at = orders.findIndex((known) => known.id === order.id);
  if (at < 0) return [order, ...orders].slice(0, keptOrders);
  return orders.map((known, index) => (index === at ? order : known));
}

export function object(raw: unknown): raw is Record<string, unknown> {
  return !!raw && typeof raw === "object" && !Array.isArray(raw);
}

function amount(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0;
}

export function readOrder(raw: unknown): Order {
  if (
    object(raw) &&
    typeof raw.id === "string" &&
    typeof raw.symbol === "string" &&
    (raw.side === "buy" || raw.side === "sell") &&
    amount(raw.quantity) &&
    amount(raw.filled)
  ) {
    const { id, symbol, side, quantity, filled } = raw;
    return { id, symbol, side, quantity, filled };
  }
  throw new TypeError("market.order: Check the order returned by the server.");
}

export function readOrders(raw: unknown): readonly Order[] {
  if (Array.isArray(raw)) return raw.map(readOrder);
  throw new TypeError("market.order: Check the list of orders returned by the server.");
}

export function readPrice(raw: unknown): number {
  if (amount(raw)) return raw;
  throw new TypeError("market.quote: Check the price returned by the server.");
}

export function readPosition(raw: unknown) {
  if (object(raw) && amount(raw.epoch) && amount(raw.seq))
    return { epoch: raw.epoch, seq: raw.seq };
  throw new TypeError("market: Check the position returned by the server.");
}

/** The server's history puts a position around every value. */
export function numbered<T>(read: (raw: unknown) => T) {
  return (raw: unknown) => {
    if (object(raw)) return { at: readPosition(raw.at), data: read(raw.data) };
    throw new TypeError("market: Check the numbered value returned by the server.");
  };
}
