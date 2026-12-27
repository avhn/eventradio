import { keyed, latest } from "eventradio";
import { ordered, type Recovery, type Replay } from "eventradio/ordered";
import { channels, webSocket } from "eventradio/websocket";
import type { Api } from "./api";
import {
  numbered,
  object,
  readOrder,
  readOrders,
  readPosition,
  readPrice,
  upsert,
  type Order,
} from "./wire";

const readQuote = numbered(readPrice);
const readChange = numbered(readOrder);
type Change = ReturnType<typeof readChange>;

/** The server numbers each account's order changes, so none is lost across a reconnect. */
function orders(api: Api) {
  function history(request: Recovery, page?: boolean) {
    const query = new URLSearchParams({ event: "order", key: request.key! });
    if (page) {
      query.set("after", JSON.stringify(request.after));
      if (request.next !== undefined) {
        query.set("head", JSON.stringify(request.head));
        query.set("next", request.next);
      }
    }
    return api.request(`/history?${query}`, { signal: request.signal });
  }
  async function body(response: Response): Promise<unknown> {
    if (!response.ok) throw new Error("market.order: The order history is not available.");
    return response.json();
  }
  return ordered<Change, readonly Order[]>({
    mode: "dense",
    decode: readChange,
    position: (change) => change.at,
    async snapshot(request) {
      const response = await history(request);
      return response.status === 403 ? "refused" : body(response);
    },
    readSnapshot(raw) {
      if (!object(raw)) throw new TypeError("market.order: Check the snapshot of the orders.");
      return { at: readPosition(raw.at), state: readOrders(raw.state) };
    },
    apply: (state, change) => upsert(state, change.data),
    async replay(request) {
      const response = await history(request, true);
      // The hub answers with the shape of Replay. The decoder above checks each item.
      return response.status === 403 ? "refused" : ((await body(response)) as Replay);
    },
  });
}

/** One socket for prices and orders. Its login is checked on every connection. */
export function market(api: Api) {
  let used: string | undefined;
  return webSocket(
    async ({ refresh }) => {
      const access = await api.access(refresh ? used : undefined);
      if (access === null) return "refused";
      used = access;
      return {
        url: `${api.server.replace(/^http/, "ws")}/feed`,
        login: JSON.stringify({ type: "login", token: access }),
      };
    },
    {
      quote: keyed(latest((raw) => readQuote(raw).data)),
      order: keyed(orders(api)),
    },
    {
      // The server closes with 4401 when the token is no longer good.
      close: (code) => (code === 4401 ? "refresh" : "retry"),
      answerTimeoutMs: 5000,
      protocol: {
        ...channels,
        heartbeat: { everyMs: 10000, frame: () => "ping", confirms: true },
        read: (frame) => (frame === "pong" ? { type: "pong" } : channels.read(frame)),
      },
    },
  );
}
