import { keyed } from "eventradio";
import { ordered, type Recovery, type Replay } from "eventradio/ordered";
import { channels, webSocket, type SocketOptions } from "eventradio/websocket";

type Load = (url: string, init: RequestInit) => Promise<Response>;

function invalid(): never {
  throw new Error("market.trade: Check the trade numbers and volume returned for this symbol.");
}

function read(raw: unknown) {
  if (
    !raw ||
    typeof raw !== "object" ||
    !("seq" in raw) ||
    typeof raw.seq !== "number" ||
    !("volume" in raw) ||
    typeof raw.volume !== "number" ||
    !Number.isFinite(raw.volume)
  )
    invalid();
  return { seq: raw.seq, volume: raw.volume };
}

async function body(response: Response, limit: number): Promise<unknown> {
  if (!response.ok || !response.body) invalid();
  const reader = response.body.getReader();
  const bytes = new Uint8Array(limit);
  let used = 0;
  try {
    for (;;) {
      const part = await reader.read();
      if (part.done) return JSON.parse(new TextDecoder().decode(bytes.subarray(0, used)));
      if (used + part.value.length > limit) invalid();
      bytes.set(part.value, used);
      used += part.value.length;
    }
  } finally {
    await reader.cancel();
  }
}

/** This market numbers trades separately for each symbol. It confirms a join by id
 * before serving a snapshot or a range. A snapshot contains the total volume so far.
 * @example
 * import { createClient } from "eventradio";
 * const live = createClient({ market: market(fetch) });
 * const trades = live.events.market.trade("NOVA");
 * trades.on(change => console.log(change.volume));
 * trades.value.subscribe(() => console.log(trades.value.getSnapshot()?.state));
 * window.addEventListener("pagehide", live.end, { once: true });
 */
export function market(load: Load, options: SocketOptions = {}) {
  async function get(path: "snapshot" | "range", request: Recovery) {
    const url = new URL(`https://market.example/${path}`);
    url.searchParams.set("symbol", request.key!);
    if (path === "range") {
      if (typeof request.after !== "number") invalid();
      url.searchParams.set("after", String(request.after));
      url.searchParams.set("limit", String(Math.min(100, request.limits.count)));
      if (request.next) url.searchParams.set("next", request.next);
    }
    const response = await load(url.href, { signal: request.signal, cache: "no-store" });
    if (!response.ok || request.signal.aborted) void response.body?.cancel().catch(() => {});
    if (request.signal.aborted) invalid();
    return response;
  }

  const trade = ordered({
    mode: "dense",
    decode: read,
    position: (change) => change.seq,
    async snapshot(request) {
      const response = await get("snapshot", request);
      return response.status === 403 ? "refused" : body(response, request.limits.bytes);
    },
    readSnapshot(raw) {
      const { seq, volume } = read(raw);
      return { at: seq, state: volume };
    },
    apply: (total, trade) => total + trade.volume,
    async replay(request): Promise<Replay> {
      const response = await get("range", request);
      if (response.status === 410) return "expired";
      if (response.status === 403) return "refused";
      const page = await body(response, request.limits.bytes);
      if (
        !page ||
        typeof page !== "object" ||
        !("head" in page) ||
        typeof page.head !== "number" ||
        !("end" in page) ||
        typeof page.end !== "number" ||
        !("items" in page) ||
        !Array.isArray(page.items)
      )
        invalid();
      const { head, end, items } = page;
      if (!("next" in page)) return { head, end, items };
      if (typeof page.next !== "string") invalid();
      return { head, end, items, next: page.next };
    },
  });
  return webSocket(
    "wss://market.example/live",
    { trade: keyed(trade) },
    { ...options, protocol: channels },
  );
}
