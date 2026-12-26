import { createClient, type Options } from "eventradio";
import { webSocket, type Protocol, type SocketOptions } from "eventradio/websocket";

function name(raw: unknown) {
  if (typeof raw !== "string" || !raw) throw new Error("counters.changed: Send a counter name.");
  return raw;
}

// The first list names all counters. Later lists name only those that changed.
const updates: Protocol = {
  hello: () => ["snapshot"],
  read(frame) {
    if (typeof frame !== "string") throw new Error("counters.changed: Send JSON text.");
    const keys: unknown = JSON.parse(frame);
    if (!Array.isArray(keys)) throw new Error("counters.changed: Send a list of names.");
    return keys.map((data: unknown) => ({ event: "changed", data }));
  },
};

/** Ask for a fresh list on each connection and refetch every key in it.
 * @example
 * const live = counters(key => console.log("Refresh", key));
 * live.end();
 */
export function counters(
  refetch: (key: string) => void,
  options: Options & Pick<SocketOptions, "make"> = {},
) {
  const counters = webSocket(
    "wss://counts.example/live",
    { changed: name },
    { ...options, protocol: updates },
  );
  const live = createClient({ counters }, options);
  live.events.counters.changed.on(refetch);
  return live;
}
