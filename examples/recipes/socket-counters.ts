import { createClient, type Options } from "eventradio";
import { socketIO, type SocketProtocol } from "eventradio/socket-io";
import { io } from "socket.io-client";

function name(raw: unknown) {
  if (typeof raw !== "string" || !raw) throw new Error("counters.changed: Send a counter name.");
  return raw;
}

const updates: SocketProtocol = {
  hello: () => [["snapshot"]],
  read([event, keys]) {
    if (event !== "changed") return;
    if (!Array.isArray(keys)) throw new Error("counters.changed: Send a list of names.");
    return keys.map((data: unknown) => ({ event, data }));
  },
};

/** Ask for all counter names once per connection and refetch each changed key.
 * @example
 * const live = counters(key => console.log("Refresh", key));
 * live.end();
 */
export function counters(refetch: (key: string) => void, options: Options = {}, make = io) {
  const counters = socketIO(
    () => make("https://town.example/counters", { forceNew: true, autoConnect: false }),
    { changed: name },
    { protocol: updates },
  );
  const live = createClient({ counters }, options);
  live.events.counters.changed.on(refetch);
  return live;
}
