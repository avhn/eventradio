import type { Delivery } from "./channel.js";
import type { Scope, Sink, Stop } from "./types.js";

// The first real subscription claims the producer, not the first render.
export function input() {
  let owner: Scope | undefined;
  const routes = new Map<string, Map<string | undefined, Delivery>>();
  return {
    claim: (scope: Scope, label: string) => {
      owner ??= scope;
      if (owner !== scope) throw new Error(`${label}: Create a new input for each session.`);
    },
    join(sink: Sink): Stop {
      const { event, key } = sink;
      let keys = routes.get(event);
      if (!keys) routes.set(event, (keys = new Map<string | undefined, Delivery>()));
      keys.set(key, sink as Delivery);
      return () => {
        if (keys.get(key) === sink) keys.delete(key);
      };
    },
    send(
      event: string,
      key: string | undefined,
      value: unknown,
      bytes: number | undefined,
      decoded: boolean,
    ) {
      routes.get(event)?.get(key)?.deliver(value, bytes, decoded);
    },
  };
}
