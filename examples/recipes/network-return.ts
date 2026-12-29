import type { Lifecycle, Stop } from "eventradio";

/** Pause while this network monitor reports offline. Wake only on a known return.
 * @example
 * import { createClient } from "eventradio";
 * import { webSocket } from "eventradio/websocket";
 * declare const monitor: Parameters<typeof resumeWhenOnline>[0];
 * const prices = webSocket("wss://prices.example/feed", { price: Number }, { retryOnReturn: true });
 * const live = createClient({ prices }, { lifecycle: resumeWhenOnline(monitor) });
 */
export function resumeWhenOnline(
  listen: (read: (online: boolean | null) => void) => Stop,
): Lifecycle {
  return ({ pause, resume, wake }) => {
    let online = true;
    return listen((next) => {
      if (next === null || next === online) return;
      online = next;
      if (!online) pause();
      else {
        resume();
        wake();
      }
    });
  };
}
