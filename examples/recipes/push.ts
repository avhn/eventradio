import { createClient } from "eventradio";
import { push, serviceWorker } from "eventradio/push";
import { page } from "eventradio/resume";

/** Listen for this login in a page. Stop before switching accounts.
 * @example
 * declare function lookup(id: string, signal: AbortSignal): Promise<string>;
 * const stop = watchActivity("login_7", async (id, signal) => {
 *   const activity = await lookup(id, signal);
 *   if (!signal.aborted) console.log(activity);
 * });
 * stop();
 */
export function watchActivity(
  audience: string,
  check: (id: string, signal: AbortSignal) => unknown,
) {
  const alerts = push(serviceWorker, { audience });
  const live = createClient({ alerts }, { lifecycle: page });
  live.events.alerts.hint.on(({ id }) => check(id, live.signal));
  return live.end;
}
