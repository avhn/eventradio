import { serviceWorker, type Hint } from "eventradio/push";
import type { Listen } from "./session";

const workers = typeof navigator === "undefined" ? undefined : navigator.serviceWorker;
// Push works on localhost and over HTTPS. Elsewhere the app works without it.
void workers?.register("/sw.js").catch(() => console.warn("The service worker did not start."));

export const hints: Listen = (receive) => (workers ? serviceWorker(receive) : () => {});

/** Ask the service worker to forward a hint, as it does after a real push. */
export async function testHint(hint: Hint): Promise<string> {
  const registration = await workers?.getRegistration();
  if (!registration?.active) return "This browser has no service worker here.";
  registration.active.postMessage({ test: hint });
  return "";
}
