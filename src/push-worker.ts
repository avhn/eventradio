import { readHint } from "./hint.js";
import type { Hint } from "./push.js";

/** Pass the push event from the app's own service worker.
 * @example
 * declare function notify(hint: Hint | undefined): Promise<void>;
 * const receive = (event: PushInput) => handlePush(event, notify);
 */
export interface PushInput {
  /** The browser may deliver a push without a payload. */
  readonly data: null | {
    /** Read the payload bytes synchronously. */
    readonly arrayBuffer: () => ArrayBuffer;
  };
  /** Some browsers provide a fallback notification for a declarative push. */
  readonly notification?: object | null;
  /** Keep the worker alive until the app has finished handling this push. */
  readonly waitUntil: (task: Promise<void>) => void;
}

function payload(event: PushInput) {
  try {
    const bytes = event.data?.arrayBuffer();
    if (bytes && bytes.byteLength <= 4096)
      return readHint(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)));
  } catch {
    // The app must still handle a push with unreadable data.
  }
}

/** Call this synchronously in the push handler. The app must show a visible notification
 * when needsNotification is true, even if a page is open. Only a browser-provided
 * declarative notification covers that obligation. Use a generic message for missing,
 * malformed or oversized data (over 4096 bytes) and for a login that has ended.
 * Only audience and id reach the policy. A failed policy rejects waitUntil.
 * @example
 * declare const registration: ServiceWorkerRegistration;
 * declare const clients: PushClients;
 * function receive(event: PushInput) {
 *   handlePush(event, async (hint, needsNotification) => {
 *     if (needsNotification) await registration.showNotification("New activity");
 *     if (hint) await forwardPush(clients, hint);
 *   });
 * }
 */
export function handlePush(
  event: PushInput,
  publish: (hint: Hint | undefined, needsNotification: boolean) => Promise<void>,
): void {
  event.waitUntil(
    Promise.resolve().then(() => publish(payload(event), event.notification == null)),
  );
}

/** Send only the two opaque identifiers to every same-origin window, even on its first visit.
 * Use identifiers that are safe to share across this origin. Each page checks the audience
 * for its own login, so the worker needs no saved state. The return value counts messages
 * sent, not notifications shown or events received.
 * @example
 * declare const clients: PushClients;
 * const sendToPages = (hint: Hint) => forwardPush(clients, hint);
 */
export async function forwardPush(clients: PushClients, hint: Hint): Promise<number> {
  const value = readHint(hint);
  if (!value) return 0;
  const windows = await clients.matchAll({ type: "window", includeUncontrolled: true });
  for (const client of windows) client.postMessage(value);
  return windows.length;
}

/** The worker needs only the ability to find windows and send them messages.
 * @example
 * const windows = (clients: PushClients) => clients.matchAll({ type: "window", includeUncontrolled: true });
 */
export interface PushClients {
  /** Return same-origin windows. */
  readonly matchAll: (options: {
    /** Do not include other workers. */
    readonly type: "window";
    /** Include pages that this worker does not yet control. */
    readonly includeUncontrolled: true;
  }) => Promise<
    readonly {
      /** Send a copy of the hint to the page. */
      readonly postMessage: (hint: Hint) => void;
    }[]
  >;
}
