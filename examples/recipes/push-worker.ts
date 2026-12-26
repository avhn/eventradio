import { forwardPush, handlePush, type PushClients, type PushInput } from "eventradio/push/worker";

/** Call this in the push listener of the app's service worker.
 * @example
 * declare const clients: PushClients;
 * declare const registration: ServiceWorkerRegistration;
 * const onPush = (event: PushInput) => notify(event, clients, registration);
 */
export function notify(
  event: PushInput,
  clients: PushClients,
  registration: ServiceWorkerRegistration,
) {
  handlePush(event, async (hint, needsNotification) => {
    if (needsNotification) await registration.showNotification("New activity");
    if (hint) await forwardPush(clients, hint);
  });
}
