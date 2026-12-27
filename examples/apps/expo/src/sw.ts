// Built into public/sw.js. A push carries only two opaque identifiers, never order data.
import { forwardPush, handlePush, type PushClients, type PushInput } from "eventradio/push/worker";
import type { Hint } from "eventradio/push";

interface Message {
  readonly data?: { readonly test?: Hint };
  waitUntil(task: Promise<unknown>): void;
}

interface Scope {
  readonly clients: PushClients;
  readonly registration: { showNotification(title: string, options: object): Promise<void> };
  addEventListener(type: "push", listener: (event: PushInput) => void): void;
  addEventListener(type: "message", listener: (event: Message) => void): void;
}

const worker = globalThis as unknown as Scope;

worker.addEventListener("push", (event) => {
  handlePush(event, async (hint, needsNotification) => {
    if (needsNotification)
      await worker.registration.showNotification("Tidebook", { body: "Check your orders" });
    if (hint) await forwardPush(worker.clients, hint);
  });
});

worker.addEventListener("message", (event) => {
  if (event.data?.test) event.waitUntil(forwardPush(worker.clients, event.data.test));
});
