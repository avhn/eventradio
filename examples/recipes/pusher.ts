import { createClient, keyed } from "eventradio";
import { pusher, type PusherOptions } from "eventradio/pusher";

function order(raw: unknown) {
  if (!raw || typeof raw !== "object" || !("id" in raw) || typeof raw.id !== "number")
    throw new Error("orders: Include the order id as a number in each shipment event.");
  return raw.id;
}

/** Listen to two Laravel events on one private channel. Pass the app's signed authorization request.
 * @example
 * const live = orders(17, async () => ({ auth: "example:signature" }), console.log);
 * live.end();
 */
export function orders(
  account: number,
  authorize: NonNullable<PusherOptions["authorize"]>,
  show: (id: number) => void,
) {
  const shipment = keyed(order, (id: number) => `private-orders.${id}`);
  const feed = pusher(
    "wss://reverb.example.org/app/public-key",
    {
      // Echo adds the namespace when you listen for OrderShipped.
      "App\\Events\\OrderShipped": shipment,
      // Echo's leading dot in .order.sent is not part of a custom broadcast name.
      "order.sent": shipment,
    },
    { authorize },
  );
  const live = createClient({ orders: feed });
  live.events.orders["App\\Events\\OrderShipped"](account).on(show);
  live.events.orders["order.sent"](account).on(show);
  return live;
}
