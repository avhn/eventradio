import { createClient, keyed } from "eventradio";
import { phoenix, type PhoenixOptions } from "eventradio/phoenix";

function message(raw: unknown) {
  if (!raw || typeof raw !== "object" || !("text" in raw) || typeof raw.text !== "string")
    throw new TypeError("chat.message: Send an object with a text field.");
  return raw.text;
}

/** Listen to one room. Call the returned function when the reader leaves.
 * @example
 * const stop = readRoom("lobby", console.log);
 * stop();
 */
export function readRoom(name: string, show: (text: string) => void, options: PhoenixOptions = {}) {
  const chat = phoenix(
    "wss://chat.example/socket/websocket?vsn=2.0.0",
    { message: keyed(message) },
    options,
  );
  const live = createClient({ chat });
  live.events.chat.message(`room:${name}`).on(show);
  return live.end;
}
