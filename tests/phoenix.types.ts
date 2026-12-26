import { createClient, keyed, latest, type Channel } from "eventradio";
import { phoenix, type PhoenixOptions } from "eventradio/phoenix";

const url = "wss://example.org/socket/websocket?vsn=2.0.0";
const options: PhoenixOptions = {
  topic: "room:lobby",
  params: (topic) => ({ private: topic.startsWith("private:") }),
};
const chat = phoenix(
  url,
  {
    count: latest(Number),
    message: keyed(String, (id: number) => `room:${id}`),
    broadcast: keyed((raw) => raw),
  },
  options,
);
const { count, message, broadcast } = createClient({ chat }).events.chat;
const lines: Channel<string> = message(1);
lines.on((text) => text.toUpperCase());
count.on((n) => n.toFixed());
// @ts-expect-error The key function takes a number.
message("1");
// @ts-expect-error An unkeyed event has no topic argument.
count("room:lobby");
// @ts-expect-error The decoder must check the broadcast before using its fields.
broadcast("realtime:lobby").on((raw) => console.log(raw.payload));
// @ts-expect-error Join parameters must be returned synchronously.
phoenix(url, { message: String }, { params: () => Promise.resolve({}) });
// @ts-expect-error A decoder cannot reserve undefined for an event.
phoenix(url, { message: () => undefined });
