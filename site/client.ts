import { createClient } from "eventradio";
import { channels, webSocket } from "eventradio/websocket";
import { events } from "./events.js";

const url = "ws://localhost:3000";
const feed = webSocket(url, events, {
  protocol: channels,
});
const live = createClient({ feed });
const quote = live.events.feed.quote("NOVA");

export const stop = quote.on((price) => console.log(price));
