import { expect, test } from "bun:test";
import { createClient } from "eventradio";
import { graphql, subscription } from "eventradio/graphql";
import { phoenix } from "eventradio/phoenix";
import { pusher } from "eventradio/pusher";
import { signalR } from "eventradio/signalr";
import { sse } from "eventradio/sse";
import { webSocket } from "eventradio/websocket";
import { version } from "../src/version.js";
import { setup } from "./helper.js";
import { network } from "./wire.js";

const events = { note: Number };

test("owned adapters resolve relative addresses against the page", async () => {
  const base = document.createElement("base");
  base.href = "https://page.example/app/index.html";
  document.head.prepend(base);
  const time = setup();
  const { make, sockets } = network();
  const native = Object.getOwnPropertyDescriptor(globalThis, "WebSocket")!;
  Object.defineProperty(globalThis, "WebSocket", {
    configurable: true,
    value: function (url: string) {
      return make(url);
    },
  });
  const requests: string[] = [];
  const options = {
    fetch: (url: string) => {
      requests.push(url);
      return Promise.resolve(new Response(null, { status: 204 }));
    },
  };
  const live = createClient(
    {
      stream: sse(() => Promise.resolve({ url: "events" }), events, options),
      absolute: sse("https://feed.example", events, options),
      ws: webSocket(() => Promise.resolve({ url: "/feed" }), events),
      graph: graphql("https://api.example:443/a/../graph", {
        note: subscription("subscription { note }", { decode: Number }),
      }),
      phoenix: phoenix("//socket.example/room", events),
      hub: signalR("hub", events),
      pusher: pusher("app/key?region=west", events, { make }),
      // An injected socket gets the address as it was given.
      injected: webSocket("/own", events, { make }),
    },
    time,
  );
  try {
    for (const feed of Object.values(live.events)) feed.note.on(() => {});
    await Promise.resolve();
    expect(requests).toEqual(["https://feed.example/", "https://page.example/app/events"]);
    expect(sockets.map(({ url }) => url)).toEqual([
      "wss://api.example/graph",
      "wss://socket.example/room",
      "wss://page.example/app/hub",
      `wss://page.example/app/app/key?region=west&protocol=7&client=js-eventradio&version=${version}`,
      "/own",
      "wss://page.example/feed",
    ]);
    expect(time.errors).toEqual([]);
  } finally {
    live.end();
    base.remove();
    Object.defineProperty(globalThis, "WebSocket", native);
  }
});

test("without a document base an owned stream or socket asks for an absolute address", () => {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, "document")!;
  Object.defineProperty(globalThis, "document", { configurable: true, value: undefined });
  const time = setup();
  const { make, sockets } = network();
  const live = createClient(
    {
      stream: sse("/events", events, { fetch: () => Promise.resolve(new Response()) }),
      ws: webSocket("/feed", events),
      pusher: pusher("/app/key", events, { make }),
      hub: signalR("/hub", events),
    },
    time,
  );
  try {
    for (const feed of Object.values(live.events)) feed.note.on(() => {});
    expect(sockets).toHaveLength(0);
    expect(time.errors).toHaveLength(4);
    for (const { message } of time.errors) expect(message).toMatch(/absolute .*address/i);
  } finally {
    live.end();
    Object.defineProperty(globalThis, "document", descriptor);
  }
});
