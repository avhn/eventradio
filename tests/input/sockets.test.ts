import { expect, test } from "bun:test";
import fc from "fast-check";
import { createClient } from "eventradio";
import { graphql, subscription } from "eventradio/graphql";
import { phoenix } from "eventradio/phoenix";
import { pusher } from "eventradio/pusher";
import { signalR } from "eventradio/signalr";
import { socketIO } from "eventradio/socket-io";
import { channels, webSocket } from "eventradio/websocket";
import { setup } from "../helper.js";
import { network } from "../wire.js";
import { Peer } from "../socket-io-peer.js";
import { input, values, prototypes, runs } from "./cases.js";

const url = "wss://example.org/app/key";
const limits = { count: 4, bytes: 1024, ageMs: 500 };
const ready = JSON.stringify({
  event: "pusher:connection_established",
  data: JSON.stringify({ socket_id: "7.21", activity_timeout: 30 }),
});
function reader() {
  const accepted: number[] = [],
    seen: number[] = [];
  function note(value: unknown) {
    if (typeof value !== "number" || !Number.isSafeInteger(value))
      throw new Error("Check the note number.");
    accepted.push(value);
    return value;
  }
  return { note, seen, accepted };
}
function protocols(note: (raw: unknown) => number, make: ReturnType<typeof network>["make"]) {
  const options = { make, limits };
  const direct = (data: unknown) => JSON.stringify({ event: "note", data });
  return [
    { source: webSocket(url, { note }, options), hello: [], wrap: direct },
    {
      source: webSocket(url, { note }, { ...options, protocol: channels }),
      hello: ['{"type":"joined","id":1}'],
      wrap: direct,
    },
    {
      source: graphql(
        url,
        {
          note: subscription("subscription { note }", {
            decode: (raw: unknown) => note((raw as { note: unknown }).note),
          }),
        },
        options,
      ),
      hello: ['{"type":"connection_ack"}'],
      wrap: (data: unknown) =>
        JSON.stringify({ id: "1", type: "next", payload: { data: { note: data } } }),
    },
    {
      source: phoenix(url, { note }, { ...options, topic: "room" }),
      hello: ['["1","1","room","phx_reply",{"status":"ok","response":{}}]'],
      wrap: (data: unknown) => JSON.stringify(["1", null, "room", "note", data]),
    },
    {
      source: pusher(url, { note }, { ...options, channel: "room" }),
      hello: [
        ready,
        '{"event":"pusher_internal:subscription_succeeded","channel":"room","data":{}}',
      ],
      wrap: (data: unknown) => JSON.stringify({ event: "note", channel: "room", data }),
    },
    {
      source: signalR(url, { note }, options),
      hello: ["{}\x1e"],
      wrap: (data: unknown) =>
        JSON.stringify({ type: 1, target: "note", arguments: [data] }) + "\x1e",
    },
  ];
}

test("socket frames must pass both the wire limit and the event decoder", () => {
  const unchanged = prototypes();
  fc.assert(
    fc.property(input, fc.integer({ min: 0, max: 4 }), (sample, index) => {
      const value = values(sample)[index];
      const wire = network();
      const { note, accepted, seen } = reader();
      for (const { source, hello, wrap } of protocols(note, wire.make)) {
        for (const frame of [
          wrap(42),
          new TextDecoder().decode(Uint8Array.from(sample[3])),
          wrap(value),
          JSON.stringify(value),
          sample[2].join(""),
          Uint8Array.from(sample[3]).buffer,
          wrap(42).padStart(1025),
        ]) {
          const time = setup();
          const live = createClient({ source }, time);
          accepted.length = seen.length = 0;
          live.events.source.note.on((n) => seen.push(n));
          const socket = wire.sockets.at(-1)!;
          socket.open();
          const early = hello.length > 0 && frame === JSON.stringify(value);
          if (!early) for (const message of hello) socket.message(message);
          socket.message(frame);
          expect(seen).toEqual(accepted);
          if (early) expect(seen).toEqual([]);
          if (frame === wrap(42)) expect(seen).toEqual([42]);
          if (typeof frame === "string" && frame.length > limits.bytes)
            expect(accepted).toEqual([]);
          live.end();
          expect(time.clock.pending()).toBe(0);
        }
      }
      unchanged();
    }),
    runs(9102),
  );
}, 30000);

test("Socket.IO only decodes the first argument of a subscribed event within budget", () => {
  const unchanged = prototypes();
  fc.assert(
    fc.property(input, fc.integer({ min: 0, max: 6 }), (sample, length) => {
      const args = values(sample).slice(0, length);
      const bytes =
        12 +
        args.reduce<number>(
          (sum, arg) => sum + (typeof arg === "string" ? Math.max(1, arg.length * 3) : 1024),
          0,
        );
      const time = setup();
      const peer = new Peer();
      const { note, accepted, seen } = reader();
      const source = socketIO(peer, { note }, { limits: { ...limits, bytes: 4096 } });
      const live = createClient({ source }, time);
      live.events.source.note.on((n) => seen.push(n));
      peer.up();
      peer.incoming("note", 42);
      peer.incoming("__proto__", 42);
      peer.incoming("note", 42, "x".repeat(4097));
      expect(seen).toEqual([42]);
      live.end();
      const second = createClient({ source }, time);
      second.events.source.note.on((n) => seen.push(n));
      peer.incoming("note", ...args);
      expect(seen).toEqual(accepted);
      expect(seen).toEqual(
        bytes <= 4096 && typeof args[0] === "number" && Number.isSafeInteger(args[0])
          ? [42, args[0]]
          : [42],
      );
      second.end();
      expect(time.clock.pending()).toBe(0);
      unchanged();
    }),
    runs(9103),
  );
});
