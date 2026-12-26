import { expect, test } from "bun:test";
import { createClient, keyed } from "eventradio";
import { pusher } from "eventradio/pusher";
import Pusher from "pusher-js";
import { setup } from "./helper.js";

const auth = "public:signed";
const channel_data = '{"user_id":"42"}';
const socket_id = "81.23";
const user = { auth: "public::user::signed", user_data: '{"id":"42"}' };

// The same peer has to work without knowing which client connected.
function server(channel: string, event: string) {
  const pong = Promise.withResolvers<void>();
  const left = Promise.withResolvers<void>();
  const requests: unknown[] = [];
  const host = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch(request, server) {
      const url = new URL(request.url);
      if (
        url.pathname === "/app/public" &&
        url.searchParams.get("protocol") === "7" &&
        url.searchParams.get("client") &&
        url.searchParams.get("version") &&
        server.upgrade(request)
      )
        return;
      return new Response(null, { status: 400 });
    },
    websocket: {
      open(ws) {
        ws.send(
          JSON.stringify({
            event: "pusher:connection_established",
            data: JSON.stringify({ socket_id, activity_timeout: 30 }),
          }),
        );
      },
      message(ws, bytes) {
        const message: unknown = JSON.parse(String(bytes));
        if (!message || typeof message !== "object" || !("event" in message))
          throw new Error("Pusher: Include an event in each message.");
        if (message.event === "pusher:signin") {
          ws.send(
            JSON.stringify({ event: "pusher:signin_success", data: { user_data: user.user_data } }),
          );
        }
        if (message.event === "pusher:subscribe") {
          const data = "data" in message && message.data;
          if (!data || typeof data !== "object" || !("channel" in data))
            throw new Error("Pusher: Name the channel in each subscription.");
          // The official client also listens for messages sent directly to a signed-in user.
          if (data.channel === "#server-to-user-42") {
            ws.send(
              JSON.stringify({
                event: "pusher_internal:subscription_succeeded",
                channel: data.channel,
                data: "{}",
              }),
            );
            return;
          }
          ws.send(
            JSON.stringify({
              event: "pusher_internal:subscription_succeeded",
              channel,
              data: channel.startsWith("presence-")
                ? JSON.stringify({ presence: { ids: ["42"], hash: { "42": {} }, count: 1 } })
                : undefined,
            }),
          );
          ws.send(JSON.stringify({ event: "pusher:ping", data: {} }));
          ws.send(JSON.stringify({ channel, event, data: '{"score":42}' }));
        }
        requests.push(message);
        if (message.event === "pusher:pong") pong.resolve();
        if (message.event === "pusher:unsubscribe") left.resolve();
      },
    },
  });
  return { host, requests, pong: pong.promise, left: left.promise };
}

for (const channel of ["private-club", "presence-club"]) {
  const presence = channel.startsWith("presence-");
  const signature = presence ? { auth, channel_data } : { auth };
  const event = presence ? "App\\Events\\Score" : "game.score";
  for (const official of [true, false]) {
    test(`${official ? "pusher-js" : "pusher"} joins ${channel}, answers a ping and reads ${event}`, async () => {
      const { host, requests, pong, left } = server(channel, event);
      const { clock } = setup();
      const seen = Promise.withResolvers<unknown>();
      const signed: string[] = [];
      function signIn({ socketId }: { socketId: string }) {
        signed.push(socketId);
        return user;
      }
      function authorize(socketId: string, name: string) {
        signed.push(socketId, name);
        return signature;
      }
      let stop: () => void;
      let end = () => {};
      try {
        if (official) {
          const client = new Pusher("public", {
            cluster: "local",
            wsHost: "127.0.0.1",
            wsPort: host.port!,
            wssPort: host.port!,
            enabledTransports: ["ws"],
            forceTLS: false,
            enableStats: false,
            userAuthentication: { customHandler: (params, done) => done(null, signIn(params)) },
            channelAuthorization: {
              customHandler({ socketId, channelName }, done) {
                done(null, authorize(socketId, channelName));
              },
            },
          });
          end = () => client.disconnect();
          client.connection.bind("error", seen.reject);
          const join = () => client.subscribe(channel).bind(event, seen.resolve);
          if (presence) {
            client.bind("pusher:signin_success", join);
            client.signin();
          } else join();
          stop = () => client.unsubscribe(channel);
        } else {
          const score = keyed((value: unknown) => value);
          const feed = pusher(
            `ws://127.0.0.1:${host.port}/app/public`,
            { "App\\Events\\Score": score, "game.score": score },
            {
              keepMs: 0,
              ...(presence && { signIn }),
              authorize: ({ socketId, channel }) => authorize(socketId, channel),
            },
          );
          const live = createClient({ feed }, { clock, onError: seen.reject });
          end = live.end;
          stop = live.events.feed[event](channel).on(seen.resolve);
        }
        expect(await seen.promise).toEqual({ score: 42 });
        expect(signed).toEqual(presence ? [socket_id, socket_id, channel] : [socket_id, channel]);
        await pong;
        stop();
        await left;
        expect(requests).toEqual([
          ...(presence ? [{ event: "pusher:signin", data: user }] : []),
          { event: "pusher:subscribe", data: { channel, ...signature } },
          { event: "pusher:pong", data: {} },
          { event: "pusher:unsubscribe", data: { channel } },
        ]);
      } finally {
        end();
        await host.stop(true);
      }
      expect(clock.pending()).toBe(0);
    });
  }
}
