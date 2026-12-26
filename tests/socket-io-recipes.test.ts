import { expect, test } from "bun:test";
import { createClient } from "eventradio";
import type { ManagerOptions, SocketOptions } from "socket.io-client";
import { chat } from "../examples/recipes/socket-chat.js";
import { counters } from "../examples/recipes/socket-counters.js";
import { prices } from "../examples/recipes/socket-prices.js";
import { setup } from "./helper.js";
import { Peer } from "./socket-io-peer.js";

test("prices wait for a checked list, then send room names and require a heartbeat acknowledgement", () => {
  const time = setup();
  const peers: Peer[] = [];
  const feed = prices(() => {
    const peer = new Peer();
    peers.push(peer);
    return peer;
  });
  const live = createClient({ prices: feed }, time);
  const { quote } = live.events.prices;
  const seen: number[] = [];
  const off = quote("NOVA").on((n) => seen.push(n));
  const one = peers[0]!;
  one.up();
  expect(one.writes).toEqual([["snapshot"]]);
  one.incoming("snapshot", { NOVA: 10, LIME: 20 });
  expect(one.writes).toEqual([["snapshot"], ["NOVA"]]);
  one.incoming("NOVA", { NOVA: 11, LIME: 21 });
  expect(seen).toEqual([10, 11]);
  time.clock.advance(9999);
  expect(one.writes).toHaveLength(2);
  time.clock.advance(1);
  const [name, ack] = one.writes[2]!;
  expect(name).toBe("ping");
  const isAnswer = (value: unknown): value is (error: Error | null) => void =>
    typeof value === "function";
  if (!isAnswer(ack)) throw new Error("prices.ping: Request an acknowledgement.");
  ack(null);
  time.clock.advance(10000);
  expect(one.writes[3]?.[0]).toBe("ping");
  ack(null);
  one.incoming("NOVA", { NOVA: 12 });
  time.clock.advance(10000);
  expect(time.errors.map((p) => p.code)).toEqual(["timeout"]);
  time.clock.advance(125);
  const two = peers[1]!;
  two.up();
  two.incoming("snapshot", { NOVA: 13 });
  off();
  time.clock.advance(20);
  const offLime = quote("LIME").on(() => {});
  time.clock.advance(20);
  offLime();
  quote("PEAR").on((n) => seen.push(n));
  time.clock.advance(160);
  expect(two.closes).toBe(1);
  expect(peers).toHaveLength(3);
  const three = peers[2]!;
  three.up();
  three.incoming("snapshot", { PEAR: 42 });
  expect(three.writes).toEqual([["snapshot"], ["PEAR"]]);
  expect(seen).toEqual([10, 11, 12, 13, 42]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a room joined after the opening snapshot waits for its own price", () => {
  const time = setup();
  const peer = new Peer();
  const live = createClient({ prices: prices(() => peer) }, time);
  const { quote } = live.events.prices;
  quote("NOVA").on(() => {});
  peer.up();
  peer.incoming("snapshot", { NOVA: 12, LIME: 8 });
  const lime = quote("LIME");
  lime.on(() => {});
  expect(quote("NOVA").value.getSnapshot()).toBe(12);
  expect(lime.value.getSnapshot()).toBeUndefined();
  peer.incoming("LIME", { LIME: 9 });
  expect(lime.value.getSnapshot()).toBe(9);
  live.end();
});

test("a bad initial quote blocks room joins, even for an unwatched symbol", () => {
  const time = setup();
  const peer = new Peer();
  const live = createClient({ prices: prices(() => peer) }, time);
  live.events.prices.quote("NOVA").on(() => {});
  peer.up();
  peer.incoming("snapshot", { NOVA: 15, LIME: "bad" });
  expect(peer.writes).toEqual([["snapshot"]]);
  expect(time.errors.map((p) => p.code)).toEqual(["decode"]);
  live.end();
});

test("chat refreshes after a rejected login, drains lines once ready and stops on a revocation before close", async () => {
  const time = setup();
  const credentials: boolean[] = [];
  const connections: unknown[] = [];
  let next = Promise.withResolvers<Peer>();
  const feed = chat(
    (_, refresh) => {
      credentials.push(refresh);
      return Promise.resolve(refresh ? "second" : "first");
    },
    (_?: unknown, options?: Partial<ManagerOptions & SocketOptions>) => {
      connections.push(options?.auth);
      const peer = new Peer();
      peer.connect = () => {
        next.resolve(peer);
        return peer;
      };
      return peer;
    },
  );
  const live = createClient({ chat: feed }, time);
  const seen: string[] = [];
  live.events.chat.message.on((line) => seen.push(line));
  const first = await next.promise;
  next = Promise.withResolvers<Peer>();
  first.error(Object.assign(new Error("Sign in again."), { data: { code: "TOKEN_EXPIRED" } }));
  time.clock.advance(0);
  const second = await next.promise;
  first.incoming("message", "old");
  second.up();
  second.incoming("message", "one");
  second.incoming("message", "two");
  expect(seen).toEqual([]);
  second.incoming("session.ready");
  expect(seen).toEqual(["one", "two"]);
  second.incoming("session.error", { code: "SESSION_REVOKED" });
  second.down("io server disconnect");
  time.clock.advance(60000);
  expect(credentials).toEqual([false, true]);
  expect(connections).toEqual([{ token: "first" }, { token: "second" }]);
  expect(time.errors.map((p) => p.code)).toEqual(["transport", "refused"]);
  expect(live.status.chat.getSnapshot().phase).toBe("refused");
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("counters refetch each key in the first list and later changes on their own namespace", () => {
  const time = setup();
  const addresses: unknown[] = [];
  const peers: Peer[] = [];
  const keys: string[] = [];
  const live = counters(
    (key) => keys.push(key),
    time,
    (url?: unknown, options?: Partial<ManagerOptions & SocketOptions>) => {
      addresses.push([url, options?.forceNew, options?.autoConnect]);
      const peer = new Peer();
      peers.push(peer);
      return peer;
    },
  );
  const first = peers[0]!;
  first.up();
  first.incoming("changed", ["stars", "reads"]);
  first.incoming("changed", ["stars"]);
  expect(first.writes).toEqual([["snapshot"]]);
  first.down("io server disconnect");
  time.clock.advance(125);
  const second = peers[1]!;
  second.up();
  second.incoming("changed", ["reads"]);
  expect(second.writes).toEqual([["snapshot"]]);
  expect(addresses).toEqual(Array(2).fill(["https://town.example/counters", true, false]));
  expect(keys).toEqual(["stars", "reads", "stars", "reads"]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});
