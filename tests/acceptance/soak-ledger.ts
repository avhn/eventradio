import { equal, ok } from "node:assert/strict";
import { keyed } from "eventradio";
import { ordered, type Recovery, type Replay, type Snapshot } from "eventradio/ordered";
import { createHub, type HubConnection } from "eventradio/server";
import type { FakeClock } from "eventradio/testing";
import { channels, webSocket } from "eventradio/websocket";
import { numberedAmount, type balanceEvents } from "../../examples/recipes/server-history.js";
import { network } from "../wire.js";

/** Start a numbered hub with a short, paged history.
 * @example
 * import { fakeClock } from "eventradio/testing";
 * const ledger = soakLedger(1, fakeClock(), () => 0);
 * await ledger.publish("lose");
 */
export function soakLedger(user: number, clock: FakeClock, draw: (limit: number) => number) {
  const key = String(user);
  // A first live change in a new epoch invalidates a read without closing the link.
  const seedEpoch = draw(3) ? user : user - 1;
  const hub = createHub<typeof balanceEvents, string>({
    clock,
    authorize: (account, event, id) => account === id && event === "delta",
    history: {
      epoch: user,
      count: 6,
      pageSize: 2,
      initial: 0,
      reduce: (total, amount) => Number(total) + Number(amount),
    },
  });
  const { sockets, make } = network();
  let fault: "lose" | "repeat" | "none" = "none";
  let overlap = false;
  const counts = {
    dropped: 0,
    repeated: 0,
    replays: 0,
    accepted: 0,
    snapshots: 0,
    pages: 0,
    expired: 0,
    failures: 0,
    lateReplies: 0,
    duringRead: 0,
    socketWaits: 0,
  };
  let retryAt: number | undefined;
  let pending: AbortSignal | undefined;
  let readAt = -Infinity;
  let draining = false;
  // Every publication adds the login number. Only a snapshot can replace a run of changes.
  let replacement = -1;
  let lost = 0,
    gap = 0;
  const outage = new Error("account.delta: Retry the simulated history outage.");
  let published = 0;
  let proven = 0;
  let position = 0;
  let violation: string | undefined;
  function connect(url: string) {
    if (retryAt !== undefined) {
      if (clock.now() < retryAt) violation ??= "account.delta: Wait before reconnecting.";
      counts.socketWaits++;
      retryAt = undefined;
    }
    if (sockets.some((socket) => socket.readyState !== 3)) overlap = true;
    const wire = make(url);
    let link: HubConnection | undefined;
    wire.send = (frame) => link?.message(frame);
    wire.close = () => {
      readAt = -Infinity;
      wire.readyState = 3;
      link?.close();
    };
    queueMicrotask(() => {
      if (wire.readyState !== 0) return;
      link = hub.open(
        {
          send(text) {
            const change = text.includes('"at"');
            if (change && fault === "lose") {
              counts.dropped++;
              lost = published;
              return;
            }
            if (change) {
              if (!proven && seedEpoch !== user) readAt = -Infinity;
              proven = published;
              gap = lost;
            }
            wire.message(text);
            if (change && fault === "repeat") {
              counts.repeated++;
              wire.message(text);
            }
          },
          close: (code) => wire.drop(code),
        },
        key,
      );
      wire.open();
    });
    return wire;
  }
  async function read(request: Recovery, replay: boolean) {
    const url = new URL(`https://example.org/history?event=delta&key=${key}`);
    if (replay) url.searchParams.set("after", JSON.stringify(request.after));
    if (request.head !== undefined) {
      url.searchParams.set("head", JSON.stringify(request.head));
      url.searchParams.set("next", request.next!);
    }
    if (pending && !pending.aborted) violation ??= "account.delta: Finish the previous read first.";
    if (clock.now() < readAt) violation ??= "account.delta: Wait before retrying history.";
    readAt = -Infinity;
    pending = request.signal;
    const cut = published;
    const response = await hub.respond(new Request(url, { signal: request.signal }), key);
    const reply: unknown = await response.json();
    // Take the cut before waiting. Even cancelled requests can still return their old answer.
    if (!draining && draw(3))
      await new Promise<void>((resolve) => clock.after(10 + draw(60), resolve));
    if (pending === request.signal) pending = undefined;
    if (request.signal.aborted) {
      counts.lateReplies++;
      if (draw(2)) throw request.signal.reason;
    } else if (!draining && !draw(5)) {
      counts.failures++;
      readAt = clock.now() + 5;
      throw outage;
    } else if (reply === "expired") counts.expired++;
    else {
      if (!replay) replacement = cut;
      else if (reply && typeof reply === "object" && "next" in reply) counts.pages++;
      const head = request.head;
      proven = Math.max(proven, typeof head === "object" ? head.seq : (head ?? cut));
    }
    return reply;
  }
  const account = webSocket(
    "wss://example.org/live",
    {
      delta: keyed(
        ordered({
          mode: "dense",
          limits: { count: 512, bytes: 262144, ageMs: 10000000 },
          seed: () => ({ at: { epoch: seedEpoch, seq: 0 }, state: 0 }),
          decode: numberedAmount,
          position: (change) => change.at,
          snapshot: (request) => read(request, false),
          readSnapshot: (raw) => raw as Snapshot<number>,
          apply: (total, change) => total + change.data,
          replay(request) {
            counts.replays++;
            return read(request, true) as Promise<Replay>;
          },
        }),
      ),
    },
    { protocol: channels, make: connect, retryMinMs: 10, retryMaxMs: 10 },
  );
  return {
    account,
    key,
    expectedFailure(cause: unknown) {
      if (cause === outage) return true;
      // An older snapshot cannot bridge a missing live change after its cut.
      if (replacement < 0 || gap <= replacement) return false;
      replacement = -1;
      return true;
    },
    drain() {
      draining = true;
    },
    async publish(mode: typeof fault) {
      fault = mode;
      if (pending && !pending.aborted) counts.duringRead++;
      published++;
      await hub.publish("delta", key, user);
      fault = "none";
    },
    breakLink() {
      const wire = sockets.at(-1);
      if (wire && wire.readyState === 1) {
        retryAt = clock.now() + 5;
        wire.close();
        wire.drop();
      }
    },
    accept(change: ReturnType<typeof numberedAmount>) {
      counts.accepted++;
      if (
        change.at.epoch !== user ||
        change.at.seq !== ++position ||
        change.data !== user ||
        position > published
      )
        violation ??= `account.delta: Expected login ${user}, change ${position}. Check delivery order.`;
    },
    observe(pair: Snapshot<number> | undefined, current: boolean) {
      if (!pair && !current) return;
      if (pair && typeof pair.at === "object" && pair.at.seq === replacement) {
        position = replacement;
        replacement = -1;
        counts.snapshots++;
      }
      if (
        !pair ||
        typeof pair.at === "number" ||
        (pair.at.epoch !== user && (current || pair.at.epoch !== seedEpoch || pair.at.seq !== 0)) ||
        pair.at.seq > published ||
        pair.state !== pair.at.seq * user ||
        (current && pair.at.seq < proven)
      )
        violation ??= `account.delta: Check ${JSON.stringify(pair)} against login ${user}, proven ${proven}, published ${published}, current ${current}.`;
    },
    check(pair: Snapshot<number> | undefined) {
      equal(violation, undefined);
      if (pair) equal(pair.state, position * user, "account.delta: Check missing deliveries.");
      equal(overlap, false);
    },
    finish() {
      equal(position, published);
      for (const socket of sockets) {
        equal(socket.readyState, 3);
        equal(socket.listeners.size, 0);
      }
      ok(counts.replays > 0);
      return counts;
    },
  };
}
