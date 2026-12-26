import { expect, test } from "bun:test";
import { createClient, keyed } from "eventradio";
import { ordered, type Recovery, type Replay, type Snapshot } from "eventradio/ordered";
import { createHub, type HubConnection } from "eventradio/server";
import { channels, webSocket, type Wire } from "eventradio/websocket";
import { numberedAmount, type balanceEvents } from "../examples/recipes/server-history.js";
import { setup } from "./helper.js";

type Listener = (input: { data?: unknown; code?: number }) => void;
function start(epoch: number, initial: number) {
  return createHub<typeof balanceEvents, string>({
    authorize: (user, event, key) => event === "delta" && user === key,
    history: {
      epoch,
      initial,
      count: 6,
      pageSize: 2,
      reduce: (sum, change) => Number(sum) + Number(change),
    },
  });
}

// A small seeded generator keeps every failing run repeatable.
function dice(seed: number) {
  return () => {
    seed = (seed * 1103515245 + 12345) & 0x7fffffff;
    return seed / 0x7fffffff;
  };
}

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

test("the hub and the ordered client agree on every balance through breaks, lost frames and restarts", async () => {
  const seen = { cuts: 0, lost: 0, replays: 0, expired: 0, snapshots: 0, restarts: 0 };
  for (let seed = 1; seed <= 150; seed++) {
    const roll = dice(seed);
    const options = setup();
    let faulty = true;
    let epoch = 1,
      total = 0,
      hub = start(epoch, total);
    // The balance after each published change, by epoch and number.
    const ledger = new Map<string, number>([["1:0", 0]]);
    const drops = new Set<() => void>();

    function make(): Wire {
      const listeners = new Map<string, Listener>();
      let state = 0,
        client: HubConnection | undefined;
      const wire: Wire = {
        get readyState() {
          return state;
        },
        addEventListener: (name: string, listener: Listener) => void listeners.set(name, listener),
        removeEventListener: (name: string) => void listeners.delete(name),
        send: (frame) => client?.message(frame),
        close,
      };
      function close() {
        state = 3;
        client?.close();
        drops.delete(drop);
      }
      // Frames in flight are gone with the connection.
      function drop() {
        if (state === 3) return;
        close();
        listeners.get("close")?.({ code: 1006 });
      }
      drops.add(drop);
      queueMicrotask(() => {
        if (state) return;
        state = 1;
        client = hub.open(
          {
            send(text) {
              // A faulty proxy can lose one frame on an open connection.
              if (text.includes('"at"') && faulty && roll() < 0.05) return void seen.lost++;
              queueMicrotask(() => state === 1 && listeners.get("message")?.({ data: text }));
            },
            close: drop,
          },
          "NOVA",
        );
        listeners.get("open")?.({});
      });
      return wire;
    }

    async function read<T>(request: Recovery, replay: boolean): Promise<T> {
      const url = new URL("https://desk.example/history?event=delta&key=NOVA");
      if (replay) url.searchParams.set("after", JSON.stringify(request.after));
      if (replay && request.next) {
        url.searchParams.set("head", JSON.stringify(request.head));
        url.searchParams.set("next", request.next);
      }
      const response = await hub.respond(new Request(url, { signal: request.signal }), "NOVA");
      if (!response.ok) throw new Error("Check the history endpoint.");
      if (roll() < 0.1) throw new Error("The answer was lost.");
      const answer = (await response.json()) as T;
      seen[!replay ? "snapshots" : answer === "expired" ? "expired" : "replays"]++;
      return answer;
    }

    const feed = webSocket(
      "wss://desk.example/live",
      {
        delta: keyed(
          ordered({
            mode: "dense",
            decode: numberedAmount,
            position: (change) => change.at,
            snapshot: (request) => read<unknown>(request, false),
            readSnapshot: (raw) => raw as Snapshot<number>,
            apply: (sum, change) => sum + change.data,
            replay: (request) => read<Replay>(request, true),
          }),
        ),
      },
      { make, protocol: channels },
    );
    const live = createClient({ feed }, options);
    const balance = live.events.feed.delta("NOVA");
    let last = [0, 0];
    balance.on(({ at }) => {
      expect(at.epoch > last[0]! || (at.epoch === last[0] && at.seq > last[1]!)).toBe(true);
      last = [at.epoch, at.seq];
    });
    balance.value.subscribe(() => {
      const pair = balance.value.getSnapshot();
      if (!pair) return;
      const at = pair.at as { epoch: number; seq: number };
      expect(pair.state).toBe(ledger.get(`${at.epoch}:${at.seq}`)!);
    });
    let seq = 0;
    async function change() {
      const amount = Math.floor(roll() * 100);
      total += amount;
      ledger.set(`${epoch}:${++seq}`, total);
      await hub.publish("delta", "NOVA", amount);
    }
    for (let step = 0; step < 60; step++) {
      const action = roll();
      if (action < 0.6) await change();
      else if (action < 0.75) {
        seen.cuts++;
        for (const drop of drops) drop();
      } else if (action < 0.78) {
        // The process restarts from its database and begins a new numbering.
        seen.restarts++;
        for (const drop of drops) drop();
        hub = start(++epoch, total);
        seq = 0;
        ledger.set(`${epoch}:0`, total);
      } else if (action < 0.9) options.clock.advance(Math.floor(roll() * 2000));
      else await turn();
    }
    // Nobody can notice a lost last frame until the next number arrives.
    faulty = false;
    await change();
    await turn();
    for (let i = 0; i < 40 && balance.status.getSnapshot().freshness !== "current"; i++) {
      options.clock.advance(5000);
      await turn();
    }
    expect([seed, balance.status.getSnapshot().freshness]).toEqual([seed, "current"]);
    expect(balance.value.getSnapshot()).toEqual({ at: { epoch, seq }, state: total });
    // Jumps of the clock can also make an answer too late. No fault may look like bad input.
    for (const { code } of options.errors)
      expect(["transport", "recovery", "overflow"]).toContain(code);
    live.end();
    expect(options.clock.pending()).toBe(0);
  }
  for (const count of Object.values(seen)) expect(count).toBeGreaterThan(20);
});
