import { expect } from "bun:test";
import { createClient } from "eventradio";
import { ordered, type Position, type Recovery, type Replay } from "eventradio/ordered";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";

function request<T>(input: Recovery) {
  const { promise, resolve, reject } = Promise.withResolvers<T>();
  return {
    ...input,
    promise,
    async send(value: T) {
      resolve(value);
      await promise;
    },
    async fail(error: Error) {
      reject(error);
      await promise.catch(() => {});
    },
  };
}

type Options = {
  count?: number;
  bytes?: number;
  ageMs?: number;
  read?: (raw: unknown) => number;
  position?: (n: number) => Position;
  seed?: () => { at: number; state: number };
  apply?: (state: number, n: number) => number;
  measure?: (n: number) => number;
  snapshotsOnly?: boolean;
};

/** Hold each answer until the test supplies it, even after an abort.
 * @example
 * const feed = setupFeed();
 * await feed.snapshots[0]!.send(41);
 * feed.end();
 */
export function setupFeed(options: Options = {}) {
  const time = setup();
  const snapshots: ReturnType<typeof request<unknown>>[] = [];
  const pages: ReturnType<typeof request<Replay>>[] = [];
  const changes: number[] = [];
  const current: number[] = [];
  const rule = ordered<number, number>({
    mode: "dense",
    decode: options.read ?? Number,
    position: options.position ?? ((n) => n),
    limits: {
      count: options.count ?? 256,
      bytes: options.bytes ?? 262144,
      ageMs: options.ageMs ?? 5000,
    },
    ...(options.measure && { bytes: options.measure }),
    ...(options.seed && { seed: options.seed }),
    snapshot(input) {
      const job = request<unknown>(input);
      snapshots.push(job);
      return job.promise;
    },
    readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
    apply: options.apply ?? ((state, n) => state + n),
    ...(!options.snapshotsOnly && {
      replay(input: Recovery) {
        const job = request<Replay>(input);
        pages.push(job);
        return job.promise;
      },
    }),
  });
  const wire = testSource({ price: rule, other: Number }, { owner: "borrowed" });
  const client = createClient({ market: wire.source }, time);
  const { price, other } = client.events.market;
  const status = price.status.getSnapshot;
  const state = price.value.getSnapshot;
  price.status.subscribe(() => {
    if (status().freshness === "current") current.push(Number(state()?.at));
  });
  const listen = () => price.on((n) => changes.push(n));
  const stop = listen();
  const peer = wire.at(0);
  peer.open();
  const send = (n: number) => wire.raw("price", n);
  function end() {
    client.end();
    expect(time.clock.pending()).toBe(0);
  }
  return {
    ...time,
    stop,
    listen,
    price,
    client,
    peer,
    wire,
    status,
    state,
    other,
    changes,
    current,
    snapshots,
    pages,
    send,
    end,
  };
}
