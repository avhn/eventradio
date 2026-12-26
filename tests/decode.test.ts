import { expect, test } from "bun:test";
import { createClient, keyed, latest } from "eventradio";
import { local } from "eventradio/local";
import { socketIO } from "eventradio/socket-io";
import { fromStore } from "eventradio/store";
import { testSource } from "eventradio/testing";
import { fromWorker } from "eventradio/worker";
import { setup } from "./helper.js";
import { Peer } from "./socket-io-peer.js";
import { WorkerPeer } from "./worker-peer.js";

test("a keyed lookup returns the first subscriber's handle until its slot expires", () => {
  const options = setup();
  const feed = testSource({ quote: keyed(Number) }, { policy: { maxKeys: 1 } });
  const live = createClient({ feed: feed.source }, options);
  const { quote } = live.events.feed;
  const unused = quote("NOVA");
  quote("other");
  const first = quote("NOVA");
  expect(first).not.toBe(unused);
  expect(feed.starts).toBe(0);
  const stop = first.value.subscribe(() => {});
  feed.at(0).open();
  expect(quote("NOVA")).toBe(first);
  stop();
  options.clock.advance(99);
  expect(quote("NOVA")).toBe(first);
  options.clock.advance(1);
  expect(quote("NOVA")).not.toBe(first);
  const unwatch = unused.status.subscribe(() => {});
  expect(quote("NOVA")).toBe(unused);
  expect(feed.starts).toBe(1);
  unwatch();
  live.end();
});

test("a bad message releases its queue charge and the next complete value restores freshness", () => {
  const options = setup();
  const bad = new Error("Bad sample.");
  const feed = testSource({
    quote: latest((raw: unknown) => {
      if (raw === null) throw bad;
      return raw;
    }),
  });
  const trace: string[] = [];
  const live = createClient(
    { feed: feed.source },
    { ...options, trace: ({ code }) => trace.push(code) },
  );
  const { quote } = live.events.feed;
  const seen: unknown[] = [];
  quote.on((value) => seen.push(value));
  feed.at(0).open();
  feed.raw("quote", 1);
  const timers = options.clock.pending();
  feed.raw("quote", null);
  expect(options.errors[0]?.cause).toBe(bad);
  expect(trace.slice(-2)).toEqual(["loss", "error"]);
  expect(quote.status.getSnapshot()).toMatchObject({
    phase: "active",
    losses: 1,
    freshness: "stale",
  });
  expect(quote.value.getSnapshot()).toBe(1);
  for (let i = 0; i < 2000; i++) feed.raw("quote", undefined);
  expect(options.errors).toHaveLength(2001);
  expect(quote.status.getSnapshot().losses).toBe(2001);
  expect(options.clock.pending()).toBe(timers);
  feed.raw("quote", 2);
  expect(seen).toEqual([1, 2]);
  expect(quote.status.getSnapshot().freshness).toBe("current");
  expect(feed.at(0).leaves).toBe(0);
  live.end();
});

test("a throwing reporter can send more input, stop listening or end the session", () => {
  for (const finish of [false, true]) {
    const options = setup();
    const feed = local({
      quote: (raw: unknown) => {
        if (!raw) throw new Error("Bad sample.");
        return raw;
      },
    });
    const seen: unknown[] = [];
    const live = createClient(
      { feed: feed.source },
      {
        ...options,
        onError(problem) {
          options.onError(problem);
          if (options.errors.length === 1) feed.raw("quote", 3);
          else if (finish) live.end();
          else stop();
          throw new Error("Reporter failed.");
        },
      },
    );
    const { quote } = live.events.feed;
    const stop = quote.on((value) => {
      seen.push(value);
      if (value === 1) {
        feed.raw("quote", null);
        feed.raw("quote", 2);
      }
    });
    feed.raw("quote", 1);
    feed.raw("quote", null);
    if (!finish) expect(quote.status.getSnapshot().losses).toBe(2);
    feed.raw("quote", 4);
    expect(seen).toEqual([1, 2, 3]);
    expect(options.errors.map(({ code }) => code)).toEqual(["decode", "decode"]);
    if (!finish) expect(quote.status.getSnapshot().losses).toBe(3);
    live.end();
  }
});

for (const decode of ["page", "worker"] as const) {
  test(`a rejection on the ${decode} does not interrupt a worker batch`, async () => {
    const options = setup();
    const worker = new WorkerPeer();
    const feed = fromWorker(
      worker.open,
      {
        quote: latest((raw: unknown) => {
          if (raw === "bad") throw new Error("Rejected.");
          return Number(raw);
        }),
      },
      { decode },
    );
    const live = createClient({ feed }, options);
    const seen: number[] = [];
    const { quote } = live.events.feed;
    quote.on((n) => seen.push(n));
    await Promise.resolve();
    worker.reply(["ready", false, 1]);
    worker.reply(["joined", 1]);
    const checked = decode === "worker";
    worker.reply([
      "batch",
      [
        [1, 1, 1, 5000, checked],
        [1, checked ? { cause: new Error("Rejected.") } : "bad", 1, 5000, false],
        [1, 2, 1, 5000, checked],
      ],
    ]);
    expect(seen).toEqual([1, 2]);
    expect(quote.status.getSnapshot()).toMatchObject({
      phase: "active",
      losses: 1,
      freshness: "current",
    });
    expect(options.errors.map(({ code }) => code)).toEqual(["decode"]);
    expect(String(options.errors[0]?.cause)).toContain("Rejected.");
    live.end();
    expect(options.clock.pending()).toBe(0);
  });
}

test("a borrowed Socket.IO listener survives a rejected input", () => {
  const options = setup();
  const peer = new Peer();
  const feed = socketIO(peer, { quote: (raw: unknown) => raw });
  const live = createClient({ feed }, options);
  const seen: unknown[] = [];
  live.events.feed.quote.on((n) => seen.push(n));
  peer.up();
  peer.incoming("quote", 1);
  peer.incoming("quote", undefined);
  peer.incoming("quote", 2);
  expect(seen).toEqual([1, 2]);
  expect(options.errors.map(({ code }) => code)).toEqual(["decode"]);
  live.end();
});

test("a rejected initial store value waits for a new revision even with a reentrant reporter", () => {
  const options = setup();
  let notify = () => {};
  let value: unknown;
  const feed = fromStore(
    {
      getSnapshot: () => value,
      subscribe(fn) {
        notify = fn;
        return () => {};
      },
    },
    { decode: (raw: unknown) => raw },
  );
  const live = createClient(
    { feed },
    {
      ...options,
      onError(problem) {
        options.onError(problem);
        value = 7;
        notify();
      },
    },
  );
  const seen: unknown[] = [];
  live.events.feed.update.on((n) => seen.push(n));
  expect(seen).toEqual([7]);
  expect(options.errors.map(({ code }) => code)).toEqual(["decode"]);
  expect(options.clock.pending()).toBe(0);
  live.end();
});
