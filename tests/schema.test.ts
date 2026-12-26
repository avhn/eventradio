import { expect, test } from "bun:test";
import { type } from "arktype";
import { createClient, keyed, latest, type Decoder } from "eventradio";
import { local } from "eventradio/local";
import { poll } from "eventradio/poll";
import { push } from "eventradio/push";
import { schema } from "eventradio/schema";
import { socketIO } from "eventradio/socket-io";
import { fromStore } from "eventradio/store";
import { testSource } from "eventradio/testing";
import { fromWorker } from "eventradio/worker";
import * as v from "valibot";
import { z } from "zod";
import { quotes } from "../examples/recipes/schema.js";
import { setup } from "./helper.js";
import { Peer } from "./socket-io-peer.js";
import { network } from "./wire.js";

test("the quote recipe converts price text and fills a missing currency before publication", () => {
  const time = setup();
  const { make, sockets } = network();
  const live = createClient({ market: quotes({ make }) }, time);
  const quote = live.events.market.quote("NOVA");
  const seen: string[] = [];
  quote.on(({ last, currency }) => seen.push(`${last.toFixed(2)} ${currency}`));
  const socket = sockets[0]!;
  socket.open();
  socket.message('{"event":"quote","key":"NOVA","data":{"last":"12.5"}}');
  socket.message('{"event":"quote","key":"NOVA","data":{"last":"11","currency":"EUR"}}');
  expect(seen).toEqual(["12.50 USD", "11.00 EUR"]);
  expect(quote.value.getSnapshot()).toEqual({ last: 11, currency: "EUR" });
  expect(time.errors).toEqual([]);
  socket.message('{"event":"quote","key":"NOVA","data":{"last":"not-a-price"}}');
  expect(seen).toEqual(["12.50 USD", "11.00 EUR"]);
  expect(quote.value.getSnapshot()).toEqual({ last: 11, currency: "EUR" });
  expect(quote.status.getSnapshot().freshness).toBe("stale");
  expect(time.errors.map(({ message }) => message)).toEqual([
    "market.quote reported decode. Check the input at last.",
  ]);
  live.end();
});

const invalid = "not-for-logs";

for (const [name, decode] of [
  ["Zod", schema(z.object({ bids: z.array(z.object({ price: z.number(invalid) })) }))],
  ["Valibot", schema(v.object({ bids: v.array(v.object({ price: v.number() })) }))],
  ["ArkType", schema(type({ bids: type({ price: "number" }).array() }))],
] as const) {
  test(`${name} reports the field and index, not the rejected value, issue text or channel key`, () => {
    const time = setup();
    const wire = testSource({ quote: keyed(latest(decode)) });
    const live = createClient({ market: wire.source }, time);
    const quote = live.events.market.quote("private-key");
    const seen: number[] = [];
    quote.on(({ bids }) => seen.push(bids[0]!.price));
    wire.at(0).open();
    const send = (price: unknown) => wire.raw("quote", ["private-key"], { bids: [{ price }] });
    send(7);
    send(invalid);
    expect(seen).toEqual([7]);
    expect(quote.value.getSnapshot()?.bids[0]?.price).toBe(7);
    expect(quote.status.getSnapshot().freshness).toBe("stale");
    expect(time.errors).toMatchObject([
      {
        code: "decode",
        source: "market",
        event: "quote",
        message: "market.quote reported decode. Check the input at bids[0].price.",
      },
    ]);
    expect(String(time.errors[0]!.cause)).toBe("TypeError: Check the input at bids[0].price.");
    time.clock.advance(125);
    send(9);
    expect(seen).toEqual([7, 9]);
    expect(quote.status.getSnapshot().freshness).toBe("current");
    live.end();
  });
}

test("a local raw event is transformed once for all listeners and a trusted emit skips validation", () => {
  let checks = 0;
  const read = schema(
    z.string().transform((text) => {
      checks++;
      return { count: Number(text) };
    }),
  );
  const bus = local({ notify: read });
  const time = setup();
  const live = createClient({ bus: bus.source }, time);
  const { notify } = live.events.bus;
  const seen: { count: number }[] = [];
  bus.raw("notify", "0");
  notify.on((value) => seen.push(value));
  notify.value.subscribe(() => seen.push(notify.value.getSnapshot()!));
  bus.raw("notify", "12");
  bus.emit("notify", { count: 13 });
  expect(checks).toBe(1);
  expect(seen.map(({ count }) => count)).toEqual([12, 12, 13, 13]);
  expect(seen[0]).toBe(seen[1]);
  expect(time.errors).toEqual([]);
  live.end();
});

function reject(decode: Decoder<unknown>, raw: unknown = invalid) {
  const time = setup();
  const bus = local({ bid: decode });
  const live = createClient({ market: bus.source }, time);
  const seen: unknown[] = [];
  live.events.market.bid.on((value) => seen.push(value));
  bus.raw("bid", raw);
  expect(seen).toEqual([]);
  expect(time.errors).toHaveLength(1);
  live.end();
  return time.errors[0]!;
}

test("a malformed or unsupported schema is rejected before subscribing", () => {
  const validate = () => ({ value: 1 });
  for (const properties of [
    { vendor: "other", version: 2, validate },
    { version: 1, validate },
    { vendor: "demo", version: 1 },
  ] as const) {
    // @ts-expect-error JavaScript callers do not get these checks at compile time.
    expect(() => schema({ "~standard": properties })).toThrow(
      "Use a Standard Schema v1 validator.",
    );
  }
});

test("a root issue does not copy a vendor message or require a path", () => {
  const problem = reject(schema(v.number()));
  expect(problem.message).toBe("market.bid reported decode. Check the input against the schema.");
  expect(String(problem.cause)).not.toContain(invalid);
});

test("a path can mix keys and segments without exposing their other properties", () => {
  const issue = {
    get message(): string {
      throw new Error(invalid);
    },
    path: ["order.book", { key: 2, input: invalid }, { key: "" }, Symbol(invalid), "last"],
  };
  const decode = schema({
    "~standard": { version: 1, vendor: "demo", validate: () => ({ issues: [issue] }) },
  });
  expect(() => decode(invalid)).toThrow('Check the input at ["order.book"][2][""][symbol].last.');
});

test("rejected dictionary keys are data, even when they started as array elements", () => {
  const key = "PrivateLabel";
  const labels = z
    .array(z.string())
    .transform((values) => Object.fromEntries(values.map((value) => [value, true])))
    .pipe(z.record(z.string().regex(/^ok_/), z.boolean()));
  const record = v.record(v.pipe(v.string(), v.regex(/^ok_/)), v.boolean());
  for (const problem of [
    reject(schema(z.object({ labels })), { labels: [key] }),
    reject(schema(v.object({ labels: record })), { labels: { [key]: true } }),
  ]) {
    expect(problem.message).toBe("market.bid reported decode. Check the input at labels[field].");
    expect(String(problem.cause)).toBe("TypeError: Check the input at labels[field].");
  }
});

test("diagnostics stop at untrusted segments and bound the entire path", () => {
  for (const path of [
    ["labels", invalid.repeat(4000)],
    ["labels", "line\nbreak"],
    ["labels", ...Array<string>(100).fill("nested"), invalid],
  ]) {
    const problem = reject(
      schema({
        "~standard": {
          version: 1,
          vendor: "demo",
          validate: () => ({ issues: [{ path, message: invalid }] }),
        },
      }),
    );
    for (const text of [problem.message, String(problem.cause)]) {
      expect(text.length < 256).toBe(true);
      expect(text).toContain("labels");
      expect(text).toEndWith("[field].");
      expect(text).not.toContain(invalid);
    }
  }
});

test("a throwing then getter cannot pass the schema output to a reporter", () => {
  const raw: unknown = {
    payload: invalid,
    get then(): never {
      throw raw;
    },
  };
  const problem = reject(schema(z.unknown()), raw);
  expect(problem.cause).not.toBe(raw);
  expect(problem.message).toBe(
    "market.bid reported decode. The schema threw an error. Check its validation code.",
  );
  expect(String(problem.cause)).not.toContain(invalid);
  expect(reject(() => raw).cause).toBe(raw);
});

test("a successful schema output is checked for a promise only once, including store samples", () => {
  const time = setup();
  const decode = schema(z.unknown());
  let reads = 0;
  const raw = {
    get then() {
      if (++reads > 1) throw new Error(invalid);
      return undefined;
    },
  };
  const bus = local({ update: latest(decode) });
  const store = fromStore({ getSnapshot: () => raw, subscribe: () => () => {} }, { decode });
  const live = createClient({ bus: bus.source, store }, time);
  try {
    live.events.bus.update.on(() => {});
    bus.raw("update", raw);
    expect(live.events.bus.update.value.getSnapshot()).toBe(raw);
    expect(reads).toBe(1);
    reads = 0;
    live.events.store.update.on(() => {});
    expect(live.events.store.update.value.getSnapshot()).toBe(raw);
    expect(reads).toBe(1);
    expect(time.errors).toEqual([]);
  } finally {
    live.end();
  }
});

test("a schema cannot publish a promise inside a successful validation result", async () => {
  const pending = Promise.withResolvers<number>();
  const problem = reject(schema(z.unknown()), pending.promise);
  expect(problem.message).toBe(
    "market.bid reported decode. The schema returned a promise. Use a synchronous schema.",
  );
  pending.reject(new Error(invalid));
  await Promise.resolve();
});

test("an asynchronous schema fails synchronously, even when its promise rejects later", async () => {
  const pending = Promise.withResolvers<number>();
  for (const decode of [
    schema(z.string().transform((s) => Promise.resolve(s.length))),
    schema(
      v.pipeAsync(
        v.string(),
        v.transformAsync(() => pending.promise),
      ),
    ),
  ]) {
    const problem = reject(decode);
    expect(problem.message).toBe(
      "market.bid reported decode. The schema returned a promise. Use a synchronous schema.",
    );
  }
  pending.reject(new Error(invalid));
  await Promise.resolve();
});

test("a throwing validator cannot copy its input into the problem or its cause", () => {
  const broken = v.pipe(
    v.string(),
    v.transform((text): number => {
      throw new Error(text);
    }),
  );
  const problem = reject(schema(broken));
  expect(problem.message).toBe(
    "market.bid reported decode. The schema threw an error. Check its validation code.",
  );
  expect(String(problem.cause)).not.toContain(invalid);
});

test("a decoder outside the schema adapter keeps its original cause and a generic message", () => {
  const cause = new TypeError(invalid);
  const problem = reject(() => {
    throw cause;
  });
  expect(problem.message).toBe("market.bid reported decode. Check the input.");
  expect(problem.cause).toBe(cause);
});

test("worker validation passes only recognized schema hints to the page", async () => {
  const time = setup();
  const done = Promise.withResolvers<void>();
  const inbox = fromWorker(
    () => new Worker(new URL("./schema-host.ts", import.meta.url).href),
    {
      update: latest(schema(z.object({ labels: z.array(z.number()) }))),
      pending: Number,
      ordinary: Number,
    },
    { decode: "worker" },
  );
  const live = createClient(
    { inbox },
    {
      clock: time.clock,
      onError(problem) {
        if (problem.code !== "decode") return done.reject(problem.message);
        time.onError(problem);
        if (time.errors.length === 3) done.resolve();
      },
    },
  );
  try {
    const unexpected = () => done.reject(new Error("An invalid value reached a listener."));
    live.events.inbox.update.on(unexpected);
    live.events.inbox.pending.on(unexpected);
    live.events.inbox.ordinary.on(unexpected);
    await done.promise;
    expect(time.errors.map((p) => p.message)).toEqual([
      "inbox.update reported decode. Check the input at labels[0].",
      "inbox.pending reported decode. The schema returned a promise. Use a synchronous schema.",
      "inbox.ordinary reported decode. Check the input.",
    ]);
    expect(time.errors.map((p) => String(p.cause))).toEqual([
      "TypeError: Check the input at labels[0].",
      "TypeError: The schema returned a promise. Use a synchronous schema.",
      `TypeError: ${invalid}`,
    ]);
  } finally {
    live.end();
  }
  expect(time.clock.pending()).toBe(0);
});

test("a store notification, a socket event and a poll response use the same decoder", async () => {
  const time = setup();
  const peer = new Peer();
  let notify = () => {};
  let value = "3";
  const decode = schema(type("string.integer.parse"));
  const events = { count: latest(decode) };
  const live = createClient(
    {
      inbox: poll(() => ({ nextMs: 1000, change: { event: "count" as const, raw: "1" } }), events),
      chat: socketIO(peer, events),
      desk: fromStore(
        {
          getSnapshot: () => value,
          subscribe(handle) {
            notify = handle;
            return () => {};
          },
        },
        { decode },
      ),
    },
    time,
  );
  const seen: number[] = [];
  const record = (n: number) => seen.push(n);
  live.events.inbox.count.on(record);
  await Promise.resolve();
  live.events.chat.count.on(record);
  peer.up();
  peer.incoming("count", "2");
  live.events.desk.update.on(record);
  value = "4";
  notify();
  expect(seen).toEqual([1, 2, 3, 4]);
  expect(time.errors).toEqual([]);
  live.end();
  expect(time.clock.pending()).toBe(0);
  expect(peer.listenersLeft()).toEqual([]);
});

test("a push listener can decode its own envelope before the audience and duplicate checks", () => {
  const time = setup();
  const decode = schema(
    v.pipe(
      v.object({ data: v.unknown() }),
      v.transform(({ data }) => data),
    ),
  );
  const alerts = push(
    (receive) => {
      for (const audience of ["other", "desk", "desk"]) {
        receive(decode({ data: { audience, id: "A7" } }));
      }
      return () => {};
    },
    { audience: "desk" },
  );
  const live = createClient({ alerts }, time);
  const seen: string[] = [];
  live.events.alerts.hint.on(({ audience }) => seen.push(audience));
  expect(seen).toEqual(["desk"]);
  expect(live.events.alerts.hint.status.getSnapshot().freshness).toBe("unknown");
  expect(time.errors).toEqual([]);
  live.end();
});
