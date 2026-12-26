import { expect, test } from "bun:test";
import { createClient, latest, sampled, source, type Adapter, type Problem } from "eventradio";
import { local } from "eventradio/local";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";

test("removal takes effect in this publication and new handlers and watchers wait for the next", () => {
  const options = setup();
  const wire = testSource({ n: latest(Number) });
  const live = createClient({ input: wire.source }, options);
  const { n } = live.events.input;
  const log: string[] = [];
  n.on((value) => {
    log.push(`first ${value}`);
    if (value !== 1) return;
    stop();
    n.on((v) => log.push(`added ${v}`));
    n.value.subscribe(() => log.push(`value ${n.value.getSnapshot()}`));
    n.status.subscribe(() => log.push("new health"));
    wire.emit("n", 2);
  });
  const stop = n.on(() => log.push("removed"));
  n.on((value) => log.push(`last ${value}`));
  wire.at(0).open();
  wire.emit("n", 1);
  expect(log).toEqual(["first 1", "last 1", "first 2", "last 2", "added 2", "value 2"]);
  live.end();
});

test("a disconnect keeps the accepted change but revokes queued changes", () => {
  const options = setup();
  const wire = testSource({ n: latest(Number) });
  const live = createClient({ input: wire.source }, options);
  const log: number[] = [];
  live.events.input.n.on(() => {
    wire.emit("n", 2);
    wire.at(0).down();
  });
  live.events.input.n.on((n) => log.push(n));
  wire.at(0).open();
  wire.emit("n", 1);
  expect(log).toEqual([1]);
  expect(live.events.input.n.status.getSnapshot().freshness).toBe("stale");
  live.end();
});

test("a throwing reporter, a throwing watcher and rejected listeners cannot interrupt delivery", async () => {
  const options = setup();
  const wire = testSource({ n: Number });
  const live = createClient(
    { input: wire.source },
    {
      ...options,
      onError(problem) {
        options.onError(problem);
        throw new Error("reporter");
      },
    },
  );
  const { n } = live.events.input;
  const cause = new Error("view");
  const local: Problem[] = [],
    log: number[] = [];
  const reject = Promise.reject(cause);
  const late = Promise.withResolvers<void>();
  n.on(
    () => {
      throw cause;
    },
    {
      onError: (problem): unknown => {
        local.push(problem);
        return Promise.reject(cause);
      },
    },
  );
  n.on((): unknown => reject);
  n.on((): unknown => late.promise);
  n.on((v) => log.push(v));
  n.value.subscribe(() => {
    throw cause;
  });
  wire.at(0).open();
  wire.emit("n", 1);
  await reject.catch(() => {});
  expect(log).toEqual([1]);
  expect(local).toHaveLength(1);
  expect(local[0]).toMatchObject({ source: "input", event: "n", code: "listener", cause });
  expect(local[0]?.message).toContain("input.n");
  expect(live.status.input.getSnapshot().phase).toBe("open");
  live.end();
  late.reject(cause);
  await late.promise.catch(() => {});
  expect(options.errors.map((p) => p.cause)).toEqual([cause, cause]);
});

test("a lost connection logs the retry without an absent cause", () => {
  const { clock } = setup();
  const mail = testSource({ unread: Number });
  const live = createClient({ mail: mail.source }, { clock });
  const log: unknown[][] = [];
  const before = console.error;
  try {
    console.error = (...args: unknown[]) => {
      log.push(args);
    };
    live.events.mail.unread.on(() => {});
    mail.at(0).open();
    mail.at(0).down();
    clock.advance(125);
    expect(mail.starts).toBe(2);
  } finally {
    console.error = before;
    live.end();
  }
  expect(log).toEqual([["mail has no connection. Retrying."]]);
});

test("without a reporter the console receives both the message and the original cause", () => {
  const options = setup();
  const wire = testSource({ n: Number });
  const live = createClient({ input: wire.source }, { clock: options.clock });
  const cause = new Error("handler");
  live.events.input.n.on(() => {
    throw cause;
  });
  const log: unknown[] = [];
  const before = console.error;
  try {
    console.error = (...args: unknown[]) => {
      log.push(...args);
    };
    wire.at(0).open();
    wire.emit("n", 1);
  } finally {
    console.error = before;
    live.end();
  }
  expect(log).toEqual([expect.stringContaining("input.n"), cause]);
});

for (const where of ["create", "factory", "start", "join", "release", "probe", "stop"]) {
  test(`an adapter throwing in ${where} cannot change another source`, () => {
    const options = setup();
    const cause = new Error(where);
    let stops = 0;
    function check(step: string) {
      if (step === where) throw cause;
    }
    const adapter: Adapter = {
      owner: "owned",
      create() {
        check("create");
        return (attempt) => {
          check("factory");
          return {
            start() {
              check("start");
              attempt.ready((sink) => {
                check("join");
                sink.joined();
                return () => check("release");
              });
            },
            probe() {
              check("probe");
            },
            stop() {
              stops++;
              check("stop");
            },
          };
        };
      },
    };
    const a = testSource({ n: Number }),
      b = testSource({ n: Number }),
      c = testSource({ n: Number }),
      d = testSource({ n: Number });
    const bad = source(adapter, { n: Number }, { silenceMs: 10, keepMs: 0 });
    const live = createClient({ bad, a: a.source, b: b.source, c: c.source, d: d.source }, options);
    const log: number[] = [];
    for (const name of ["a", "b", "c", "d"] as const) live.events[name].n.on((n) => log.push(n));
    for (const wire of [a, b, c, d]) wire.at(0).open();
    const stop = live.events.bad.n.on(() => {});
    if (where === "probe") options.clock.advance(10);
    stop();
    for (const [i, wire] of [a, b, c, d].entries()) wire.emit("n", i);
    expect(log).toEqual([0, 1, 2, 3]);
    expect(options.errors.map((p) => p.cause)).toEqual([cause]);
    expect(stops).toBe(where === "create" || where === "factory" ? 0 : 1);
    live.end();
    expect(options.clock.pending()).toBe(0);
  });
}

test("an input decoder runs once per raw event and never for trusted values or other routes", () => {
  const options = setup();
  const cause = new Error("not a string");
  let calls = 0;
  const wire = testSource({
    n(raw) {
      calls++;
      if (typeof raw !== "string") throw cause;
      return Number(raw);
    },
    other: Number,
  });
  const live = createClient({ feed: wire.source }, options);
  const log: number[] = [];
  const { n, other } = live.events.feed;
  n.on((v) => log.push(v));
  n.on((v) => log.push(-v));
  other.on((v) => log.push(v));
  wire.at(0).open();
  wire.raw("n", "2");
  wire.emit("n", 3);
  wire.raw("n", 4);
  wire.emit("other", 5);
  expect(log).toEqual([2, -2, 3, -3, 5]);
  expect(calls).toBe(2);
  expect(n.status.getSnapshot().freshness).toBe("stale");
  expect(options.errors[0]?.cause).toBe(cause);
  options.clock.advance(125);
  wire.raw("n", "6");
  expect(log.slice(-2)).toEqual([6, -6]);
  expect(wire.starts).toBe(1);
  live.end();
});

test("a synchronous validation error is not diagnosed as returning a promise", () => {
  const options = setup();
  const cause = new TypeError("Expected a number.");
  const input = local({
    price(raw) {
      if (typeof raw !== "number") throw cause;
      return raw;
    },
  });
  const client = createClient({ market: input.source }, options);
  client.events.market.price.on(() => {});
  input.raw("price", "not a number");
  client.end();
  expect(options.errors).toHaveLength(1);
  expect(options.errors[0]?.cause).toBe(cause);
  expect(options.errors[0]?.message).not.toContain("promise");
});

test("a sampling interval error identifies the source as well as the event", () => {
  const options = setup();
  const client = createClient({ market: local({ price: Number }).source }, options);
  try {
    expect(() => sampled(client.events.market.price, 0)).toThrow(/market\.price/);
  } finally {
    client.end();
  }
});
