import { expect, test } from "bun:test";
import { createClient, type Trace } from "eventradio";
import { ordered, type Order, type Recovery } from "eventradio/ordered";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";

const options = {
  mode: "linked",
  decode: Number,
  position: (n) => n,
  previous: (n) => n - 1,
  snapshot: () => Promise.resolve(41),
  readSnapshot: (raw) => ({ at: Number(raw), state: 100 }),
  apply: (state, n) => state + n,
} satisfies Order<number, number>;

type Linked = Extract<Order<number, number>, { mode: "linked" }>;

function fixture(overrides: Partial<Linked>, trace: Trace = () => {}) {
  const time = setup();
  const wire = testSource({ change: ordered({ ...options, ...overrides }) });
  const client = createClient({ feed: wire.source }, { ...time, trace });
  const { change } = client.events.feed;
  const seen: number[] = [];
  change.on((n) => seen.push(n));
  return {
    ...time,
    wire,
    client,
    seen,
    state: change.value.getSnapshot,
    status: change.status.getSnapshot,
    end() {
      client.end();
      expect(time.clock.pending()).toBe(0);
    },
  };
}

test("JavaScript callers get a setup error for an unknown mode or a missing callback", () => {
  for (const mode of [undefined, "link"])
    expect(() => ordered({ ...options, mode } as never)).toThrow(/mode/);
  for (const name of ["decode", "position", "previous", "snapshot", "readSnapshot", "apply"])
    expect(() => ordered({ ...options, [name]: undefined })).toThrow(name);
  for (const name of ["bytes", "replay", "seed"])
    expect(() => ordered({ ...options, [name]: false })).toThrow(name);
  for (const name of ["decode", "position"])
    expect(() =>
      ordered({ mode: "increasing", decode: Number, position: Number, [name]: 0 }),
    ).toThrow(name);
});

test("each configured limit must be a positive safe integer", () => {
  for (const invalid of [{ count: 0 }, { bytes: 1.5 }, { ageMs: Infinity }]) {
    const limits = { count: 1, bytes: 1024, ageMs: 100, ...invalid };
    expect(() => ordered({ ...options, limits })).toThrow(RangeError);
  }
});

for (const name of ["position", "previous", "bytes", "seed"]) {
  test(`a rejected promise from ${name} is observed and reported once`, async () => {
    const feed = fixture({ [name]: () => Promise.reject(new Error("Invalid result.")) });
    feed.wire.at(0).open();
    await Promise.resolve();
    if (name !== "seed") feed.wire.raw("change", 42);
    await Promise.resolve();
    expect(feed.seen).toEqual([]);
    expect(feed.errors).toHaveLength(1);
    expect(feed.errors[0]).toMatchObject({ code: "decode", source: "feed", event: "change" });
    expect(String(feed.errors[0]!.cause)).toContain("synchronous");
    feed.end();
  });
}

for (const code of ["snapshot", "replay"]) {
  for (const stop of ["end", "pause"] as const) {
    test(`${stop} in the ${code} trace cancels the request before it starts`, () => {
      const calls: string[] = [];
      const feed = fixture(
        {
          ...(code === "replay" && { seed: () => ({ at: 41, state: 100 }) }),
          snapshot: () => Promise.resolve(calls.push("snapshot")),
          replay() {
            calls.push("replay");
            return Promise.resolve("expired" as const);
          },
        },
        (entry) => {
          if (entry.code === code) feed.client[stop]();
        },
      );
      feed.wire.at(0).open();
      expect(calls).toEqual([]);
      expect(feed.status().phase).toBe(stop === "end" ? "ended" : "waiting");
      feed.end();
    });
  }
}

test("refusing the channel from the gap trace cannot be undone by recovery", async () => {
  const feed = fixture({}, ({ code }) => {
    if (code === "gap") feed.wire.at(0).joins[0]!.refuse();
  });
  feed.wire.at(0).open();
  await Promise.resolve();
  feed.wire.raw("change", 43);
  feed.clock.advance(5000);
  expect(feed.status().phase).toBe("refused");
  expect(feed.wire.at(0).joins).toHaveLength(1);
  expect(feed.errors.map((error) => error.code)).toEqual(["refused"]);
  feed.end();
});

test("pausing when replay finds a buffered copy stops the reducer", async () => {
  const reduced: number[] = [];
  const feed = fixture(
    {
      seed: () => ({ at: 41, state: 100 }),
      replay: () => Promise.resolve({ head: 42, end: 42, items: [42] }),
      apply(state, change) {
        reduced.push(change);
        return state + change;
      },
    },
    ({ code }) => {
      if (code === "duplicate") feed.client.pause();
    },
  );
  feed.wire.at(0).open();
  feed.wire.raw("change", 42);
  await Promise.resolve();
  expect(feed.status().phase).toBe("waiting");
  expect(feed.state()).toEqual({ at: 41, state: 100 });
  expect(reduced).toEqual([]);
  feed.end();
});

test("neither loading a seed nor confirming its position is a snapshot replacement", async () => {
  const codes: string[] = [];
  const feed = fixture({ seed: () => ({ at: 41, state: 10 }) }, ({ code }) => codes.push(code));
  feed.wire.at(0).open();
  await Promise.resolve();
  expect(feed.state()).toEqual({ at: 41, state: 10 });
  expect(feed.status().freshness).toBe("current");
  expect(codes).toContain("snapshot");
  expect(codes).not.toContain("restored");
  feed.end();
});

for (const reader of ["seed", "readSnapshot"]) {
  test(`pausing during ${reader} discards the checkpoint before the next attempt`, async () => {
    const starts: Recovery[] = [];
    const feed = fixture({
      [reader]() {
        feed.client.pause();
        return { at: 41, state: 100 };
      },
      snapshot(request: Recovery) {
        starts.push(request);
        return Promise.resolve(41);
      },
      replay: () => Promise.resolve("refused" as const),
    });
    feed.wire.at(0).open();
    await Promise.resolve();
    feed.client.resume();
    feed.wire.at(1).open();
    expect(starts).toHaveLength(reader === "seed" ? 1 : 2);
    expect(starts.at(-1)?.after).toBeUndefined();
    expect(starts.at(-1)?.through).toBeUndefined();
    expect(feed.state()).toBeUndefined();
    feed.end();
  });
}
