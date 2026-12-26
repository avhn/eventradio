import { expect, test } from "bun:test";
import fc from "fast-check";
import { createClient, type Problem } from "eventradio";
import { ordered, type Replay } from "eventradio/ordered";
import { fakeClock, testSource } from "eventradio/testing";

const moves = ["next", "skip", "old", "repeat", "drop", "sleep", "expire", "pages"] as const;
type Move = (typeof moves)[number];

// Only the server knows the complete log. A linked stream can have large gaps in its numbers.
function journal(sparse: boolean) {
  const entries = [{ at: 1, after: 0 }];
  const last = () => entries.at(-1)!;
  function append() {
    const after = last().at;
    const at = after + (sparse ? entries.length ** 2 + 3 : 1);
    entries.push({ at, after });
    return last();
  }
  const through = (end: number) => entries.filter((e) => e.at <= end);
  const snapshot = () => ({ at: last().at, state: entries.map((e) => e.at) });
  return { entries, last, append, through, snapshot };
}

type Entry = { at: number; after: number };
type Cut = { at: number; state: number[] };

function readSnapshot(raw: unknown): Cut {
  if (
    raw &&
    typeof raw === "object" &&
    "at" in raw &&
    typeof raw.at === "number" &&
    "state" in raw &&
    Array.isArray(raw.state) &&
    raw.state.every((n) => typeof n === "number")
  ) {
    return { at: raw.at, state: raw.state };
  }
  throw new Error("journal.entry: Send a position and the complete journal.");
}

function response<T>() {
  const { promise, resolve } = Promise.withResolvers<T>();
  return {
    promise,
    reply: async (body: T) => {
      resolve(body);
      await promise;
    },
  };
}

function decode(raw: unknown): Entry {
  if (
    raw &&
    typeof raw === "object" &&
    "at" in raw &&
    typeof raw.at === "number" &&
    "after" in raw &&
    typeof raw.after === "number"
  )
    return { at: raw.at, after: raw.after };
  throw new Error("journal.entry: Send a position and its predecessor.");
}

const position = (entry: Entry) => entry.at;

async function compare(mode: "dense" | "linked", script: readonly Move[]) {
  const server = journal(mode === "linked");
  const clock = fakeClock();
  const errors: Problem[] = [];
  const pages: {
    after: unknown;
    head: unknown;
    next: string | undefined;
    reply: (body: Replay) => Promise<void>;
  }[] = [];
  const cuts: { reply: (entry: Cut) => Promise<void> }[] = [];
  const rule = ordered({
    ...(mode === "dense" ? { mode } : { mode, previous: (entry: Entry) => entry.after }),
    decode,
    position,
    readSnapshot,
    apply: (state, entry) => [...state, entry.at],
    snapshot() {
      const cut = response<Cut>();
      cuts.push(cut);
      return cut.promise;
    },
    replay({ after, head, next }) {
      const page = response<Replay>();
      pages.push({ after, head, next, reply: page.reply });
      return page.promise;
    },
  });
  const wire = testSource({ entry: rule }, { owner: "borrowed" });
  const client = createClient({ journal: wire.source }, { clock, onError: (e) => errors.push(e) });
  const channel = client.events.journal.entry;
  const actual: number[] = [];
  const expected: number[] = [];
  const published: number[] = [];
  channel.status.subscribe(() => {
    if (channel.status.getSnapshot().freshness === "current") {
      published.push(Number(channel.value.getSnapshot()?.at));
    }
  });
  channel.on((entry) => actual.push(entry.at));
  let cursor = server.last().at;
  function check(current: boolean) {
    expect(channel.value.getSnapshot()).toEqual({
      at: cursor,
      state: server.through(cursor).map(position),
    });
    expect(channel.status.getSnapshot().freshness).toBe(current ? "current" : "stale");
    expect(actual).toEqual(expected);
    for (const at of published.splice(0)) {
      expect(current).toBe(true);
      expect(at).toBe(cursor);
    }
    expect(errors).toEqual([]);
  }
  const peer = wire.at(0);
  peer.open();
  expect(cuts).toHaveLength(1);
  await cuts.shift()!.reply(server.snapshot());
  check(true);

  for (const move of script) {
    const old = server.last();
    const losses = channel.status.getSnapshot().losses;
    const offline = move === "drop" || move === "sleep";
    const missing = move === "skip" || move === "expire" || move === "pages";
    if (offline) {
      peer.down();
      check(false);
      if (move === "sleep") clock.jump(60_000);
      server.append();
      peer.open();
      check(false);
    } else {
      if (missing) server.append();
      const event =
        move === "old" ? (server.entries[1] ?? old) : move === "repeat" ? old : server.append();
      wire.raw("entry", event);
      if (!missing && event.at > cursor) {
        cursor = event.at;
        expected.push(cursor);
      }
      check(!missing);
    }
    expect(channel.status.getSnapshot().losses).toBe(losses + (offline || missing ? 1 : 0));
    if (offline || missing) {
      expect(pages).toHaveLength(1);
      const page = pages.shift()!;
      expect(page).toMatchObject({ after: old.at, head: undefined, next: undefined });
      const head = server.last().at;
      const missed = server.through(head).filter((e) => e.at > old.at);
      // The HTTP cut is pinned. New live data can overlap it or follow it.
      const suffix = server.append();
      for (const entry of [suffix, suffix, ...missed.slice().reverse()]) {
        wire.raw("entry", entry);
        check(false);
      }
      if (move === "expire") {
        await page.reply("expired");
        check(false);
        expect(cuts).toHaveLength(1);
        await cuts.shift()!.reply(server.snapshot());
      } else {
        if (move === "pages") {
          const first = missed[0]!;
          await page.reply({ head, end: first.at, next: "tail", items: [first] });
          cursor = first.at;
          expected.push(cursor);
          check(false);
          expect(pages).toHaveLength(1);
          const tail = pages.shift()!;
          expect(tail).toMatchObject({ after: cursor, head, next: "tail" });
          await tail.reply({ head, end: head, items: missed });
        } else {
          await page.reply({ head, end: head, items: [...missed.slice().reverse(), missed[0]!] });
        }
        for (const e of server.entries) if (e.at > cursor) expected.push(e.at);
      }
      cursor = suffix.at;
      check(true);
    }
    expect(pages).toHaveLength(0);
    expect(cuts).toHaveLength(0);
  }
  client.end();
  expect(clock.pending()).toBe(0);
}

for (const mode of ["dense", "linked"] as const) {
  test(`${mode} delivery and state agree with the server log at every step`, async () => {
    await fc.assert(
      fc.asyncProperty(fc.array(fc.constantFrom(...moves), { maxLength: 25 }), (script) =>
        compare(mode, script),
      ),
      { seed: 31241, numRuns: 100 },
    );
  });
}

test("increasing accepts only new highs across breaks and never claims complete history", () => {
  fc.assert(
    fc.property(fc.array(fc.integer({ min: -2, max: 14 }), { maxLength: 80 }), (script) => {
      const clock = fakeClock();
      // A new epoch starts at zero. The reference can compare the original numbers directly.
      const increasing = ordered({
        mode: "increasing",
        decode,
        position: ({ at }) => ({ epoch: Math.floor(at / 5), seq: at % 5 }),
      });
      const wire = testSource({ entry: increasing }, { owner: "borrowed", policy: { keepMs: 0 } });
      const client = createClient({ journal: wire.source }, { clock });
      const channel = client.events.journal.entry;
      const observed: number[] = [];
      const sent: number[] = [];
      const expected: number[] = [];
      const listen = () => channel.on((entry) => observed.push(entry.at));
      let stop = listen();
      let peer = wire.at(0);
      peer.open();
      let value: Entry | undefined;
      for (const n of script) {
        if (n === -2) {
          stop();
          clock.advance(0);
          stop = listen();
          peer = wire.at(wire.starts - 1);
          peer.open();
          value = undefined;
        } else if (n === -1) {
          peer.down();
          expect(channel.status.getSnapshot().freshness).toBe("stale");
          peer.open();
        } else {
          const entry = { at: n, after: 0 };
          wire.raw("entry", entry);
          if (sent.every((prior) => prior < n)) {
            value = entry;
            expected.push(n);
          }
          sent.push(n);
        }
        expect(channel.value.getSnapshot()).toEqual(value);
        expect(channel.status.getSnapshot().freshness).not.toBe("current");
        expect(observed).toEqual(expected);
      }
      client.end();
      expect(clock.pending()).toBe(0);
    }),
    { seed: 31431, numRuns: 150 },
  );
});
