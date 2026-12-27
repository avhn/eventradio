import { expect, test } from "bun:test";
import fc from "fast-check";
import { createClient } from "eventradio";
import { ordered, type Position, type Replay } from "eventradio/ordered";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";

// The server numbers entries continuously but restarts the wire sequence every 16 entries.
// Each request takes its cut immediately. Answers can arrive after further writes or a new join.
async function follow(linked: boolean, steps: readonly number[]) {
  const time = setup();
  let head = 0;
  function position(n: number) {
    const index = n % 16;
    return { epoch: Math.floor(n / 16), seq: linked ? index ** 2 : index };
  }
  function prefix(n: number) {
    return Array.from({ length: (n % 16) + 1 }, (_, i) => n - (n % 16) + i);
  }
  const pending: ((wrong: boolean) => Promise<void>)[] = [];
  function hold<T>(answer: (wrong: boolean) => T) {
    const { promise, resolve } = Promise.withResolvers<T>();
    pending.push(async (wrong) => {
      resolve(answer(wrong));
      await promise;
    });
    return promise;
  }
  function replay(after: Position, cut: number, wrong: boolean): Replay {
    const end = position(cut);
    const changes = prefix(cut).filter(
      (n) => position(n).seq > (typeof after === "number" ? after : after.seq),
    );
    if (wrong) changes.shift();
    else if (changes.length) changes.push(changes[0]!);
    return { head: end, end, items: changes.reverse() };
  }
  const entry = ordered<number, number[]>({
    ...(linked ? { mode: "linked", previous: (n) => position(n - 1) } : { mode: "dense" }),
    decode: Number,
    position,
    snapshot({ through }) {
      const cut = head;
      // A lie about a completely unseen tail is undetectable. Go below a known position.
      const old = typeof through === "object" ? through.epoch * 16 - 1 : -1;
      return hold((wrong) => (wrong ? old : cut));
    },
    readSnapshot: (raw) => ({ at: position(Number(raw)), state: prefix(Number(raw)) }),
    replay({ after }) {
      const cut = head;
      return hold((wrong) => replay(after!, cut, wrong));
    },
    apply: (state, n) => [...state, n],
  });
  const wire = testSource(
    { entry },
    { owner: "borrowed", policy: { retryMinMs: 2, retryMaxMs: 2 } },
  );
  const live = createClient({ log: wire.source }, time);
  const channel = live.events.log.entry;
  const observations: unknown[] = [];
  function observe() {
    if (channel.status.getSnapshot().freshness === "current")
      observations.push({ head, value: channel.value.getSnapshot() });
  }
  channel.status.subscribe(observe);
  channel.value.subscribe(observe);
  channel.on(observe);
  function check() {
    observe();
    for (const row of observations.splice(0))
      expect(row).toEqual({ head, value: { at: position(head), state: prefix(head) } });
  }
  const peer = wire.at(0);
  peer.open();
  await pending.shift()!(false);
  check();
  for (const step of steps) {
    time.clock.advance(1);
    if (step === 0) {
      peer.down();
      head++;
      peer.open();
    } else if (step < 4) await pending.shift()?.(step === 1);
    else if (step === 4) {
      if (head % 16) wire.raw("entry", head);
    } else {
      // Skip up to two entries. Sequence zero is a snapshot, not a linked change.
      head += step - 4;
      if (head % 16 === 0) head++;
      wire.raw("entry", head);
      if (head > 16) wire.raw("entry", head - 16);
    }
    check();
  }
  // Even a correct cut can be too old to bridge a gap. Allow the retry at the final head.
  for (let i = 0; i < steps.length + 3; i++) {
    time.clock.advance(2);
    const answer = pending.shift();
    if (!answer) break;
    await answer(false);
    check();
  }
  expect(pending).toHaveLength(0);
  expect(channel.status.getSnapshot().freshness).toBe("current");
  expect(time.errors.every(({ code }) => code === "recovery")).toBe(true);
  live.end();
  expect(time.clock.pending()).toBe(0);
}

for (const mode of ["dense", "linked"]) {
  test(`${mode} current values match every entry in the server epoch despite late and incomplete answers`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.integer({ min: 0, max: 7 }), { minLength: 40, maxLength: 60 }),
        (steps) => follow(mode === "linked", steps),
      ),
      { seed: 17601, numRuns: 64 },
    );
  });
}
