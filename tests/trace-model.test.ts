import { expect, test } from "bun:test";
import fc from "fast-check";
import { createClient, latest, type Stop } from "eventradio";
import { fakeClock, testSource } from "eventradio/testing";
import { createRecorder } from "eventradio/trace";

const actions = fc.constantFrom(
  "listen",
  "stop",
  "open",
  "drop",
  "lose",
  "advance",
  "late",
  "send",
  "nest",
  "bad",
  "pause",
  "resume",
  "jump",
);

function play(steps: readonly string[], trace: boolean) {
  const log: unknown[] = [];
  const time = fakeClock([0.125, 0, 0.9, 0.5]);
  let serial = 0;
  const clock = {
    ...time,
    random() {
      const sample = time.random();
      log.push(["draw", sample]);
      return sample;
    },
    after(ms: number, run: Stop) {
      const id = ++serial;
      log.push(["timer", id, time.now() + ms]);
      const stop = time.after(ms, () => {
        log.push(["fire", id, time.now()]);
        run();
      });
      return () => {
        log.push(["stop", id, time.now()]);
        stop();
      };
    },
  };
  const recorder = createRecorder({ clock, limits: { count: 1, ageMs: 12 } });
  const feed = testSource(
    {
      n: latest((raw) => {
        if (typeof raw !== "number") throw new Error("feed.n: Send a number.");
        return raw;
      }),
    },
    { policy: { keepMs: 2, connectTimeoutMs: 7, retryMinMs: 3, retryMaxMs: 10 } },
  );
  const client = createClient(
    { feed: feed.source },
    {
      clock,
      ...(trace && { trace: recorder.trace }),
      onError: (p) => log.push(["error", p.code]),
    },
  );
  const { n } = client.events.feed;
  const stops: Stop[] = [];
  client.status.feed.subscribe(() => log.push(client.status.feed.getSnapshot()));
  n.status.subscribe(() => log.push(n.status.getSnapshot()));
  for (const [i, step] of [
    "listen",
    "open",
    "nest",
    "drop",
    "advance",
    ...steps,
    "end",
    "late",
    "advance",
  ].entries()) {
    const peer = feed.starts && feed.at(feed.starts - 1);
    switch (step) {
      case "listen":
        stops.push(
          n.on((value) => {
            log.push([i, value]);
            if (value < 0) feed.emit("n", -value);
          }),
        );
        break;
      case "stop":
        stops.pop()?.();
        break;
      case "open":
        if (peer) peer.open();
        break;
      case "drop":
        if (peer) peer.down();
        break;
      case "lose":
        if (peer) peer.joins.at(-1)?.lost();
        break;
      case "late":
        feed.at(0).joins[0]!.receive(1000);
        break;
      case "advance":
        clock.advance(i % 11);
        break;
      case "jump":
        clock.jump(i % 2 ? 60_000 : -1500);
        break;
      case "send":
        feed.emit("n", i);
        break;
      case "nest":
        feed.emit("n", -i);
        break;
      case "bad":
        feed.raw("n", null);
        break;
      case "pause":
        client.pause();
        break;
      case "resume":
        client.resume();
        break;
      case "end":
        client.end();
        break;
    }
    log.push([
      n.value.getSnapshot(),
      n.status.getSnapshot(),
      client.status.feed.getSnapshot(),
      feed.starts,
      peer && peer.joins.length,
      peer && peer.leaves,
      peer && peer.stops,
      clock.pending(),
      clock.draws(),
    ]);
  }
  if (trace) expect(recorder.read().evicted).toBeGreaterThan(0);
  expect(clock.pending()).toBe(0);
  return log;
}

test("recording a random run changes no delivery, snapshot, join, timer or random draw", () => {
  fc.assert(
    fc.property(fc.array(actions, { minLength: 20, maxLength: 100 }), (steps) => {
      expect(play(steps, true)).toEqual(play(steps, false));
    }),
    { seed: 40391, numRuns: 200 },
  );
});
