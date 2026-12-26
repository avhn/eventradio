import { expect, test } from "bun:test";
import { createClient, source, type Attempt, type Lifecycle, type Stop } from "eventradio";
import { hold } from "../src/source.js";
import { setup } from "./helper.js";

function requests() {
  const time = setup();
  const holds: Stop[] = [];
  const attempts: Attempt[] = [];
  const feed = source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          attempts.push(attempt);
          holds.push(hold(attempt));
        },
        stop() {},
      }),
    },
    { n: Number },
    { keepMs: 0, connectTimeoutMs: 20 },
  );
  let controls: Parameters<Lifecycle>[0];
  const live = createClient(
    { feed },
    {
      ...time,
      lifecycle(actions) {
        controls = actions;
        return () => {};
      },
    },
  );
  const { n } = live.events.feed;
  const stop = n.on(() => {});
  return { ...time, live, controls: controls!, holds, attempts, n, stop };
}

test("an uncooperative request blocks only its own next opening until physical settlement", () => {
  const { attempts, controls, holds, clock, live, errors } = requests();
  clock.advance(20);
  expect(attempts[0]!.signal.aborted).toBe(true);
  live.pause();
  live.resume();
  controls.wake();
  clock.advance(60000);
  expect(attempts).toHaveLength(1);
  expect(errors.map(({ code }) => code)).toEqual(["timeout"]);
  expect(clock.pending()).toBe(0);
  holds[0]!();
  expect(attempts).toHaveLength(2);
  holds[0]!();
  live.pause();
  live.resume();
  expect(attempts).toHaveLength(2);
  live.end();
  holds[1]!();
  expect(attempts).toHaveLength(2);
  expect(clock.pending()).toBe(0);
});

test("releasing a slot does not override pause, demand, cadence or a server floor", () => {
  const { attempts, controls, holds, clock, live, stop, n } = requests();
  attempts[0]!.retryAfter(400, "now");
  attempts[0]!.retryAfter(100, "now");
  live.pause();
  holds[0]!();
  controls.wake();
  expect(clock.pending()).toBe(0);
  live.resume();
  clock.advance(399);
  expect(attempts).toHaveLength(1);
  clock.advance(1);
  stop();
  holds[1]!();
  expect(clock.pending()).toBe(0);
  expect(attempts).toHaveLength(2);
  n.on(() => {});
  expect(attempts).toHaveLength(3);
  live.end();
  expect(clock.pending()).toBe(0);
});
