import { expect, test } from "bun:test";
import { createClient, keyed, latest, sampled, source, type Stop } from "eventradio";
import { local } from "eventradio/local";
import { testSource } from "eventradio/testing";
import { observe } from "../src/binding.js";
import { setup } from "./helper.js";

function meter() {
  const time = setup();
  const wire = testSource({ reading: latest(Number) });
  const live = createClient({ meter: wire.source }, time);
  return { ...time, wire, live, reading: live.events.meter.reading };
}

test("a value reader learns of a refusal even when the rejected reading repeats the last value", () => {
  const { live, reading, wire } = meter();
  const log: (number | undefined)[] = [];
  reading.value.subscribe(() => log.push(reading.value.getSnapshot()));
  wire.at(0).open();
  wire.emit("reading", 7);
  reading.on(() => wire.at(0).fail("refused"));
  wire.emit("reading", 7);
  expect(reading.status.getSnapshot().phase).toBe("refused");
  expect(reading.value.getSnapshot()).toBeUndefined();
  live.end();
  expect(log).toStrictEqual([7, undefined]);
});

test("a status reader is told when a later reader pauses the client in the same walk", () => {
  const { live, reading, wire } = meter();
  reading.on(() => {});
  wire.at(0).open();
  const log: string[] = [];
  reading.status.subscribe(() => log.push(reading.status.getSnapshot().freshness));
  reading.status.subscribe(() => {
    if (reading.status.getSnapshot().freshness === "current") live.pause();
  });
  wire.emit("reading", 7);
  expect(reading.status.getSnapshot().freshness).toBe("stale");
  live.end();
  expect(log).toEqual(["current", "stale"]);
});

test("a pending replacement lost during a fast remount cannot leave the old value current", () => {
  const { live, reading, wire, clock } = meter();
  const stop = reading.on(() => {
    stop();
    const transient = reading.on(() => {});
    wire.emit("reading", 2);
    transient();
    reading.on(() => {});
  });
  wire.at(0).open();
  wire.emit("reading", 1);
  clock.advance(0);
  const health = reading.status.getSnapshot();
  expect(reading.value.getSnapshot()).toBe(1);
  live.end();
  expect(health).toMatchObject({ freshness: "stale", losses: 1 });
});

test("a listener returning during another release cannot revive an expired hold", () => {
  const time = setup();
  const wire = testSource({ first: Number, second: latest(Number) });
  const live = createClient({ feed: wire.source }, time);
  const { first, second } = live.events.feed;
  const stopFirst = first.on(() => {});
  const stopSecond = second.on(() => {});
  const peer = wire.at(0);
  peer.open();
  wire.emit("second", 1);
  first.status.subscribe(() => {
    if (first.status.getSnapshot().phase === "idle") second.on(() => {});
  });
  stopFirst();
  stopSecond();
  time.clock.advance(100);
  expect(second.value.getSnapshot()).toBeUndefined();
  expect(peer.joins.map((join) => join.event)).toEqual(["first", "second", "second"]);
  expect(peer.leaves).toBe(2);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a pause callback on another source cannot reclaim an expired hold", () => {
  const time = setup();
  const first = testSource({ n: Number });
  const bus = local({ reading: latest(Number) });
  const live = createClient({ first: first.source, bus: bus.source }, time);
  const { reading } = live.events.bus;
  live.events.first.n.on(() => {});
  first.at(0).open();
  first.at(0).joins[0]!.signal.addEventListener("abort", () => reading.on(() => {}));
  const stop = reading.on(() => {});
  bus.emit("reading", 42);
  stop();
  time.clock.jump(101);
  live.pause();
  expect(time.clock.pending()).toBe(0);
  live.resume();
  expect(reading.status.getSnapshot().phase).toBe("active");
  expect(reading.value.getSnapshot()).toBeUndefined();
  live.end();
});

test("a second sampled subscription during acquisition releases the shared demand on last stop", () => {
  const { live, reading, wire, clock } = meter();
  const slow = sampled(reading, 50);
  let second: Stop | undefined;
  reading.status.subscribe(() => {
    if (reading.status.getSnapshot().phase === "waiting") second = slow.subscribe(() => {});
  });
  const first = slow.subscribe(() => {});
  const peer = wire.at(0);
  peer.open();
  expect(second).toBeDefined();
  first();
  second!();
  clock.advance(100);
  const counts = [peer.joins.length, peer.leaves, peer.stops];
  live.end();
  expect(counts).toEqual([1, 1, 1]);
});

test("a reporter for one source cannot suppress the other source's own listener error", () => {
  const time = setup();
  const left = testSource({ n: Number });
  const right = testSource({ n: Number });
  const live = createClient({ left: left.source, right: right.source }, time);
  const reports: string[] = [];
  function bad() {
    throw new Error("View failed.");
  }
  live.events.left.n.on(bad, {
    onError(problem) {
      reports.push(problem.source);
      right.emit("n", 1);
    },
  });
  live.events.right.n.on(bad, { onError: (problem) => reports.push(problem.source) });
  left.at(0).open();
  right.at(0).open();
  left.emit("n", 1);
  live.end();
  expect(reports).toEqual(["left", "right"]);
});

test("a shared error handler can report a second source without cycling back to the first", () => {
  const { clock } = setup();
  const left = testSource({ n: Number, other: Number });
  const right = testSource({ n: Number });
  const reports: string[] = [];
  const live = createClient(
    { left: left.source, right: right.source },
    {
      clock,
      onError({ source }) {
        reports.push(source);
        if (source === "left") right.emit("n", 1);
        else left.emit("other", 1);
      },
    },
  );
  function bad() {
    throw new Error("View failed.");
  }
  live.events.left.n.on(bad);
  live.events.left.other.on(bad);
  live.events.right.n.on(bad);
  left.at(0).open();
  right.at(0).open();
  left.emit("n", 1);
  left.emit("n", 2);
  live.end();
  expect(reports).toEqual(["left", "right", "left", "right"]);
});

test("a reading sent during a late stability check stays behind the triggering input", () => {
  const { live, wire, reading, clock } = meter();
  const log: number[] = [];
  reading.on((n) => log.push(n));
  wire.at(0).fail("retry");
  clock.advance(125);
  const peer = wire.at(1);
  peer.open();
  const { receive } = peer.joins[0]!;
  receive(0);
  live.status.meter.subscribe(() => {
    if (live.status.meter.getSnapshot().failures === 0) receive(2);
  });
  clock.jump(30000);
  receive(1);
  expect(log).toEqual([0, 1, 2]);
  expect(reading.value.getSnapshot()).toBe(2);
  expect(reading.status.getSnapshot().freshness).toBe("current");
  live.end();
});

for (const during of ["send", "delay", "overflow", "remount"]) {
  test(`a late release preserves the pending local input's place and limits during ${during}`, () => {
    const time = setup();
    const bus = local({ first: Number, reading: latest(Number) }, { bytes: 6, ageMs: 5 });
    const live = createClient({ bus: bus.source }, time);
    const { first, reading } = live.events.bus;
    const log: number[] = [];
    const stopFirst = first.on(() => {});
    const listen = () => reading.on((n) => log.push(n));
    const stop = listen();
    first.status.subscribe(() => {
      if (first.status.getSnapshot().phase !== "idle") return;
      bus.emit("reading", 2, during === "overflow" ? 4 : 3);
      if (during === "delay") time.clock.jump(5);
      if (during === "remount") {
        stop();
        listen();
      }
    });
    stopFirst();
    time.clock.jump(100);
    bus.emit("reading", 1, 3);
    time.clock.advance(0);
    expect(log).toEqual(during === "send" ? [1, 2] : []);
    expect(reading.value.getSnapshot()).toBe(during === "send" ? 2 : undefined);
    expect(time.errors.map((error) => error.code)).toEqual(
      during === "delay" || during === "overflow" ? ["overflow"] : [],
    );
    live.end();
  });
}

test("a nested receipt at the first sign of stability cannot overtake the first reading", () => {
  const { live, wire, reading, clock } = meter();
  const log: number[] = [];
  reading.on((n) => log.push(n));
  wire.at(0).fail("retry");
  clock.advance(125);
  wire.at(1).open();
  clock.advance(30000);
  expect(live.status.meter.getSnapshot().failures).toBe(1);
  live.status.meter.subscribe(() => {
    if (live.status.meter.getSnapshot().failures === 0) wire.emit("reading", 2);
  });
  wire.emit("reading", 1);
  const latestValue = reading.value.getSnapshot();
  live.end();
  expect({ log, latestValue }).toEqual({ log: [1, 2], latestValue: 2 });
});

test("a transport callback with extra metadata cannot bypass the decoder on sink.receive", () => {
  const options = setup();
  const readings: number[] = [];
  let checked = 0;
  function subscribe(notify: (raw: string, bytes: number, sequence: number) => void) {
    notify("42", 2, 1);
    return () => {};
  }
  const meter = source(
    {
      owner: "borrowed",
      create: () => (attempt) => ({
        start() {
          attempt.ready((sink) => {
            sink.joined();
            return subscribe(sink.receive);
          });
        },
        stop() {},
      }),
    },
    {
      reading: latest((raw) => {
        checked++;
        return Number(raw);
      }),
    },
  );
  const client = createClient({ meter }, options);
  const channel = client.events.meter.reading;
  channel.on((n) => readings.push(n));
  const freshness = channel.status.getSnapshot().freshness;
  client.end();
  expect({ checked, readings, freshness }).toEqual({
    checked: 1,
    readings: [42],
    freshness: "current",
  });
});

test("an ended session releases the observer even before the component unmounts", () => {
  const { reading, live } = meter();
  let notified = 0;
  const stop = observe(reading, reading.value, () => notified++);
  live.end();
  live.signal.dispatchEvent(new Event("abort"));
  expect(notified).toBe(1);
  stop();
});

for (const action of ["end", "pause", "unsubscribe", "replace"]) {
  test(`sampling discards a timer interrupted by ${action} during registration`, () => {
    const { clock } = setup();
    const meter = testSource({ reading: Number }, { policy: { keepMs: 0 } });
    const live = createClient(
      { meter: meter.source },
      {
        clock: {
          ...clock,
          after(ms, run) {
            const stop = clock.after(ms, run);
            if (ms === 233) interrupt();
            return stop;
          },
        },
      },
    );
    const slow = sampled(live.events.meter.reading, 233);
    const seen: (number | undefined)[] = [];
    const notify = () => seen.push(slow.getSnapshot());
    const stop = slow.subscribe(notify);
    const interrupt = () => {
      if (action === "pause") live.pause();
      else if (action === "end") live.end();
      else {
        stop();
        if (action === "replace") slow.subscribe(notify);
      }
    };
    meter.at(0).open();
    meter.emit("reading", 5);
    if (action === "replace") meter.at(1).open();
    expect(seen).toEqual([]);
    expect(clock.pending()).toBe(0);
    live.end();
  });
}

test("a sampled reader waking first after sleep cannot observe overdue evidence as current", () => {
  const time = setup();
  const wire = testSource({ n: latest(Number) }, { policy: { silenceMs: 100 } });
  const live = createClient({ feed: wire.source }, time);
  const { n } = live.events.feed;
  const slow = sampled(n, 20);
  const notifications: string[] = [];
  slow.subscribe(() => notifications.push(n.status.getSnapshot().freshness));
  wire.at(0).open();
  wire.emit("n", 1);
  wire.emit("n", 2);
  time.clock.jump(1000);
  time.clock.advance(0);
  expect(slow.getSnapshot()).toBe(2);
  expect(n.status.getSnapshot().freshness).toBe("stale");
  live.end();
  expect(notifications).toEqual(["current", "stale"]);
});

test("a drop from an active status callback actually drops the test peer", () => {
  const time = setup();
  const wire = testSource({ n: Number });
  const live = createClient({ feed: wire.source }, time);
  const { n } = live.events.feed;
  n.on(() => {});
  const peer = wire.at(0);
  n.status.subscribe(() => {
    if (n.status.getSnapshot().phase === "active") peer.down();
  });
  peer.open();
  const result = { stops: peer.stops, phase: live.status.feed.getSnapshot().phase };
  live.end();
  expect(result).toEqual({ stops: 1, phase: "waiting" });
});

test("stopping all sampled readers inside a notification skips the rest of the walk", () => {
  const { live, wire, reading, clock } = meter();
  const slow = sampled(reading, 50);
  const seen: number[] = [];
  const a = slow.subscribe(() => {
    a();
    b();
    seen.push(1);
  });
  const b = slow.subscribe(() => seen.push(2));
  wire.at(0).open();
  wire.emit("reading", 1);
  clock.advance(150);
  expect(seen).toEqual([1]);
  expect(wire.at(0).leaves).toBe(1);
  live.end();
});

test("refusal erases a pending sample and cancels the trailing delivery", () => {
  const { live, reading, wire, clock } = meter();
  const slow = sampled(reading, 10_000);
  const log: (number | undefined)[] = [];
  slow.subscribe(() => log.push(slow.getSnapshot()));
  wire.at(0).open();
  wire.emit("reading", 1);
  wire.emit("reading", 2);
  expect(log).toEqual([1]);
  wire.at(0).fail("refused");
  expect(log).toEqual([1, undefined]);
  expect(clock.pending()).toBe(0);
  live.end();
});

test("a sampled acquisition can be retried after key admission fails", () => {
  const options = setup();
  const wire = testSource({ n: keyed(Number) }, { policy: { maxKeys: 1, keepMs: 0 } });
  const live = createClient({ meter: wire.source }, options);
  const { n } = live.events.meter;
  const off = n("A").on(() => {});
  const slow = sampled(n("B"), 20);
  const seen: string[] = [];
  expect(() => slow.subscribe(() => seen.push("old"))).toThrow(/maxKeys/);
  off();
  slow.subscribe(() => seen.push("new"));
  wire.at(1).open();
  wire.emit("n", ["B"], 2);
  options.clock.advance(20);
  expect(seen).toEqual(["new"]);
  live.end();
});

test("late rejections keep the reporter of each removed registration", async () => {
  const { live, reading, wire } = meter();
  const reports: string[] = [];
  const first = Promise.withResolvers<void>();
  const second = Promise.withResolvers<void>();
  const stopFirst = reading.on((): unknown => first.promise, {
    onError: () => reports.push("first"),
  });
  const stopSecond = reading.on((): unknown => second.promise, {
    onError: () => reports.push("second"),
  });
  wire.at(0).open();
  wire.emit("reading", 7);
  stopFirst();
  stopSecond();
  second.reject(new Error("Second failed."));
  first.reject(new Error("First failed."));
  await Promise.resolve();
  live.end();
  expect(reports).toEqual(["second", "first"]);
});

test("same-time messages and a small clock correction keep the latest silence deadline", () => {
  const time = setup();
  const wire = testSource({ reading: Number }, { policy: { silenceMs: 10 } });
  const live = createClient({ meter: wire.source }, time);
  const readings: number[] = [];
  live.events.meter.reading.on((value) => readings.push(value));
  wire.at(0).open();
  time.clock.advance(7);
  wire.emit("reading", 1);
  wire.emit("reading", 2);
  time.clock.jump(-2);
  wire.emit("reading", 3);
  time.clock.advance(11);
  expect(live.status.meter.getSnapshot().phase).toBe("open");
  time.clock.jump(1);
  wire.emit("reading", 4);
  live.end();
  expect(readings).toEqual([1, 2, 3]);
  expect(time.errors).toMatchObject([{ code: "timeout" }]);
});
