import { expect, test } from "bun:test";
import { createClient, type Stop } from "eventradio";
import { fromStore } from "eventradio/store";
import { bookFeed } from "../examples/recipes/book.js";
import { sensor as deviceFeed } from "../examples/recipes/store.js";
import { setup } from "./helper.js";

function device() {
  const listeners = new Set<Stop>();
  return {
    level: 100,
    reads: 0,
    subscriptions: 0,
    listeners,
    getSnapshot() {
      this.reads++;
      return this.level;
    },
    subscribe(notify: Stop) {
      this.subscriptions++;
      listeners.add(notify);
      notify();
      return () => listeners.delete(notify);
    },
    change(level: number) {
      this.level = level;
      for (const notify of listeners) notify();
    },
    start: () => {
      throw new Error("The owner starts the device.");
    },
    stop: () => {
      throw new Error("The owner stops the device.");
    },
  };
}

test("the first value subscriber can see a new snapshot before returning, not a replay", () => {
  const sensor = fromStore({ getSnapshot: () => 42, subscribe: () => () => {} });
  const live = createClient({ sensor }, setup());
  const { update } = live.events.sensor;
  const log: (number | string | undefined)[] = [];
  update.value.subscribe(() => log.push(update.value.getSnapshot()));
  log.push("subscribed");
  update.on((n) => log.push(n));
  update.value.subscribe(() => log.push("replay"));
  expect(log).toEqual([42, "subscribed"]);
  expect(update.value.getSnapshot()).toBe(42);
  live.end();
});

test("a borrowed store attaches before reading, shares one sample and detaches only its own listener", () => {
  const sensor = device();
  const outside = () => {};
  sensor.listeners.add(outside);
  const options = setup();
  const live = createClient({ sensor: fromStore(sensor) }, options);
  const { update } = live.events.sensor;
  const values: number[] = [];
  update.status.subscribe(() => {});
  expect(sensor.subscriptions).toBe(0);
  expect(update.value.getSnapshot()).toBeUndefined();
  const stop = update.on((value) => values.push(value));
  update.value.subscribe(() => {});
  expect(sensor.reads).toBe(1);
  expect(sensor.subscriptions).toBe(1);
  expect(values).toEqual([100]);
  expect(update.status.getSnapshot().freshness).toBe("unknown");
  const late = [...sensor.listeners][1]!;
  sensor.change(100);
  sensor.change(125);
  expect(values).toEqual([100, 125]);
  live.pause();
  expect(sensor.listeners).toEqual(new Set([outside]));
  live.resume();
  const reads = sensor.reads;
  late();
  expect(sensor.reads).toBe(reads);
  stop();
  live.end();
  late();
  expect(sensor.listeners).toEqual(new Set([outside]));
  expect(options.errors).toEqual([]);
});

test("a held subscription withdraws proof at once and rereads only on a dirty return", () => {
  const sensor = device();
  const options = setup();
  const live = createClient({ sensor: fromStore(sensor, { current: (n) => n > 0 }) }, options);
  const { update } = live.events.sensor;
  const values: number[] = [];
  const listen = () => update.on((n) => values.push(n));
  listen()();
  listen()();
  expect(sensor.reads).toBe(1);
  expect(update.status.getSnapshot().freshness).toBe("current");
  options.clock.advance(30);
  sensor.change(110);
  sensor.change(125);
  expect(sensor.reads).toBe(1);
  expect(update.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 0 });
  options.clock.advance(20);
  const stop = listen();
  expect(values).toEqual([100, 125]);
  expect(update.status.getSnapshot().freshness).toBe("current");
  expect(sensor.subscriptions).toBe(1);
  stop();
  stop();
  options.clock.advance(100);
  expect(sensor.listeners.size).toBe(0);
  live.end();
});

test("a status signal alone can change proof without repeating an equal value", () => {
  const handlers = new Map<string, Stop>();
  let healthy = true;
  const feed = fromStore(
    {
      getSnapshot: () => 10,
      on(name: "data" | "health", notify: Stop) {
        handlers.set(name, notify);
        return () => handlers.delete(name);
      },
    },
    { events: ["data", "health"], current: () => healthy },
  );
  const live = createClient({ feed }, setup());
  const { update } = live.events.feed;
  const values: number[] = [];
  update.on((n) => values.push(n));
  healthy = false;
  handlers.get("health")!();
  expect(update.status.getSnapshot().freshness).toBe("stale");
  healthy = true;
  handlers.get("health")!();
  expect(update.status.getSnapshot().freshness).toBe("current");
  expect(values).toEqual([10]);
  live.end();
  expect(handlers.size).toBe(0);
});

for (const stage of ["read", "bytes", "decode", "current"]) {
  test(`a change during ${stage} supersedes the old value and its error`, () => {
    const sensor = device();
    const options = setup();
    function check(where: string, n: number) {
      if (where !== stage || n >= 125) return;
      sensor.change(n + 1);
      if (n % 2) throw new Error("Obsolete reading.");
    }
    sensor.getSnapshot = () => {
      const n = sensor.level;
      check("read", n);
      return n;
    };
    const source = fromStore(sensor, {
      bytes(n) {
        check("bytes", n);
        return 8;
      },
      decode(n) {
        check("decode", n);
        return String(n);
      },
      current(text) {
        check("current", Number(text));
        return text === "125";
      },
    });
    const live = createClient({ source }, options);
    const values: string[] = [];
    const { update } = live.events.source;
    update.on((value) => values.push(value));
    expect(values).toEqual(["125"]);
    expect(update.status.getSnapshot().freshness).toBe("current");
    expect(options.errors).toEqual([]);
    live.end();
  });
}

test("a stop during the first read cancels publication but a remount has a fresh writer", () => {
  const sensor = device();
  let first = true;
  const source = fromStore(sensor, {
    current: () => {
      if (first) {
        first = false;
        stop();
      }
      return true;
    },
  });
  const live = createClient({ source }, setup());
  const { update } = live.events.source;
  live.pause();
  const values: number[] = [];
  const stop = update.on((value) => values.push(value));
  live.resume();
  expect(update.value.getSnapshot()).toBeUndefined();
  sensor.level = 125;
  update.on((value) => values.push(value));
  expect(values).toEqual([125]);
  expect(sensor.subscriptions).toBe(1);
  live.end();
});

test("a failed store decoder waits for the next notification on the same subscription", () => {
  const sensor = device();
  const options = setup();
  const bad = new Error("Missing sample.");
  const feed = fromStore(sensor, {
    decode(n) {
      if (!n) throw bad;
      return n;
    },
  });
  const live = createClient({ feed }, options);
  const { update } = live.events.feed;
  update.on(() => {});
  sensor.change(0);
  expect(options.errors).toMatchObject([
    { source: "feed", event: "update", code: "decode", cause: bad },
  ]);
  expect(update.status.getSnapshot().freshness).toBe("stale");
  expect(sensor.listeners.size).toBe(1);
  expect(options.clock.pending()).toBe(0);
  expect(sensor.reads).toBe(2);
  sensor.change(125);
  expect(sensor.subscriptions).toBe(1);
  expect(update.value.getSnapshot()).toBe(125);
  live.end();
});

test("partial event registration is rolled back before retry", () => {
  let count = 0;
  const feed = fromStore(
    {
      getSnapshot: () => 1,
      on(name: string) {
        if (name === "status") throw new Error("Not ready.");
        count++;
        return () => {
          count--;
        };
      },
    },
    { events: ["update", "status"] },
  );
  const options = setup();
  const live = createClient({ feed }, options);
  live.events.feed.update.on(() => {});
  expect(count).toBe(0);
  expect(options.errors).toMatchObject([{ code: "adapter", event: "update" }]);
  live.end();
});

test("stopping during a failed attachment cannot leave a partial subscription on remount", () => {
  const time = setup();
  const handlers = new Map<string, Stop>();
  let first = true;
  const feed = fromStore(
    {
      getSnapshot: () => 1,
      on(name: string, notify: Stop) {
        if (name === "status" && first) {
          first = false;
          stop();
          throw new Error("Not ready.");
        }
        handlers.set(name, notify);
        return () => handlers.delete(name);
      },
    },
    { events: ["update", "status"] },
  );
  const live = createClient({ feed }, time);
  const { update } = live.events.feed;
  live.pause();
  const stop = update.on(() => {});
  live.resume();
  expect(handlers.size).toBe(0);
  update.on(() => {});
  expect([...handlers.keys()]).toEqual(["update", "status"]);
  live.end();
  expect(handlers.size).toBe(0);
});

for (const limit of ["size", "age", "work"]) {
  test(`the ${limit} limit also applies to a synchronous store read`, () => {
    const options = setup();
    const sensor = device();
    const feed = fromStore(sensor, {
      limits: { count: 5, bytes: 8, ageMs: 20 },
      bytes: () => (limit === "size" ? 9 : 8),
      current() {
        if (limit === "age") options.clock.jump(20);
        if (limit === "work") sensor.change(123);
        return true;
      },
    });
    const live = createClient({ feed }, options);
    const { update } = live.events.feed;
    update.on(() => {});
    expect(update.value.getSnapshot()).toBeUndefined();
    expect(options.errors).toMatchObject([{ code: "overflow", event: "update" }]);
    live.end();
  });
}

test("an expired store read cannot suppress the first successful sample on retry", () => {
  const options = setup();
  const sensor = device();
  const feed = fromStore(sensor, {
    limits: { ageMs: 20 },
    current() {
      if (sensor.reads === 1) options.clock.jump(20);
      return true;
    },
  });
  const live = createClient({ feed }, options);
  const values: number[] = [];
  const { update } = live.events.feed;
  update.on((n) => values.push(n));
  expect(update.value.getSnapshot()).toBeUndefined();
  expect(options.errors.map((error) => error.code)).toEqual(["overflow"]);
  options.clock.advance(125);
  expect(update.value.getSnapshot()).toBe(100);
  expect(values).toEqual([100]);
  live.end();
});

test("a sample expiring on the last clock read before publication is not a duplicate on retry", () => {
  const time = setup();
  const sensor = device();
  let ticks = 0;
  const clock = {
    ...time.clock,
    now() {
      if (ticks > 0 && --ticks === 0) time.clock.jump(1);
      return time.clock.now();
    },
  };
  const feed = fromStore(sensor, {
    limits: { ageMs: 20 },
    current() {
      if (sensor.reads === 1) {
        time.clock.jump(19);
        ticks = 2;
      }
      return true;
    },
  });
  const live = createClient({ feed }, { ...time, clock });
  const { update } = live.events.feed;
  const values: number[] = [];
  update.on((n) => values.push(n));
  expect(update.value.getSnapshot()).toBeUndefined();
  expect(time.errors.map((error) => error.code)).toEqual(["overflow"]);
  clock.advance(125);
  expect(update.value.getSnapshot()).toBe(100);
  expect(update.status.getSnapshot().freshness).toBe("current");
  expect(values).toEqual([100]);
  live.end();
});

test("a throwing cleanup cannot keep the other signal attached or interrupt teardown", () => {
  const options = setup();
  const removed: string[] = [];
  const cause = new Error("Cleanup failed.");
  const feed = fromStore(
    {
      getSnapshot: () => 1,
      on: (name: string) => () => {
        removed.push(name);
        if (name === "status") throw cause;
      },
    },
    { events: ["update", "status"] },
  );
  const live = createClient({ feed }, options);
  live.events.feed.update.on(() => {});
  live.pause();
  expect(removed.sort()).toEqual(["status", "update"]);
  expect(options.errors).toMatchObject([
    { code: "adapter", source: "feed", event: "update", cause },
  ]);
  live.end();
});

test("during a new sample the preceding proof is already stale, even before the decoder runs", () => {
  const options = setup();
  const deviceStore = device();
  const seen: string[] = [];
  const source = fromStore(deviceStore, {
    decode(n) {
      if (n > 100) seen.push(freshness());
      return n;
    },
    current: () => true,
  });
  const live = createClient({ source }, options);
  const { update } = live.events.source;
  function freshness(): string {
    return update.status.getSnapshot().freshness;
  }
  const values: number[] = [];
  update.on((value) => values.push(value));
  deviceStore.change(125);
  expect(seen).toEqual(["stale"]);
  expect(freshness()).toBe("current");
  live.pause();
  live.resume();
  expect(values).toEqual([100, 125]);
  expect(freshness()).toBe("current");
  live.end();
});

test("synchronous end during attach removes the returned listener without reading", () => {
  const deviceStore = device();
  const subscribe = deviceStore.subscribe.bind(deviceStore);
  deviceStore.subscribe = (notify) => {
    const detach = subscribe(notify);
    live.end();
    return detach;
  };
  const live = createClient({ sensor: fromStore(deviceStore) }, setup());
  live.events.sensor.update.on(() => {});
  expect(deviceStore.listeners.size).toBe(0);
  expect(deviceStore.reads).toBe(0);
});

test("the sensor and order book recipes follow the producer's health rather than the connection", () => {
  let change: Stop = () => {};
  let reading = { level: 42, connected: true };
  const device = deviceFeed({
    getSnapshot: () => reading,
    subscribe(notify) {
      change = notify;
      return () => {};
    },
  });
  const handlers = new Map<string, Stop>();
  let snapshot = { status: { state: "live" }, updates: 0 };
  const book = bookFeed({
    getSnapshot: () => snapshot,
    on(name, notify) {
      handlers.set(name, notify);
      return () => handlers.delete(name);
    },
  });
  const live = createClient({ book, device }, setup());
  const prices = live.events.book.update;
  const level = live.events.device.update;
  prices.on(() => {});
  level.on(() => {});
  expect(prices.status.getSnapshot().freshness).toBe("current");
  expect(level.status.getSnapshot().freshness).toBe("current");
  reading = { level: 42, connected: false };
  change();
  snapshot = { status: { state: "resyncing" }, updates: 0 };
  handlers.get("status")!();
  expect(prices.status.getSnapshot().freshness).toBe("stale");
  expect(level.status.getSnapshot().freshness).toBe("stale");
  snapshot = { status: { state: "live" }, updates: 1 };
  handlers.get("update")!();
  expect(prices.status.getSnapshot().freshness).toBe("current");
  expect(prices.value.getSnapshot()?.updates).toBe(1);
  live.end();
  expect(handlers.size).toBe(0);
});

test("a listener replaced during publication compares against the accepted sample", () => {
  const sensor = device();
  const live = createClient({ sensor: fromStore(sensor) }, setup());
  const { update } = live.events.sensor;
  const seen: number[] = [];
  const stop = update.on((n) => {
    seen.push(n);
    if (n === 125) {
      stop();
      update.on((value) => seen.push(value));
    }
  });
  sensor.change(125);
  sensor.change(100);
  expect(seen).toEqual([100, 125, 100]);
  expect(sensor.subscriptions).toBe(1);
  live.end();
});
