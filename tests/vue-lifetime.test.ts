import { expect, test } from "bun:test";
import {
  computed,
  createApp,
  defineComponent,
  effectScope,
  h,
  KeepAlive,
  nextTick,
  onMounted,
  ref,
  shallowRef,
  watchSyncEffect,
} from "vue";
import { createClient, keyed, latest, type Policy } from "eventradio";
import { testSource } from "eventradio/testing";
import * as radio from "eventradio/vue";
import { setup } from "./helper.js";

function market(policy: Policy = { keepMs: 0 }) {
  const options = setup();
  const wire = testSource({ quote: keyed(latest(Number)) }, { policy });
  const live = createClient({ market: wire.source }, options);
  return { ...options, live, wire, quote: live.events.market.quote };
}

test("a synchronous watcher can end the login and switch accounts while a sample is published", async () => {
  const a = market();
  const b = market();
  const account = shallowRef(a.live);
  const app = createApp({
    setup() {
      const price = () => account.value.events.market.quote("X");
      const amount = radio.useValue(price, (n) => n ?? "-", { everyMs: 10 });
      const health = radio.useStatus(() => price().status);
      watchSyncEffect(() => {
        if (amount.value === 7) {
          a.live.end();
          account.value = b.live;
        }
      });
      return () =>
        h(
          "span",
          `${account.value === b.live ? "B" : "A"}:${amount.value}:${health.value.freshness}`,
        );
    },
  });
  const host = document.createElement("div");
  app.mount(host);
  a.wire.at(0).open();
  a.wire.emit("quote", ["X"], 7);
  b.wire.at(0).open();
  await nextTick();
  expect(a.clock.pending()).toBe(0);
  expect(host.textContent).toBe("B:-:unknown");
  app.unmount();
  b.live.end();
});

test("a selector that reads the key never labels an old value with the next key", () => {
  const { live, wire, quote } = market();
  const scope = effectScope();
  const key = ref("A");
  const seen: string[] = [];
  scope.run(() => {
    const label = radio.useValue(
      () => quote(key.value),
      (n) => `${key.value}:${n ?? "-"}`,
    );
    watchSyncEffect(() => seen.push(label.value));
  });
  wire.at(0).open();
  wire.emit("quote", ["A"], 7);
  key.value = "B";
  expect(seen).toEqual(["A:-", "A:7", "B:-"]);
  scope.stop();
  live.end();
});

test("ending the session during selection discards the in-flight result", () => {
  const { live, wire, quote } = market();
  const scope = effectScope();
  const seen: (number | undefined)[] = [];
  scope.run(() => {
    const amount = radio.useValue(quote("A"), (n) => {
      if (n === 7) live.end();
      return n;
    });
    watchSyncEffect(() => seen.push(amount.value));
  });
  wire.at(0).open();
  wire.emit("quote", ["A"], 7);
  expect(seen).toEqual([undefined]);
  scope.stop();
});

test("a selector that ends the session and then throws leaves no result", () => {
  const { live, wire, quote } = market();
  const scope = effectScope();
  const amount = scope.run(() =>
    radio.useValue(quote("A"), (n) => {
      if (n === undefined && live.signal.aborted) throw new Error("No value.");
      if (n === 7) live.end();
      return n;
    }),
  )!;
  wire.at(0).open();
  wire.emit("quote", ["A"], 7);
  expect(live.signal.aborted).toBe(true);
  expect(amount.value).toBeUndefined();
  scope.stop();
});

test("a selector failure on an account switch cannot expose the previous selection", () => {
  const a = market();
  const b = market();
  const account = shallowRef(a.live);
  const scope = effectScope();
  const failure = new Error("No fallback available.");
  const value = scope.run(() =>
    radio.useValue(
      () => account.value.events.market.quote("X"),
      (n) => {
        if (n === undefined && account.value === b.live) throw failure;
        return n ?? 0;
      },
    ),
  )!;
  try {
    a.wire.at(0).open();
    a.wire.emit("quote", ["X"], 7);
    expect(value.value).toBe(7);
    expect(() => {
      account.value = b.live;
    }).toThrow(failure);
    expect(value.value).toBeUndefined();
    b.wire.at(0).open();
    b.wire.emit("quote", ["X"], 8);
    expect(value.value).toBe(8);
  } finally {
    scope.stop();
    a.live.end();
    b.live.end();
  }
});

test("a getter that throws detaches the previous key until it recovers", () => {
  const { live, quote, wire } = market();
  const key = ref("A");
  const failure = new Error("The new key is not ready.");
  const price = () => {
    if (key.value === "B") throw failure;
    return quote(key.value);
  };
  const scope = effectScope();
  const seen: string[] = [];
  const off = quote("other").on(() => {});
  try {
    scope.run(() => radio.useEvent(price, (n) => seen.push(`${key.value}:${n}`)));
    const peer = wire.at(0);
    peer.open();
    wire.emit("quote", ["A"], 7);
    expect(() => {
      key.value = "B";
    }).toThrow(failure);
    wire.emit("quote", ["A"], 8);
    expect(peer.leaves).toBe(1);
    key.value = "C";
    wire.emit("quote", ["C"], 9);
    expect(seen).toEqual(["A:7", "C:9"]);
  } finally {
    scope.stop();
    off();
    live.end();
  }
});

test("an earlier watcher cannot send the previous key's event to a new key", () => {
  const { live, wire, quote } = market({ keepMs: 10 });
  const key = ref("A");
  const scope = effectScope();
  const seen: string[] = [];
  scope.run(() => {
    watchSyncEffect(() => {
      if (key.value === "B") wire.emit("quote", ["A"], 10);
    });
    radio.useEvent(
      () => quote(key.value),
      (n) => seen.push(`${key.value}:${n}`),
    );
  });
  wire.at(0).open();
  key.value = "B";
  wire.emit("quote", ["B"], 20);
  expect(seen).toEqual(["B:20"]);
  scope.stop();
  live.end();
});

test("the previous key's last status callback already reads the incoming snapshot", () => {
  const { live, wire, quote } = market();
  const scope = effectScope();
  const first = quote("A");
  const channel = shallowRef(first);
  const amount = scope.run(() => radio.useValue(channel))!;
  wire.at(0).open();
  wire.emit("quote", ["A"], 7);
  const seen: (number | undefined)[] = [];
  const off = first.status.subscribe(() => {
    if (first.status.getSnapshot().phase === "idle") seen.push(amount.value);
  });
  channel.value = quote("B");
  off();
  expect(seen).toStrictEqual([undefined]);
  scope.stop();
  live.end();
});

test("a detached store created in a mount hook starts immediately and owns its cleanup", () => {
  const { live, wire, quote } = market();
  const scope = effectScope(true);
  const seen: number[] = [];
  const app = createApp({
    setup() {
      onMounted(() => scope.run(() => radio.useEvent(quote("A"), (n) => seen.push(n))));
      return () => h("span");
    },
  });
  app.mount(document.createElement("div"));
  app.unmount();
  expect(wire.starts).toBe(1);
  wire.at(0).open();
  wire.emit("quote", ["A"], 1);
  scope.stop();
  expect(seen).toEqual([1]);
  expect(wire.at(0).leaves).toBe(1);
  live.end();
});

test("a detached store remains live when KeepAlive hides its first consumer", async () => {
  const { live, wire, quote } = market();
  const scope = effectScope(true);
  const show = ref(true);
  const createStore = () => scope.run(() => radio.useValue(quote("A")))!;
  let store: ReturnType<typeof createStore> | undefined;
  const Row = defineComponent({
    setup() {
      const amount = (store ??= createStore());
      return () => h("span", amount.value);
    },
  });
  const host = document.createElement("div");
  const app = createApp(() => [h(KeepAlive, null, () => (show.value ? h(Row) : null)), h(Row)]);
  app.mount(host);
  wire.at(0).open();
  wire.emit("quote", ["A"], 4);
  await nextTick();
  expect(host.textContent).toBe("44");
  show.value = false;
  await nextTick();
  wire.emit("quote", ["A"], 8);
  await nextTick();
  expect(host.textContent).toBe("8");
  app.unmount();
  scope.stop();
  live.end();
});

test("a scope stopped in the initial getter cannot start the returned channel", () => {
  const { live, wire, quote, clock } = market();
  const scope = effectScope();
  scope.run(() =>
    radio.useValue(() => {
      scope.stop();
      return quote("A");
    }),
  );
  expect([wire.starts, clock.pending()]).toEqual([0, 0]);
  live.end();
});

test("stopping during a later input evaluation permanently retires the event listener", () => {
  const { live, wire, quote, clock } = market();
  const scope = effectScope();
  const key = ref("A");
  scope.run(() =>
    radio.useEvent(
      () => {
        if (key.value === "B") scope.stop();
        return quote(key.value);
      },
      () => {},
    ),
  );
  wire.at(0).open();
  key.value = "B";
  expect([wire.starts, wire.at(0).leaves, clock.pending()]).toEqual([1, 1, 0]);
  live.end();
});

test("an initial admission error never leaves a watcher that can start a listener later", () => {
  const { live, wire, quote } = market({ maxKeys: 1 });
  const scope = effectScope();
  const seen: number[] = [];
  quote("A").on(() => {});
  wire.at(0).open();
  const channel = shallowRef(quote("B"));
  expect(() => scope.run(() => radio.useEvent(channel, (n) => seen.push(n)))).toThrow(/maxKeys/);
  channel.value = quote("A");
  wire.emit("quote", ["A"], 42);
  expect(seen).toEqual([]);
  scope.stop();
  live.end();
});

test("a failed switch can retry the same key after the previous hold expires", () => {
  const { live, wire, quote, clock, errors } = market({ maxKeys: 1, keepMs: 10 });
  const scope = effectScope();
  const channel = shallowRef(quote("A"));
  const amount = scope.run(() => radio.useValue(channel))!;
  wire.at(0).open();
  wire.emit("quote", ["A"], 4);
  expect(() => {
    channel.value = quote("B");
  }).toThrow(/maxKeys/);
  expect(errors.map((problem) => problem.code)).toEqual(["overflow"]);
  clock.advance(10);
  channel.value = quote("B");
  expect(wire.starts).toBe(2);
  wire.at(1).open();
  wire.emit("quote", ["B"], 5);
  expect(amount.value).toBe(5);
  scope.stop();
  live.end();
});

test("a connection-only view learns about logout without a final core notification", async () => {
  const { live, wire, quote } = market();
  quote("A").on(() => {});
  const host = document.createElement("div");
  const app = createApp({
    setup() {
      const connection = radio.useStatus(live.status.market);
      const phase = computed(() => connection.value.phase);
      return () => h("span", phase.value);
    },
  });
  app.mount(host);
  wire.at(0).open();
  await nextTick();
  expect(host.textContent).toBe("open");
  let notifications = 0;
  live.status.market.subscribe(() => notifications++);
  live.end();
  await nextTick();
  expect([host.textContent, notifications]).toEqual(["ended", 0]);
  app.unmount();
});

test("a long-lived reader releases the last read object without a second read after logout", async () => {
  function session() {
    const wire = testSource({ item: (raw) => ({ count: Number(raw) }) });
    const live = createClient({ feed: wire.source }, setup());
    const scope = effectScope();
    const channel = shallowRef<typeof live.events.feed.item | undefined>(live.events.feed.item);
    const value = scope.run(() => radio.useValue(channel))!;
    wire.at(0).open();
    const item = { count: 1 };
    wire.emit("item", item);
    expect(value.value).toBe(item);
    wire.emit("item", { count: 2 });
    live.end();
    channel.value = undefined;
    return { scope, value, previous: new WeakRef(item) };
  }
  const { scope, value, previous } = session();
  for (let i = 0; i < 3; i++) {
    await new Promise<void>((resolve) => setImmediate(resolve));
    Bun.gc(true);
  }
  expect(previous.deref()).toBeUndefined();
  expect(value.value).toBeUndefined();
  scope.stop();
});
