import { expect, test } from "bun:test";
import {
  createApp,
  createSSRApp,
  defineComponent,
  effectScope,
  h,
  isReadonly,
  isShallow,
  KeepAlive,
  nextTick,
  onBeforeMount,
  ref,
  shallowRef,
  ssrContextKey,
  Suspense,
  watchSyncEffect,
} from "vue";
import { renderToString } from "vue/server-renderer";
import { createClient, keyed, latest, type Channel } from "eventradio";
import { local } from "eventradio/local";
import { testSource } from "eventradio/testing";
import * as radio from "eventradio/vue";
import { setup } from "./helper.js";

function market() {
  const options = setup();
  const wire = testSource({ quote: keyed(latest(Number)) });
  const live = createClient({ market: wire.source }, options);
  return { ...options, wire, live, quote: live.events.market.quote };
}

test("status alone never connects and an effect scope stops all three readers", () => {
  const { live, wire, quote, clock } = market();
  const scope = effectScope();
  const price = quote("A");
  const link = scope.run(() => radio.useStatus(live.status.market))!;
  const health = scope.run(() => radio.useStatus(price.status))!;
  expect(link.value.phase).toBe("idle");
  expect(health.value.freshness).toBe("unknown");
  expect(wire.starts).toBe(0);
  expect(clock.pending()).toBe(0);
  const seen: number[] = [];
  const value = scope.run(() => {
    radio.useEvent(price, (n) => seen.push(n));
    return radio.useValue(price, (n) => n, { everyMs: 50 });
  })!;
  const peer = wire.at(0);
  peer.open();
  expect(peer.joins).toHaveLength(1);
  expect(link.value.phase).toBe("open");
  wire.emit("quote", ["A"], 1);
  wire.emit("quote", ["A"], 2);
  expect(health.value.freshness).toBe("current");
  expect(value.value).toBe(1);
  clock.advance(50);
  expect(value.value).toBe(2);
  wire.emit("quote", ["A"], 3);
  scope.stop();
  wire.emit("quote", ["A"], 4);
  clock.advance(100);
  expect(seen).toEqual([1, 2, 3]);
  expect(value.value).toBe(2);
  expect(health.value.freshness).toBe("current");
  expect(link.value.phase).toBe("open");
  expect(peer.leaves).toBe(1);
  expect(live.signal.aborted).toBe(false);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("an app injection context does not turn a standalone scope into a component", () => {
  const { wire, quote, live, clock } = market();
  const scope = effectScope();
  const app = createApp({});
  const value = app.runWithContext(() => scope.run(() => radio.useValue(quote("A"))))!;
  const peer = wire.at(0);
  peer.open();
  wire.emit("quote", ["A"], 6);
  expect(value.value).toBe(6);
  scope.stop();
  clock.advance(100);
  expect(peer.leaves).toBe(1);
  live.end();
});

test("readonly shallow refs keep the actual payload and status, even with a deep channel ref", () => {
  const bus = local({ price: (raw) => ({ last: Number(raw) }) });
  const live = createClient({ desk: bus.source }, setup());
  const scope = effectScope();
  const price = live.events.desk.price;
  const [value, status] = scope.run(
    () => [radio.useValue(ref(price)), radio.useStatus(ref(price.status))] as const,
  )!;
  const data = { last: 42 };
  bus.emit("price", data);
  expect(value.value).toBe(data);
  expect(status.value).toBe(price.status.getSnapshot());
  for (const result of [value, status]) {
    expect(isReadonly(result)).toBe(true);
    expect(isShallow(result)).toBe(true);
  }
  scope.stop();
  live.end();
});

test("the selector tracks its own inputs, skips equal results and never rebinds the channel", async () => {
  const { live, wire, quote } = market();
  const scale = ref(10);
  const row = ref({ key: "A" });
  const shown: number[] = [];
  let subscriptions = 0;
  const app = createApp({
    setup() {
      function price() {
        const channel = quote(row.value.key);
        return {
          ...channel,
          value: {
            ...channel.value,
            subscribe(notify: () => void) {
              subscriptions++;
              return channel.value.subscribe(notify);
            },
          },
        };
      }
      const amount = radio.useValue(price, (n) => Math.floor((n ?? 0) / scale.value));
      return () => {
        shown.push(amount.value);
        return h("span", amount.value);
      };
    },
  });
  app.mount(document.createElement("div"));
  wire.at(0).open();
  wire.emit("quote", ["A"], 35);
  await nextTick();
  wire.emit("quote", ["A"], 39);
  await nextTick();
  row.value = { key: "A" };
  scale.value = 1;
  await nextTick();
  expect(shown).toEqual([0, 3, 39]);
  expect(subscriptions).toBe(1);
  app.unmount();
  live.end();
});

test("a selector runs once for each snapshot, including signed zero, without resetting a sample", () => {
  const { live, wire, quote, clock } = market();
  const scope = effectScope();
  const row = ref({ key: "A" });
  const seen: (number | undefined)[] = [];
  const value = scope.run(() =>
    radio.useValue(
      () => quote(row.value.key),
      (n) => {
        seen.push(n);
        return { n };
      },
      { everyMs: 10 },
    ),
  )!;
  const empty = value.value;
  expect(value.value).toBe(empty);
  wire.at(0).open();
  wire.emit("quote", ["A"], 0);
  const zero = value.value;
  wire.emit("quote", ["A"], -0);
  row.value = { key: "A" };
  expect(value.value).toBe(zero);
  clock.advance(10);
  expect(value.value.n).toBe(-0);
  expect(seen).toStrictEqual([undefined, 0, -0]);
  scope.stop();
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a rejected event handler is reported once and never interrupts the next event", async () => {
  const { live, wire, quote, errors } = market();
  const scope = effectScope();
  const error = new Error("The view failed.");
  const seen: number[] = [];
  scope.run(() =>
    radio.useEvent(quote("A"), (n): unknown => {
      seen.push(n);
      return n === 1 ? Promise.reject(error) : undefined;
    }),
  );
  wire.at(0).open();
  wire.emit("quote", ["A"], 1);
  wire.emit("quote", ["A"], 2);
  await Promise.resolve();
  expect(seen).toEqual([1, 2]);
  expect(errors).toHaveLength(1);
  expect(errors[0]).toMatchObject({
    code: "listener",
    source: "market",
    event: "quote",
    cause: error,
  });
  scope.stop();
  live.end();
});

test("an absent client clears values and changing accounts retires the old handlers immediately", () => {
  const a = market();
  const b = market();
  const session = shallowRef<typeof a.live | null>(null);
  const price = () => session.value?.events.market.quote("A");
  const seen: number[] = [];
  const scope = effectScope();
  const [amount, status, link] = scope.run(() => {
    radio.useEvent(price, (n) => seen.push(n));
    return [
      radio.useValue(price, (n) => n ?? -1, { everyMs: 20 }),
      radio.useStatus(() => price()?.status),
      radio.useStatus(() => session.value?.status.market),
    ] as const;
  })!;
  expect([amount.value, status.value, link.value]).toEqual([-1, undefined, undefined]);
  session.value = a.live;
  a.wire.at(0).open();
  a.wire.emit("quote", ["A"], 1);
  a.wire.emit("quote", ["A"], 2);
  expect(amount.value).toBe(1);
  session.value = b.live;
  expect(amount.value).toBe(-1);
  expect(status.value?.freshness).toBe("unknown");
  b.wire.at(0).open();
  b.wire.emit("quote", ["A"], 3);
  a.wire.emit("quote", ["A"], 4);
  a.clock.advance(100);
  expect(amount.value).toBe(3);
  expect(link.value?.phase).toBe("open");
  session.value = null;
  b.wire.emit("quote", ["A"], 5);
  b.clock.advance(100);
  expect([amount.value, status.value, link.value]).toEqual([-1, undefined, undefined]);
  expect(seen).toEqual([1, 2, 3]);
  scope.stop();
  a.live.end();
  b.live.end();
});

test("ending the client clears mounted values and channel status without waiting for a render", () => {
  const { live, wire, quote, clock } = market();
  const scope = effectScope();
  const amounts: (number | undefined)[] = [];
  const phases: string[] = [];
  scope.run(() => {
    const price = quote("A");
    const amount = radio.useValue(price, (n) => n, { everyMs: 10 });
    const health = radio.useStatus(price.status);
    watchSyncEffect(() => amounts.push(amount.value));
    watchSyncEffect(() => phases.push(health.value.phase));
  });
  wire.at(0).open();
  wire.emit("quote", ["A"], 3);
  wire.emit("quote", ["A"], 4);
  live.end();
  expect(amounts).toStrictEqual([undefined, 3, undefined]);
  expect(phases.at(-1)).toBe("ended");
  expect(clock.pending()).toBe(0);
  scope.stop();
});

test("a synchronous reader never sees half a publication", () => {
  const { live, quote, wire } = market();
  const scope = effectScope();
  const readings: string[] = [];
  scope.run(() => {
    const price = quote("A");
    const first = radio.useValue(price);
    const second = radio.useValue(price, (n) => n ?? -1);
    const health = radio.useStatus(price.status);
    function read() {
      readings.push(`${first.value} ${second.value} ${health.value.freshness}`);
    }
    radio.useEvent(price, read);
    watchSyncEffect(read);
  });
  wire.at(0).open();
  readings.length = 0;
  wire.emit("quote", ["A"], 12);
  expect(readings.length).toBeGreaterThan(1);
  expect(new Set(readings)).toEqual(new Set(["12 12 current"]));
  scope.stop();
  live.end();
});

test("a synchronous watcher sees the selected value and its evidence together", () => {
  const { live, quote, wire } = market();
  const scope = effectScope();
  const readings: string[] = [];
  scope.run(() => {
    const price = quote("A");
    const amount = radio.useValue(price);
    const label = radio.useValue(price, (n) => n?.toFixed(2));
    const health = radio.useStatus(price.status);
    watchSyncEffect(() =>
      readings.push(`${amount.value} ${label.value} ${health.value.freshness}`),
    );
  });
  wire.at(0).open();
  readings.length = 0;
  wire.emit("quote", ["A"], 3);
  expect(new Set(readings)).toEqual(new Set(["3 3.00 current"]));
  scope.stop();
  live.end();
});

test("switching a ref never pairs the previous status with the next value", () => {
  const { live, quote, wire } = market();
  const scope = effectScope();
  const price = shallowRef(quote("A"));
  const readings: string[] = [];
  scope.run(() => {
    const amount = radio.useValue(price);
    const health = radio.useStatus(() => price.value.status);
    watchSyncEffect(() => readings.push(`${amount.value} ${health.value.freshness}`));
  });
  wire.at(0).open();
  wire.emit("quote", ["A"], 3);
  readings.length = 0;
  price.value = quote("B");
  expect(new Set(readings)).toEqual(new Set(["undefined unknown"]));
  scope.stop();
  live.end();
});

test("a switch while leaving a key cannot attach the superseded key", () => {
  const options = setup();
  const wire = testSource({ quote: keyed(Number) }, { policy: { keepMs: 0 } });
  const live = createClient({ market: wire.source }, options);
  const { quote } = live.events.market;
  const first = quote("A");
  const channel = shallowRef(first);
  const scope = effectScope();
  const value = scope.run(() => radio.useValue(channel))!;
  wire.at(0).open();
  const off = first.status.subscribe(() => {
    if (first.status.getSnapshot().phase === "idle") channel.value = quote("C");
  });
  let subscriptions = 0;
  const second = quote("B");
  channel.value = {
    ...second,
    value: {
      ...second.value,
      subscribe(notify) {
        subscriptions++;
        return second.value.subscribe(notify);
      },
    },
  };
  off();
  expect(subscriptions).toBe(0);
  const peer = wire.at(wire.starts - 1);
  peer.open();
  wire.emit("quote", ["C"], 3);
  expect(value.value).toBe(3);
  expect(quote("B").status.getSnapshot().phase).toBe("idle");
  scope.stop();
  expect(quote("C").status.getSnapshot().phase).toBe("idle");
  live.end();
});

test("a synchronous switch during the first join cannot undo the replacement", () => {
  const a = market();
  const b = market();
  const first = a.quote("A");
  const channel = shallowRef(first);
  const scope = effectScope();
  const off = first.status.subscribe(() => {
    channel.value = b.quote("B");
  });
  const value = scope.run(() => radio.useValue(channel))!;
  off();
  b.wire.at(0).open();
  b.wire.emit("quote", ["B"], 9);
  expect(value.value).toBe(9);
  channel.value = first;
  expect(value.value).toBeUndefined();
  scope.stop();
  a.live.end();
  b.live.end();
});

test("a channel replaced during acquisition cannot deliver an event before returning its stop", () => {
  const { live, wire, quote } = market();
  const first = quote("A");
  const channel = shallowRef(first);
  const off = first.status.subscribe(() => {
    if (first.status.getSnapshot().phase === "waiting") channel.value = quote("B");
  });
  const scope = effectScope();
  const seen: number[] = [];
  const duringJoin: Channel<number> = {
    ...first,
    on(handle) {
      const stop = first.on(handle);
      wire.at(0).open();
      wire.emit("quote", ["A"], 1);
      wire.emit("quote", ["B"], 2);
      return stop;
    },
  };
  channel.value = duringJoin;
  scope.run(() => radio.useEvent(channel, (n) => seen.push(n)));
  expect(seen).toEqual([2]);
  off();
  scope.stop();
  live.end();
});

test("a scope stopped before a synchronous subscription returns still releases its listener", () => {
  const { live, quote, wire, clock } = market();
  const scope = effectScope();
  const price = quote("A");
  const off = price.status.subscribe(() => scope.stop());
  scope.run(() => radio.useValue(price));
  off();
  clock.advance(100);
  expect(price.status.getSnapshot().phase).toBe("idle");
  expect(wire.at(0).stops).toBe(1);
  live.end();
});

test("a request scope outside a component waits for the client even with a DOM present", () => {
  const { quote, live, wire, clock } = market();
  const app = createSSRApp({});
  app.provide(ssrContextKey, {});
  const scope = effectScope();
  const price = quote("A");
  const amount = app.runWithContext(() =>
    scope.run(() => {
      radio.useEvent(price, () => {});
      return radio.useValue(price);
    }),
  )!;
  expect(amount.value).toBeUndefined();
  expect([wire.starts, clock.pending()]).toEqual([0, 0]);
  scope.stop();
  live.end();
});

test("server rendering computes the empty selection once without starting an effect", async () => {
  const { quote, live, wire, clock } = market();
  const calls: number[] = [];
  const Page = defineComponent({
    setup() {
      const unit = ref(1);
      const value = radio.useValue(quote("A"), (n) => {
        calls.push(unit.value);
        return { amount: (n ?? 0) * unit.value };
      });
      unit.value = 2;
      return () => h("span", value.value.amount);
    },
  });
  expect(await renderToString(createSSRApp(Page))).toBe("<span>0</span>");
  expect(calls).toEqual([1]);
  expect([wire.starts, clock.pending()]).toEqual([0, 0]);
  live.end();
});

test("SSR and hydration start idle and catch up after mount without replaying an event", async () => {
  const { live, wire, clock, quote } = market();
  const price = quote("A");
  const seen: number[] = [];
  const renders: string[] = [];
  const Screen = defineComponent({
    setup() {
      const amount = radio.useValue(price, (n) => n ?? "?", { everyMs: 10 });
      const health = radio.useStatus(price.status);
      const link = radio.useStatus(live.status.market);
      radio.useEvent(price, (n) => seen.push(n));
      onBeforeMount(() => wire.emit("quote", ["A"], 7));
      return () => {
        const text = `${link.value.phase} ${health.value.freshness} ${amount.value}`;
        renders.push(text);
        return h("span", text);
      };
    },
  });
  const html = await renderToString(createSSRApp(Screen));
  expect(html).toBe("<span>idle unknown ?</span>");
  expect([wire.starts, clock.pending()]).toEqual([0, 0]);
  quote("A").on(() => {});
  wire.at(0).open();
  wire.emit("quote", ["A"], 3);
  expect(await renderToString(createSSRApp(Screen))).toBe(html);
  const container = document.createElement("div");
  container.innerHTML = html;
  const node = container.firstChild;
  const app = createSSRApp(Screen);
  app.mount(container);
  await nextTick();
  expect(container.firstChild).toBe(node);
  expect(renders).toEqual(["idle unknown ?", "idle unknown ?", "idle unknown ?", "open current 7"]);
  expect(seen).toEqual([]);
  wire.emit("quote", ["A"], 8);
  expect(seen).toEqual([8]);
  app.unmount();
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a cached component listens only while active and catches up without replaying", async () => {
  const { live, quote, wire } = market();
  const price = quote("A");
  price.on(() => {});
  wire.at(0).open();
  const show = ref(true);
  const seen: number[] = [];
  const Child = defineComponent({
    setup() {
      radio.useEvent(price, (n) => seen.push(n));
      const amount = radio.useValue(price);
      const health = radio.useStatus(price.status);
      return () => h("span", { title: health.value.freshness }, amount.value);
    },
  });
  const app = createApp(() => h(KeepAlive, null, () => (show.value ? h(Child) : null)));
  const target = document.createElement("div");
  app.mount(target);
  wire.emit("quote", ["A"], 1);
  show.value = false;
  await nextTick();
  wire.emit("quote", ["A"], 2);
  show.value = true;
  await nextTick();
  expect(target.textContent).toBe("2");
  wire.emit("quote", ["A"], 3);
  app.unmount();
  wire.emit("quote", ["A"], 4);
  expect(seen).toEqual([1, 3]);
  live.end();
});

test("Suspense acquires nothing for an abandoned branch or a disposed setup scope", async () => {
  const { live, quote, wire, clock } = market();
  const pending = Promise.withResolvers<void>();
  const ready = ref(false);
  const Child = defineComponent({
    async setup() {
      const discarded = effectScope();
      discarded.run(() => radio.useEvent(quote("X"), () => {}));
      discarded.stop();
      const price: Channel<number> = quote(ready.value ? "B" : "A");
      const value = radio.useValue(price);
      if (!ready.value) await pending.promise;
      return () => h("b", value.value);
    },
  });
  const app = createApp(() =>
    h(Suspense, null, {
      default: () => h(Child, { key: String(ready.value) }),
      fallback: () => "waiting",
    }),
  );
  const target = document.createElement("div");
  app.mount(target);
  expect(target.textContent).toBe("waiting");
  expect([wire.starts, clock.pending()]).toEqual([0, 0]);
  ready.value = true;
  await nextTick();
  pending.resolve();
  await pending.promise;
  await nextTick();
  const peer = wire.at(0);
  peer.open();
  expect(peer.joins.map((sink) => sink.key)).toEqual(["B"]);
  wire.emit("quote", ["B"], 4);
  await nextTick();
  expect(target.textContent).toBe("4");
  app.unmount();
  live.end();
});
