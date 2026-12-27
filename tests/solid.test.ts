import { describe, expect, test } from "bun:test";
import { keyed, latest, type Stop } from "eventradio";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";
import { bundle } from "./solid-runtime.js";

function market({ createClient }: Pick<typeof modern, "createClient">) {
  const options = setup();
  const wire = testSource({ quote: keyed(latest(Number)) });
  const live = createClient({ market: wire.source }, options);
  return { ...options, wire, live, quote: live.events.market.quote };
}

const modern = await bundle("solid-js");
const classic = await bundle("solid1-current");
const oldest = await bundle("solid1");

for (const [version, app] of [
  ["1.0", oldest],
  ["1.9", classic],
  ["2", modern],
] as const) {
  const { solid, createValue, createStatus, createEvent } = app;
  const flush = "flush" in solid ? solid.flush : () => {};
  const signal: <T>(value: T) => [() => T, (next: T) => void] = solid.createSignal;
  function mount<T>(make: () => T) {
    const root = solid.createRoot((dispose: Stop) => ({ dispose, view: make() }));
    flush();
    return root;
  }
  function watch<T>(read: () => T, show: (value: T) => void) {
    if ("flush" in solid)
      solid.createEffect(read, (value) => {
        show(value);
      });
    else solid.createEffect(() => show(read()));
  }

  describe(`Solid ${version}`, () => {
    test("both statuses are passive and do not notify for another current value", () => {
      const { wire, quote, live, clock } = market(app);
      const rendered: string[] = [];
      const { dispose } = mount(() => {
        const link = createStatus(live.status.market);
        const health = createStatus(() => quote("A").status);
        watch(
          () => `${link().phase} ${health().phase} ${health().freshness}`,
          (text) => rendered.push(text),
        );
      });
      expect(app.web.isServer).toBe(false);
      expect(rendered).toEqual(["idle idle unknown"]);
      expect(wire.starts).toBe(0);
      expect(clock.pending()).toBe(0);
      const off = quote("A").on(() => {});
      wire.at(0).open();
      wire.emit("quote", ["A"], 10);
      flush();
      expect(rendered.at(-1)).toBe("open active current");
      const before = rendered.length;
      wire.emit("quote", ["A"], 11);
      flush();
      expect(rendered).toHaveLength(before);
      live.pause();
      flush();
      expect(rendered.at(-1)).toBe("paused waiting stale");
      dispose();
      off();
      live.end();
      expect(clock.pending()).toBe(0);
    });

    test("the first committed read catches changes during render and subscription without replaying events", () => {
      const { live, wire, quote } = market(app);
      const channel = quote("A");
      const log: number[] = [];
      const shown: string[] = [];
      const off = channel.on(() => {});
      wire.at(0).open();
      wire.emit("quote", ["A"], 1);
      const { view, dispose } = mount(() => {
        const value = createValue({
          ...channel,
          value: {
            ...channel.value,
            subscribe(notify) {
              wire.emit("quote", ["A"], 3);
              return channel.value.subscribe(notify);
            },
          },
        });
        const health = createStatus(channel.status);
        createEvent(channel, (n) => log.push(n));
        const read = () => `${value()} ${health().phase} ${health().freshness}`;
        const show = (text: string) => {
          shown.push(text);
        };
        if ("flush" in solid) solid.createRenderEffect(read, show);
        else solid.createRenderEffect(() => show(read()));
        wire.emit("quote", ["A"], 2);
        return { value, health };
      });
      expect(shown).toEqual(["undefined idle unknown", "3 active current"]);
      expect(view.value()).toBe(3);
      expect(view.health().freshness).toBe("current");
      expect(log).toEqual([]);
      wire.emit("quote", ["A"], 4);
      expect(log).toEqual([4]);
      dispose();
      off();
      live.end();
    });

    test("readers of one key never see a new price with old freshness or a different price", () => {
      const { wire, live, quote } = market(app);
      const shown: string[] = [];
      const { dispose } = mount(() => {
        const bid = createValue(quote("A"));
        const ask = createValue(
          () => quote("A"),
          (n) => (n === undefined ? undefined : n + 1),
        );
        const status = createStatus(quote("A").status);
        watch(
          () => `${bid()} ${ask()} ${status().freshness}`,
          (label) => shown.push(label),
        );
      });
      wire.at(0).open();
      flush();
      shown.length = 0;
      for (const n of [7, 8, 8]) {
        wire.emit("quote", ["A"], n);
        flush();
      }
      expect(shown).toEqual(["7 8 current", "8 9 current"]);
      dispose();
      live.end();
    });

    test("a wrapped channel shares the raw handle's snapshot and sampling interval", () => {
      const { wire, live, quote, clock } = market(app);
      const price = quote("A");
      const shown: string[] = [];
      const { view, dispose } = mount(() => {
        const settings = { price };
        const [store] =
          version === "2" ? app.store.createStore(settings) : app.store.createStore(settings);
        const [wrapped, change] = signal(false);
        const value = createValue(() => store.price);
        const health = createStatus(price.status);
        const slow = createValue(() => (wrapped() ? store.price : price), { everyMs: 100 });
        watch(
          () => `${value()} ${health().freshness}`,
          (label) => shown.push(label),
        );
        return { change, slow };
      });
      try {
        wire.at(0).open();
        flush();
        shown.length = 0;
        wire.emit("quote", ["A"], 1);
        wire.emit("quote", ["A"], 2);
        flush();
        expect(view.slow()).toBe(1);
        view.change(true);
        flush();
        expect(view.slow()).toBe(1);
        expect(shown).toEqual(version === "2" ? ["2 current"] : ["1 current", "2 current"]);
        clock.advance(100);
        flush();
        expect(view.slow()).toBe(2);
      } finally {
        dispose();
        live.end();
      }
    });

    for (const refusal of ["source", "channel"]) {
      test(`a ${refusal} refusal clears a lone sample and cancels its timer immediately`, () => {
        const { wire, live, quote, clock } = market(app);
        const channel = quote("A");
        const { view, dispose } = mount(() => createValue(channel, (n) => n, { everyMs: 60000 }));
        try {
          const peer = wire.at(0);
          peer.open();
          wire.emit("quote", ["A"], 7);
          wire.emit("quote", ["A"], 8);
          flush();
          expect(view()).toBe(7);
          expect(clock.pending()).toBe(1);
          if (refusal === "source") peer.fail("refused");
          else peer.joins[0]!.refuse();
          flush();
          expect(channel.status.getSnapshot().phase).toBe("refused");
          expect(view()).toBeUndefined();
          expect(clock.pending()).toBe(0);
        } finally {
          dispose();
          live.end();
        }
      });
    }

    test("a source break and logout update both keys and the connection in one render each", () => {
      const { wire, live, quote } = market(app);
      const shown: string[] = [];
      const { dispose } = mount(() => {
        const a = createValue(quote("A"));
        const b = createValue(quote("B"));
        const first = createStatus(quote("A").status);
        const second = createStatus(quote("B").status);
        const connection = createStatus(live.status.market);
        watch(
          () => `${connection().phase} ${a()} ${first().freshness} ${b()} ${second().freshness}`,
          (text) => shown.push(text),
        );
      });
      try {
        wire.at(0).open();
        wire.emit("quote", ["A"], 7);
        wire.emit("quote", ["B"], 8);
        flush();
        expect(shown.at(-1)).toBe("open 7 current 8 current");
        shown.length = 0;
        wire.at(0).down();
        flush();
        expect(shown).toEqual(["waiting 7 stale 8 stale"]);
        shown.length = 0;
        live.end();
        flush();
        expect(shown).toEqual(["ended undefined unknown undefined unknown"]);
      } finally {
        dispose();
        live.end();
      }
    });

    test("ordinary changes do not read other keys", () => {
      const { wire, live, quote } = market(app);
      const other = quote("B");
      let reads = 0;
      const { view, dispose } = mount(() => {
        createValue(quote("A"));
        createStatus(quote("A").status);
        return createValue({
          ...other,
          value: {
            ...other.value,
            getSnapshot() {
              reads++;
              return other.value.getSnapshot();
            },
          },
        });
      });
      try {
        wire.at(0).open();
        wire.emit("quote", ["B"], 10);
        flush();
        expect(view()).toBe(10);
        reads = 0;
        wire.emit("quote", ["A"], 1);
        flush();
        wire.emit("quote", ["A"], 2);
        flush();
        expect(view()).toBe(10);
        expect(reads).toBe(0);
      } finally {
        dispose();
        live.end();
      }
    });

    test("ending a session clears the displayed value, the pending sample and the channel status together", () => {
      const { wire, live, quote, clock } = market(app);
      const shown: string[] = [];
      const { dispose } = mount(() => {
        const channel = quote("A");
        const health = createStatus(channel.status);
        const value = createValue(channel);
        const slow = createValue(channel, (n) => n, { everyMs: 100 });
        watch(
          () => `${value()} ${slow()} ${health().phase} ${health().freshness}`,
          (text) => shown.push(text),
        );
      });
      try {
        wire.at(0).open();
        wire.emit("quote", ["A"], 1);
        wire.emit("quote", ["A"], 2);
        flush();
        expect(shown.at(-1)).toBe("2 1 active current");
        shown.length = 0;
        live.end();
        flush();
        expect(shown).toEqual(["undefined undefined ended unknown"]);
        expect(clock.pending()).toBe(0);
      } finally {
        dispose();
        live.end();
      }
    });

    test("events run during delivery even when the displayed value lags or another handler throws", () => {
      const { wire, live, quote, errors } = market(app);
      const log: string[] = [];
      const channel = quote("A");
      const cause = new Error("The handler failed.");
      const { view, dispose } = mount(() => {
        createEvent(channel, () => {
          throw cause;
        });
        createEvent(channel, (n) =>
          log.push(`${n} ${channel.value.getSnapshot()} ${channel.status.getSnapshot().freshness}`),
        );
        return createValue(channel, (n) => n?.toFixed(2), { everyMs: 100 });
      });
      try {
        wire.at(0).open();
        wire.emit("quote", ["A"], 7);
        wire.emit("quote", ["A"], 8);
        expect(log).toEqual(["7 7 current", "8 8 current"]);
        flush();
        expect(view()).toBe("7.00");
        expect(errors.map((error) => error.cause)).toEqual([cause, cause]);
      } finally {
        dispose();
        live.end();
      }
    });

    test("switching between live keys never shows a missing or mixed snapshot", () => {
      const { wire, live, quote } = market(app);
      const offA = quote("A").on(() => {});
      const offB = quote("B").on(() => {});
      wire.at(0).open();
      wire.emit("quote", ["A"], 7);
      wire.emit("quote", ["B"], 8);
      const shown: string[] = [];
      const { view: change, dispose } = mount(() => {
        const [key, change] = signal("A");
        const status = createStatus(() => quote(key()).status);
        const value = createValue(() => quote(key()));
        const slow = createValue(
          () => quote(key()),
          (n) => n,
          { everyMs: 100 },
        );
        watch(
          () => `${key()} ${value()} ${slow()} ${status().freshness}`,
          (label) => shown.push(label),
        );
        return change;
      });
      try {
        expect(shown.at(-1)).toBe("A 7 7 current");
        shown.length = 0;
        change("B");
        flush();
        expect(shown).toEqual(["B 8 8 current"]);
      } finally {
        dispose();
        offA();
        offB();
        live.end();
      }
    });

    test("a selection reuses its result when only a different field changes", () => {
      const options = setup();
      const wire = testSource({
        quote: (last: unknown) => ({ price: { last: Number(last) }, size: 0 }),
      });
      const live = app.createClient({ market: wire.source }, options);
      const shown: (number | undefined)[] = [];
      const { view, dispose } = mount(() => {
        const selected = createValue(live.events.market.quote, (value) => value?.price.last);
        watch(selected, (n) => shown.push(n));
        return createValue(live.events.market.quote, (value) => ({ size: value?.size }));
      });
      try {
        wire.at(0).open();
        const price = { last: 7 };
        wire.emit("quote", { price, size: 2 });
        flush();
        const first = view();
        expect(view()).toBe(first);
        wire.emit("quote", { price, size: 3 });
        flush();
        expect(view()).toEqual({ size: 3 });
        expect(shown).toEqual([undefined, 7]);
      } finally {
        dispose();
        live.end();
      }
    });

    test("a retired subscription ignores a queued store notification", () => {
      const { live, quote } = market(app);
      const channel = quote("A");
      let notify: Stop | undefined;
      let reads = 0;
      const { dispose } = mount(() =>
        createValue({
          ...channel,
          value: {
            getSnapshot() {
              reads++;
              return channel.value.getSnapshot();
            },
            subscribe(callback) {
              notify = callback;
              return channel.value.subscribe(callback);
            },
          },
        }),
      );
      try {
        dispose();
        const before = reads;
        expect(notify).toBeDefined();
        notify?.();
        flush();
        expect(reads).toBe(before);
      } finally {
        live.end();
      }
    });

    test("an async iterable is a decoded value, not work for a reader to start", async () => {
      let iterations = 0;
      const item = {
        id: 123,
        async *[Symbol.asyncIterator]() {
          iterations++;
          await Promise.resolve();
          yield 1;
        },
      };
      const wire = testSource({ item: () => item });
      const live = app.createClient({ feed: wire.source }, setup());
      const { view, dispose } = mount(() => ({
        raw: createValue(live.events.feed.item),
        id: createValue(live.events.feed.item, (value) => value?.id),
      }));
      try {
        wire.at(0).open();
        wire.raw("item", "ready");
        flush();
        await Promise.resolve();
        flush();
        expect(view.raw()).toBe(item);
        expect(view.id()).toBe(123);
        expect(iterations).toBe(0);
      } finally {
        dispose();
        live.end();
      }
    });

    test("selecting an existing promise returns the promise without suspending", () => {
      const { live, quote } = market(app);
      const pending = Promise.withResolvers<number>();
      const { view, dispose } = mount(() => createValue(quote("A"), () => pending.promise));
      try {
        expect(view()).toBe(pending.promise);
      } finally {
        dispose();
        live.end();
        pending.resolve(1);
      }
    });

    test("selectors track signals and keep Object.is equality", () => {
      const { live, wire, quote } = market(app);
      const shown: number[] = [];
      const { view: setScale, dispose } = mount(() => {
        const [scale, setScale] = signal(10);
        const bucket = createValue(quote("A"), (n) => Math.trunc((n ?? 0) / scale()));
        watch(bucket, (n) => shown.push(n));
        return setScale;
      });
      wire.at(0).open();
      for (const n of [35, 39]) {
        wire.emit("quote", ["A"], n);
        flush();
      }
      expect(shown).toEqual([0, 3]);
      setScale(1);
      flush();
      for (const n of [0, -0, NaN, NaN]) {
        wire.emit("quote", ["A"], n);
        flush();
      }
      expect(shown).toEqual([0, 3, 39, 0, -0, NaN]);
      dispose();
      live.end();
    });

    test("the owner releases the sample timer and shared join but not the client", () => {
      const { wire, quote, live, clock, errors } = market(app);
      const log: number[] = [];
      const { view: value, dispose } = mount(() => {
        createEvent(quote("A"), (n) => log.push(n));
        return createValue(
          () => quote("A"),
          (n) => n,
          { everyMs: 200 },
        );
      });
      const peer = wire.at(0);
      peer.open();
      for (let n = 1; n <= 20; n++) wire.emit("quote", ["A"], n);
      clock.advance(199);
      flush();
      expect(value()).toBe(1);
      expect(log).toEqual(Array.from({ length: 20 }, (_, i) => i + 1));
      expect(peer.joins).toHaveLength(1);
      clock.advance(1);
      flush();
      expect(value()).toBe(20);
      wire.emit("quote", ["A"], 21);
      dispose();
      wire.emit("quote", ["A"], 22);
      expect(log.at(-1)).toBe(21);
      clock.advance(100);
      expect(clock.pending()).toBe(0);
      expect(peer.leaves).toBe(1);
      expect(live.signal.aborted).toBe(false);
      live.end();
      expect(errors).toEqual([]);
    });

    test("disposing while Solid subscribes also releases the new listener", () => {
      const { wire, live, quote, clock } = market(app);
      const channel = quote("A");
      let dispose: Stop;
      const off = channel.status.subscribe(() => {
        if (channel.status.getSnapshot().phase === "waiting") dispose();
      });
      solid.createRoot((stop: Stop) => {
        dispose = stop;
        createValue(channel);
      });
      flush();
      off();
      clock.advance(100);
      try {
        expect(wire.at(0).stops).toBe(1);
      } finally {
        live.end();
      }
    });

    test("disposing during registration fences events before the stop is available", () => {
      const { wire, live, quote, clock } = market(app);
      const channel = quote("A");
      const seen: number[] = [];
      solid.createRoot((dispose: Stop) => {
        createEvent<number, number>(
          {
            ...channel,
            on(handle) {
              const stop = channel.on(handle);
              dispose();
              wire.at(0).open();
              wire.emit("quote", ["A"], 1);
              return stop;
            },
          },
          (n) => seen.push(n),
        );
      });
      flush();
      clock.advance(100);
      live.end();
      expect(seen).toEqual([]);
      expect(wire.at(0).leaves).toBe(1);
      expect(clock.pending()).toBe(0);
    });

    test("disposing during release prevents the next channel from opening", () => {
      const options = setup();
      const wire = testSource({ price: Number }, { policy: { keepMs: 0 } });
      const live = app.createClient({ market: wire.source }, options);
      const { price } = live.events.market;
      const next = market(app);
      const { view: change, dispose } = mount(() => {
        const [channel, change] = signal(price);
        createValue(channel);
        return change;
      });
      wire.at(0).open();
      const off = price.status.subscribe(() => {
        if (price.status.getSnapshot().phase === "idle") dispose();
      });
      try {
        change(next.quote("A"));
        flush();
        expect(wire.at(0).leaves).toBe(1);
        expect(next.wire.starts).toBe(0);
      } finally {
        off();
        live.end();
        next.live.end();
      }
    });

    test("same-key renders retain the sample, while absence and login changes release the old key", () => {
      const a = market(app),
        b = market(app);
      const log: number[] = [];
      const { view, dispose } = mount(() => {
        const [account, change] = signal<typeof a | null>(null);
        const [refresh, rerender] = signal(0);
        const channel = () => {
          refresh();
          return account()?.quote("A");
        };
        createEvent(channel, (n) => log.push(n));
        return {
          change,
          rerender,
          value: createValue(channel),
          sampled: createValue(channel, (n) => n ?? -1, { everyMs: 50 }),
          status: createStatus(() => channel()?.status),
        };
      });
      expect(a.wire.starts + b.wire.starts).toBe(0);
      expect(view.status()).toBeUndefined();
      view.change(a);
      flush();
      a.wire.at(0).open();
      a.wire.emit("quote", ["A"], 1);
      a.wire.emit("quote", ["A"], 2);
      flush();
      view.rerender(1);
      flush();
      expect(view.sampled()).toBe(1);
      expect(view.value()).toBe(2);
      expect(view.status()?.freshness).toBe("current");
      a.wire.emit("quote", ["A"], 5);
      expect(log).toEqual([1, 2, 5]);
      view.change(null);
      flush();
      expect(view.value()).toBeUndefined();
      expect(view.sampled()).toBe(-1);
      expect(view.status()).toBeUndefined();
      view.change(b);
      flush();
      b.wire.at(0).open();
      a.wire.emit("quote", ["A"], 99);
      b.wire.emit("quote", ["A"], 3);
      a.clock.advance(100);
      flush();
      expect(view.value()).toBe(3);
      expect(view.sampled()).toBe(3);
      expect(a.wire.at(0).leaves).toBe(1);
      view.change(a);
      flush();
      expect(view.value()).toBeUndefined();
      expect(view.status()?.freshness).toBe("unknown");
      b.wire.emit("quote", ["A"], 4);
      expect(log).toEqual([1, 2, 5, 3]);
      dispose();
      a.live.end();
      b.live.end();
      expect(a.clock.pending() + b.clock.pending()).toBe(0);
    });
  });
}

for (const app of [oldest, classic]) {
  const { solid, store, createValue, createStatus, createEvent } = app;

  test("reconciling a row with the same key subscribes to the new login", () => {
    const a = market(app);
    const b = market(app);
    const seen: number[] = [];
    const row = (session: typeof a) => ({ id: "badge", channel: session.quote("A") });
    const [state, update] = store.createStore({ rows: [row(a)] });
    const { value, status, dispose } = solid.createRoot((dispose) => {
      const badge = state.rows[0]!;
      const price = () => badge.channel;
      createEvent(price, (n) => seen.push(n));
      return { value: createValue(price), status: createStatus(() => price().status), dispose };
    });
    try {
      a.wire.at(0).open();
      a.wire.emit("quote", ["A"], 1);
      expect(value()).toBe(1);
      a.live.end();
      expect(value()).toBeUndefined();
      update("rows", store.reconcile([row(b)]));
      expect(b.wire.starts).toBe(1);
      b.wire.at(0).open();
      b.wire.emit("quote", ["A"], 2);
      expect(value()).toBe(2);
      expect(status().freshness).toBe("current");
      expect(seen).toEqual([1, 2]);
    } finally {
      dispose();
      a.live.end();
      b.live.end();
    }
  });

  test("merging a channel into a store proxy never renders the old price under a new label", () => {
    const { wire, live, quote } = market(app);
    const [row, update] = store.createStore({ channel: quote("A"), label: "A" });
    const shown: string[] = [];
    const off = quote("B").on(() => {});
    const dispose = solid.createRoot((dispose) => {
      const value = createValue(() => row.channel);
      const health = createStatus(() => row.channel.status);
      solid.createRenderEffect(() => {
        shown.push(`${row.label} ${value()} ${health().freshness}`);
      });
      return dispose;
    });
    try {
      wire.at(0).open();
      wire.emit("quote", ["A"], 1);
      wire.emit("quote", ["B"], 2);
      expect(shown.at(-1)).toBe("A 1 current");
      shown.length = 0;
      solid.batch(() => {
        update("channel", quote("B"));
        update("label", "B");
      });
      expect(shown).toEqual(["B 2 current"]);
    } finally {
      dispose();
      off();
      live.end();
    }
  });
}

test("a speculative key change cannot drop an event for the committed key", async () => {
  const { solid, createEvent } = classic;
  const { wire, live, quote } = market(classic);
  const [key, change] = solid.createSignal("A");
  const log: number[] = [];
  const dispose = solid.createRoot((dispose) => {
    createEvent(
      () => quote(key()),
      (n) => log.push(n),
    );
    return dispose;
  });
  try {
    wire.at(0).open();
    wire.emit("quote", ["A"], 1);
    await solid.startTransition(() => {
      change("B");
      wire.emit("quote", ["A"], 2);
      change("A");
    });
    wire.emit("quote", ["A"], 3);
    expect(wire.at(0).joins.map((join) => join.key)).toEqual(["A"]);
    expect(log).toEqual([1, 2, 3]);
  } finally {
    dispose();
    live.end();
  }
});

for (const [candidate, inside] of [
  ["B", false],
  ["absent", false],
  ["B", true],
] as const) {
  test(`Suspense keeps the committed key live while ${candidate} is pending${inside ? " with delivery inside the transition" : ""}`, async () => {
    const { solid, web, createValue, createStatus, createEvent } = classic;
    const { live, quote, wire, clock } = market(classic);
    const first = Promise.withResolvers<string>();
    const next = Promise.withResolvers<string>();
    const requested = Promise.withResolvers<void>();
    const [key, change] = solid.createSignal("A");
    const log: number[] = [];
    const host = document.createElement("div");
    const stop = web.render(
      () =>
        solid.Suspense({
          fallback: "waiting",
          get children() {
            const [name] = solid.createResource(key, (k) => {
              if (k === "A") return first.promise;
              requested.resolve();
              return next.promise;
            });
            const channel = () => (key() === "absent" ? undefined : quote(key()));
            const value = createValue(channel);
            const health = createStatus(() => channel()?.status);
            createEvent(channel, (n) => log.push(n));
            const badge = document.createElement("span");
            web.insert(badge, () => `${name()} ${value() ?? "?"} ${health()?.freshness}`);
            return badge;
          },
        }),
      host,
    );
    try {
      expect(host.textContent).toBe("waiting");
      expect(wire.starts).toBe(0);
      expect(clock.pending()).toBe(0);
      first.resolve("A");
      await first.promise;
      wire.at(0).open();
      wire.emit("quote", ["A"], 1);
      expect(host.textContent).toBe("A 1 current");
      const transition = solid.startTransition(() => {
        change(candidate);
        if (inside) wire.emit("quote", ["A"], 2);
      });
      try {
        await requested.promise;
        expect(wire.at(0).joins.map((join) => join.key)).toEqual(["A"]);
        if (inside) await Promise.resolve();
        else wire.emit("quote", ["A"], 2);
        expect(log).toEqual([1, 2]);
        expect(host.textContent).toBe("A 2 current");
        if (candidate === "absent") {
          wire.at(0).down();
          expect(host.textContent).toBe("A 2 stale");
          live.end();
          expect(host.textContent).toBe("A ? unknown");
        }
      } finally {
        next.resolve(candidate);
        await transition;
      }
      if (candidate === "absent") {
        expect(host.textContent).toBe("absent ? undefined");
        return;
      }
      expect(host.textContent).toBe("B ? unknown");
      expect(wire.at(0).joins.map((join) => join.key)).toEqual(["A", "B"]);
      wire.emit("quote", ["A"], 3);
      wire.emit("quote", ["B"], 4);
      expect(host.textContent).toBe("B 4 current");
      expect(log).toEqual([1, 2, 4]);
    } finally {
      stop();
      live.end();
    }
    expect(clock.pending()).toBe(0);
  });
}

test("Solid 2 waits for the async channel inside Loading before subscribing", async () => {
  const { solid, web, createValue } = modern;
  const { live, quote, wire, clock } = market(modern);
  const ready = Promise.withResolvers<string>();
  const host = document.createElement("div");
  const stop = web.render(
    () =>
      solid.Loading({
        fallback: "waiting",
        get children() {
          const key = solid.createMemo(() => ready.promise);
          const value = createValue(() => quote(key()));
          const badge = document.createElement("span");
          web.insert(badge, () => `${value() ?? "?"}`);
          return badge;
        },
      }),
    host,
  );
  try {
    solid.flush();
    expect(host.textContent).toBe("waiting");
    expect(wire.starts).toBe(0);
    ready.resolve("A");
    await ready.promise;
    solid.flush();
    wire.at(0).open();
    wire.emit("quote", ["A"], 9);
    solid.flush();
    expect(host.textContent).toBe("9");
  } finally {
    stop();
    live.end();
  }
  expect(clock.pending()).toBe(0);
});

test("Solid 2 keeps the committed channel until the next key resolves", async () => {
  const { solid, web, createValue, createStatus, createEvent } = modern;
  const { live, quote, wire, clock, errors } = market(modern);
  const next = Promise.withResolvers<string>();
  const [pending, setPending] = solid.createSignal(false);
  const log: string[] = [];
  const host = document.createElement("div");
  const stop = web.render(
    () =>
      solid.Loading({
        fallback: "waiting",
        get children() {
          const key = solid.createMemo(() => (pending() ? next.promise : "A"));
          const channel = () => quote(key());
          const value = createValue(channel);
          const health = createStatus(() => channel().status);
          createEvent(channel, (n) => log.push(`${key()} ${n}`));
          const badge = document.createElement("span");
          web.insert(badge, () => `${key()} ${value() ?? "?"} ${health().freshness}`);
          return badge;
        },
      }),
    host,
  );
  try {
    solid.flush();
    wire.at(0).open();
    wire.emit("quote", ["A"], 1);
    solid.flush();
    expect(host.textContent).toBe("A 1 current");
    setPending(true);
    solid.flush();
    expect(wire.at(0).joins.map((join) => join.key)).toEqual(["A"]);
    wire.emit("quote", ["A"], 2);
    solid.flush();
    expect(errors).toEqual([]);
    expect(log).toEqual(["A 1", "A 2"]);
    next.resolve("B");
    await next.promise;
    solid.flush();
    expect(host.textContent).toBe("B ? unknown");
    expect(wire.at(0).joins.map((join) => join.key)).toEqual(["A", "B"]);
    wire.emit("quote", ["A"], 3);
    wire.emit("quote", ["B"], 4);
    solid.flush();
    expect(host.textContent).toBe("B 4 current");
    expect(log.map((entry) => entry.split(" ")[1])).toEqual(["1", "2", "4"]);
  } finally {
    stop();
    live.end();
  }
  expect(clock.pending()).toBe(0);
});

test("server rendering ignores live data and starts no work, even for streamed HTML", async () => {
  for (const runtime of ["solid1", "solid1-current", "solid-js"] as const) {
    const server = await bundle(runtime, "node");
    const { wire, live, quote, clock } = market(server);
    const seen: number[] = [];
    function screen() {
      const channel = quote("A");
      server.createEvent(channel, (n) => seen.push(n));
      const link = server.createStatus(live.status.market);
      const health = server.createStatus(() => channel.status);
      const price = server.createValue(channel, (n) => n ?? "?", { everyMs: 1 });
      return `${link().phase} ${health().phase} ${health().freshness} ${price()}`;
    }
    expect(server.web.isServer).toBe(true);
    expect(server.web.renderToString(screen)).toContain("idle idle unknown ?");
    if ("renderToStream" in server.web) {
      expect(await server.web.renderToStream(screen)).toContain("idle idle unknown ?");
    }
    expect(wire.starts).toBe(0);
    expect(clock.pending()).toBe(0);
    quote("A").on(() => {});
    wire.at(0).open();
    wire.emit("quote", ["A"], 5);
    expect(server.web.renderToString(screen)).toContain("idle idle unknown ?");
    wire.emit("quote", ["A"], 6);
    expect(seen).toEqual([]);
    live.end();
    expect(clock.pending()).toBe(0);
  }
});

test("the compiled inbox hydrates both badges in place and hides stale counts until the next one", async () => {
  const server = await bundle("solid-js", "node");
  const { solid, web, Inbox, inboxEvents, createClient } = modern;
  const options = setup();
  const mail = testSource(inboxEvents);
  const live = createClient({ mail: mail.source }, options);
  const host = document.createElement("div");
  host.innerHTML = server.web.renderToString(() => server.Inbox({ live }), { noScripts: true });
  const labels = () => [...host.querySelectorAll("span")].map((span) => span.textContent);
  const first = host.querySelector("span");
  expect(mail.starts).toBe(0);
  expect(labels()).toEqual(["unknown", "unknown"]);
  const off = live.events.mail.unread.on(() => {});
  mail.at(0).open();
  mail.raw("unread", 3);
  // The script-free render has no serialized resources or queued DOM events.
  const page = globalThis as { _$HY?: unknown };
  const previous = page._$HY;
  page._$HY = { events: [], completed: new WeakSet(), r: {} };
  document.body.append(host);
  let stop: Stop | undefined;
  try {
    stop = web.hydrate(() => Inbox({ live }), host);
    solid.flush();
    off();
    expect(host.querySelector("span")).toBe(first);
    expect(labels()).toEqual(["3 unread", "3 unread"]);
    expect(mail.at(0).joins).toHaveLength(1);
    mail.at(0).down();
    solid.flush();
    expect(labels()).toEqual(["stale", "stale"]);
    options.clock.advance(125);
    mail.at(1).open();
    solid.flush();
    expect(labels()).toEqual(["stale", "stale"]);
    mail.raw("unread", 0);
    solid.flush();
    expect(labels()).toEqual(["0 unread", "0 unread"]);
    expect(options.errors.map((p) => p.code)).toEqual(["transport"]);
  } finally {
    stop?.();
    host.remove();
    live.end();
    if (previous === undefined) delete page._$HY;
    else page._$HY = previous;
  }
  expect(options.clock.pending()).toBe(0);
});
