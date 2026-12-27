import { afterEach, expect, test } from "bun:test";
import "@angular/compiler";
import {
  type ApplicationRef,
  ChangeDetectionStrategy,
  Component,
  computed,
  createEnvironmentInjector,
  effect,
  ErrorHandler,
  signal,
  type Type,
  VERSION,
} from "@angular/core";
import { bootstrapApplication } from "@angular/platform-browser";
import { createClient, keyed, latest, type Channel, type Store } from "eventradio";
import { injectEvent, injectStatus, injectValue } from "eventradio/angular";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";

const cleanup: (() => void)[] = [];
afterEach(() => {
  while (cleanup.length) cleanup.pop()!();
});

function market() {
  const options = setup();
  const wire = testSource({ price: keyed(latest(Number)) });
  const live = createClient({ market: wire.source }, options);
  cleanup.push(live.end);
  return { ...options, wire, live, price: live.events.market.price };
}

@Component({ selector: "test-price", standalone: true, template: "" })
class Empty {}

async function mount(component: Type<unknown> = Empty) {
  const host = document.body.appendChild(document.createElement("test-price"));
  cleanup.push(() => host.remove());
  const app = await bootstrapApplication(component);
  cleanup.push(() => app.destroy());
  await render(app);
  return { app, host };
}

async function render(app: ApplicationRef) {
  app.tick();
  // Angular 17 schedules effects in a microtask rather than during change detection.
  await Promise.resolve();
  app.tick();
}

test("an account switch hides the previous value and fences its events before effect cleanup", async () => {
  const a = market(),
    b = market();
  const active = signal<Channel<number> | null | undefined>(a.price("A"));
  const events: number[] = [];
  const { app } = await mount();
  const injector = app.injector;
  const count = injectValue(active, { injector });
  const sampled = injectValue(active, { injector, everyMs: 200 });
  const health = injectStatus(
    computed(() => active()?.status),
    { injector },
  );
  injectEvent(active, (n) => events.push(n), { injector });
  await render(app);
  const peer = a.wire.at(0);
  peer.open();
  a.wire.emit("price", ["A"], 1);
  a.wire.emit("price", ["A"], 2);
  expect([count(), sampled(), health()?.freshness]).toEqual([2, 1, "current"]);
  active.set(b.price("A"));
  a.wire.emit("price", ["A"], 3);
  expect([count(), sampled(), health()?.freshness]).toEqual([undefined, undefined, "unknown"]);
  await render(app);
  a.clock.advance(200);
  expect(peer.leaves).toBe(1);
  expect(a.clock.pending()).toBe(0);
  b.wire.at(0).open();
  b.wire.emit("price", ["A"], 4);
  expect([count(), sampled(), health()?.freshness]).toEqual([4, 4, "current"]);
  active.set(null);
  expect([count(), sampled(), health()]).toEqual([undefined, undefined, undefined]);
  b.wire.emit("price", ["A"], 5);
  await render(app);
  active.set(undefined);
  await render(app);
  expect(events).toEqual([1, 2, 4]);
  b.clock.advance(200);
  expect(b.wire.at(0).leaves).toBe(1);
  active.set(b.price("B"));
  await render(app);
  b.wire.at(1).open();
  b.wire.emit("price", ["B"], 6);
  expect(events).toEqual([1, 2, 4, 6]);
  b.live.end();
  expect([count(), sampled(), health()?.phase]).toEqual([undefined, undefined, "ended"]);
  expect(b.clock.pending()).toBe(0);
});

test("status signals switch without creating demand, and catch up after subscribing", async () => {
  const a = market(),
    b = market();
  const { app } = await mount();
  const injector = createEnvironmentInjector([], app.injector);
  const account = signal<typeof a | undefined>(a);
  const link = injectStatus(
    computed(() => account()?.live.status.market),
    { injector },
  );
  const health = injectStatus(
    computed(() => account()?.price("A").status),
    { injector },
  );
  await render(app);
  expect([link()?.phase, health()?.phase]).toEqual(["idle", "idle"]);
  expect(a.wire.starts).toBe(0);
  expect(a.clock.pending()).toBe(0);
  account.set(undefined);
  expect([link(), health()]).toEqual([undefined, undefined]);
  await render(app);
  account.set(b);
  expect([link()?.phase, health()?.phase]).toEqual(["idle", "idle"]);
  b.price("A").on(() => {});
  b.wire.at(0).open();
  b.wire.emit("price", ["A"], 1);
  await render(app);
  expect([link()?.phase, health()?.freshness]).toEqual(["open", "current"]);
  injector.destroy();
  b.live.pause();
  expect([link()?.phase, health()?.freshness]).toEqual(["open", "current"]);
});

test("OnPush skips equal selections, tracks other signals and never renders a torn pair", async () => {
  const { price, wire } = market();
  const channel = price("A");
  const scale = signal(10);
  const seen: string[] = [];
  @Component({
    selector: "test-price",
    standalone: true,
    changeDetection: ChangeDetectionStrategy.OnPush,
    template: "{{ view() }}",
  })
  class Price {
    readonly first = injectValue(channel, (n) => Math.floor((n ?? 0) / scale()));
    readonly second = injectValue(channel, (n) => Math.floor((n ?? 0) / scale()));
    readonly health = injectStatus(channel.status);
    view() {
      const text = `${this.first()} ${this.second()} ${this.health().freshness}`;
      seen.push(text);
      return text;
    }
  }
  const { app, host } = await mount(Price);
  wire.at(0).open();
  seen.length = 0;
  wire.emit("price", ["A"], 35);
  await render(app);
  expect(seen).toEqual(["3 3 current"]);
  wire.emit("price", ["A"], 39);
  await render(app);
  expect(seen).toHaveLength(1);
  scale.set(1);
  await render(app);
  expect(host.textContent).toBe("39 39 current");
  expect(wire.at(0).joins).toHaveLength(1);
});

test("a handler cannot make an unrelated signal a dependency of the producer", async () => {
  const { price, wire, errors } = market();
  const { app } = await mount();
  const injector = app.injector;
  const suffix = signal("USD");
  const messages: string[] = [];
  const value = injectValue(price("A"), { injector });
  injectEvent(price("A"), (n) => messages.push(`${n} ${suffix()}`), { injector });
  await render(app);
  wire.at(0).open();
  effect(() => wire.emit("price", ["A"], 5), { injector });
  await render(app);
  suffix.set("EUR");
  await render(app);
  expect(messages).toEqual(["5 USD"]);
  expect(value()).toBe(5);
  expect(errors).toEqual([]);
});

test("one keyed subscription survives equivalent handles and a burst ends on the newest value", async () => {
  const { price, wire, clock, live, errors } = market();
  const { app } = await mount();
  const injector = createEnvironmentInjector([], app.injector);
  const revision = signal(0);
  let subscriptions = 0;
  function counted<T>(source: Store<T>): Store<T> {
    return {
      ...source,
      subscribe(notify) {
        subscriptions++;
        return source.subscribe(notify);
      },
    };
  }
  const target = computed(() => {
    revision();
    const channel = price("A");
    return { ...channel, status: counted(channel.status), value: counted(channel.value) };
  });
  const events: number[] = [];
  const value = injectValue(target, (n) => ({ n }), { injector, everyMs: 200 });
  const health = injectStatus(
    computed(() => target().status),
    { injector },
  );
  injectEvent(target, (n) => events.push(n), { injector });
  await render(app);
  const peer = wire.at(0);
  peer.open();
  wire.emit("price", ["A"], 1);
  const first = value();
  revision.set(1);
  await render(app);
  for (let n = 2; n <= 20; n++) wire.emit("price", ["A"], n);
  expect(events).toEqual(Array.from({ length: 20 }, (_, i) => i + 1));
  expect(subscriptions).toBe(2);
  expect(health().freshness).toBe("current");
  expect(peer.joins).toHaveLength(1);
  clock.advance(199);
  expect(value()).toBe(first);
  expect(first.n).toBe(1);
  clock.advance(1);
  expect(value().n).toBe(20);
  injector.destroy();
  clock.advance(100);
  expect(peer.leaves).toBe(1);
  expect(clock.pending()).toBe(0);
  expect(live.signal.aborted).toBe(false);
  expect(errors).toEqual([]);
});

test("destroying one reader freezes its value while another still follows the same key", async () => {
  const { price, wire } = market();
  const { app } = await mount();
  const injector = createEnvironmentInjector([], app.injector);
  const first = injectValue(price("A"), { injector });
  const other = injectValue(price("A"), (n) => ({ n }), { injector: app.injector });
  await render(app);
  wire.at(0).open();
  wire.emit("price", ["A"], 0);
  expect(first()).toBe(0);
  const previous = other();
  injector.destroy();
  wire.emit("price", ["A"], 0);
  expect(other()).toBe(previous);
  wire.emit("price", ["A"], -0);
  expect(first()).toBe(0);
  expect(other().n).toBe(-0);
  expect(wire.at(0).joins).toHaveLength(1);
});

test("destroying an injector before render or during acquisition cannot leave a subscription", async () => {
  const { app } = await mount();
  const { wire, price, clock, errors } = market();
  const channel = price("A");
  const early = createEnvironmentInjector([], app.injector);
  injectValue(channel, { injector: early });
  early.destroy();
  await render(app);
  expect(wire.starts).toBe(0);

  const injector = createEnvironmentInjector([], app.injector);
  let destroyed = false;
  const stop = channel.status.subscribe(() => {
    if (channel.status.getSnapshot().phase === "waiting") {
      injector.destroy();
      destroyed = true;
    }
  });
  injectValue(channel, { injector });
  await render(app);
  expect(destroyed).toBe(true);
  clock.advance(100);
  expect(channel.status.getSnapshot().phase).toBe("idle");
  expect(clock.pending()).toBe(0);
  expect(errors).toEqual([]);
  stop();
});

test("a failed input cannot block a different reader from switching accounts", async () => {
  const { app } = await mount();
  const errors = new Set<unknown>();
  const injector = createEnvironmentInjector(
    [{ provide: ErrorHandler, useValue: { handleError: (cause: unknown) => errors.add(cause) } }],
    app.injector,
  );
  const a = market(),
    b = market();
  const broken = signal(false);
  const failure = new Error("The input failed.");
  const channel = computed(() => {
    if (broken()) throw failure;
    return a.price("A");
  });
  const input = signal(a.price("B"));
  injectValue(channel, { injector });
  const events: number[] = [];
  injectEvent(input, (n) => events.push(n), { injector });
  await render(app);
  a.wire.at(0).open();
  input.set(b.price("B"));
  broken.set(true);
  try {
    await render(app);
  } catch (cause) {
    errors.add(cause);
  }
  try {
    expect([...errors]).toEqual([failure]);
    expect(b.wire.starts).toBe(1);
    b.wire.at(0).open();
    b.wire.emit("price", ["B"], 4);
    expect(events).toEqual([4]);
    a.clock.advance(100);
    expect(a.wire.at(0).leaves).toBe(2);
    broken.set(false);
    await render(app);
    expect(a.wire.starts).toBe(2);
  } finally {
    injector.destroy();
  }
});

test("destroying readers releases every subscription even if an input now throws", async () => {
  const { app } = await mount();
  const injector = createEnvironmentInjector([], app.injector);
  const { price, wire, clock } = market();
  const broken = signal(false);
  const failure = new Error("The input is no longer available.");
  const channel = computed(() => {
    if (broken()) throw failure;
    return price("A");
  });
  const value = injectValue(channel, { injector, everyMs: 200 });
  injectEvent(price("B"), () => {}, { injector });
  await render(app);
  wire.at(0).open();
  wire.emit("price", ["A"], 5);
  expect(value()).toBe(5);
  broken.set(true);
  injector.destroy();
  clock.advance(100);
  expect(wire.at(0).leaves).toBe(2);
  expect(clock.pending()).toBe(0);
  expect(value).toThrow(failure);
});

test("a join that destroys its injector cannot deliver an event before returning", async () => {
  const { app } = await mount();
  const injector = createEnvironmentInjector([], app.injector);
  const { price, wire, clock } = market();
  const channel = price("A");
  const events: number[] = [];
  const joining: Channel<number> = {
    ...channel,
    on(handle) {
      const stop = channel.on(handle);
      injector.destroy();
      wire.at(0).open();
      wire.emit("price", ["A"], 1);
      return stop;
    },
  };
  injectEvent(joining, (n) => events.push(n), { injector });
  await render(app);
  clock.advance(100);
  expect(wire.at(0).leaves).toBe(1);
  expect(events).toEqual([]);
});

test("a release that destroys its injector cancels acquisition of the next key", async () => {
  const { app } = await mount();
  const a = market(),
    b = market();
  const injector = createEnvironmentInjector([], app.injector);
  const channel = a.price("A");
  let destroyed = false;
  const active = signal<Channel<number>>({
    ...channel,
    value: {
      ...channel.value,
      subscribe(notify) {
        const stop = channel.value.subscribe(notify);
        return () => {
          stop();
          if (!destroyed) {
            destroyed = true;
            injector.destroy();
          }
        };
      },
    },
  });
  injectValue(active, { injector });
  await render(app);
  a.wire.at(0).open();
  active.set(b.price("B"));
  await render(app);
  expect(destroyed).toBe(true);
  expect(b.wire.starts).toBe(0);
});

test("destroying the component releases its listener even after the handler throws", async () => {
  const { wire, price, clock, errors } = market();
  const log: number[] = [];
  @Component({ selector: "test-price", standalone: true, template: "Log" })
  class Log {
    constructor() {
      injectEvent(price("A"), (n) => {
        log.push(n);
        if (n === 1) throw new Error("market.price: Check the event handler.");
      });
    }
  }
  const { app } = await mount(Log);
  const peer = wire.at(0);
  peer.open();
  wire.emit("price", ["A"], 1);
  wire.emit("price", ["A"], 2);
  app.components[0]!.destroy();
  wire.emit("price", ["A"], 3);
  clock.advance(100);
  expect(peer.leaves).toBe(1);
  expect(log).toEqual([1, 2]);
  expect(errors.map((p) => p.code)).toEqual(["listener"]);
  expect(clock.pending()).toBe(0);
});

test("a reader observes the value committed between its first read and subscription", async () => {
  const { wire, price } = market();
  const { app } = await mount();
  const channel = price("A");
  const stop = channel.on(() => {});
  wire.at(0).open();
  const value: Store<number | undefined> = {
    ...channel.value,
    subscribe(notify) {
      wire.emit("price", ["A"], 7);
      return channel.value.subscribe(notify);
    },
  };
  const count = injectValue({ ...channel, value }, { injector: app.injector });
  expect(count()).toBeUndefined();
  await render(app);
  stop();
  expect(count()).toBe(7);
});

for (const target of ["channel", "source"]) {
  test(`a sampled OnPush view clears at once when the ${target} refuses access`, async () => {
    const { wire, price, clock } = market();
    @Component({
      selector: "test-price",
      standalone: true,
      changeDetection: ChangeDetectionStrategy.OnPush,
      template: "{{ value() ?? 'none' }}",
      host: { "data-refusal": target },
    })
    class Price {
      readonly value = injectValue(price("A"), { everyMs: 30_000 });
    }
    const { app, host } = await mount(Price);
    const peer = wire.at(0);
    peer.open();
    wire.emit("price", ["A"], 21);
    wire.emit("price", ["A"], 22);
    await render(app);
    expect(host.textContent).toBe("21");
    if (target === "channel") peer.joins[0]!.refuse();
    else peer.fail("refused");
    await render(app);
    expect(host.textContent).toBe("none");
    expect(clock.pending()).toBe(0);
  });
}

test("switching every binding releases the old key before admitting the new one", async () => {
  const { app } = await mount();
  const injector = app.injector;
  const options = setup();
  const wire = testSource({ price: keyed(latest(Number)) }, { policy: { maxKeys: 1, keepMs: 0 } });
  const live = createClient({ market: wire.source }, options);
  cleanup.push(live.end);
  const { price } = live.events.market;
  const input = signal(price("A"));
  const value = injectValue(input, { injector });
  const events: number[] = [];
  injectEvent(input, (n) => events.push(n), { injector });
  const health = injectStatus(
    computed(() => input().status),
    { injector },
  );
  await render(app);
  const first = wire.at(0);
  first.open();
  wire.emit("price", ["A"], 1);
  expect(value()).toBe(1);
  input.set(price("B"));
  await render(app);
  expect(first.leaves).toBe(1);
  wire.at(wire.starts - 1).open();
  wire.emit("price", ["B"], 2);
  expect([value(), health().phase, events]).toEqual([2, "active", [1, 2]]);
  expect(options.errors).toEqual([]);
  expect(() => price("C").on(() => {})).toThrow(/maxKeys/);
});

test("ending the session clears every signal without another render", async () => {
  const { app } = await mount();
  const { live, price, wire, clock } = market();
  const injector = createEnvironmentInjector([], app.injector);
  const value = injectValue(price("A"), { injector });
  const slow = injectValue(price("A"), { injector, everyMs: 100 });
  const health = injectStatus(price("A").status, { injector });
  const link = injectStatus(live.status.market, { injector });
  const view = computed(() => [value(), slow(), health().phase, link().phase]);
  await render(app);
  wire.at(0).open();
  wire.emit("price", ["A"], 21);
  expect(view()).toEqual([21, 21, "active", "open"]);
  live.end();
  expect(view()).toEqual([undefined, undefined, "ended", "ended"]);
  injector.destroy();
  expect(clock.pending()).toBe(0);
});

test("a switch between matching selections never publishes a hydration placeholder", async () => {
  const { app } = await mount();
  const injector = app.injector;
  const { price, wire } = market();
  const input = signal(price("A"));
  const shown: string[] = [];
  const selected = injectValue(
    input,
    (n) => (n === undefined ? "loading" : String(Math.floor(n / 10))),
    { injector },
  );
  effect(
    () => {
      shown.push(selected());
    },
    { injector },
  );
  price("B").on(() => {});
  await render(app);
  wire.at(0).open();
  wire.emit("price", ["A"], 21);
  wire.emit("price", ["B"], 25);
  await render(app);
  expect(shown.at(-1)).toBe("2");
  shown.length = 0;
  input.set(price("B"));
  expect(selected()).toBe("2");
  await render(app);
  expect(shown).toEqual([]);
});

// Zone.js patches globals. Angular's server platform also owns a different document.
test("the inbox hydrates in place and updates automatically in and outside the Angular zone", () => {
  const needsZone = VERSION.major === "17";
  const server = Bun.spawnSync([
    process.execPath,
    ...(needsZone ? ["--preload", "zone.js/node"] : []),
    `${import.meta.dir}/angular-server.ts`,
  ]);
  expect(server.exitCode, server.stderr.toString()).toBe(0);
  const modes = needsZone ? [true] : [false, true];
  for (const zoned of modes) {
    const browser = Bun.spawnSync(
      [
        process.execPath,
        "--preload",
        `${import.meta.dir}/setup.ts`,
        ...(zoned ? ["--preload", "zone.js"] : []),
        `${import.meta.dir}/angular-browser.ts`,
        ...(zoned ? ["--zoned"] : []),
      ],
      { stdin: server.stdout },
    );
    expect(browser.exitCode, browser.stderr.toString()).toBe(0);
  }
}, 30_000);
