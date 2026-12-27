import { expect, test } from "bun:test";
import { join } from "node:path";
import { compile, compileModule } from "svelte/compiler";
import {
  createClient,
  keyed,
  latest,
  type Channel,
  type Policy,
  type Projection,
} from "eventradio";
import type { Reading } from "eventradio/svelte";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";

// Compile a real component with the same copy of the runtime as the binding. The test
// process itself resolves the server exports of Svelte, even with a DOM installed.
async function bundle<T>(
  files: Record<string, string>,
  target: "browser" | "node",
  legacy = false,
) {
  const path = (file: string) => join(import.meta.dir, file);
  const build = await Bun.build({
    entrypoints: [path("app.js")],
    files: Object.fromEntries(Object.entries(files).map(([name, code]) => [path(name), code])),
    target,
    plugins: legacy
      ? [
          {
            name: "Svelte 4",
            setup(builder) {
              builder.onResolve({ filter: /^svelte(\/|$)/ }, ({ path }) => ({
                path:
                  path === "svelte" && target === "browser"
                    ? join(import.meta.dir, "../node_modules/svelte4/src/runtime/index.js")
                    : Bun.resolveSync(path.replace("svelte", "svelte4"), import.meta.dir),
              }));
            },
          },
        ]
      : [],
  });
  const url = URL.createObjectURL(build.outputs[0]!);
  try {
    return (await import(url)) as T;
  } finally {
    URL.revokeObjectURL(url);
  }
}

function market(policy: Policy = {}, complete?: (n: number) => boolean) {
  const options = setup();
  const wire = testSource({ quote: keyed(latest(Number, complete)) }, { policy });
  const live = createClient({ market: wire.source }, options);
  return { ...options, wire, live, quote: live.events.market.quote };
}

type Price = Channel<number> | null;
interface Controls {
  change: (price: Price, name: string) => void;
  scale: (n: number) => void;
}

async function ticker(price: Price, events: string[], renders: number[]) {
  const module = compileModule(
    `
    import { useValue, useEvent, useStatus } from 'eventradio/svelte';
    export function follow(initial, report) {
      let price = $state.raw(initial);
      let name = $state('first');
      let scale = $state(10);
      useEvent(() => price, n => report(name + ' ' + n));
      const value = useValue(() => price, n => Math.floor((n ?? 0) / scale), { everyMs: 100 });
      const health = useStatus(() => price?.status);
      return { value, health, change(next, label) { price = next; name = label }, scale(n) { scale = n } };
    }
  `,
    { filename: "ticker.svelte.ts", generate: "client" },
  );
  const view = await component<Controls>(
    `<script>
    import { follow } from './ticker.js';
    let { initial, report, show } = $props();
    const ticker = follow(initial, report);
    const { value, health } = ticker;
    export const change = ticker.change;
    export const scale = ticker.scale;
    $effect(() => show(value.current));
  </script>
  <p>{value.current} {$value} {health.current?.freshness ?? 'absent'}</p>`,
    {
      initial: price,
      report: (s: string) => events.push(s),
      show: (n: number) => {
        renders.push(n);
      },
    },
    { modules: { "ticker.js": module.js.code } },
  );
  view.flush();
  return { ...view, text: () => view.target.textContent };
}

test("runes and $value agree while events bypass sampling and equal selections skip renders", async () => {
  const { quote, wire, live, clock, errors } = market();
  const events: string[] = [];
  const renders: number[] = [];
  const view = await ticker(quote("A"), events, renders);
  const peer = wire.at(0);
  peer.open();
  for (const n of [11, 19, 35]) {
    wire.emit("quote", ["A"], n);
    view.flush();
  }
  expect(peer.joins).toHaveLength(1);
  expect(events).toEqual(["first 11", "first 19", "first 35"]);
  view.change(quote("A"), "updated");
  view.flush();
  expect(view.text()).toBe("1 1 current");
  clock.advance(100);
  view.flush();
  expect(view.text()).toBe("3 3 current");
  wire.emit("quote", ["A"], 39);
  clock.advance(100);
  view.flush();
  expect(renders).toEqual([0, 1, 3]);
  view.scale(1);
  view.flush();
  expect(view.text()).toBe("39 39 current");
  view.destroy();
  wire.emit("quote", ["A"], 40);
  clock.advance(100);
  expect(peer.leaves).toBe(1);
  expect(events.at(-1)).toBe("updated 39");
  expect(live.signal.aborted).toBe(false);
  live.end();
  expect(clock.pending()).toBe(0);
  expect(errors).toEqual([]);
});

test("switching accounts and an absent channel fence pending samples and old handlers", async () => {
  const a = market(),
    b = market();
  const events: string[] = [];
  const view = await ticker(null, events, []);
  expect(view.text()).toBe("0 0 absent");
  view.change(a.quote("A"), "first");
  view.flush();
  a.wire.at(0).open();
  a.wire.emit("quote", ["A"], 11);
  a.wire.emit("quote", ["A"], 22);
  view.flush();
  expect(view.text()).toBe("1 1 current");
  view.change(b.quote("A"), "second");
  a.wire.emit("quote", ["A"], 33);
  view.flush();
  expect(view.text()).toBe("0 0 unknown");
  b.wire.at(0).open();
  b.wire.emit("quote", ["A"], 44);
  a.clock.advance(100);
  view.flush();
  expect(view.text()).toBe("4 4 current");
  expect(a.wire.at(0).leaves).toBe(1);
  view.change(null, "none");
  view.flush();
  b.wire.emit("quote", ["A"], 55);
  expect(view.text()).toBe("0 0 absent");
  expect(events).toEqual(["first 11", "first 22", "second 44"]);
  view.destroy();
  a.live.end();
  b.live.end();
  expect(a.clock.pending() + b.clock.pending()).toBe(0);
});

async function legacyCompiler() {
  // Both compiler versions declare the same ambient module name, despite the package alias.
  const compiler = "svelte4/compiler";
  return (await import(compiler)) as {
    compile: (source: string, options?: { generate: "ssr" }) => { js: { code: string } };
  };
}

async function component<T extends object = object>(
  source: string,
  props: object,
  {
    html,
    modules,
    legacy,
  }: { html?: string; modules?: Record<string, string>; legacy?: boolean } = {},
) {
  const { start } = await bundle<{
    start: (
      target: Element,
      props: object,
      hydrate: boolean,
    ) => T & { destroy: () => void; flush: () => void; tick: () => Promise<void> };
  }>(
    {
      "app.js": legacy
        ? `import { tick } from 'svelte';
      import Component from './component.js';
      export function start(target, props) {
        const view = new Component({ target, props });
        return Object.assign(view, { tick, flush() {}, destroy: () => view.$destroy() });
      }`
        : `import { mount, hydrate, unmount, flushSync, tick } from 'svelte';
      import Component from './component.js';
      export function start(target, props, server) {
        const view = (server ? hydrate : mount)(Component, { target, props });
        return { ...view, tick, flush: flushSync, destroy: () => unmount(view) };
      }`,
      ...modules,
      "component.js": legacy
        ? (await legacyCompiler()).compile(source).js.code
        : compile(source, { generate: "client" }).js.code,
    },
    "browser",
    legacy,
  );
  const target = document.createElement("div");
  target.innerHTML = html ?? "";
  const first = target.firstElementChild;
  const view = start(target, props, html !== undefined);
  return Object.assign(view, { target, first, initial: target.textContent });
}

async function render(source: string, props: object) {
  const { html } = await bundle<{ html: (props: object) => string }>(
    {
      "app.js": `import { render } from 'svelte/server';
      import Component from './component.js';
      export const html = props => render(Component, { props }).body;`,
      "component.js": compile(source, { generate: "server" }).js.code,
    },
    "node",
  );
  return html(props);
}

test("the inbox renders idle on the server and hydrates two readers of one live channel", async () => {
  const source = await Bun.file(join(import.meta.dir, "../examples/recipes/Inbox.svelte")).text();
  const { inboxEvents } = await bundle<{ inboxEvents: { unread: Projection<number, number> } }>(
    { "app.js": compile(source, { generate: "server" }).js.code },
    "node",
  );
  const options = setup();
  const wire = testSource(inboxEvents);
  const live = createClient({ mail: wire.source }, options);
  const html = await render(source, { live });
  expect(html).toContain("unknown");
  expect(wire.starts).toBe(0);
  expect(options.clock.pending()).toBe(0);
  const first = await component(source, { live });
  first.flush();
  const peer = wire.at(0);
  peer.open();
  wire.emit("unread", 7);
  first.flush();
  expect(first.target.querySelector("header")?.textContent).toBe("Inbox: 7 unread");
  expect(await render(source, { live })).toBe(html);
  const view = await component(source, { live }, { html });
  expect(view.target.firstElementChild).toBe(view.first);
  expect(view.initial).toContain("Inbox: unknown");
  view.flush();
  first.destroy();
  expect(view.target.querySelector("header")?.textContent).toBe("Inbox: 7 unread");
  expect(view.target.querySelector("nav")?.textContent).toBe("Mail: 7 unread");
  expect(peer.joins).toHaveLength(1);
  wire.raw("unread", -1);
  view.flush();
  expect(options.errors).toMatchObject([{ source: "mail", event: "unread", code: "decode" }]);
  expect(view.target.querySelector("nav")?.textContent).toBe("Mail: stale");
  expect(peer.joins).toHaveLength(1);
  wire.raw("unread", 0);
  view.flush();
  expect(view.target.querySelector("nav")?.textContent).toBe("Mail: 0 unread");
  live.pause();
  view.flush();
  expect(view.target.querySelector("header")?.textContent).toBe("Inbox: stale");
  view.destroy();
  live.end();
  expect(options.clock.pending()).toBe(0);
});

test("status readers remain passive and render a consistent pair after delivery", async () => {
  const { quote, wire, live, clock } = market();
  const pairs: string[] = [];
  const price = quote("A");
  const view = await component(
    `<script>
    import { useStatus } from 'eventradio/svelte';
    let { price, link, show } = $props();
    const health = useStatus(price.status);
    const connection = useStatus(link);
    $effect(() => show(connection.current.phase + ' ' + health.current.freshness));
  </script>
  <p>{$connection.phase} {$health.freshness}</p>`,
    {
      price,
      link: live.status.market,
      show: (pair: string) => {
        pairs.push(pair);
      },
    },
  );
  view.flush();
  expect(wire.starts).toBe(0);
  expect(clock.pending()).toBe(0);
  const stop = price.on(() => {});
  wire.at(0).open();
  wire.emit("quote", ["A"], 1);
  view.flush();
  expect(view.target.textContent).toBe("open current");
  wire.emit("quote", ["A"], 2);
  view.flush();
  expect(pairs).toEqual(["idle unknown", "open current"]);
  view.destroy();
  stop();
  live.end();
  expect(clock.pending()).toBe(0);
});

test("connection status follows an optional client without creating demand", async () => {
  const a = market(),
    b = market();
  const view = await component<{ change: (client?: typeof a.live) => void }>(
    `<script>
    import { useStatus } from 'eventradio/svelte';
    let client = $state.raw();
    export function change(next) { client = next; }
    const link = useStatus(() => client?.status.market);
  </script><p>{link.current?.phase ?? '?'} {$link?.phase ?? '?'}</p>`,
    {},
  );
  view.flush();
  expect(view.target.textContent).toBe("? ?");
  view.change(a.live);
  view.flush();
  expect(view.target.textContent).toBe("idle idle");
  expect(a.wire.starts).toBe(0);
  a.quote("A").on(() => {});
  a.wire.at(0).open();
  view.flush();
  expect(view.target.textContent).toBe("open open");
  view.change(b.live);
  view.flush();
  a.live.pause();
  view.flush();
  expect(view.target.textContent).toBe("idle idle");
  expect(b.wire.starts).toBe(0);
  b.live.end();
  view.flush();
  expect(view.target.textContent).toBe("ended ended");
  view.change();
  view.flush();
  expect(view.target.textContent).toBe("? ?");
  view.destroy();
  a.live.end();
  b.live.end();
});

test("$value, runes and event handlers stay inert on the server and see a silent change during attach", async () => {
  const { quote, wire, live } = market();
  const source = `<script>
    import { useEvent, useValue } from 'eventradio/svelte';
    let { channel, report } = $props();
    const value = useValue(channel);
    useEvent(channel, report);
  </script><p>{value.current ?? '?'} {$value ?? '?'}</p>`;
  let snapshot = 1,
    subscriptions = 0;
  const channel: Channel<number> = {
    ...quote("A"),
    value: {
      getSnapshot: () => snapshot,
      subscribe() {
        subscriptions++;
        snapshot = 2;
        return () => {
          subscriptions--;
        };
      },
    },
  };
  const props = { channel, report: () => {} };
  const html = await render(source, props);
  expect(wire.starts).toBe(0);
  expect(subscriptions).toBe(0);
  expect(snapshot).toBe(1);
  const view = await component(source, props, { html });
  view.flush();
  expect(view.target.textContent).toBe("2 2");
  expect(subscriptions).toBe(1);
  view.destroy();
  expect(subscriptions).toBe(0);
  live.end();
});

test("the Svelte 4 inbox recipe reads an optional channel from a Svelte store", async () => {
  const source = await Bun.file(join(import.meta.dir, "../examples/recipes/Inbox4.svelte")).text();
  const { compile } = await legacyCompiler();
  const { default: Inbox, writable } = await bundle<{
    default: { render: (props: object) => { html: string } };
    writable: (initial: Channel<number>) => { set: (channel: Channel<number> | undefined) => void };
  }>(
    {
      "app.js": `export { default } from './inbox.js'; export { writable } from 'svelte/store';`,
      "inbox.js": compile(source, { generate: "ssr" }).js.code,
    },
    "node",
    true,
  );
  const { quote, wire, live, clock } = market();
  const unread = writable(quote("A"));
  expect(Inbox.render({ unread }).html).toContain("unknown");
  expect(wire.starts).toBe(0);
  const view = await component(source, { unread }, { legacy: true });
  try {
    wire.at(0).open();
    wire.emit("quote", ["A"], 3);
    await view.tick();
    expect(view.target.textContent).toBe("3 unread");
    unread.set(quote("B"));
    wire.emit("quote", ["B"], 5);
    await view.tick();
    expect(view.target.textContent).toBe("5 unread");
    unread.set(undefined);
    await view.tick();
    expect(view.target.textContent).toBe("unknown");
  } finally {
    view.destroy();
    live.end();
  }
  expect(clock.pending()).toBe(0);
});

test("Svelte 4 switches readable channels, delivers every event and releases the last $value reader", async () => {
  const { compile } = await legacyCompiler();
  const source = `<script>
    import { useValue, useEvent, useStatus } from 'eventradio/svelte';
    import { writable, derived } from 'svelte/store';
    export let report;
    export let initial = null;
    const channel = writable(initial);
    export const change = channel.set;
    const health = useStatus(derived(channel, price => price?.status));
    const value = useValue(channel, n => n?.toFixed() ?? '?');
    useEvent(channel, report);
  </script>
  <p>{$value} {$health?.freshness ?? 'absent'}</p>`;
  const { quote, wire, live, clock } = market();
  const { default: Ticker } = await bundle<{
    default: { render: (props: object) => { html: string } };
  }>({ "app.js": compile(source, { generate: "ssr" }).js.code }, "node", true);
  expect(Ticker.render({ initial: quote("A"), report: () => {} }).html).toContain("? absent");
  expect(wire.starts).toBe(0);
  expect(clock.pending()).toBe(0);
  const log: number[] = [];
  const view = await component<{ change: (price: Price) => void }>(
    source,
    { report: (n: number) => log.push(n) },
    { legacy: true },
  );
  const { target } = view;
  expect(target.textContent).toBe("? absent");
  expect(wire.starts).toBe(0);
  view.change(quote("A"));
  const peer = wire.at(0);
  peer.open();
  wire.emit("quote", ["A"], 5);
  wire.emit("quote", ["A"], 5);
  await view.tick();
  expect(target.textContent).toBe("5 current");
  view.change(quote("B"));
  wire.emit("quote", ["A"], 6);
  wire.emit("quote", ["B"], 7);
  await view.tick();
  expect(target.textContent).toBe("7 current");
  view.destroy();
  wire.emit("quote", ["B"], 8);
  clock.advance(100);
  expect(log).toEqual([5, 5, 7]);
  expect(peer.leaves).toBe(2);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a change of login hides the old reading even before the new subscription starts", async () => {
  const a = market(),
    b = market();
  const view = await component<{
    change: (price: Price) => void;
    read: () => string;
  }>(
    `<script>
      import { useStatus, useValue } from 'eventradio/svelte';
      let { first } = $props();
      let price = $state.raw(first);
      const value = useValue(() => price);
      const health = useStatus(() => price?.status);
      export function change(next) { price = next; }
      export function read() { return [value.current, health.current?.phase].join(':'); }
    </script><p>{$value}:{$health?.phase}</p>`,
    { first: a.quote("A") },
  );
  view.flush();
  a.wire.at(0).open();
  a.wire.emit("quote", ["A"], 7);
  expect(view.read()).toBe("7:active");
  view.change(b.quote("A"));
  expect(view.read()).toBe(":idle");
  expect(b.wire.starts).toBe(0);
  view.flush();
  b.wire.at(0).open();
  b.wire.emit("quote", ["A"], 9);
  expect(view.read()).toBe("9:active");
  view.change(null);
  expect(view.read()).toBe(":");
  view.flush();
  view.destroy();
  a.live.end();
  b.live.end();
});

test("ending a session clears the mounted channel and cancels the last sample", async () => {
  const { wire, quote, live, clock } = market();
  const view = await component(
    `<script>
      import { useStatus, useValue } from 'eventradio/svelte';
      let { price } = $props();
      const value = useValue(price);
      const slow = useValue(price, n => n ?? '?', { everyMs: 100 });
      const health = useStatus(price.status);
    </script><p>{value.current ?? '?'} {$value ?? '?'} {$slow} {health.current.phase} {$health.phase}</p>`,
    { price: quote("A") },
  );
  view.flush();
  wire.at(0).open();
  wire.emit("quote", ["A"], 7);
  wire.emit("quote", ["A"], 9);
  view.flush();
  expect(view.target.textContent).toBe("9 9 7 active active");
  live.end();
  view.flush();
  expect(view.target.textContent).toBe("? ? ? ended ended");
  expect(clock.pending()).toBe(0);
  view.destroy();
});

test("a channel switch during acquisition does not leave a handler behind", async () => {
  const { wire, quote, live, clock } = market();
  const seen: number[] = [];
  const first = quote("A");
  const view = await component(
    `<script>
      import { writable } from 'svelte/store';
      import { useEvent } from 'eventradio/svelte';
      let { first, second, report, release } = $props();
      const channel = writable(first, () => release);
      const stop = first.status.subscribe(() => channel.set(second));
      useEvent(channel, report);
      import { onDestroy } from 'svelte';
      onDestroy(stop);
    </script>`,
    {
      first,
      second: quote("B"),
      report: (n: number) => seen.push(n),
      release: () => wire.emit("quote", ["B"], 99),
    },
  );
  view.flush();
  const peer = wire.at(0);
  peer.open();
  wire.emit("quote", ["A"], 1);
  wire.emit("quote", ["B"], 2);
  view.destroy();
  wire.emit("quote", ["B"], 3);
  clock.advance(100);
  expect(seen).toEqual([2]);
  expect(peer.stops).toBe(1);
  live.end();
});

test("a failing first snapshot cannot leave the previous login on screen", async () => {
  const previous = market();
  const { wire, quote, live, clock, errors } = market();
  const price = quote("A");
  const off = price.on(() => {});
  const peer = wire.at(0);
  peer.open();
  wire.emit("quote", ["A"], 1);
  const view = await component<{ change: (price: Price) => void }>(
    `<script>
    import { useValue } from 'eventradio/svelte';
    let { first } = $props();
    let price = $state.raw(first);
    export function change(next) { price = next; }
    const value = useValue(() => price, n => {
      if (n === 1) throw new Error('market.quote: Check the selector.');
      return n ?? '?';
    });
  </script><p>{$value}</p>`,
    { first: previous.quote("A") },
  );
  view.flush();
  previous.wire.at(0).open();
  previous.wire.emit("quote", ["A"], 8);
  view.flush();
  expect(view.target.textContent).toBe("8");
  view.change(price);
  view.flush();
  expect(errors).toMatchObject([{ code: "listener", source: "market", event: "quote" }]);
  expect(view.target.textContent).toBe("?");
  previous.live.end();
  off();
  wire.emit("quote", ["A"], 2);
  view.flush();
  expect(view.target.textContent).toBe("2");
  view.destroy();
  clock.advance(100);
  expect(peer.leaves).toBe(1);
  live.end();
});

test("a failing selector reports one problem without silencing the next selection", async () => {
  const { wire, quote, live, errors } = market();
  const view = await component(
    `<script>
      import { useValue } from 'eventradio/svelte';
      let { price } = $props();
      const value = useValue(price, n => {
        if (n === 1) throw new Error('market.quote: Check the selector.');
        return n;
      });
    </script><p>{$value}</p>`,
    { price: quote("A") },
  );
  view.flush();
  wire.at(0).open();
  wire.emit("quote", ["A"], 1);
  wire.emit("quote", ["A"], 2);
  view.flush();
  expect(errors).toMatchObject([{ code: "listener", source: "market", event: "quote" }]);
  expect(view.target.textContent).toBe("2");
  view.destroy();
  live.end();
});

test("an error in a trailing sample is reported and the next interval still works", async () => {
  const { wire, quote, live, errors, clock } = market();
  const view = await component(
    `<script>
    import { useValue } from 'eventradio/svelte';
    let { price } = $props();
    const value = useValue(price, n => {
      if (n === 2) throw new Error('market.quote: Check the selector.');
      return n;
    }, { everyMs: 10 });
  </script><p>{$value}</p>`,
    { price: quote("A") },
  );
  view.flush();
  wire.at(0).open();
  wire.emit("quote", ["A"], 1);
  wire.emit("quote", ["A"], 2);
  clock.advance(10);
  expect(errors).toMatchObject([{ code: "listener", source: "market", event: "quote" }]);
  wire.emit("quote", ["A"], 3);
  clock.advance(10);
  view.flush();
  expect(view.target.textContent).toBe("3");
  view.destroy();
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a selected store sends each change synchronously and releases its last reader", async () => {
  const { wire, quote, live, clock } = market();
  const view = await component<{ value: Reading<number> }>(
    `<script>
      import { useValue } from 'eventradio/svelte';
      let { price } = $props();
      export const value = useValue(price, n => Math.floor((n ?? 0) / 10));
    </script>`,
    { price: quote("A") },
  );
  view.flush();
  expect(wire.starts).toBe(0);
  const first: number[] = [],
    second: number[] = [];
  const stop = view.value.subscribe((n) => first.push(n));
  const peer = wire.at(0);
  peer.open();
  wire.emit("quote", ["A"], 11);
  wire.emit("quote", ["A"], 15);
  const release = view.value.subscribe((n) => second.push(n));
  stop();
  wire.emit("quote", ["A"], 20);
  expect(first).toEqual([0, 1]);
  expect(second).toEqual([1, 2]);
  release();
  await Promise.resolve();
  clock.advance(100);
  expect(peer.leaves).toBe(1);
  view.destroy();
  live.end();
  expect(clock.pending()).toBe(0);
});

test("waking the client does not replace a selection made from the same snapshot", async () => {
  const { wire, quote, live } = market();
  const view = await component<{ value: Reading<{ price: number | undefined }> }>(
    `<script>
    import { useValue } from 'eventradio/svelte';
    let { price } = $props();
    export const value = useValue(price, n => ({ price: n }));
  </script><p>{value.current.price}</p>`,
    { price: quote("A") },
  );
  view.flush();
  wire.at(0).open();
  wire.emit("quote", ["A"], 5);
  view.flush();
  const first = view.value.current;
  live.pause();
  live.resume();
  expect(first.price).toBe(5);
  expect(view.value.current).toBe(first);
  view.destroy();
  live.end();
});

test("a single render sees matching status and selection and distinguishes signed zero", async () => {
  const { wire, quote, live, clock } = market();
  const seen: string[] = [];
  const view = await component(
    `<script>
    import { useValue, useStatus } from 'eventradio/svelte';
    let { channel, show } = $props();
    const value = useValue(channel, n => n);
    const health = useStatus(channel.status);
    $effect(() => show(value.current, health.current.freshness));
  </script>`,
    {
      channel: quote("A"),
      show(n: number | undefined, freshness: string) {
        seen.push((Object.is(n, -0) ? "-0" : String(n)) + " " + freshness);
      },
    },
  );
  view.flush();
  wire.at(0).open();
  wire.emit("quote", ["A"], 0);
  view.flush();
  wire.emit("quote", ["A"], -0);
  view.flush();
  wire.emit("quote", ["A"], -0);
  view.flush();
  expect(seen).toEqual(["undefined unknown", "0 current", "-0 current"]);
  view.destroy();
  live.end();
  expect(clock.pending()).toBe(0);
});

test("an event handler can read the committed value, selection and freshness before notifications", async () => {
  const { wire, quote, live } = market();
  const seen: string[] = [];
  const view = await component(
    `<script>
    import { useEvent, useValue, useStatus } from 'eventradio/svelte';
    let { channel, show } = $props();
    const value = useValue(channel);
    const label = useValue(channel, n => n?.toFixed(1));
    const health = useStatus(channel.status);
    useEvent(channel, n => show([n, value.current, label.current, health.current.freshness].join(' ')));
  </script>
  <p>{value.current} {label.current} {health.current.freshness}</p>`,
    {
      channel: quote("A"),
      show: (text: string) => seen.push(text),
    },
  );
  view.flush();
  wire.at(0).open();
  wire.emit("quote", ["A"], 1);
  wire.emit("quote", ["A"], 2);
  view.flush();
  view.destroy();
  live.end();
  expect(seen).toEqual(["1 1 1.0 current", "2 2 2.0 current"]);
});

for (const legacy of [true, false]) {
  const version = legacy ? 4 : 5;
  const props = legacy ? "export let price;" : "let { price } = $props();";
  const imports = "import { useValue, useStatus } from 'eventradio/svelte';";

  test(`Svelte ${version} samples a raw store and cancels the timer with its last reader`, async () => {
    const m = market({ keepMs: 0 });
    const view = await component<{ value: Reading<number | undefined> }>(
      `<script>${props} ${imports} export const value = useValue(price, { everyMs: 200 });</script>`,
      { price: m.quote("A") },
      { legacy },
    );
    view.flush();
    const seen: (number | undefined)[] = [];
    const stop = view.value.subscribe((n) => seen.push(n));
    try {
      m.wire.at(0).open();
      m.wire.emit("quote", ["A"], 1);
      m.wire.emit("quote", ["A"], 2);
      m.clock.advance(199);
      expect(seen).toEqual([undefined, 1]);
      m.clock.advance(1);
      expect(seen).toEqual([undefined, 1, 2]);
      stop();
      expect(m.clock.pending()).toBe(0);
    } finally {
      stop();
      view.destroy();
      m.live.end();
    }
  });

  for (const sampled of [false, true]) {
    test(`Svelte ${version} clears every reader when the first switches accounts on logout, sampled=${sampled}`, async () => {
      const a = market({ keepMs: 0 });
      const b = market({ keepMs: 0 });
      const view = await component<{
        value: Reading<number | undefined>;
        seen: (number | undefined)[];
      }>(
        `<script>
          ${props} ${imports}
          import { writable } from 'svelte/store';
          import { onDestroy } from 'svelte';
          const account = writable(price.first);
          export const value = useValue(account${sampled ? ", { everyMs: 200 }" : ""});
          export const seen = [];
          onDestroy(value.subscribe(n => {
            if (n === undefined && price.first.scope.signal.aborted) account.set(price.next);
          }));
          onDestroy(value.subscribe(n => seen.push(n)));
        </script><p>{$value ?? '-'}</p>`,
        { price: { first: a.quote("X"), next: b.quote("X") } },
        { legacy },
      );
      try {
        view.flush();
        a.wire.at(0).open();
        a.wire.emit("quote", ["X"], 7);
        await view.tick();
        expect(view.target.textContent).toBe("7");
        a.live.end();
        b.wire.at(0).open();
        await view.tick();
        expect({
          text: view.target.textContent,
          latest: view.value.current,
          seen: view.seen,
        }).toStrictEqual({
          text: "-",
          latest: undefined,
          seen: [undefined, 7, undefined],
        });
      } finally {
        view.destroy();
        a.live.end();
        b.live.end();
      }
    });
  }

  test(`Svelte ${version} publishes value and freshness together to derived stores`, async () => {
    const m = market({}, (n) => n >= 0);
    const view = await component<{ visible: Reading<number | undefined> }>(
      `<script>
        ${props} ${imports}
        import { derived } from 'svelte/store';
        const value = useValue(price), health = useStatus(price.status);
        export const visible = derived([value, health], ([n, h]) => h.freshness === 'current' ? n : undefined);
      </script>`,
      { price: m.quote("A") },
      { legacy },
    );
    view.flush();
    const seen: (number | undefined)[] = [];
    const off = view.visible.subscribe((n) => seen.push(n));
    try {
      m.wire.at(0).open();
      m.wire.emit("quote", ["A"], 4);
      m.wire.emit("quote", ["A"], -1);
      expect(seen).toEqual([undefined, 4, undefined]);
    } finally {
      off();
      view.destroy();
      m.live.end();
    }
  });

  test(`Svelte ${version} retries a rejected key without poisoning writable stores`, async () => {
    const m = market({ maxKeys: 1, keepMs: 0 });
    const view = await component<{ change: (n: Price) => void; unrelated: () => void }>(
      `<script>
        ${props} ${imports}
        import { writable } from 'svelte/store';
        const input = writable(price), other = writable(0);
        export function change(next) { input.set(next); }
        export function unrelated() { other.set(1); }
        const value = useValue(input);
      </script><p>{$value ?? 'none'}:{$other}</p>`,
      { price: m.quote("A") },
      { legacy },
    );
    view.flush();
    try {
      m.wire.at(0).open();
      m.wire.emit("quote", ["A"], 1);
      await view.tick();
      expect(view.target.textContent).toBe("1:0");
      const hold = m.quote("A").status.subscribe(() => {});
      try {
        view.change(m.quote("B"));
      } finally {
        hold();
      }
      await view.tick();
      expect(view.target.textContent).toBe("none:0");
      view.unrelated();
      view.change(m.quote("B"));
      if (m.wire.starts > 1) m.wire.at(1).open();
      m.wire.emit("quote", ["B"], 2);
      await view.tick();
      expect(view.target.textContent).toBe("2:1");
      expect(m.errors.map(({ code }) => code)).toEqual(["overflow"]);
    } finally {
      view.destroy();
      m.live.end();
    }
  });

  test(`Svelte ${version} guards subscribers and fences queued and detached readers`, async () => {
    const m = market({ keepMs: 0 });
    const view = await component<{ value: Reading<number | undefined> }>(
      `<script>${props} ${imports} export const value = useValue(price);</script>`,
      { price: m.quote("A") },
      { legacy },
    );
    view.flush();
    const value = view.value;
    const seen: (number | undefined)[] = [];
    const removed: (number | undefined)[] = [];
    const stops = [
      value.subscribe(() => {
        throw new Error("Initial reader failed.");
      }),
    ];
    try {
      m.wire.at(0).open();
      m.clock.advance(100);
      expect(m.wire.at(0).joins.length - m.wire.at(0).leaves).toBe(0);
      let remove: () => void = () => {};
      stops.push(
        value.subscribe(
          (n) => {
            if (n === 1) remove();
            if (n === 2) throw new Error("Reader failed.");
            if (n === 3) m.live.end();
          },
          () => {
            throw new Error("Invalidator failed.");
          },
        ),
      );
      remove = value.subscribe((n) => removed.push(n));
      stops.push(
        remove,
        value.subscribe((n) => seen.push(n)),
      );
      if (m.wire.starts > 1) m.wire.at(1).open();
      for (const n of [1, 2, 3]) m.wire.emit("quote", ["A"], n);
      expect(removed).toEqual([undefined]);
      expect(seen).toEqual([undefined, 1, 2, undefined]);
      expect(m.errors.filter(({ code }) => code === "listener")).toHaveLength(5);
    } finally {
      stops.forEach((stop) => stop());
      view.destroy();
      m.live.end();
    }
    expect(value.current).toBeUndefined();
  });

  test(`Svelte ${version} releases a replacement reader installed during mount`, async () => {
    const m = market({ keepMs: 0 });
    const price = m.quote("A");
    const off = price.on(() => {});
    m.wire.at(0).open();
    m.wire.emit("quote", ["A"], 7);
    const view = await component<{ stop: () => void }>(
      `<script>
        ${props} ${imports}
        const value = useValue(price);
        let release = value.subscribe(n => {
          if (n !== 7) return;
          release();
          release = value.subscribe(() => {});
        });
        export function stop() { release(); }
      </script>`,
      { price },
      { legacy },
    );
    view.flush();
    off();
    view.stop();
    view.destroy();
    try {
      expect(m.wire.at(0).leaves).toBe(1);
      expect(m.clock.pending()).toBe(0);
    } finally {
      m.live.end();
    }
  });

  test(`Svelte ${version} keeps a reader added while the last subscription is leaving`, async () => {
    const m = market();
    const channel = m.quote("A");
    let replace: (() => void) | undefined;
    const price = {
      ...channel,
      value: {
        ...channel.value,
        subscribe(notify: () => void) {
          const stop = channel.value.subscribe(notify);
          return () => {
            stop();
            replace?.();
          };
        },
      },
    };
    const view = await component<{ value: Reading<number | undefined> }>(
      `<script>${props} ${imports} export const value = useValue(price);</script>`,
      { price },
      { legacy },
    );
    view.flush();
    const seen: (number | undefined)[] = [];
    const stop = view.value.subscribe(() => {});
    let release: (() => void) | undefined;
    try {
      m.wire.at(0).open();
      m.wire.emit("quote", ["A"], 7);
      replace = () => {
        replace = undefined;
        release = view.value.subscribe((n) => seen.push(n));
      };
      stop();
      m.wire.emit("quote", ["A"], 8);
      expect(seen).toEqual([7, 8]);
    } finally {
      release?.();
      view.destroy();
      m.live.end();
    }
  });

  test(`Svelte ${version} clears a retained store on unmount`, async () => {
    const m = market();
    const view = await component<{ value: Reading<number | undefined> }>(
      `<script>${props} ${imports} export const value = useValue(price);</script><p>{$value}</p>`,
      { price: m.quote("A") },
      { legacy },
    );
    view.flush();
    m.wire.at(0).open();
    const { value } = view;
    m.wire.emit("quote", ["A"], 775);
    await view.tick();
    expect(view.target.textContent).toBe("775");
    view.destroy();
    await view.tick();
    try {
      expect(value.current).toBeUndefined();
      const seen: (number | undefined)[] = [];
      value.subscribe((n) => seen.push(n))();
      expect(seen).toEqual([undefined]);
    } finally {
      m.live.end();
    }
  });
}

for (const sampled of [false, true]) {
  test(`a transient getter switch reconciles the original channel, sampled=${sampled}`, async () => {
    const m = market();
    const off = m.quote("B").on(() => {});
    m.wire.at(0).open();
    m.wire.emit("quote", ["B"], 99);
    const view = await component<{ change: (price: Price) => void }>(
      `<script>
        import { useValue } from 'eventradio/svelte';
        let { price } = $props(); let current = $state.raw(price);
        export function change(next) { current = next; }
        const value = useValue(() => current${sampled ? ", n => n, { everyMs: 10 }" : ""});
      </script><p>{$value}:{value.current}</p>`,
      { price: m.quote("A") },
    );
    try {
      view.flush();
      m.wire.emit("quote", ["A"], 1);
      view.flush();
      expect(view.target.textContent).toBe("1:1");
      m.clock.advance(10);
      view.change(m.quote("B"));
      m.wire.emit("quote", ["A"], 2);
      view.change(m.quote("A"));
      view.flush();
      expect(view.target.textContent).toBe("2:2");
    } finally {
      view.destroy();
      off();
      m.live.end();
    }
  });
}

test("reconciling a transient getter switch catches up only the skipped readers", async () => {
  const m = market();
  const view = await component<{
    change: (price: Price) => void;
    value: Reading<number | undefined>;
  }>(
    `<script>
      import { useValue } from 'eventradio/svelte';
      let { price } = $props(); let current = $state.raw(price);
      export function change(next) { current = next; }
      export const value = useValue(() => current);
    </script>`,
    { price: m.quote("A") },
  );
  view.flush();
  const first: (number | undefined)[] = [],
    second: (number | undefined)[] = [];
  const off = view.value.subscribe((n) => {
    first.push(n);
    if (n === 1) view.change(m.quote("B"));
  });
  const release = view.value.subscribe((n) => second.push(n));
  try {
    m.wire.at(0).open();
    m.wire.emit("quote", ["A"], 1);
    expect(second).toEqual([undefined]);
    view.change(m.quote("A"));
    view.flush();
    expect(first).toEqual([undefined, 1]);
    expect(second).toEqual([undefined, 1]);
  } finally {
    off();
    release();
    view.destroy();
    m.live.end();
  }
});

test("event reads reuse the committed selection and report a failing snapshot once", async () => {
  const m = market();
  const seen: unknown[] = [];
  const view = await component<{ value: Reading<object> }>(
    `<script>
      import { useValue, useEvent } from 'eventradio/svelte';
      let { price, record } = $props();
      export const value = useValue(price, n => {
        if (n === 2) throw new Error('Cannot select two.');
        return { n };
      });
      useEvent(price, () => record(value.current, value.current));
    </script><p>{value.current.n}</p>`,
    { price: m.quote("A"), record: (...values: unknown[]) => seen.push(...values) },
  );
  try {
    view.flush();
    m.wire.at(0).open();
    for (const n of [1, 2]) {
      m.wire.emit("quote", ["A"], n);
      view.flush();
      expect(seen.at(-2)).toBe(seen.at(-1));
      expect(seen.at(-1)).toBe(view.value.current);
    }
    expect(seen.at(-1)).toEqual({ n: undefined });
    expect(m.errors.map(({ code }) => code)).toEqual(["listener"]);
  } finally {
    view.destroy();
    m.live.end();
  }
});

test("a selector failure clears the active login using its own reactive fallback", async () => {
  const a = market(),
    b = market();
  const keep = b.quote("B").on(() => {});
  b.wire.at(0).open();
  b.wire.emit("quote", ["B"], 9);
  const view = await component<{ change: (price: Price) => void; fail: () => void }>(
    `<script>
      import { useValue } from 'eventradio/svelte';
      let { price } = $props(); let current = $state.raw(price), user = $state('A'), failValue = $state(false);
      export function change(next) { current = next; user = 'B'; }
      export function fail() { failValue = true; }
      const value = useValue(() => current, n => {
        if (n === 9 || (n !== undefined && failValue)) throw new Error('Cannot select this value.');
        return user + ':' + (n ?? 'none');
      });
      let display = $derived(value.current);
    </script><p>{$value}:{display}</p>`,
    { price: a.quote("A") },
  );
  try {
    view.flush();
    a.wire.at(0).open();
    a.wire.emit("quote", ["A"], 7);
    view.flush();
    expect(view.target.textContent).toBe("A:7:A:7");
    a.live.end();
    view.change(b.quote("B"));
    view.flush();
    expect(view.target.textContent).toBe("B:none:B:none");
    b.wire.emit("quote", ["B"], 8);
    view.flush();
    expect(view.target.textContent).toBe("B:8:B:8");
    view.fail();
    view.flush();
    expect(view.target.textContent).toBe("B:none:B:none");
    expect(b.errors.map(({ code }) => code)).toEqual(["listener", "listener"]);
  } finally {
    view.destroy();
    keep();
    a.live.end();
    b.live.end();
  }
});

test("ending a session inside a selector cannot republish its value or leave a watcher", async () => {
  const m = market();
  const evaluated: unknown[] = [];
  const view = await component<{ value: Reading<number | undefined>; change: () => void }>(
    `<script>
      import { useValue } from 'eventradio/svelte';
      let { price, end, record } = $props(); let scale = $state(1);
      export function change() { scale = 2; }
      export const value = useValue(price, n => {
        record([n, scale]);
        if (n === 1) end();
        return n;
      });
    </script><p>{$value ?? 'none'}</p>`,
    { price: m.quote("A"), end: m.live.end, record: (n: unknown) => evaluated.push(n) },
  );
  view.flush();
  const seen: (number | undefined)[] = [];
  const off = view.value.subscribe((n) => seen.push(n));
  try {
    m.wire.at(0).open();
    m.wire.emit("quote", ["A"], 1);
    view.flush();
    expect(view.target.textContent).toBe("none");
    expect(seen).toEqual([undefined]);
    expect(m.live.signal.aborted).toBe(true);
  } finally {
    off();
    view.destroy();
    m.live.end();
  }
  await view.tick();
  evaluated.length = 0;
  view.change();
  view.flush();
  expect(evaluated).toEqual([]);
});

for (const expression of ["value.current", "output"]) {
  test(`a hidden conditional ${expression} reader releases its channel and sampler`, async () => {
    const m = market({ keepMs: 0 });
    const seen: unknown[] = [];
    const view = await component<{ hide: () => void }>(
      `<script>
        import { useValue } from 'eventradio/svelte';
        let { price, record } = $props(); let visible = $state(true);
        export function hide() { visible = false; }
        const value = useValue(price, n => { record(n); return n; }, { everyMs: 10 });
        let output = $derived(value.current);
      </script>{#if visible}<p>{${expression}}</p>{/if}`,
      { price: m.quote("A"), record: (n: unknown) => seen.push(n) },
    );
    try {
      view.flush();
      m.wire.at(0).open();
      for (const n of [1, 2, 3, 4]) {
        m.wire.emit("quote", ["A"], n);
        m.clock.advance(10);
        view.flush();
        await view.tick();
        expect(view.target.textContent).toBe(String(n));
      }
      view.hide();
      view.flush();
      await view.tick();
      m.clock.advance(100);
      const before = seen.length;
      m.wire.emit("quote", ["A"], 75);
      expect([m.wire.at(0).leaves, seen.length, m.clock.pending()]).toEqual([1, before, 0]);
    } finally {
      view.destroy();
      m.live.end();
    }
  });
}
