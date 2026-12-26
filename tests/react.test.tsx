import { afterEach, expect, test } from "bun:test";
import { act, cleanup, render, renderHook } from "@testing-library/react";
import { lazy, startTransition, StrictMode, Suspense, useLayoutEffect, useState } from "react";
import { renderToString } from "react-dom/server";
import { createClient, keyed, latest, type Channel, type Store } from "eventradio";
import { local } from "eventradio/local";
import { ordered } from "eventradio/ordered";
import { useEvent, useStatus, useValue } from "eventradio/react";
import { testSource } from "eventradio/testing";
import { Temperature } from "../examples/react.js";
import { setup } from "./helper.js";

afterEach(cleanup);

function market() {
  const options = setup();
  const wire = testSource({ quote: keyed(latest(Number)) });
  const live = createClient({ market: wire.source }, options);
  return { ...options, wire, live, quote: live.events.market.quote };
}

test("StrictMode binds only the committed client and two components share one join", () => {
  const options = setup();
  const wire = testSource({ tick: Number });
  const bus = local({ note: String });
  const create = () => createClient({ market: wire.source, desk: bus.source }, options);
  const sessions: ReturnType<typeof create>[] = [];
  const log: string[] = [];
  function Screen() {
    const [live] = useState(() => {
      const client = create();
      sessions.push(client);
      return client;
    });
    useEvent(live.events.desk.note, (note) => log.push(note));
    return (
      <>
        <Price tick={live.events.market.tick} />
        <Price tick={live.events.market.tick} />
      </>
    );
  }
  function Price({ tick }: { tick: Channel<number> }) {
    useEvent(tick, (n) => log.push(String(n)));
    return <span>{useValue(tick)}</span>;
  }
  const view = render(
    <StrictMode>
      <Screen />
    </StrictMode>,
  );
  expect(sessions.length).toBeGreaterThan(1);
  expect(wire.starts).toBe(1);
  const peer = wire.at(0);
  act(() => {
    peer.open();
    wire.emit("tick", 4);
    bus.emit("note", "ready");
  });
  expect(peer.joins).toHaveLength(1);
  expect(log).toEqual(["4", "4", "ready"]);
  expect(view.container.textContent).toBe("44");
  view.unmount();
  options.clock.advance(100);
  expect(peer.leaves).toBe(1);
  expect(peer.stops).toBe(1);
  for (const client of sessions) {
    expect(client.signal.aborted).toBe(false);
    client.end();
  }
  expect(options.clock.pending()).toBe(0);
  expect(options.errors).toEqual([]);
});

test("watching either status is passive and a price alone does not render either one", () => {
  const { wire, quote, live, clock } = market();
  let renders = 0;
  const view = renderHook(() => {
    renders++;
    const link = useStatus(live.status.market);
    const health = useStatus(quote("A").status);
    return [link.phase, health.phase, health.freshness];
  });
  expect(view.result.current).toEqual(["idle", "idle", "unknown"]);
  expect(wire.starts).toBe(0);
  expect(clock.pending()).toBe(0);
  act(() => {
    quote("A").on(() => {});
    wire.at(0).open();
    wire.emit("quote", ["A"], 10);
  });
  expect(view.result.current).toEqual(["open", "active", "current"]);
  const before = renders;
  act(() => wire.emit("quote", ["A"], 11));
  expect(renders).toBe(before);
  act(live.pause);
  expect(view.result.current).toEqual(["paused", "waiting", "stale"]);
  act(live.end);
  expect(clock.pending()).toBe(0);
});

test("an inline selector follows new props but equal results skip renders", () => {
  const { wire, quote, live } = market();
  const shown: number[] = [];
  const view = renderHook(
    (scale: number) => {
      const result = useValue(quote("A"), (n) => Math.floor((n ?? 0) / scale));
      shown.push(result);
      return result;
    },
    { initialProps: 10 },
  );
  wire.at(0).open();
  act(() => wire.emit("quote", ["A"], 35));
  act(() => wire.emit("quote", ["A"], 39));
  expect(shown).toEqual([0, 3]);
  view.rerender(1);
  expect(view.result.current).toBe(39);
  act(() => wire.emit("quote", ["A"], 40));
  expect(shown).toEqual([0, 3, 39, 40]);
  act(live.end);
});

test("a selector can make an object once per snapshot, including undefined and signed zero", () => {
  const { wire, quote, live } = market();
  const inputs: (number | undefined)[] = [];
  function select(n: number | undefined) {
    inputs.push(n);
    return { value: n };
  }
  const view = renderHook(() => useValue(quote("A"), select));
  const empty = view.result.current;
  view.rerender();
  expect(view.result.current).toBe(empty);
  wire.at(0).open();
  act(() => wire.emit("quote", ["A"], 0));
  act(() => wire.emit("quote", ["A"], -0));
  expect(view.result.current.value).toBe(-0);
  expect(inputs).toEqual([undefined, 0, -0]);
  act(live.end);
});

test("a new handler takes effect before layout without reattaching any listener for the same key", () => {
  const { wire, quote, live, clock } = market();
  const log: string[] = [];
  let subscriptions = 0;
  function count<T>(store: Store<T>): Store<T> {
    return {
      ...store,
      subscribe(notify) {
        subscriptions++;
        return store.subscribe(notify);
      },
    };
  }
  function Row({ symbol, unit }: { symbol: string; unit: string }) {
    const channel = quote(symbol);
    const price: Channel<number> = {
      ...channel,
      value: count(channel.value),
      status: count(channel.status),
      on(handle) {
        subscriptions++;
        return channel.on(handle);
      },
    };
    useEvent(price, (n) => log.push(`${symbol} ${n} ${unit}`));
    const n = useValue(price);
    const health = useStatus(price.status);
    useLayoutEffect(() => {
      wire.emit("quote", ["A"], 2);
    }, [symbol, unit]);
    return (
      <span>
        {n ?? "?"} {health.freshness}
      </span>
    );
  }
  const view = render(<Row symbol="A" unit="USD" />);
  act(() => {
    wire.at(0).open();
    wire.emit("quote", ["A"], 1);
  });
  view.rerender(<Row symbol="A" unit="EUR" />);
  expect(subscriptions).toBe(3);
  expect(view.container.textContent).toBe("2 current");
  view.rerender(<Row symbol="B" unit="EUR" />);
  expect(view.container.textContent).toBe("? unknown");
  expect(subscriptions).toBe(6);
  expect(wire.at(0).joins.map((sink) => sink.key)).toEqual(["A", "B"]);
  act(() => {
    wire.emit("quote", ["A"], 3);
    wire.emit("quote", ["B"], 4);
    clock.advance(100);
  });
  expect(log).toEqual(["A 1 USD", "A 2 EUR", "B 4 EUR"]);
  expect(view.container.textContent).toBe("4 current");
  expect(wire.at(0).leaves).toBe(1);
  act(live.end);
});

test("events with the same name on different sources have separate listeners and values", () => {
  const first = local({ bid: Number, ask: Number });
  const second = local({ ask: Number });
  const { clock } = setup();
  const live = createClient({ first: first.source, second: second.source }, { clock });
  const log: number[] = [];
  const view = renderHook(
    (channel: Channel<number>) => {
      useEvent(channel, (n) => log.push(n));
      return useValue(channel);
    },
    { initialProps: live.events.first.bid },
  );
  act(() => first.emit("bid", 1));
  expect(view.result.current).toBe(1);
  view.rerender(live.events.first.ask);
  act(() => first.emit("ask", 2));
  expect(view.result.current).toBe(2);
  view.rerender(live.events.second.ask);
  expect(view.result.current).toBeUndefined();
  act(() => {
    first.emit("ask", 3);
    second.emit("ask", 4);
  });
  expect(log).toEqual([1, 2, 4]);
  expect(view.result.current).toBe(4);
  act(live.end);
  expect(clock.pending()).toBe(0);
});

test("a suspended render cannot acquire a key or publish its handler", () => {
  const { wire, quote, live, clock } = market();
  const Pending = lazy(() => new Promise<never>(() => {}));
  const log: string[] = [];
  const renders: string[] = [];
  function Row({ name }: { name: string }) {
    useEvent(quote("A"), (n) => log.push(`${name} ${n}`));
    useValue(quote(name), (n) => n, { everyMs: 100 });
    useStatus(quote(name).status);
    renders.push(name);
    return name === "A" ? <span>{name}</span> : <Pending />;
  }
  const screen = (name: string) => (
    <Suspense fallback="waiting">
      <Row name={name} />
    </Suspense>
  );
  const view = render(screen("B"));
  expect(wire.starts).toBe(0);
  expect(clock.pending()).toBe(0);
  view.rerender(screen("A"));
  act(wire.at(0).open);
  act(() => startTransition(() => view.rerender(screen("C"))));
  expect(renders).toContain("C");
  expect(view.container.textContent).toBe("A");
  act(() => wire.emit("quote", ["A"], 7));
  expect(log).toEqual(["A 7"]);
  expect(wire.at(0).joins.map((sink) => sink.key)).toEqual(["A"]);
  act(live.end);
  expect(clock.pending()).toBe(0);
});

test("twenty events share one join and two renders, and unmount cancels the next sample", () => {
  const { wire, quote, live, clock } = market();
  const log: number[] = [];
  const shown: (number | undefined)[] = [];
  renderHook(() => useEvent(quote("A"), (n) => log.push(n)));
  const view = renderHook(() => {
    const value = useValue(quote("A"), (n) => n, { everyMs: 200 });
    shown.push(value);
  });
  const peer = wire.at(0);
  peer.open();
  for (let i = 1; i <= 20; i++) {
    act(() => {
      wire.emit("quote", ["A"], i);
      clock.advance(i === 20 ? 9 : 10);
    });
  }
  expect(peer.joins).toHaveLength(1);
  expect(log).toEqual(Array.from({ length: 20 }, (_, i) => i + 1));
  expect(shown).toEqual([undefined, 1]);
  act(() => clock.advance(1));
  expect(shown).toEqual([undefined, 1, 20]);
  act(() => wire.emit("quote", ["A"], 21));
  expect(clock.pending()).toBe(1);
  view.unmount();
  expect(clock.pending()).toBe(0);
  act(live.end);
});

test("a sampled value shows its first reading at once, also after a reconnect", () => {
  const { wire, quote, live, clock } = market();
  const view = renderHook(() => {
    const value = useValue(quote("A"), (n) => n, { everyMs: 100 });
    return [value, useStatus(quote("A").status).freshness];
  });
  act(() => {
    wire.at(0).open();
    wire.emit("quote", ["A"], 1);
  });
  expect(view.result.current).toEqual([1, "current"]);
  act(() => wire.at(0).down());
  expect(view.result.current).toEqual([1, "stale"]);
  act(() => {
    clock.advance(125);
    wire.at(1).open();
    wire.emit("quote", ["A"], 2);
  });
  expect(view.result.current).toEqual([2, "current"]);
  act(live.end);
});

test("switching accounts clears both values and cancels late callbacks of the same key", () => {
  const a = market(),
    b = market();
  const log: string[] = [];
  const view = renderHook(
    ({ quote, name }) => {
      const channel = quote("A");
      useEvent(channel, (n) => log.push(`${name} ${n}`));
      return [
        useValue(channel),
        useValue(channel, (n) => n, { everyMs: 10 }),
        useStatus(channel.status).freshness,
      ];
    },
    { initialProps: { quote: a.quote, name: "first" } },
  );
  act(() => {
    a.wire.at(0).open();
    a.wire.emit("quote", ["A"], 1);
    a.wire.emit("quote", ["A"], 2);
  });
  expect(view.result.current).toEqual([2, 1, "current"]);
  const old = a.wire.at(0).joins[0]!;
  act(a.live.end);
  expect(a.clock.pending()).toBe(0);
  view.rerender({ quote: b.quote, name: "second" });
  expect(view.result.current).toEqual([undefined, undefined, "unknown"]);
  act(() => {
    b.wire.at(0).open();
    b.wire.emit("quote", ["A"], 3);
    old.receive(4);
    a.clock.advance(100);
    b.clock.advance(10);
  });
  expect(view.result.current).toEqual([3, 3, "current"]);
  expect(log).toEqual(["first 1", "first 2", "second 3"]);
  act(b.live.end);
  expect(b.clock.pending()).toBe(0);
});

test("server rendering and hydration start idle even if another reader already has a value", () => {
  const seen: string[] = [];
  const log: number[] = [];
  function Screen({ live }: { live: ReturnType<typeof market>["live"] }) {
    const price = live.events.market.quote("A");
    useEvent(price, (n) => log.push(n));
    const value = useValue(price);
    const label = useValue(price, (n) => n?.toFixed(2) ?? "none");
    const link = useStatus(live.status.market);
    const health = useStatus(price.status);
    const text = `${link.phase} ${health.phase} ${health.freshness} ${value ?? "?"} ${label}`;
    seen.push(text);
    return <span>{text}</span>;
  }
  const idle = "idle idle unknown ? none";
  for (let i = 1; i <= 2; i++) {
    const server = market();
    const html = renderToString(<Screen live={server.live} />);
    expect(html).toBe(`<span>${idle}</span>`);
    expect(server.wire.starts).toBe(0);
    expect(server.clock.pending()).toBe(0);
    server.live.end();
    const { live, wire, quote, clock } = market();
    quote("A").on(() => {});
    wire.at(0).open();
    wire.emit("quote", ["A"], i);
    expect(renderToString(<Screen live={live} />)).toBe(html);
    const container = document.createElement("div");
    container.innerHTML = html;
    const child = container.firstChild;
    const errors: unknown[] = [];
    seen.length = 0;
    const view = render(<Screen live={live} />, {
      container,
      hydrate: true,
      onRecoverableError: (error) => errors.push(error),
    });
    expect(seen[0]).toBe(idle);
    expect(container.firstChild).toBe(child);
    expect(container.textContent).toBe(`open active current ${i} ${i}.00`);
    expect(errors).toEqual([]);
    expect(wire.at(0).joins).toHaveLength(1);
    expect(log).toEqual([]);
    view.unmount();
    live.end();
    expect(clock.pending()).toBe(0);
  }
  expect(renderToString(<Temperature station="harbor" />)).toContain("unknown");
});

test("useValue exposes ordered seed and snapshot without a useEvent delivery", async () => {
  const reply = Promise.withResolvers<number>();
  const wire = testSource({
    count: ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      seed: () => ({ at: 1, state: 11 }),
      snapshot: () => reply.promise,
      readSnapshot: (raw) => ({ at: 2, state: Number(raw) }),
      apply: (n, change) => n + change,
    }),
  });
  const live = createClient({ feed: wire.source }, setup());
  const count = live.events.feed.count;
  const seen: number[] = [];
  const view = renderHook(() => {
    useEvent(count, (n) => seen.push(n));
    return [useValue(count), useStatus(count.status).freshness];
  });
  act(() => wire.at(0).open());
  expect(view.result.current).toEqual([{ at: 1, state: 11 }, "stale"]);
  await act(async () => {
    reply.resolve(22);
    await reply.promise;
  });
  expect(view.result.current).toEqual([{ at: 2, state: 22 }, "current"]);
  expect(seen).toEqual([]);
  view.unmount();
  live.end();
});

test("an absent channel stops delivery and logout clears sampled values and passive status", () => {
  const { live, wire, quote } = market();
  const events: number[] = [];
  const view = renderHook(
    (active: boolean) => {
      const price = active ? quote("A") : null;
      useEvent(price, (n) => events.push(n));
      return [
        useValue(price, (n) => n ?? 0, { everyMs: 100 }),
        useStatus(price?.status)?.phase,
        useStatus(live.status.market).phase,
      ];
    },
    { initialProps: true },
  );
  act(() => {
    wire.at(0).open();
    wire.emit("quote", ["A"], 3);
  });
  expect(view.result.current).toEqual([3, "active", "open"]);
  view.rerender(false);
  act(() => wire.emit("quote", ["A"], 4));
  expect(events).toEqual([3]);
  expect(view.result.current.slice(0, 2)).toEqual([0, undefined]);
  view.rerender(true);
  act(() => live.end());
  expect(view.result.current).toEqual([0, "ended", "ended"]);
});
