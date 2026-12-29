import { afterEach, expect, test } from "bun:test";
import { cleanup, render } from "@testing-library/react";
import { StrictMode } from "react";
import { createClient, latest, type Lifecycle, type Stop } from "eventradio";
import { useEvent } from "eventradio/react";
import { native, page, type NativeState } from "eventradio/resume";
import { testSource } from "eventradio/testing";
import { phone } from "../examples/recipes/resume.js";
import { setup } from "./helper.js";

const original = Object.getOwnPropertyDescriptor(document, "visibilityState");
afterEach(() => {
  cleanup();
  if (original) Object.defineProperty(document, "visibilityState", original);
  else Reflect.deleteProperty(document, "visibilityState");
});

function visibility(value: "visible" | "hidden") {
  Object.defineProperty(document, "visibilityState", { value, configurable: true });
  document.dispatchEvent(new Event("visibilitychange"));
}

function transition(name: "pageshow" | "pagehide", persisted = true) {
  window.dispatchEvent(Object.assign(new Event(name), { persisted }));
}

function screen(lifecycle: Lifecycle) {
  const time = setup();
  const wire = testSource(
    { count: latest(Number) },
    {
      policy: { silenceMs: 60000, retryMinMs: 30000 },
    },
  );
  const live = createClient({ feed: wire.source }, { ...time, lifecycle });
  const count = live.events.feed.count;
  count.on(() => {});
  return { ...time, wire, count, live, status: live.status.feed.getSnapshot };
}

test("a page return calls wake through a wrapper that spreads the controls", () => {
  let calls = 0;
  const live = createClient(
    {},
    {
      lifecycle: (controls) =>
        page({
          ...controls,
          wake() {
            calls++;
            controls.wake();
          },
        }),
    },
  );
  visibility("visible");
  live.end();
  expect(calls).toBe(1);
});

test("hiding keeps a healthy link but a suspended app expires it before the first timer runs", () => {
  const { wire, clock, live, count, status, errors } = screen(page);
  wire.at(0).open();
  wire.emit("count", 1);
  visibility("hidden");
  clock.advance(5000);
  visibility("visible");
  expect(wire.at(0).stops).toBe(0);
  expect(count.status.getSnapshot().freshness).toBe("current");
  visibility("hidden");
  clock.jump(8 * 3600000);
  visibility("visible");
  expect(status().phase).toBe("waiting");
  expect(count.status.getSnapshot()).toMatchObject({ losses: 1, freshness: "stale" });
  expect(errors.map((error) => error.code)).toEqual(["timeout"]);
  expect(wire.at(0).stops).toBe(1);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a normal pageshow is not a return but a cached restore checks deadlines even without pagehide", () => {
  const { wire, clock, live, status } = screen(page);
  wire.at(0).fail("retry");
  clock.advance(1000);
  transition("pageshow", false);
  expect(status().retryAt).toBe(15000);
  transition("pageshow");
  clock.advance(0);
  expect(wire.starts).toBe(2);
  live.end();
});

test("a cached page waits for resume, pageshow and visibility in either order", () => {
  const { wire, clock, live, status } = screen(page);
  wire.at(0).open();
  transition("pagehide");
  visibility("hidden");
  document.dispatchEvent(new Event("freeze"));
  document.dispatchEvent(new Event("resume"));
  window.dispatchEvent(new Event("online"));
  transition("pageshow");
  expect(status().phase).toBe("paused");
  visibility("visible");
  expect(wire.starts).toBe(2);
  document.dispatchEvent(new Event("freeze"));
  transition("pagehide");
  transition("pageshow");
  expect(wire.starts).toBe(2);
  document.dispatchEvent(new Event("resume"));
  expect(wire.starts).toBe(3);
  document.dispatchEvent(new Event("freeze"));
  live.end();
  document.dispatchEvent(new Event("resume"));
  expect(wire.starts).toBe(3);
  expect(clock.pending()).toBe(0);
});

test("a delayed pause follows the client clock, cancels on return and counts sleep", () => {
  const { wire, live, status, clock } = screen(page({ pauseAfterMs: 100 }));
  wire.at(0).open();
  visibility("hidden");
  clock.advance(99);
  visibility("visible");
  clock.advance(10);
  expect(status().phase).toBe("open");
  visibility("hidden");
  clock.advance(100);
  expect(status().phase).toBe("paused");
  expect(clock.pending()).toBe(0);
  visibility("visible");
  wire.at(1).open();
  visibility("hidden");
  clock.jump(100);
  visibility("visible");
  expect(wire.starts).toBe(3);
  visibility("hidden");
  live.end();
  expect(clock.pending()).toBe(0);
  visibility("visible");
  visibility("hidden");
  expect(clock.pending()).toBe(0);
});

test("an immediate pause covers a hidden StrictMode mount before the first child subscribes", () => {
  visibility("hidden");
  const wire = testSource({ count: Number });
  const time = setup();
  const live = createClient(
    { feed: wire.source },
    { ...time, lifecycle: page({ pauseAfterMs: 0 }) },
  );
  function Child() {
    useEvent(live.events.feed.count, () => {});
    return null;
  }
  function Parent() {
    useEvent(live.events.feed.count, () => {});
    return <Child />;
  }
  const view = render(
    <StrictMode>
      <Parent />
    </StrictMode>,
  );
  expect(wire.starts).toBe(0);
  expect(time.clock.pending()).toBe(0);
  visibility("visible");
  expect(wire.starts).toBe(1);
  view.unmount();
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a mobile pageshow can be the only return signal after a hidden interval", () => {
  const { wire, clock, status, live } = screen(page);
  wire.at(0).open();
  visibility("hidden");
  clock.jump(7200000);
  Object.defineProperty(document, "visibilityState", { value: "visible", configurable: true });
  transition("pageshow", false);
  expect(status().phase).toBe("waiting");
  live.end();
});

test("a delayed pause cannot run again after cancellation or session teardown", () => {
  const time = setup();
  const jobs: Stop[] = [];
  const clock = {
    ...time.clock,
    after(ms: number, run: Stop) {
      jobs.push(run);
      return time.clock.after(ms, run);
    },
  };
  const live = createClient({}, { clock, lifecycle: page({ pauseAfterMs: 1000 }) });
  visibility("hidden");
  visibility("visible");
  visibility("hidden");
  jobs[0]!();
  expect(clock.pending()).toBe(1);
  live.end();
  jobs[1]!();
  expect(clock.pending()).toBe(0);
});

test("reject invalid background delays before attaching listeners", () => {
  const state = { currentState: "active", addEventListener: () => ({ remove() {} }) };
  for (const pauseAfterMs of [-1, 1.5, Infinity, NaN]) {
    expect(() => page({ pauseAfterMs })).toThrow(RangeError);
    expect(() => native(state, { pauseAfterMs })).toThrow(RangeError);
  }
});

test("offline cannot close a link and online only expedites one wait per return", () => {
  const { wire, clock, live, status } = screen(page);
  wire.at(0).open();
  window.dispatchEvent(new Event("offline"));
  expect(status().phase).toBe("open");
  wire.at(0).down();
  clock.advance(1000);
  window.dispatchEvent(new Event("online"));
  clock.advance(0);
  expect(wire.starts).toBe(2);
  wire.at(1).fail("retry");
  window.dispatchEvent(new Event("online"));
  clock.advance(0);
  expect(wire.starts).toBe(2);
  window.dispatchEvent(new Event("offline"));
  window.dispatchEvent(new Event("online"));
  clock.advance(0);
  expect(wire.starts).toBe(3);
  live.end();
});

function app(currentState: NativeState["currentState"], pauseAfterMs?: number) {
  let change: (value: string) => void, online: Stop;
  const removed: string[] = [];
  const state: NativeState = {
    get currentState() {
      expect(change).toBeFunction();
      return currentState;
    },
    addEventListener(name, receive) {
      expect(this).toBe(state);
      expect(name).toBe("change");
      change = receive;
      return { remove: () => removed.push("change") };
    },
  };
  const lifecycle = native(state, {
    ...(pauseAfterMs !== undefined && { pauseAfterMs }),
    onOnline(wake) {
      online = wake;
      return () => removed.push("online");
    },
  });
  return { ...screen(lifecycle), removed, change: change!, online: online! };
}

test("a native launch waits for active and tears down even while in the background", () => {
  for (const initial of [null, undefined, "unknown", "background"]) {
    const { wire, clock, change, online, live, removed } = app(initial);
    change("inactive");
    online();
    expect(wire.starts).toBe(0);
    change("active");
    wire.at(0).open();
    change("inactive");
    expect(wire.at(0).stops).toBe(0);
    change("active");
    expect(wire.starts).toBe(1);
    change("background");
    expect(wire.at(0).stops).toBe(1);
    live.pause();
    change("active");
    expect(wire.starts).toBe(1);
    live.resume();
    expect(wire.starts).toBe(2);
    change("background");
    live.end();
    live.end();
    change("active");
    online();
    expect(wire.starts).toBe(2);
    expect(removed.sort()).toEqual(["change", "online"]);
    expect(clock.pending()).toBe(0);
  }
});

test("a native background delay starts only after launch and cannot slide or outlive the client", () => {
  const { wire, clock, change, live, status } = app("background", 100);
  expect(wire.starts).toBe(0);
  change("active");
  wire.at(0).open();
  change("background");
  clock.advance(99);
  change("active");
  clock.advance(1);
  expect(status().phase).toBe("open");
  change("background");
  clock.advance(99);
  change("background");
  change("inactive");
  clock.advance(1);
  expect(status().phase).toBe("paused");
  change("active");
  expect(wire.starts).toBe(2);
  change("background");
  live.end();
  change("active");
  change("background");
  expect(clock.pending()).toBe(0);
});

test("a suspended native timer still pauses an overdue connection before resuming", () => {
  const { wire, clock, change, count, live, errors } = app("active", 100);
  wire.at(0).open();
  wire.emit("count", 3);
  change("background");
  clock.jump(100);
  expect(wire.at(0).stops).toBe(0);
  change("active");
  expect(wire.at(0).stops).toBe(1);
  expect(count.status.getSnapshot()).toMatchObject({ losses: 1, freshness: "stale" });
  clock.advance(0);
  expect(wire.starts).toBe(2);
  expect(errors).toEqual([]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a failed native network subscription still removes the app state listener", () => {
  let removed = 0;
  const lifecycle = native(
    {
      currentState: "active",
      addEventListener: () => ({ remove: () => removed++ }),
    },
    {
      onOnline() {
        throw new Error("No network observer.");
      },
    },
  );
  expect(() => createClient({}, { lifecycle })).toThrow("No network observer.");
  expect(removed).toBe(1);
});

test("the mobile recipe wakes only on a transition from disconnected to connected", () => {
  let read!: (state: { isConnected: boolean | null }) => void;
  let removed = false;
  const lifecycle = phone(
    { currentState: "active", addEventListener: () => ({ remove() {} }) },
    {
      addEventListener(handle) {
        read = handle;
        return () => {
          removed = true;
        };
      },
    },
  );
  const { wire, clock, live } = screen(lifecycle);
  wire.at(0).fail("retry");
  read({ isConnected: true });
  read({ isConnected: false });
  read({ isConnected: null });
  clock.advance(0);
  expect(wire.starts).toBe(1);
  read({ isConnected: true });
  clock.advance(0);
  expect(wire.starts).toBe(2);
  wire.at(1).fail("retry");
  read({ isConnected: true });
  clock.advance(0);
  expect(wire.starts).toBe(2);
  live.end();
  expect(removed).toBe(true);
});

test("native network returns skip local waiting and inactive returns check silent links", () => {
  const { wire, clock, change, online, live, status } = app("active");
  wire.at(0).fail("retry");
  clock.advance(1000);
  online();
  clock.advance(0);
  wire.at(1).open();
  change("inactive");
  clock.jump(60000);
  change("active");
  expect(status().phase).toBe("waiting");
  live.end();
});

test("a hidden page that slept through its pause rejects input before timers run", () => {
  const { wire, clock, live, count, status } = screen(page({ pauseAfterMs: 100 }));
  const seen: number[] = [];
  count.on((n) => seen.push(n));
  wire.at(0).open();
  wire.emit("count", 1);
  visibility("hidden");
  clock.jump(100);
  wire.emit("count", 2);
  expect(seen).toEqual([1]);
  expect(status().phase).toBe("paused");
  visibility("visible");
  expect(wire.starts).toBe(2);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a failing native cleanup cannot interrupt end or run twice", () => {
  let removes = 0,
    online = 0;
  const { live, clock } = screen(
    native(
      {
        currentState: "active",
        addEventListener: () => ({
          remove() {
            removes++;
            throw new Error("Host cleanup failed.");
          },
        }),
      },
      { onOnline: () => () => online++ },
    ),
  );
  live.end();
  live.end();
  expect([removes, online, clock.pending()]).toEqual([1, 1, 0]);
});

test("only an observed browser network return shortens an opening failure", () => {
  for (const hint of ["initial", "visible", "online", "hidden"]) {
    const time = setup();
    const wire = testSource({ count: Number }, { policy: { retryOnReturn: true } });
    const live = createClient({ feed: wire.source }, { ...time, lifecycle: page });
    try {
      live.events.feed.count.on(() => {});
      wire.at(0).fail("retry");
      time.clock.advance(125);
      if (hint === "visible" || hint === "hidden") visibility("hidden");
      if (hint === "online" || hint === "hidden") window.dispatchEvent(new Event("offline"));
      if (hint !== "visible") window.dispatchEvent(new Event("online"));
      if (hint === "visible" || hint === "hidden") visibility("visible");
      wire.at(1).fail("retry");
      expect(live.status.feed.getSnapshot().retryAt).toBe(hint === "online" ? 250 : 375);
    } finally {
      live.end();
    }
  }
});

test("native active checks deadlines but only onOnline reports a network return", () => {
  for (const network of [false, true]) {
    const time = setup();
    const wire = testSource({ count: Number }, { policy: { retryOnReturn: true } });
    let active: Stop = () => {};
    let online: Stop = () => {};
    const lifecycle = native(
      {
        currentState: "active",
        addEventListener(_, receive) {
          active = () => receive("active");
          return { remove() {} };
        },
      },
      {
        onOnline(wake) {
          online = wake;
          return () => {};
        },
      },
    );
    const live = createClient({ feed: wire.source }, { ...time, lifecycle });
    live.events.feed.count.on(() => {});
    wire.at(0).fail("retry");
    time.clock.advance(125);
    if (network) online();
    else active();
    wire.at(1).fail("retry");
    expect(live.status.feed.getSnapshot().retryAt).toBe(network ? 250 : 375);
    live.end();
  }
});

test("a tab that returns tries at once with and without retryOnReturn", () => {
  for (const retryOnReturn of [false, true]) {
    for (const lifecycle of [page, page({ pauseAfterMs: 0 })]) {
      const time = setup();
      const wire = testSource({ count: Number }, { policy: { retryOnReturn } });
      const live = createClient({ feed: wire.source }, { ...time, lifecycle });
      live.events.feed.count.on(() => {});
      wire.at(0).fail("retry");
      visibility("hidden");
      time.clock.advance(1);
      visibility("visible");
      time.clock.advance(0);
      expect(wire.starts).toBe(2);
      live.end();
    }
  }
});
