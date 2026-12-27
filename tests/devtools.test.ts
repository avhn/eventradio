import { afterEach, expect, spyOn, test } from "bun:test";
import type { TanStackDevtoolsPlugin } from "@tanstack/devtools";
import { mountPanel, panelPlugin } from "eventradio/devtools";
import { createClient } from "eventradio";
import { ordered } from "eventradio/ordered";
import { fakeClock, testSource } from "eventradio/testing";
import { createRecorder } from "eventradio/trace";
import { webSocket } from "eventradio/websocket";
import { network } from "./wire.js";

const visibility = Object.getOwnPropertyDescriptor(document, "visibilityState");
afterEach(() => {
  if (visibility) Object.defineProperty(document, "visibilityState", visibility);
  else Reflect.deleteProperty(document, "visibilityState");
  for (const node of document.querySelectorAll(".test-host")) node.remove();
});

function hide(hidden: boolean) {
  Object.defineProperty(document, "visibilityState", {
    value: hidden ? "hidden" : "visible",
    configurable: true,
  });
  document.dispatchEvent(new Event("visibilitychange"));
}

function host() {
  const element = document.createElement("div");
  element.className = "test-host";
  document.body.append(element);
  return element;
}

function setup(count = 512) {
  const clock = fakeClock();
  const recorder = createRecorder({ clock, limits: { count } });
  const reads: number[] = [];
  const reader = {
    read() {
      reads.push(clock.now());
      return recorder.read();
    },
  };
  return { clock, reader, reads, ...recorder };
}

test("display time bounds reads, even across quick hides, and unchanged rows stay put", () => {
  const { reader, reads, clock, trace } = setup();
  trace({ code: "open", source: "market" });
  const target = host();
  target.append("Other content");
  hide(true);
  const stop = mountPanel(target, reader, { clock });
  clock.advance(1000);
  expect(reads).toEqual([]);
  hide(false);
  const root = target.lastElementChild!.shadowRoot!;
  const row = root.querySelector("li");
  expect(row?.textContent).toContain("The connection opened.");
  clock.advance(50);
  hide(true);
  expect(clock.pending()).toBe(0);
  clock.advance(50);
  hide(false);
  clock.advance(899);
  expect(reads).toEqual([1000, 1250, 1500, 1750]);
  expect(root.querySelector("li")).toBe(row);
  target.style.display = "none";
  clock.advance(1000);
  expect(reads).toHaveLength(4);
  target.style.display = "block";
  clock.advance(250);
  expect(reads).toHaveLength(5);
  stop();
  stop();
  hide(true);
  hide(false);
  expect(clock.pending()).toBe(0);
  expect(target.textContent).toBe("Other content");
  expect(target.children).toHaveLength(0);
});

for (const step of ["read", "paint"]) {
  test(`a failed first ${step} removes only the panel and cannot restart on visibility change`, () => {
    const { clock, reader, reads } = setup();
    const target = host();
    const sibling = document.createElement("div");
    target.append(sibling);
    const failure = new Error("Cannot display history.");
    function read() {
      const report = reader.read();
      if (reads.length > 1) return report;
      if (step === "read") throw failure;
      return {
        ...report,
        get rows(): never {
          throw failure;
        },
      };
    }
    const added = spyOn(document, "addEventListener");
    const removed = spyOn(document, "removeEventListener");
    try {
      expect(() => mountPanel(target, { read }, { clock })).toThrow(failure);
      hide(false);
      clock.advance(250);
      expect(reads).toEqual([0]);
      expect(clock.pending()).toBe(0);
      expect([...target.children]).toEqual([sibling]);
      const listener = added.mock.calls.find(([type]) => type === "visibilitychange")!;
      expect(removed.mock.calls).toContainEqual(listener);
    } finally {
      added.mockRestore();
      removed.mockRestore();
    }
  });
}

test("a reader can stop its own display during a poll", () => {
  const { clock, reader, reads } = setup();
  const target = host();
  function read() {
    const report = reader.read();
    if (reads.length === 2) stop();
    return report;
  }
  const stop = mountPanel(target, { read }, { clock });
  clock.advance(500);
  expect(reads).toEqual([0, 250]);
  expect(target.childElementCount).toBe(0);
  expect(clock.pending()).toBe(0);
});

test("stopping while the clock schedules a poll leaves no timer behind", () => {
  const { clock, reader } = setup();
  const target = host();
  const plugin = panelPlugin(reader, {
    clock: {
      ...clock,
      after(ms, run) {
        const cancel = clock.after(ms, run);
        plugin.destroy(plugin.id);
        return cancel;
      },
    },
  });
  plugin.render(target, {});
  expect(target.childElementCount).toBe(0);
  expect(clock.pending()).toBe(0);
});

for (const action of ["destroy", "move"]) {
  test(`destroying the plugin during ${action} cancels just once and takes precedence`, () => {
    const { clock, reader, reads } = setup();
    const first = host();
    const second = host();
    let cancellations = 0;
    const plugin = panelPlugin(reader, {
      clock: {
        ...clock,
        after(ms, run) {
          const cancel = clock.after(ms, run);
          return () => {
            cancel();
            if (++cancellations === 1) plugin.destroy(plugin.id);
          };
        },
      },
    });
    try {
      plugin.render(first, {});
      if (action === "move") plugin.render(second, {});
      else plugin.destroy(plugin.id);
      clock.advance(500);
      expect(cancellations).toBe(1);
      expect([
        first.childElementCount,
        second.childElementCount,
        clock.pending(),
        reads,
      ]).toStrictEqual([0, 0, 0, [0]]);
    } finally {
      plugin.destroy(plugin.id);
    }
  });
}

test("a replacement panel opened by timer cleanup survives the old stop", () => {
  const { clock, reader, trace } = setup();
  const replacement = host();
  let move = true;
  const plugin = panelPlugin(reader, {
    clock: {
      ...clock,
      after(ms, run) {
        const cancel = clock.after(ms, run);
        return () => {
          cancel();
          if (move) {
            move = false;
            plugin.render(replacement, {});
          }
        };
      },
    },
  });
  plugin.render(host(), {});
  plugin.destroy(plugin.id);
  try {
    trace({ source: "desk", code: "open" });
    clock.advance(250);
    expect(replacement.firstElementChild?.shadowRoot?.querySelector("li")?.textContent).toContain(
      "The connection opened.",
    );
  } finally {
    plugin.destroy(plugin.id);
  }
  expect(clock.pending()).toBe(0);
});

for (const outcome of ["returns", "throws"]) {
  test(`a read that ${outcome} after moving hosts cannot affect the new display`, () => {
    const { clock, reader, reads, trace } = setup();
    const first = host();
    const second = host();
    trace({ source: "desk", code: "open" });
    function read() {
      const report = reader.read();
      if (reads.length === 1) {
        plugin.render(second, {});
        if (outcome === "throws") throw new Error("The first read failed.");
      }
      return report;
    }
    const plugin = panelPlugin({ read }, { clock });
    if (outcome === "throws")
      expect(() => plugin.render(first, {})).toThrow("The first read failed.");
    else plugin.render(first, {});
    const root = second.firstElementChild!.shadowRoot!;
    expect(first.childElementCount).toBe(0);
    expect(clock.pending()).toBe(1);
    expect(root.querySelector("li")).toBeNull();
    clock.advance(250);
    expect(reads).toEqual([0, 250]);
    expect(root.querySelector("li")?.textContent).toContain("The connection opened.");
    plugin.destroy(plugin.id);
    expect(clock.pending()).toBe(0);
  });
}

test("filters wait for the first report when the panel moves between polls", () => {
  const { clock, reader, trace } = setup();
  const plugin = panelPlugin(reader, { clock });
  trace({ source: "desk", code: "open" });
  const target = host();
  plugin.render(host(), {});
  plugin.render(target, {});
  const root = target.firstElementChild!.shadowRoot!;
  try {
    const filters = [...root.querySelectorAll("select")];
    expect(filters.map((field) => field.disabled)).toEqual([true, true, true]);
    clock.advance(250);
    expect(filters.map((field) => field.disabled)).toEqual([false, false, false]);
    expect(root.querySelector("li")?.textContent).toContain("The connection opened.");
  } finally {
    plugin.destroy(plugin.id);
  }
});

test("the unstyled decisions list keeps its accessible role and keyboard stop", () => {
  const { clock, reader, trace } = setup();
  const target = host();
  trace({ source: "desk", code: "open" });
  const stop = mountPanel(target, reader, { clock });
  const list = target.firstElementChild!.shadowRoot!.querySelector("ol")!;
  expect(list.tabIndex).toBe(0);
  expect(list.getAttribute("aria-label")).toBe("Decisions, newest first");
  stop();
  expect(list.getAttribute("role")).toBe("list");
});

test("updating just the theme during a read keeps the frame and one timer", () => {
  const { clock, reader, reads, trace } = setup();
  const target = host();
  function read() {
    plugin.render(target, { theme: "dark" });
    return reader.read();
  }
  const plugin = panelPlugin({ read }, { clock });
  trace({ source: "desk", code: "open" });
  plugin.render(target, { theme: "light" });
  const panel = target.firstElementChild!;
  expect(panel.getAttribute("data-theme")).toBe("dark");
  expect(panel.shadowRoot!.querySelector("li")?.textContent).toContain("The connection opened.");
  expect(clock.pending()).toBe(1);
  clock.advance(250);
  expect(reads).toEqual([0, 250]);
  plugin.destroy(plugin.id);
  expect(clock.pending()).toBe(0);
});

test("hiding the plugin during a read suspends both painting and polling", () => {
  const { clock, reader, reads, trace } = setup();
  const target = host();
  trace({ source: "desk", code: "open" });
  function read() {
    const report = reader.read();
    if (reads.length === 1) plugin.render(target, { visible: false });
    return report;
  }
  const plugin = panelPlugin({ read }, { clock });
  plugin.render(target, {});
  const root = target.firstElementChild!.shadowRoot!;
  expect(clock.pending()).toBe(0);
  expect(root.querySelector("li")).toBeNull();
  clock.advance(250);
  plugin.render(target, { visible: true });
  expect(root.querySelector("li")?.textContent).toContain("The connection opened.");
  plugin.destroy(plugin.id);
  expect(clock.pending()).toBe(0);
});

test("source lines cover the same time span and never borrow a channel's state", () => {
  const { reader, clock, trace } = setup();
  trace({ source: "desk", code: "open" });
  clock.advance(100);
  trace({ source: "desk", code: "down" });
  trace({ source: "inbox", code: "current", channel: 3, event: "read" });
  clock.advance(300);
  trace({ source: "desk", code: "open" });
  const target = host();
  const stop = mountPanel(target, reader, { clock });
  const root = target.firstElementChild!.shadowRoot!;
  const lines = root.querySelectorAll(".track");
  expect(lines).toHaveLength(2);
  expect(lines[0]!.textContent).toContain("desk");
  expect(lines[0]!.querySelector<HTMLElement>("[title*='opening attempt ended']")?.style.left).toBe(
    "25%",
  );
  expect(lines[1]!.textContent).toContain("inbox");
  expect(lines[1]!.textContent).not.toContain("Opened");
  expect(root.textContent).toContain("Live status");
  expect(root.textContent).toContain("unavailable");
  clock.advance(60000);
  expect(root.textContent).toContain("4 evicted");
  expect(root.querySelectorAll(".track")).toHaveLength(0);
  expect(root.querySelectorAll("li")).toHaveLength(0);
  expect(root.textContent).toContain("unavailable");
  stop();
});

test("counts cover retained rows only, including when the last row expires", () => {
  const { reader, clock, trace } = setup(7);
  for (const code of [
    "join",
    "join",
    "joined",
    "loss",
    "gap",
    "replay",
    "duplicate",
    "restored",
  ] as const)
    trace({ source: "account", code, event: "balance", channel: 1 });
  const target = host();
  const stop = mountPanel(target, reader, { clock });
  const root = target.firstElementChild!.shadowRoot!;
  expect(root.textContent).toContain("1 evicted");
  expect([...root.querySelectorAll("dd")].map((el) => el.textContent)).toEqual(
    Array<string>(6).fill("1"),
  );
  clock.advance(60000);
  expect([...root.querySelectorAll("dd")].map((el) => el.textContent)).toEqual(
    Array<string>(6).fill("0"),
  );
  expect(root.textContent).toContain("8 evicted");
  stop();
});

test("a dense jump from 41 to 44 leaves two events missing, not three", async () => {
  const { reader, clock, trace } = setup();
  const account = testSource({
    balance: ordered({
      mode: "dense",
      decode: Number,
      position: (n) => n,
      snapshot: ({ through }) => Promise.resolve(through ?? 41),
      readSnapshot: (raw) => ({ at: Number(raw), state: 100 }),
      apply: (total) => total + 1,
    }),
  });
  const client = createClient({ account: account.source }, { trace, clock });
  client.events.account.balance.on(() => {});
  account.at(0).open();
  await Promise.resolve();
  account.raw("balance", 44);
  const target = host();
  const stop = mountPanel(target, reader, { clock });
  expect(target.firstElementChild!.shadowRoot!.querySelector("ol")?.textContent).toContain(
    "Two events are missing.",
  );
  stop();
  client.end();
});

test("source, code and channel filters combine without reading again or parsing names as HTML", () => {
  const { reader, clock, reads, trace } = setup();
  const source = "<img src=x>";
  const event = "<script>";
  trace({ source, event, code: "gap", channel: 2, distance: 3 });
  trace({ source, event, code: "gap", channel: 12, distance: 2 });
  trace({ source, event, code: "accept", channel: 2 });
  trace({ source: "market", event, code: "gap", channel: 21 });
  const target = host();
  const stop = mountPanel(target, reader, { clock });
  const root = target.firstElementChild!.shadowRoot!;
  const filter = (name: string, value: string) => {
    const select = root.querySelector<HTMLSelectElement>(`select[name=${name}]`)!;
    select.value = value;
    select.dispatchEvent(new Event("change"));
    return root.querySelectorAll("li").length;
  };
  expect(root.querySelector("li img, script")).toBeNull();
  expect(root.querySelector("ol")?.textContent).toContain("One event is missing.");
  expect(filter("source", source)).toBe(3);
  expect(filter("code", "gap")).toBe(2);
  expect(filter("channel", "2")).toBe(1);
  const row = root.querySelector("li");
  expect(row?.textContent).toContain("Two events are missing.");
  expect(row?.textContent).toContain(source);
  expect(row?.textContent).toContain(event);
  expect(reads).toHaveLength(1);
  trace({ source, event, code: "gap", channel: 2, distance: 14 });
  clock.advance(250);
  expect(root.querySelectorAll("li")).toHaveLength(2);
  expect(root.querySelector("li")?.textContent).toContain("13 events are missing.");
  expect(root.querySelector("li:last-child")).toBe(row);
  expect(filter("channel", "21")).toBe(0);
  expect(root.textContent).toContain("No rows match");
  stop();
});

test("copy exports the whole displayed report without a new read and handles denied access", async () => {
  const { reader, reads, read, clock, trace } = setup(2);
  trace({ source: "desk", code: "attempt" });
  trace({ source: "desk", code: "open" });
  trace({ source: "market", code: "gap", channel: 1, distance: 2 });
  const displayed = read();
  const target = host();
  const wrapped = {
    read() {
      const report = reader.read();
      return {
        ...report,
        rows: report.rows.map((row) => ({ ...row, payload: "Not part of a trace" })),
      };
    },
  };
  const stop = mountPanel(target, wrapped, { clock });
  const root = target.firstElementChild!.shadowRoot!;
  const select = root.querySelector("select")!;
  select.value = "desk";
  select.dispatchEvent(new Event("change"));
  expect(root.querySelectorAll("li")).toHaveLength(1);
  trace({ source: "desk", code: "down" });
  let written = "";
  const clipboard = {
    writeText(text: string) {
      if (written) return Promise.reject(new Error("Access denied."));
      written = text;
      return Promise.resolve();
    },
  };
  Object.defineProperty(window.navigator, "clipboard", { value: clipboard, configurable: true });
  try {
    root.querySelector("button")!.click();
    await Promise.resolve();
    expect(JSON.parse(written)).toEqual(displayed);
    expect(root.querySelector("output")!.textContent).toBe("Report copied.");
    root.querySelector("button")!.click();
    await Promise.resolve();
    expect(root.querySelector("output")!.textContent).toContain("Use Save report");
    expect(reads).toEqual([0]);
  } finally {
    Reflect.deleteProperty(window.navigator, "clipboard");
    stop();
  }
});

test("a one-row window replaces the old row and preserves a filter until its source returns", () => {
  const { reader, clock, trace } = setup(1);
  trace({ source: "desk", code: "open" });
  const target = host();
  const stop = mountPanel(target, reader, { clock });
  const root = target.firstElementChild!.shadowRoot!;
  const select = root.querySelector("select")!;
  select.value = "desk";
  select.dispatchEvent(new Event("change"));
  trace({ source: "market", code: "open" });
  clock.advance(250);
  expect(select.value).toBe("desk");
  expect(root.querySelectorAll("li")).toHaveLength(0);
  trace({ source: "desk", code: "down" });
  clock.advance(250);
  expect(root.querySelectorAll("li")).toHaveLength(1);
  expect(root.querySelector("li")?.textContent).toContain(
    "The connection or opening attempt ended.",
  );
  expect(root.textContent).toContain("2 evicted");
  stop();
});

test("the core plugin updates in place, pauses when inactive and releases only its own host", () => {
  const { reader, reads, clock, trace } = setup();
  const plugin = panelPlugin(reader, { clock }) satisfies TanStackDevtoolsPlugin;
  const first = host();
  const second = host();
  trace({ source: "market", code: "attempt" });
  plugin.render(first, { devtoolsOpen: false, theme: "light" });
  clock.advance(500);
  expect(reads).toEqual([]);
  plugin.render(first, { devtoolsOpen: true, theme: "light" });
  const panel = first.firstElementChild!;
  expect(panel.shadowRoot!.querySelector("li")).not.toBeNull();
  plugin.render(first, { devtoolsOpen: true, theme: "dark" });
  expect(first.firstElementChild).toBe(panel);
  expect(first.childElementCount).toBe(1);
  expect(panel.getAttribute("data-theme")).toBe("dark");
  plugin.render(first, { visible: false, devtoolsOpen: true });
  expect(clock.pending()).toBe(0);
  clock.advance(1000);
  expect(reads).toEqual([500]);
  plugin.render(second, { visible: true, theme: "light" });
  expect(first.childElementCount).toBe(0);
  expect(second.childElementCount).toBe(1);
  expect(reads).toEqual([500, 1500]);
  plugin.destroy(plugin.id);
  plugin.destroy(plugin.id);
  expect(second.childElementCount).toBe(0);
  expect(clock.pending()).toBe(0);
});

test("a channel retry is distinct from a connection retry in retained history", () => {
  const { reader, clock, trace } = setup();
  trace({ source: "desk", code: "retry" });
  trace({ source: "desk", event: "quote", channel: 1, code: "retry" });
  const target = host();
  const stop = mountPanel(target, reader, { clock });
  const log = target.firstElementChild!.shadowRoot!.querySelector("ol")!.textContent;
  expect(log).toContain("The source scheduled another attempt.");
  expect(log).toContain("The channel scheduled another attempt.");
  stop();
});

test("the panel explains a local refusal without claiming the socket opened", () => {
  const { sockets, make } = network();
  const clock = fakeClock();
  const recorder = createRecorder({ clock });
  const feed = webSocket(() => "refused", { quote: Number }, { make });
  const live = createClient({ feed }, { clock, trace: recorder.trace, onError: () => {} });
  live.events.feed.quote.on(() => {});
  const target = host();
  const stop = mountPanel(target, recorder, { clock });
  try {
    expect(sockets).toHaveLength(0);
    expect(live.status.feed.getSnapshot().ready).toBe(0);
    const rows = target.firstElementChild!.shadowRoot!.querySelectorAll("li");
    expect(rows[0]?.textContent).toContain("A permanent refusal stopped retries.");
    expect(rows[1]?.textContent).toContain("The connection or opening attempt ended.");
  } finally {
    stop();
    live.end();
  }
});
