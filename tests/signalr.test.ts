import { expect, test } from "bun:test";
import { createClient, keyed, latest } from "eventradio";
import { signalR, type SignalROptions } from "eventradio/signalr";
import { setup } from "./helper.js";
import { network } from "./wire.js";

function frame(...messages: unknown[]) {
  return messages.map((message) => JSON.stringify(message) + "\x1e").join("");
}

const handshake = frame({ protocol: "json", version: 1 });
const ping = { type: 6 };
const line = (text: string) => ({ type: 1, target: "Line", arguments: [text] });
const item = (invocationId: string, value: number) => ({ type: 2, invocationId, item: value });
const done = (invocationId: string, error?: string) => ({ type: 3, invocationId, error });

function hub(options: SignalROptions = {}, url = "https://example.org/hub?lang=en") {
  const time = setup();
  const { sockets, make } = network();
  const feed = signalR(
    url,
    { Line: String, Quote: keyed(latest(Number)), Count: keyed(latest(Number)) },
    {
      make,
      keepMs: 0,
      join: ({ event, key }) => {
        if (event === "Quote") return { target: "Join", arguments: [key] };
        if (event === "Count") return { target: "Count", arguments: [key], stream: true };
      },
      leave: ({ key }) => ({ target: "Leave", arguments: [key] }),
      ...options,
    },
  );
  const live = createClient({ feed }, time);
  const lines: string[] = [];
  const stopLine = live.events.feed.Line.on((text) => lines.push(text));
  return {
    ...time,
    stopLine,
    ...live.events.feed,
    sockets,
    live,
    lines,
    status: live.status.feed.getSnapshot,
    end: () => {
      live.end();
      expect(time.clock.pending()).toBe(0);
    },
  };
}

test("the handshake gates the joins and shares a frame with pings, unknown messages and sends", () => {
  const { sockets, status, Quote, lines, errors, end } = hub();
  const socket = sockets[0]!;
  const prices: number[] = [];
  const a = Quote("red");
  const b = Quote("blue");
  const off = a.on((value) => prices.push(value));
  const second = a.on(() => {});
  b.on(() => {});
  socket.open();
  expect(socket.sent).toEqual([handshake]);
  expect(status().phase).toBe("connecting");
  socket.message(frame({}, ping, { type: 51 }, line("one"), line("two")));
  expect(status()).toMatchObject({ ready: 1, phase: "open" });
  expect(lines).toEqual(["one", "two"]);
  expect(socket.sent.slice(1)).toEqual([
    frame({ type: 1, invocationId: "2", target: "Join", arguments: ["red"] }),
    frame({ type: 1, invocationId: "3", target: "Join", arguments: ["blue"] }),
  ]);
  expect(a.status.getSnapshot().phase).toBe("joining");
  socket.message(
    frame(
      done("3", "Not a member."),
      { ...done("2"), result: null },
      { type: 1, target: "Quote", arguments: ["red", 42] },
      { type: 1, target: "Quote", arguments: ["blue", 7] },
    ),
  );
  expect(prices).toEqual([42]);
  expect(a.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "current" });
  expect(b.status.getSnapshot().phase).toBe("refused");
  expect(errors).toMatchObject([{ code: "refused", source: "feed", event: "Quote" }]);
  off();
  expect(socket.sent).toHaveLength(3);
  second();
  expect(socket.sent.at(-1)).toBe(
    frame({ type: 1, invocationId: "-2", target: "Leave", arguments: ["red"] }),
  );
  expect(status().phase).toBe("open");
  end();
});

const quote = (key: string, value: number) => ({
  type: 1,
  target: "Quote",
  arguments: [key, value],
});

test("values sent from inside a join wait for its completion and keep their order", () => {
  const { Quote, sockets, errors, status, end } = hub();
  const prices: number[] = [];
  const red = Quote("red");
  red.on((price) => prices.push(price));
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  socket.message(frame(quote("red", 1)));
  socket.message(frame(quote("red", 2)));
  expect(prices).toEqual([]);
  expect(red.status.getSnapshot()).toMatchObject({ phase: "joining", freshness: "unknown" });
  socket.message(frame(done("2"), quote("red", 3)));
  expect(prices).toEqual([1, 2, 3]);
  expect(red.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "current" });
  expect(status()).toMatchObject({ phase: "open", ready: 1 });
  expect(errors).toEqual([]);
  end();
});

test("a refused join discards the values that arrived before its answer", () => {
  const { Quote, sockets, errors, status, end } = hub();
  const prices: number[] = [];
  const red = Quote("red");
  red.on((price) => prices.push(price));
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  socket.message(frame(quote("red", 1), done("2", "Not a member.")));
  expect(prices).toEqual([]);
  expect(red.status.getSnapshot().phase).toBe("refused");
  expect(errors).toMatchObject([{ code: "refused", event: "Quote" }]);
  expect(status().phase).toBe("open");
  end();
});

test("a join waits for the leave before it and takes no value from the old group", () => {
  const { Quote, sockets, status, end } = hub();
  const prices: number[] = [];
  const red = Quote("red");
  const off = red.on((price) => prices.push(price));
  // Another member keeps the target in use while this one is away.
  Quote("blue").on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  socket.message(frame(done("2"), done("3"), quote("red", 1)));
  off();
  const again = red.on((price) => prices.push(price));
  expect(socket.sent).toHaveLength(4);
  // The hub had not left the group yet, and a change after this one could be missing.
  socket.message(frame(quote("red", 2)));
  expect(red.status.getSnapshot()).toMatchObject({ phase: "joining", freshness: "unknown" });
  // Neither the abandoned join nor its leave reaches the hub.
  again();
  red.on((price) => prices.push(price));
  expect(socket.sent).toHaveLength(4);
  // The value behind this answer was sent before the hub could see the new join.
  socket.message(frame({ ...done("-2"), result: "left" }, quote("red", 3)));
  expect(socket.sent.slice(4)).toEqual([
    frame({ type: 1, invocationId: "5", target: "Join", arguments: ["red"] }),
  ]);
  socket.message(frame(done("5")));
  expect(red.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "unknown" });
  socket.message(frame(quote("red", 5)));
  expect(prices).toEqual([1, 5]);
  expect(red.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "current" });
  expect(status()).toMatchObject({ phase: "open", ready: 1 });
  end();
});

test("an old leave completion repeated in one batch cannot release another join", () => {
  const { Quote, sockets, end } = hub();
  const red = Quote("red");
  const off = red.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}, ping));
  socket.message(frame(done("2")));
  off();
  const again = red.on(() => {});
  const send = socket.send.bind(socket);
  socket.send = (data) => {
    send(data);
    if (typeof data === "string" && data.includes('"invocationId":"3"')) {
      socket.message(frame(done("3")));
      again();
      red.on(() => {});
    }
  };
  socket.message(frame(done("-2"), done("-2")));
  expect(socket.sent.at(-1)).toContain('"invocationId":"-3"');
  socket.message(frame(done("-3")));
  expect(socket.sent.at(-1)).toContain('"invocationId":"4"');
  end();
});

test("a deferred join write failure is a transport error, not a malformed leave reply", () => {
  const { Quote, sockets, errors, end } = hub();
  const red = Quote("red");
  const off = red.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  socket.message(frame(done("2")));
  off();
  red.on(() => {});
  const cause = new Error("The socket closed before the join.");
  socket.send = () => {
    throw cause;
  };
  socket.message(frame(done("-2")));
  expect(errors).toMatchObject([{ code: "transport", cause }]);
  end();
});

test("a leave completion cannot carry both a result and an error", () => {
  const { Quote, sockets, errors, end } = hub();
  const off = Quote("red").on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  socket.message(frame(done("2")));
  off();
  socket.message(frame({ ...done("-2", "Not a member."), result: false }));
  expect(errors.map((problem) => problem.code)).toEqual(["decode"]);
  end();
});

test("a failed leave starts a new connection instead of joining an uncertain group", () => {
  const { Quote, sockets, status, clock, errors, end } = hub();
  const prices: number[] = [];
  const red = Quote("red");
  const off = red.on((price) => prices.push(price));
  const first = sockets[0]!;
  first.open();
  first.message(frame({}));
  first.message(frame(done("2")));
  off();
  red.on((price) => prices.push(price));
  first.message(frame(done("-2", "The group store is away."), quote("red", 3)));
  clock.advance(1000);
  expect(first.sent).toHaveLength(3);
  const second = sockets[1]!;
  second.open();
  second.message(frame({}));
  expect(second.sent[1]).toBe(
    frame({ type: 1, invocationId: "5", target: "Join", arguments: ["red"] }),
  );
  second.message(frame(quote("red", 4), done("5")));
  expect(prices).toEqual([4]);
  expect(status()).toMatchObject({ phase: "open", ready: 2 });
  expect(errors).toEqual([]);
  end();
});

test("a full burst behind an open join counts each value once", () => {
  const { Quote, sockets, clock, errors, status, end } = hub();
  let count = 0;
  Quote("red").on(() => count++);
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  socket.message(frame(...Array.from({ length: 1500 }, (_, i) => quote("red", i)), done("2")));
  clock.advance(0);
  expect(count).toBe(1500);
  expect(errors).toEqual([]);
  expect(status()).toMatchObject({ phase: "open", ready: 1 });
  end();
});

test("a listener that comes back during the join still gets the early value", () => {
  const { Quote, sockets, errors, end } = hub({ keepMs: 5000 });
  const prices: number[] = [];
  const red = Quote("red");
  const off = red.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  off();
  red.on((price) => prices.push(price));
  socket.message(frame(quote("red", 1), done("2")));
  expect(prices).toEqual([1]);
  expect(socket.sent).toHaveLength(2);
  expect(red.status.getSnapshot()).toMatchObject({ phase: "active", losses: 0 });
  expect(errors).toEqual([]);
  end();
});

test("a value in the handshake frame is too early for a group", () => {
  const { Quote, sockets, lines, end } = hub();
  const prices: number[] = [];
  const red = Quote("red");
  red.on((price) => prices.push(price));
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}, line("welcome"), quote("red", 1)));
  socket.message(frame(done("2")));
  expect(lines).toEqual(["welcome"]);
  expect(prices).toEqual([]);
  expect(red.status.getSnapshot()).toMatchObject({ phase: "active", freshness: "unknown" });
  end();
});

test("a broadcast listener added during the handshake batch waits for the next frame", () => {
  const { sockets, Line, Quote, end } = hub({ join: () => undefined });
  const seen: number[] = [];
  Line.on(() => Quote("red").on((n) => seen.push(n)));
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}, line("welcome"), quote("red", 1)));
  socket.message(frame(quote("red", 2)));
  expect(seen).toEqual([2]);
  end();
});

for (const phase of ["open", "active"]) {
  test(`a broadcast joined from an ${phase} observer cannot receive the older handshake frame`, () => {
    const { sockets, Line, Quote, live, end } = hub({ join: () => undefined });
    const socket = sockets[0]!;
    const seen: number[] = [];
    const red = Quote("red");
    red.status.subscribe(() => {});
    const status = phase === "open" ? live.status.feed : Line.status;
    status.subscribe(() => {
      if (status.getSnapshot().phase !== phase) return;
      red.on((n) => seen.push(n));
      socket.message(frame(quote("red", 2)));
    });
    socket.open();
    socket.message(frame({}, quote("red", 1)));
    expect(seen).toEqual([2]);
    expect(red.value.getSnapshot()).toBe(2);
    expect(red.status.getSnapshot().freshness).toBe("current");
    end();
  });
}

test("replacing a waiting key from the open observer retires its handshake broadcast", () => {
  const { sockets, Quote, live, end } = hub({ join: () => undefined });
  const seen: number[] = [];
  const off = Quote("red").on(() => {});
  live.status.feed.subscribe(() => {
    if (live.status.feed.getSnapshot().phase !== "open") return;
    off();
    Quote("red").on((n) => seen.push(n));
  });
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}, quote("red", 1)));
  socket.message(frame(quote("red", 2)));
  expect(seen).toEqual([2]);
  end();
});

for (const keepMs of [0, 100]) {
  test(`a watched key replaced on open waits for the next frame with keepMs ${keepMs}`, () => {
    const { sockets, Quote, live, end } = hub({ join: () => undefined, keepMs });
    const red = Quote("red");
    const seen: number[] = [];
    const off = red.on(() => {});
    red.status.subscribe(() => {});
    live.status.feed.subscribe(() => {
      if (live.status.feed.getSnapshot().phase !== "open") return;
      off();
      Quote("blue").on(() => {})();
      red.on((n) => seen.push(n));
    });
    const socket = sockets[0]!;
    socket.open();
    socket.message(frame({}, quote("red", 1), quote("red", 2)));
    socket.message(frame(quote("red", 3)));
    expect(seen).toEqual([3]);
    end();
  });
}

test("a held lease reports a missed broadcast later in the handshake frame", () => {
  const { sockets, Quote, end } = hub({ join: () => undefined, keepMs: 100 });
  const red = Quote("red");
  const stop = red.on(() => stop());
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}, quote("red", 1), quote("red", 2)));
  expect(red.value.getSnapshot()).toBe(1);
  expect(red.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  end();
});

test("a listener that stops while joining still counts the handshake broadcast it missed", () => {
  const { sockets, Quote, end } = hub({ join: () => undefined, keepMs: 100 });
  const red = Quote("red");
  const stop = red.on(() => {});
  red.status.subscribe(() => {
    if (red.status.getSnapshot().phase === "joining") stop();
  });
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}, quote("red", 1), quote("red", 2)));
  expect(red.status.getSnapshot()).toMatchObject({
    phase: "active",
    freshness: "stale",
    losses: 1,
  });
  end();
});

test("a handshake still reaches the other listener when one stops on open", () => {
  const { sockets, Quote, live, end } = hub({ join: () => undefined });
  const red = Quote("red");
  const seen: number[] = [];
  const off = red.on(() => {});
  red.on((n) => seen.push(n));
  live.status.feed.subscribe(off);
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}, quote("red", 1), quote("red", 2)));
  expect(seen).toEqual([1, 2]);
  end();
});

test("a broadcast replaced during activation cannot inherit the first lease's handshake", () => {
  const { sockets, Quote, end } = hub({ join: () => undefined });
  const red = Quote("red");
  const seen: number[] = [];
  const off = red.on(() => {});
  const unwatch = red.status.subscribe(() => {
    if (red.status.getSnapshot().phase !== "active") return;
    unwatch();
    off();
    red.on((n) => seen.push(n));
  });
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}, quote("red", 1)));
  socket.message(frame(quote("red", 2)));
  expect(seen).toEqual([2]);
  end();
});

test("a join answered inside its request takes nothing from the handshake frame", () => {
  const { Quote, sockets, end } = hub();
  const prices: number[] = [];
  Quote("red").on((price) => prices.push(price));
  const socket = sockets[0]!;
  const send = socket.send.bind(socket);
  socket.send = (data) => {
    send(data);
    if (typeof data === "string" && data.includes("Join"))
      socket.message(frame(done("2"), quote("red", 42)));
  };
  socket.open();
  socket.message(frame({}, quote("red", 1)));
  expect(prices).toEqual([42]);
  end();
});

test("a stream that fails inside its own request delivers its last item first", () => {
  const { Count, sockets, errors, end } = hub();
  const counts: number[] = [];
  const steps = Count("steps");
  steps.on((n) => counts.push(n));
  const socket = sockets[0]!;
  const send = socket.send.bind(socket);
  socket.send = (data) => {
    send(data);
    if (typeof data === "string" && data.includes('"type":4'))
      socket.message(frame(item("2", 7), done("2", "Out of steps.")));
  };
  socket.open();
  socket.message(frame({}));
  expect(counts).toEqual([7]);
  expect(steps.status.getSnapshot().phase).toBe("refused");
  expect(errors).toMatchObject([{ code: "refused", event: "Count", cause: "Out of steps." }]);
  end();
});

test("a leave without an answer costs the next join its deadline", () => {
  const { Quote, sockets, clock, end } = hub({ joinTimeoutMs: 1000 });
  const red = Quote("red");
  const off = red.on(() => {});
  sockets[0]!.open();
  sockets[0]!.message(frame({}));
  sockets[0]!.message(frame(done("2")));
  off();
  red.on(() => {});
  clock.advance(1000);
  expect(red.status.getSnapshot().phase).toBe("waiting");
  clock.advance(1000);
  expect(sockets).toHaveLength(2);
  end();
});

test("the default limits accept a burst that the hub packed into one frame", () => {
  const { Quote, sockets, errors, end } = hub();
  let count = 0;
  Quote("red").on(() => count++);
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  socket.message(frame(done("2")));
  socket.message(frame(...Array.from({ length: 1242 }, (_, i) => quote("red", i))));
  expect(count).toBe(1242);
  expect(errors).toEqual([]);
  end();
});

test("broadcasts preserve argument order, strip only the key and need no hub calls", () => {
  const time = setup();
  const { sockets, make } = network();
  const pass = (value: unknown) => value;
  const feed = signalR("wss://example.org", { Line: pass, Update: keyed(pass) }, { make });
  const live = createClient({ feed }, time);
  const seen: unknown[] = [];
  live.events.feed.Line.on((value) => seen.push(value));
  live.events.feed.Update("").on((value) => seen.push(value));
  const socket = sockets[0]!;
  socket.open();
  socket.message(
    frame(
      {},
      { type: 1, target: "Line", arguments: [] },
      { type: 1, target: "Line", arguments: [1, 2] },
      { type: 1, target: "Update", arguments: ["", 3, 4] },
      { type: 1, target: "Update", arguments: ["other", 5] },
    ),
  );
  expect(seen).toEqual([[], [1, 2], [3, 4]]);
  expect(socket.sent).toEqual([handshake]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a stream uses its own invocation id, cancels once and ignores a retired id after a rejoin", () => {
  const { Count, sockets, errors, status, end } = hub();
  const socket = sockets[0]!;
  const seen: number[] = [];
  const count = Count("runs");
  const off = count.on((value) => seen.push(value));
  const other = Count("walks");
  other.on(() => {});
  socket.open();
  socket.message(frame({}));
  expect(socket.sent[1]).toBe(
    frame({ type: 4, invocationId: "2", target: "Count", arguments: ["runs"] }),
  );
  expect(count.status.getSnapshot().phase).toBe("active");
  socket.message(frame(item("3", 8), item("2", 1), item("2", 2)));
  expect(other.value.getSnapshot()).toBe(8);
  off();
  off();
  expect(socket.sent.slice(3)).toEqual([frame({ type: 5, invocationId: "2" })]);
  count.on((value) => seen.push(value));
  socket.message(
    frame(item("2", 3), done("2", "Canceled."), item("4", 4), done("4"), item("4", 5)),
  );
  expect(seen).toEqual([1, 2, 4]);
  expect(count.status.getSnapshot().phase).toBe("ended");
  expect(socket.sent).toHaveLength(5);
  expect(status().phase).toBe("open");
  expect(errors).toEqual([]);
  socket.message(frame(done("3", "Private stream.")));
  expect(other.status.getSnapshot().phase).toBe("refused");
  expect(errors).toMatchObject([{ code: "refused", event: "Count" }]);
  end();
});

test("a named notification cannot impersonate an item on a stream with the same key", () => {
  const { Count, sockets, errors, end } = hub();
  const values: number[] = [];
  Count("runs").on((n) => values.push(n));
  const socket = sockets[0]!;
  const notification = { type: 1, target: "Count", arguments: ["runs", 99] };
  socket.open();
  socket.message(frame({}, notification));
  socket.message(
    frame(notification, { ...notification, arguments: [8] }, item("02", 0), item("2", 1)),
  );
  expect(values).toEqual([1]);
  expect(errors).toEqual([]);
  end();
});

test("unknown messages and targets cannot inject control fields into the current protocol", () => {
  const { sockets, lines, errors, end } = hub();
  const socket = sockets[0]!;
  socket.open();
  socket.message(
    frame({}, { type: 99, error: false }, { ...line("other"), target: "__proto__" }, line("one")),
  );
  expect(lines).toEqual(["one"]);
  expect(errors).toEqual([]);
  end();
});

test("a client result request cannot answer a group call, even with the same id", () => {
  const { sockets, lines, Quote, end } = hub();
  const quote = Quote("red");
  quote.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({ minorVersion: 0 }, { ...line("not a notification"), invocationId: "2" }));
  expect(lines).toEqual([]);
  expect(socket.sent.at(-1)).toBe(
    frame({ type: 3, invocationId: "2", error: "Send notifications without an invocation id." }),
  );
  socket.message(frame(done("02"), done("+2"), done("2.0")));
  expect(quote.status.getSnapshot().phase).toBe("joining");
  socket.message(frame(done("2"), done("2", "Late error.")));
  expect(quote.status.getSnapshot().phase).toBe("active");
  end();
});

test("a failed client result reply is a transport error, not a bad incoming message", () => {
  const { sockets, errors, status, end } = hub();
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  const offline = new Error("The connection closed during the reply.");
  socket.send = () => {
    throw offline;
  };
  socket.message(frame({ ...line("request"), invocationId: "1" }));
  expect(status().phase).toBe("waiting");
  expect(errors).toMatchObject([{ code: "transport", cause: offline }]);
  end();
});

test("a stream replaced during a batch cannot receive the next item or completion", () => {
  const { Count, sockets, errors, end } = hub();
  const socket = sockets[0]!;
  const count = Count("runs");
  const seen: number[] = [];
  const stop = count.on((n) => {
    seen.push(n);
    stop();
    count.on((next) => seen.push(next));
  });
  socket.open();
  socket.message(frame({}));
  socket.message(frame(item("2", 1), item("2", 2), done("2", "Old."), item("3", 3)));
  socket.message(frame(item("3", 4)));
  expect(seen).toEqual([1, 4]);
  expect(errors).toEqual([]);
  end();
});

for (const error of [undefined, "Stream refused."]) {
  test(`reentrant completion follows accepted items but not later input: ${error ?? "success"}`, () => {
    const { Count, sockets, errors, clock, end } = hub();
    const count = Count("red");
    const socket = sockets[0]!;
    const seen: number[] = [];
    count.on((n) => {
      seen.push(n);
      if (n === 1) socket.message(frame(item("2", 2), done("2", error), item("2", 3)));
    });
    socket.open();
    socket.message(frame({}));
    socket.message(frame(item("2", 1)));
    clock.advance(0);
    expect(seen).toEqual([1, 2]);
    expect(count.status.getSnapshot().phase).toBe(error ? "refused" : "ended");
    expect(errors.map((p) => p.cause)).toEqual(error ? [error] : []);
    end();
  });
}

test("a completion queued behind a stream item cannot end its replacement during keepMs", () => {
  const { Count, sockets, errors, end } = hub({ keepMs: 100 });
  const count = Count("red");
  const socket = sockets[0]!;
  const seen: number[] = [];
  const stop = count.on((n) => {
    seen.push(n);
    socket.message(frame(item("2", 2), done("2")));
    stop();
    count.on((next) => seen.push(next));
  });
  socket.open();
  socket.message(frame({}));
  socket.message(frame(item("2", 1)));
  socket.message(frame(item("3", 3)));
  expect(seen).toEqual([1, 3]);
  expect(errors).toEqual([]);
  end();
});

for (const key of ["red", "blue"]) {
  test(`a completed stream releases its key after the last observer leaves, allowing ${key}`, () => {
    const { Count, sockets, errors, end } = hub({ maxKeys: 1 });
    const count = Count("red");
    const unwatch = count.status.subscribe(() => {});
    const stop = count.on(() => {});
    const socket = sockets[0]!;
    socket.open();
    socket.message(frame({}));
    socket.message(frame(done("2")));
    stop();
    expect(count.status.getSnapshot().phase).toBe("ended");
    unwatch();
    const next = Count(key);
    next.on(() => {});
    socket.message(frame(item("3", 42)));
    expect(next.value.getSnapshot()).toBe(42);
    expect(errors).toEqual([]);
    end();
  });
}

test("the last listener releases a completed stream but not a refused one", () => {
  const { Count, sockets, end } = hub();
  const count = Count("red");
  const stop = count.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  socket.message(frame(done("2")));
  stop();
  const again = count.on(() => {});
  socket.message(frame(done("3", "Private stream.")));
  again();
  count.on(() => {});
  expect(count.status.getSnapshot().phase).toBe("refused");
  expect(socket.sent).toHaveLength(3);
  end();
});

for (const error of [undefined, "Not supported."]) {
  test(`handshake extensions preserve the server's answer: ${error ?? "success"}`, () => {
    const { sockets, errors, status, end } = hub();
    const socket = sockets[0]!;
    socket.open();
    socket.message(frame({ minorVersion: 0, traceId: "example", error }));
    expect(status().phase).toBe(error ? "refused" : "open");
    expect(errors.map((p) => p.cause)).toEqual(error ? [error] : []);
    end();
  });
}

test("a handshake refusal stops every channel before any join", () => {
  const { sockets, status, Quote, errors, clock, end } = hub();
  const quote = Quote("red");
  quote.on(() => {});
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({ error: "Protocol not supported." }, line("late")));
  clock.advance(60000);
  expect(status()).toMatchObject({ phase: "refused", ready: 0 });
  expect(quote.status.getSnapshot().phase).toBe("refused");
  expect(errors.map((p) => p.code)).toEqual(["refused"]);
  expect(sockets).toHaveLength(1);
  expect(socket.sent).toEqual([handshake]);
  end();
});

test("each attempt gets a fresh escaped access token and can refresh or refuse the login", async () => {
  const flags: boolean[] = [];
  const { sockets, status, clock, end } = hub({
    accessToken({ refresh }) {
      flags.push(refresh);
      return flags.length > 2 ? null : refresh ? "rotated" : "a+b&c=";
    },
    close: (code) => (code === 4401 ? "refresh" : "retry"),
  });
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(sockets[0]!.url).toBe("wss://example.org/hub?lang=en&access_token=a%2Bb%26c%3D");
  sockets[0]!.drop(4401);
  clock.advance(0);
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(sockets[1]!.url).toBe("wss://example.org/hub?lang=en&access_token=rotated");
  sockets[1]!.drop(1006);
  clock.advance(250);
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(flags).toEqual([false, true, false]);
  expect(status().phase).toBe("refused");
  expect(sockets).toHaveLength(2);
  end();
});

test("a reconnectable hub close reads the replacement token after expiration", async () => {
  let token = "first";
  const { sockets, clock, status, end } = hub({ accessToken: () => token });
  await new Promise<void>((resolve) => setImmediate(resolve));
  const first = sockets[0]!;
  first.open();
  first.message(frame({}));
  expect(new URL(first.url).searchParams.get("access_token")).toBe("first");
  token = "second";
  first.message(frame({ type: 7, allowReconnect: true }));
  expect(status().phase).toBe("waiting");
  clock.advance(125);
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(new URL(sockets[1]!.url).searchParams.get("access_token")).toBe("second");
  end();
});

test("a login that finishes after logout cannot open a socket", async () => {
  const token = Promise.withResolvers<string>();
  let signal: AbortSignal | undefined;
  const { sockets, end } = hub({
    accessToken(request) {
      signal = request.signal;
      return token.promise;
    },
  });
  end();
  expect(signal?.aborted).toBe(true);
  token.resolve("old");
  await token.promise;
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(sockets).toEqual([]);
});

test("relative injected hub URLs keep their query but replace every old token", async () => {
  const { sockets, errors, end } = hub(
    { accessToken: () => "a+b&c=" },
    "/hub?lang=en&access_token=old&access_token=older",
  );
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(sockets.map((socket) => socket.url)).toEqual(["/hub?lang=en&access_token=a%2Bb%26c%3D"]);
  expect(errors).toEqual([]);
  end();
});

test("later records cannot renew the socket's silence deadline", () => {
  const { Line, sockets, clock, status, errors, end } = hub({ silenceMs: 10 });
  const socket = sockets[0]!;
  const times: number[] = [];
  Line.on(() => {
    times.push(clock.now());
    clock.jump(9);
  });
  socket.open();
  socket.message(frame({}));
  socket.message(frame(line("first"), line("second"), line("third")));
  clock.advance(0);
  expect(times).toEqual([0, 9]);
  expect(status().phase).toBe("waiting");
  expect(errors.map((p) => p.code)).toEqual(["timeout"]);
  end();
});

test("a queued item cannot start its decoder after server silence expires", () => {
  const time = setup();
  const { make, sockets } = network();
  const decoded: number[] = [];
  const feed = signalR(
    "wss://example.org",
    { Count: (n) => decoded.push(Number(n)) },
    {
      make,
      silenceMs: 10,
      join: () => ({ target: "Count", stream: true }),
    },
  );
  const live = createClient({ feed }, time);
  live.events.feed.Count.on((n) => {
    if (n === 1) {
      sockets[0]!.message(frame(item("1", 2)));
      time.clock.jump(10);
    }
  });
  sockets[0]!.open();
  sockets[0]!.message(frame({}));
  sockets[0]!.message(frame(item("1", 1)));
  expect(decoded).toEqual([1]);
  expect(time.errors.map((p) => p.code)).toEqual(["timeout"]);
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("a ping after a slow listener counts from frame arrival", () => {
  const { Line, sockets, clock, errors, end } = hub({ silenceMs: 10 });
  Line.on(() => clock.jump(9));
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  clock.advance(5);
  socket.message(frame(line("one"), ping));
  clock.advance(1);
  expect(errors.map((p) => p.code)).toEqual(["timeout"]);
  end();
});

for (const stream of [false, true]) {
  test(`the frame's original age bounds each ${stream ? "stream item" : "broadcast"}`, () => {
    const { sockets, Count, Quote, clock, errors, end } = hub({
      limits: { count: 2, bytes: 2048, ageMs: 10 },
    });
    const channel = stream ? Count("red") : Quote("red");
    const seen: number[] = [];
    channel.on((n) => {
      seen.push(n);
      clock.jump(10);
    });
    const socket = sockets[0]!;
    socket.open();
    socket.message(frame({}));
    if (!stream) socket.message(frame(done("2")));
    const sample = (n: number) =>
      stream ? item("2", n) : { type: 1, target: "Quote", arguments: ["red", n] };
    socket.message(frame(sample(1), sample(2)));
    expect(seen).toEqual([1]);
    expect(channel.status.getSnapshot().freshness).toBe("stale");
    expect(errors.map((p) => p.code)).toEqual(["overflow"]);
    end();
  });
}

test("SignalR reads inherited policy getters on their instance", () => {
  const { make, sockets } = network();
  class Options {
    #max = 1;
    make = make;
    get maxKeys() {
      return this.#max;
    }
    get silenceMs() {
      return 50;
    }
  }
  const time = setup();
  const feed = signalR("/hub", { Quote: keyed(Number) }, new Options());
  const live = createClient({ feed }, time);
  const { Quote } = live.events.feed;
  Quote("red").on(() => {});
  expect(() => Quote("blue").status.subscribe(() => {})).toThrow(/maxKeys/);
  sockets[0]!.open();
  sockets[0]!.message(frame({}));
  time.clock.advance(50);
  expect(live.status.feed.getSnapshot().phase).toBe("waiting");
  live.end();
});

test("SignalR snapshots an explicit undefined silence limit instead of applying its default", () => {
  const { make, sockets } = network();
  let reads = 0;
  const feed = signalR(
    "/hub",
    { Line: String },
    {
      make,
      get silenceMs() {
        reads++;
        return undefined as unknown as number;
      },
    },
  );
  expect(reads).toBe(1);
  const time = setup();
  const live = createClient({ feed }, time);
  live.events.feed.Line.on(() => {});
  sockets[0]!.open();
  sockets[0]!.message(frame({}));
  time.clock.advance(30000);
  expect(live.status.feed.getSnapshot().phase).toBe("open");
  expect(reads).toBe(1);
  live.end();
});

test("client pings and server silence are independent and late activity cannot revive the socket", () => {
  const { sockets, clock, status, errors, end } = hub();
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  clock.advance(14999);
  expect(socket.sent).toEqual([handshake]);
  socket.message(frame(ping));
  clock.advance(1);
  expect(socket.sent).toEqual([handshake, frame(ping)]);
  clock.advance(15000);
  expect(socket.sent.at(2)).toBe(frame(ping));
  expect(status().phase).toBe("open");
  clock.jump(14999);
  socket.message(frame(ping));
  expect(status().phase).toBe("waiting");
  expect(errors.map((p) => p.code)).toEqual(["timeout"]);
  end();
});

for (const close of [
  { type: 7 },
  { type: 7, allowReconnect: false },
  { type: 7, error: "No more." },
]) {
  test(`a hub close without permission to reconnect stops retries: ${JSON.stringify(close)}`, () => {
    const { sockets, clock, status, lines, errors, end } = hub();
    const socket = sockets[0]!;
    socket.open();
    socket.message(frame({}, line("before"), close, line("after")));
    socket.drop(1006);
    clock.advance(60000);
    expect(status().phase).toBe("error" in close ? "refused" : "ended");
    expect(errors.map((p) => p.code)).toEqual("error" in close ? ["refused"] : []);
    expect(lines).toEqual(["before"]);
    expect(sockets).toHaveLength(1);
    end();
  });
}

const denied = { type: 7, error: "Access revoked.", allowReconnect: false };

for (const error of [undefined, "Group refused."]) {
  test(`the last channel ending cannot erase a later close in the same frame: ${error ?? "success"}`, () => {
    const { sockets, Line, stopLine, Count, Quote, status, clock, errors, end } = hub();
    const seen: number[] = [];
    const channel = error ? Quote("red") : Count("red");
    channel.on((n) => seen.push(n));
    stopLine();
    const socket = sockets[0]!;
    socket.open();
    socket.message(frame({}));
    socket.message(frame(...(error ? [] : [item("1", 42)]), done("1", error), denied));
    expect(seen).toEqual(error ? [] : [42]);
    expect(status().phase).toBe("refused");
    expect(errors.map((p) => p.cause)).toEqual(error ? [error, denied.error] : [denied.error]);
    Line.on(() => {});
    clock.advance(1000);
    expect(sockets).toHaveLength(1);
    end();
  });
}

for (const join of [true, false]) {
  test(`a known hub close suppresses the pending ${join ? "join" : "client result"} write`, () => {
    const { sockets, Quote, status, clock, errors, end } = hub();
    const socket = sockets[0]!;
    socket.open();
    if (join) {
      Quote("red").on(() => {});
      socket.bufferedAmount = 262144;
      socket.message(frame({}, denied));
    } else {
      socket.message(frame({}));
      socket.send = (reply) => {
        socket.sent.push(reply);
        throw new Error("The wire closed.");
      };
      socket.message(frame({ ...line("request"), invocationId: "s1" }, denied));
    }
    clock.advance(125);
    expect(status().phase).toBe("refused");
    expect(errors).toMatchObject([{ code: "refused", cause: denied.error }]);
    expect(sockets).toHaveLength(1);
    expect(socket.sent).toEqual([handshake]);
    end();
  });
}

test("a nested close waits for accepted stream items before it refuses the connection", () => {
  const { Count, sockets, status, errors, end } = hub();
  const socket = sockets[0]!;
  const seen: number[] = [];
  Count("red").on((n) => {
    seen.push(n);
    if (n === 1) socket.message(frame(item("2", 2), done("2"), denied));
  });
  socket.open();
  socket.message(frame({}));
  socket.message(frame(item("2", 1)));
  expect(seen).toEqual([1, 2]);
  expect(status().phase).toBe("refused");
  expect(errors.map((p) => p.cause)).toEqual([denied.error]);
  end();
});

test("ending the session during the last delivery fences the rest of the closing frame", () => {
  const { sockets, Line, live, errors, status, end } = hub();
  Line.on(live.end);
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}, line("last"), denied));
  expect(status().phase).toBe("ended");
  expect(errors).toEqual([]);
  end();
});

for (const suffix of [true, false]) {
  test(`a close remains terminal with ${suffix ? "an incomplete suffix" : "an empty error"}`, () => {
    const { sockets, lines, clock, errors, status, end } = hub();
    const socket = sockets[0]!;
    socket.open();
    socket.message(frame({}));
    const close = suffix ? frame(denied) + "{" : frame({ ...denied, error: "" });
    socket.message(frame(line("last")) + close);
    clock.advance(125);
    expect(lines).toEqual(["last"]);
    expect(status().phase).toBe(suffix ? "refused" : "ended");
    expect(errors.map((p) => p.cause)).toEqual(suffix ? [denied.error] : []);
    expect(sockets).toHaveLength(1);
    end();
  });
}

test("a malformed record after a terminal hub close cannot turn it into a retry", () => {
  const { sockets, lines, errors, status, end } = hub();
  const socket = sockets[0]!;
  socket.open();
  socket.message(
    frame({}, line("last"), { type: 7, error: "Denied.", allowReconnect: false }) + "{\x1e",
  );
  expect(status().phase).toBe("refused");
  expect(lines).toEqual(["last"]);
  expect(errors).toMatchObject([{ code: "refused", cause: "Denied." }]);
  end();
});

for (const reason of [
  1000,
  1006,
  1007,
  1009,
  { type: 7, allowReconnect: true, error: "Restart." },
]) {
  test(`a transport loss or reconnectable hub close reacquires every route: ${JSON.stringify(reason)}`, () => {
    const { sockets, Quote, Count, clock, lines, status, end } = hub();
    const quote = Quote("red");
    const count = Count("runs");
    quote.on(() => {});
    count.on(() => {});
    const first = sockets[0]!;
    first.open();
    first.message(frame({}, line("old")));
    first.message(frame(done("2"), { type: 1, target: "Quote", arguments: ["red", 7] }));
    const late = first.listeners.get("message")!;
    if (typeof reason === "number") first.drop(reason);
    else first.message(frame(reason));
    expect(status()).toMatchObject({ phase: "waiting", failures: 1 });
    expect(quote.status.getSnapshot().freshness).toBe("stale");
    clock.advance(125);
    const second = sockets[1]!;
    second.open();
    late({ data: frame(line("late")) });
    expect(second.sent).toEqual([handshake]);
    second.message(frame({}, line("new")));
    expect(lines).toEqual(["old", "new"]);
    expect(second.sent.slice(1)).toEqual([
      frame({ type: 1, invocationId: "5", target: "Join", arguments: ["red"] }),
      frame({ type: 4, invocationId: "6", target: "Count", arguments: ["runs"] }),
    ]);
    second.message(frame(done("5"), item("6", 3)));
    expect(count.value.getSnapshot()).toBe(3);
    expect(quote.status.getSnapshot()).toMatchObject({
      phase: "active",
      ready: 2,
      freshness: "stale",
    });
    end();
  });
}

test("two clients sharing a source cannot answer one another's handshake or stream", () => {
  const time = setup();
  const { sockets, make } = network();
  const hub = signalR(
    "wss://example.org",
    { Count: keyed(Number) },
    {
      make,
      join: ({ key }) => ({ target: "Count", arguments: [key], stream: true }),
    },
  );
  const a = createClient({ hub }, time);
  const b = createClient({ hub }, time);
  const seen: number[] = [];
  a.events.hub.Count("a").on((n) => seen.push(n));
  b.events.hub.Count("b").on((n) => seen.push(n));
  sockets[0]!.open();
  sockets[1]!.open();
  sockets[1]!.message(frame({}));
  sockets[0]!.message(frame({}));
  sockets[0]!.message(frame(item("1", 1)));
  a.end();
  sockets[1]!.message(frame(item("1", 2)));
  expect(seen).toEqual([1, 2]);
  b.end();
  expect(time.clock.pending()).toBe(0);
});

test("the handshake and a group completion both have deadlines, even with traffic", () => {
  const { sockets, Quote, clock, errors, status, end } = hub({
    connectTimeoutMs: 10,
    joinTimeoutMs: 20,
  });
  const quote = Quote("red");
  quote.on(() => {});
  sockets[0]!.open();
  clock.jump(10);
  sockets[0]!.message(frame({}));
  expect(status().phase).toBe("waiting");
  clock.advance(125);
  const socket = sockets[1]!;
  socket.open();
  socket.message(frame({}));
  clock.advance(19);
  socket.message(frame(ping));
  clock.jump(1);
  socket.message(frame(done("2")));
  expect(quote.status.getSnapshot().phase).toBe("waiting");
  expect(errors).toMatchObject([
    { code: "timeout", source: "feed" },
    { code: "timeout", event: "Quote" },
  ]);
  end();
});

test("a frame over the record budget fails before delivering its first event", () => {
  const { sockets, lines, errors, end } = hub({ limits: { count: 2, bytes: 8192, ageMs: 20 } });
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  socket.message(frame(line("early"), { type: 20 }, ping));
  expect(lines).toEqual([]);
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  end();
});

test("input before the handshake request cannot make a socket ready", () => {
  const { sockets, status, lines, end } = hub();
  const socket = sockets[0]!;
  socket.message(frame({}, line("early")));
  expect(socket.sent).toEqual([]);
  socket.open();
  expect(status().ready).toBe(0);
  expect(lines).toEqual([]);
  end();
});

for (const fail of [false, true]) {
  test(`a stream reply inside send waits for ${fail ? "a failed write" : "activation"}`, () => {
    const { Count, sockets, errors, end } = hub();
    const seen: number[] = [];
    const count = Count("red");
    count.on((n) => seen.push(n));
    const socket = sockets[0]!;
    socket.open();
    socket.send = () => {
      socket.message(frame(item("2", 42)));
      socket.message(frame(item("2", 43), done("2")));
      if (fail) throw new Error("The stream request failed.");
    };
    socket.message(frame({}));
    expect(seen).toEqual(fail ? [] : [42, 43]);
    expect(errors.map((p) => p.code)).toEqual(fail ? ["transport"] : []);
    expect(count.status.getSnapshot().phase).toBe(fail ? "waiting" : "ended");
    end();
  });
}

test("a reply from send keeps its original age through stream activation", () => {
  const { Count, sockets, errors, clock, end } = hub({
    limits: { count: 2, bytes: 2048, ageMs: 10 },
  });
  const socket = sockets[0]!;
  socket.open();
  socket.message(frame({}));
  const seen: number[] = [];
  socket.send = () => {
    socket.message(frame(item("2", 42)));
    clock.jump(10);
  };
  Count("red").on((n) => seen.push(n));
  expect(seen).toEqual([]);
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  end();
});

test("a frame received during a callback cannot address a later join", () => {
  const { sockets, Count, Line, errors, end } = hub();
  const socket = sockets[0]!;
  const seen: number[] = [];
  Line.on(() => {
    socket.message(frame(item("2", 1), done("2")));
    Count("red").on((n) => seen.push(n));
  });
  socket.open();
  socket.message(frame({}));
  socket.message(frame(line("one")));
  socket.message(frame(item("2", 2)));
  expect(seen).toEqual([2]);
  expect(errors).toEqual([]);
  end();
});

test("a second frame that arrives during a slow handler is fresh evidence of activity", () => {
  const { sockets, Line, clock, errors, end } = hub({ silenceMs: 10 });
  const socket = sockets[0]!;
  Line.on(() => {
    clock.jump(8);
    socket.message(frame(ping));
    clock.jump(3);
  });
  socket.open();
  socket.message(frame({}));
  socket.message(frame(line("one"), ping));
  clock.advance(6);
  expect(errors).toEqual([]);
  clock.advance(1);
  expect(errors.map((p) => p.code)).toEqual(["timeout"]);
  end();
});

for (const before of [true, false]) {
  test(`ending ${before ? "before" : "after"} registration leaves no wire listeners`, () => {
    const time = setup();
    const { make, sockets } = network();
    const feed = signalR(
      "wss://example.org/hub",
      { Line: String },
      {
        make(url) {
          const socket = make(url);
          const add = socket.addEventListener.bind(socket);
          socket.addEventListener = (name, listener) => {
            if (before) live.end();
            add(name, listener);
            if (!before) live.end();
          };
          return socket;
        },
      },
    );
    const live = createClient({ feed }, time);
    live.events.feed.Line.on(() => {});
    expect(sockets[0]!.closes).toBe(1);
    expect(sockets[0]!.listeners.size).toBe(0);
    expect(time.clock.pending()).toBe(0);
  });
}

test("a throwing wire removal cannot strand the other listeners or the socket", () => {
  const { sockets, end } = hub();
  const socket = sockets[0]!;
  const remove = socket.removeEventListener.bind(socket);
  socket.removeEventListener = (name, listener) => {
    remove(name, listener);
    if (socket.listeners.size === 3) throw new Error("The first removal failed.");
  };
  end();
  expect(socket.listeners.size).toBe(0);
  expect(socket.closes).toBe(1);
});

for (const stage of ["join", "leave"]) {
  test(`ending inside ${stage} fences serialization of the returned arguments`, () => {
    const seen: string[] = [];
    const call = () => {
      live.end();
      return { target: stage, arguments: [{ toJSON: () => seen.push(stage) }] };
    };
    const { live, sockets, Quote, end } = hub({ [stage]: call });
    const leave = Quote("red").on(() => {});
    const socket = sockets[0]!;
    socket.open();
    socket.message(frame({}));
    leave();
    expect(seen).toEqual([]);
    end();
  });
}

test("a hub invocation cannot replace the handshake", () => {
  const { sockets, status, errors, end } = hub();
  sockets[0]!.open();
  sockets[0]!.message(frame(line("early"), {}));
  expect(status()).toMatchObject({ phase: "waiting", ready: 0 });
  expect(errors.map((p) => p.code)).toEqual(["decode"]);
  end();
});

for (const bad of [
  new ArrayBuffer(4),
  "{}",
  "{\x1e",
  "\x1e",
  frame(null),
  frame([]),
  frame({}),
  frame({ type: "6" }),
  frame({ type: 1, target: "Line", arguments: {} }),
  frame({ type: 1, target: 4, arguments: [1] }),
  frame({ type: 1, target: "Quote", arguments: [4, 1] }),
  frame({ type: 1, target: "Line", arguments: [], invocationId: "" }),
  frame({ type: 2, invocationId: "2" }),
  frame({ type: 3, invocationId: 2 }),
  frame({ type: 3, invocationId: "2", error: false }),
  frame({ ...done("2", "bad"), result: 0 }),
  frame({ type: 7, allowReconnect: "true" }),
]) {
  test(`invalid hub input breaks coverage: ${JSON.stringify(bad)}`, () => {
    const { sockets, errors, status, lines, end } = hub();
    const socket = sockets[0]!;
    socket.open();
    socket.message(frame({}));
    socket.message(typeof bad === "string" ? frame(line("early")) + bad : bad);
    expect(status().phase).toBe("waiting");
    expect(lines).toEqual([]);
    expect(errors.map((p) => p.code)).toEqual(["decode"]);
    end();
  });
}

test("a custom keepalive starts at the handshake and cannot renew server silence", () => {
  const { sockets, clock, errors, end } = hub({ keepAliveMs: 3, silenceMs: 7 });
  const socket = sockets[0]!;
  socket.open();
  clock.advance(5);
  expect(socket.sent).toEqual([handshake]);
  socket.message(frame({}));
  clock.advance(7);
  expect(socket.sent).toEqual([handshake, frame(ping), frame(ping)]);
  expect(errors.map(({ code }) => code)).toEqual(["timeout"]);
  end();
});
