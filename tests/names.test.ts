// Names and messages that every source shares, so that an app has to learn them once.
import { expect, test } from "bun:test";
import { createClient, source, type Adapter, type Limits } from "eventradio";
import { graphql, subscription } from "eventradio/graphql";
import { local } from "eventradio/local";
import { ordered } from "eventradio/ordered";
import { phoenix } from "eventradio/phoenix";
import { push } from "eventradio/push";
import { createHub } from "eventradio/server";
import { createStream } from "eventradio/server/sse";
import { signalR } from "eventradio/signalr";
import { testSource } from "eventradio/testing";
import { setup } from "./helper.js";
import { network } from "./wire.js";

const pings = (sent: readonly unknown[]) =>
  sent.filter((frame) => /"heartbeat"|"type":6/.test(String(frame))).length;

for (const [label, options, everyMs] of [
  ["heartbeatMs", { heartbeatMs: 400 }, 400],
  ["the deprecated name", { heartbeatIntervalMs: 500, keepAliveMs: 500 }, 500],
  ["both names", { heartbeatMs: 400, heartbeatIntervalMs: 900, keepAliveMs: 900 }, 400],
] as const) {
  test(`phoenix and signalR send heartbeats at the interval in ${label}`, () => {
    const { make, sockets } = network();
    const time = setup();
    const live = createClient(
      {
        topic: phoenix("wss://example.org/socket", { count: Number }, { make, ...options }),
        hub: signalR("wss://example.org/hub", { count: Number }, { make, ...options }),
      },
      time,
    );
    live.events.topic.count.on(() => {});
    live.events.hub.count.on(() => {});
    for (const socket of sockets) socket.open();
    sockets[1]!.message("{}\x1e");
    time.clock.advance(everyMs - 1);
    const before = sockets.map(({ sent }) => pings(sent));
    time.clock.advance(1);
    expect(before).toEqual([0, 0]);
    expect(sockets.map(({ sent }) => pings(sent))).toEqual([1, 1]);
    live.end();
    expect(time.errors).toEqual([]);
  });
}

test("a hub receives every string as a token and only null refuses", async () => {
  const { make, sockets } = network();
  const time = setup();
  const hub = (token: string | null) =>
    signalR("wss://example.org/hub", { count: Number }, { make, accessToken: () => token });
  const live = createClient({ word: hub("refused"), none: hub(null) }, time);
  live.events.word.count.on(() => {});
  live.events.none.count.on(() => {});
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(sockets.map(({ url }) => url)).toEqual(["wss://example.org/hub?access_token=refused"]);
  expect(live.status.word.getSnapshot().phase).toBe("connecting");
  expect(live.status.none.getSnapshot().phase).toBe("refused");
  live.end();
});

test("a heartbeat interval that no timer can use stops before a socket and names its option", () => {
  // An app can read these from configuration that nobody checked.
  const none = null as unknown as number;
  const url = "wss://example.org/feed";
  const rules = { count: Number };
  const count = subscription("subscription { count }", { decode: Number });
  const { make, sockets } = network();
  for (const [feed, option] of [
    [phoenix(url, rules, { make, heartbeatMs: 0 }), "heartbeatMs"],
    [phoenix(url, rules, { make, heartbeatMs: none, heartbeatIntervalMs: 5 }), "heartbeatMs"],
    [phoenix(url, rules, { make, heartbeatIntervalMs: none }), "heartbeatIntervalMs"],
    [signalR(url, rules, { make, heartbeatMs: 0, keepAliveMs: 5 }), "heartbeatMs"],
    [signalR(url, rules, { make, keepAliveMs: 1.5 }), "keepAliveMs"],
    [graphql(url, { count }, { make, heartbeatMs: -1 }), "heartbeatMs"],
  ] as const) {
    const time = setup();
    const live = createClient({ feed }, time);
    live.events.feed.count.on(() => {});
    expect(live.status.feed.getSnapshot().phase).toBe("ended");
    expect(time.errors.map(({ code, cause }) => [code, cause])).toEqual([
      ["unsupported", `Set ${option} to a positive integer.`],
    ]);
    live.end();
  }
  expect(sockets).toEqual([]);
});

test("a policy error names the source, the option and what to do", () => {
  const adapter: Adapter = { owner: "owned", create: () => () => ({ start() {}, stop() {} }) };
  const limits = { count: 1, bytes: 1, ageMs: 1 };
  const labelled = { ...limits, retryMinMs: 9 };
  for (const [policy, message] of [
    [{ silenceMs: 0 }, "Set silenceMs to a positive integer."],
    [{ connectTimeoutMs: 1.5 }, "Set connectTimeoutMs to a positive integer."],
    [{ limits: { ...limits, bytes: 0 } }, "Set limits.bytes to a positive integer."],
    // More fields in the limits say nothing about the policy around them.
    [{ limits: labelled, retryMinMs: 0 }, "Set retryMinMs to a positive integer."],
    [{ retryMaxMs: 100 }, "Set retryMaxMs to at least retryMinMs."],
  ] as const)
    expect(() => createClient({ market: source(adapter, { n: Number }, policy) })).toThrow(
      `market: ${message}`,
    );
  class Small implements Limits {
    get count() {
      return 1;
    }
    get bytes() {
      return 1;
    }
    get ageMs() {
      return 1;
    }
  }
  for (const valid of [limits, new Small()]) {
    const market = source(adapter, { n: Number }, { keepMs: 0, limits: valid });
    expect(() => createClient({ market }).end()).not.toThrow();
  }
});

test("setting one limit keeps the defaults of the others", () => {
  const seen: Limits[] = [];
  const adapter: Adapter = {
    owner: "owned",
    create: () => (attempt) => {
      seen.push(attempt.limits);
      return { start() {}, stop() {} };
    },
  };
  for (const limits of [{ count: 16 }, { bytes: 512, ageMs: 40 }, {}]) {
    const live = createClient({ feed: source(adapter, { n: Number }, { limits }) }, setup());
    live.events.feed.n.on(() => {});
    live.end();
  }
  expect(seen).toEqual([
    { count: 16, bytes: 262144, ageMs: 5000 },
    { count: 4096, bytes: 512, ageMs: 40 },
    { count: 4096, bytes: 262144, ageMs: 5000 },
  ]);
});

test("a policy can be an object of a class with getters", () => {
  class Shared {
    get silenceMs() {
      return 10;
    }
    get limits() {
      return { count: 2 };
    }
  }
  const seen: Limits[] = [];
  const adapter: Adapter = {
    owner: "owned",
    create: () => (attempt) => {
      seen.push(attempt.limits);
      return {
        start: () =>
          attempt.ready((sink) => {
            sink.joined();
            return () => {};
          }),
        stop() {},
      };
    },
  };
  const { clock, ...time } = setup();
  const live = createClient(
    { feed: source(adapter, { n: Number }, new Shared()) },
    { ...time, clock, onError: () => {} },
  );
  live.events.feed.n.on(() => {});
  expect(seen).toEqual([{ count: 2, bytes: 262144, ageMs: 5000 }]);
  expect(live.status.feed.getSnapshot().phase).toBe("open");
  clock.advance(10);
  expect(live.status.feed.getSnapshot().phase).toBe("waiting");
  live.end();
});

test("an ordered rule takes the limits it leaves out from its source", async () => {
  const seen: Limits[] = [];
  const change = ordered<number, number>({
    mode: "linked",
    decode: Number,
    position: (n) => n,
    previous: (n) => n - 1,
    snapshot: () => Promise.resolve(41),
    readSnapshot: () => ({ at: 41, state: 100 }),
    apply: (state, n) => state + n,
    replay({ limits, signal }) {
      seen.push(limits);
      return new Promise((_, reject) => signal.addEventListener("abort", reject));
    },
    limits: { count: 32 },
  });
  const feed = local({ change }, { bytes: 8192, ageMs: 700 });
  const live = createClient({ feed: feed.source }, setup());
  live.events.feed.change.on(() => {});
  await Promise.resolve();
  await Promise.resolve();
  feed.raw("change", 50, 100);
  expect(seen).toEqual([{ count: 31, bytes: 8092, ageMs: 700 }]);
  live.end();
});

test("local and push sources accept a part of the limits", () => {
  const time = setup();
  const desk = local({ note: String }, { bytes: 4 });
  const live = createClient({ desk: desk.source }, time);
  live.events.desk.note.on(() => {});
  desk.raw("note", "long note", 9);
  expect(time.errors.map(({ code }) => code)).toEqual(["overflow"]);
  live.end();

  const inbox = setup();
  let receive: (raw: unknown) => void = () => {};
  const hints = push(
    (read) => {
      receive = read;
      return () => {};
    },
    { audience: "login_7", limits: { count: 1 } },
  );
  const alerts = createClient({ hints }, inbox);
  const ids: string[] = [];
  alerts.events.hints.hint.on(({ id }) => ids.push(id));
  receive({ audience: "login_7", id: "D7" });
  receive({ audience: "login_7", id: "D8" });
  expect(ids).toEqual(["D7"]);
  expect(inbox.errors.map(({ code }) => code)).toEqual(["overflow"]);
  alerts.end();
});

test("a server error names the option and what to do", () => {
  const authorize = () => true;
  const history = { epoch: 1 };
  const numbered = { mode: "increasing", decode: Number, position: Number } as const;
  for (const [make, message] of [
    [
      () => createHub({ authorize, limits: { maxClients: 0 } }),
      "createHub: Set limits.maxClients to a positive integer.",
    ],
    [
      () => createHub({ authorize, limits: { bytes: 1.5 } }),
      "createHub: Set limits.bytes to a positive integer.",
    ],
    [
      () => createHub({ authorize, heartbeatMs: 0 }),
      "createHub: Set heartbeatMs to a positive integer.",
    ],
    [
      () => createHub({ authorize, history: { ...history, pageSize: 0 } }),
      "history: Set pageSize to a positive integer.",
    ],
    [
      () => createHub({ authorize, history: { epoch: -1 } }),
      "history: Set epoch to zero or a positive integer.",
    ],
    [
      () => createHub({ authorize, history: { ...history, bytes: 2 } }),
      "history: Raise bytes or use a smaller initial state.",
    ],
    [
      () => createStream({ limits: { ageMs: 0 } }),
      "createStream: Set limits.ageMs to a positive integer.",
    ],
    [() => createStream({ retryMs: 2 ** 31 }), "createStream: Set retryMs to at most 2147483647."],
    [() => createStream({ history: { ...history, count: 0 } }), "history: Set count to a positive"],
    [() => createClient({ "": testSource({ n: Number }).source }), 'Check "".'],
    [() => ordered({ ...numbered, position: 1 as never }), "position"],
  ] as const)
    expect(make).toThrow(message);
});

test("a full history says which limit to raise", async () => {
  const authorize = () => true;
  type Events = { note: string; line: string };
  const narrow = createHub<Events>({ authorize, history: { epoch: 1, channels: 1, bytes: 16 } });
  await narrow.publish("note", "a");
  expect(async () => narrow.publish("line", "b")).toThrow("Raise history.channels");
  expect(async () => narrow.publish("note", "a".repeat(32))).toThrow("Raise history.bytes");
  const loop = createHub<Events>({
    authorize,
    history: {
      epoch: 1,
      reduce(_, data) {
        if (data === "outer") void loop.publish("note", "inner");
        return data;
      },
    },
  });
  expect(async () => loop.publish("note", "outer")).toThrow("Publish outside the reducer.");
});
