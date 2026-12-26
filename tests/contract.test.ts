import { expect, test } from "bun:test";
import { local } from "eventradio/local";
import { sse } from "eventradio/sse";
import { testSource } from "eventradio/testing";
import { checkAdapter, type Harness } from "eventradio/testing/contract";
import { webSocket } from "eventradio/websocket";
import { request } from "./stream.js";
import { network } from "./wire.js";

type Factory = Parameters<typeof checkAdapter>[0];
const socket: Factory = (_, limits) => {
  const { sockets, make } = network();
  const last = () => sockets.at(-1)!;
  const frame = (data: number) => JSON.stringify({ event: "sample", data });
  let credentials = 0;
  let late: () => void;
  const source = webSocket(
    () => ({ url: `wss://example.org/${++credentials}` }),
    { sample: Number },
    { make, limits, keepMs: 25, close: (code) => (code === 4403 ? "refused" : "retry") },
  );
  return {
    source,
    open() {
      const saved = new Map(last().listeners);
      late = () => {
        saved.get("message")!({ data: frame(99) });
        saved.get("close")!({ code: 4403 });
      };
      if (last().readyState === 0) last().open();
    },
    send: (value) => last().message(frame(value)),
    overflow: () => last().message("X".repeat(limits.bytes + 1)),
    peer: {
      down: () => last().drop(),
      refuse: () => last().drop(4403),
      capture: () => late,
      get starts() {
        return sockets.length;
      },
      get active() {
        return sockets.filter((s) => s.listeners.size || s.readyState < 2).length;
      },
      get credentials() {
        return credentials;
      },
      get closes() {
        return sockets.reduce((total, s) => total + s.closes, 0);
      },
    },
  };
};

const stream: Factory = (_, limits) => {
  const requests: ReturnType<typeof request>[] = [];
  let credentials = 0;
  const last = () => requests.at(-1)!;
  const source = sse(
    () => ({ url: `https://example.org/${++credentials}` }),
    { sample: Number },
    {
      limits,
      fetch(url, init) {
        const next = request(url, init);
        requests.push(next);
        return next.response.promise;
      },
      classify: (status) => (status === 403 ? "refused" : "retry"),
    },
  );
  const frame = (n: number) => `event:sample\ndata:${n}\n\n`;
  return {
    source,
    open: () => last().reply(),
    send: (n) => last().push(frame(n)),
    overflow: () => last().push("X".repeat(limits.bytes + 1)),
    peer: {
      down: () => last().eof(),
      refuse: () => last().reply(403),
      capture() {
        const old = last();
        return () => old.push(frame(99));
      },
      get starts() {
        return requests.length;
      },
      get active() {
        return requests.filter((r) => !r.signal.aborted || (r.reader.reads && !r.reader.releases))
          .length;
      },
      get credentials() {
        return credentials;
      },
      get closes() {
        return requests.filter((r) => r.signal.aborted).length;
      },
    },
  };
};

const bus: Factory = (_, limits) => {
  const input = local({ sample: Number }, limits);
  return {
    source: input.source,
    open() {},
    send: (n) => input.emit("sample", n),
    overflow: () => input.emit("sample", 99, limits.bytes + 1),
  };
};

const borrowed: Factory = (_, limits) => {
  const wire = testSource({ sample: Number }, { owner: "borrowed", policy: { limits } });
  const last = () => wire.at(wire.starts - 1);
  return {
    source: wire.source,
    open: () => last().open(),
    send: (n) => wire.emit("sample", n),
    overflow: () =>
      last()
        .joins.at(-1)!
        .receive(99, limits.bytes + 1),
    peer: {
      down: () => last().down(),
      refuse: () => last().fail("refused"),
      capture() {
        const sink = last().joins.at(-1)!;
        return () => sink.receive(99);
      },
      get starts() {
        return wire.starts;
      },
      get active() {
        let active = wire.starts;
        for (let i = 0; i < wire.starts; i++) active -= wire.at(i).stops;
        return active;
      },
      credentials: 0,
      closes: 0,
    },
  };
};

for (const [name, make] of Object.entries({
  webSocket: socket,
  sse: stream,
  local: bus,
  borrowed,
})) {
  for (const entry of checkAdapter(make)) test(`${name}: ${entry.name}`, entry.run);
}

test("each runner gets a fresh peer and a failure names the source, event and broken rule", async () => {
  let made = 0;
  const broken = checkAdapter((clock, limits): Harness => {
    made++;
    return { ...bus(clock, limits), send() {} };
  });
  expect(made).toBe(0);
  const sharing = broken.find(({ name }) => name.includes("share"))!;
  for (let i = 0; i < 2; i++) {
    const failure: unknown = await sharing.run().catch((cause: unknown) => cause);
    expect(failure).toBeInstanceOf(Error);
    expect(String(failure)).toMatch(/feed\.sample.*listener/);
  }
  expect(made).toBe(2);
});
