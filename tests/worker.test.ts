import { expect, test } from "bun:test";
import { createClient, keyed, latest } from "eventradio";
import { fromWorker, type WorkerOptions } from "eventradio/worker";
import { setup } from "./helper.js";
import { WorkerPeer } from "./worker-peer.js";

const open = () => new Worker(new URL("./worker-host.ts", import.meta.url).href);

test("a real worker asks the page for each login, including a refresh, and decodes once", async () => {
  const refreshes: boolean[] = [];
  const signals: AbortSignal[] = [];
  const options = setup();
  const result = Promise.withResolvers<number>();
  const market = fromWorker(
    open,
    { quote: keyed(latest(Number)) },
    {
      token({ signal, refresh }) {
        refreshes.push(refresh);
        signals.push(signal);
        return Promise.resolve(refresh ? "7" : "rotate");
      },
      decode: "worker",
    },
  );
  const live = createClient(
    { market },
    {
      ...options,
      onError(problem) {
        options.onError(problem);
        if (problem.code === "transport" && refreshes.length === 1)
          queueMicrotask(() => options.clock.advance(0));
        else result.reject(problem.cause ?? problem.message);
      },
    },
  );
  try {
    const price = live.events.market.quote("NOVA");
    price.on(result.resolve);
    expect(await result.promise).toBe(8);
    expect(refreshes).toEqual([false, true]);
    expect(price.status.getSnapshot().freshness).toBe("current");
  } finally {
    live.end();
  }
  expect(signals.every((signal) => signal.aborted)).toBe(true);
  expect(options.clock.pending()).toBe(0);
});

test("the page decodes by default and transferred binary samples share their original storage", async () => {
  const result = Promise.withResolvers<void>();
  const market = fromWorker(
    open,
    {
      quote: keyed((raw: unknown) => `page:${String(raw)}`),
      frame: (raw: unknown) => raw,
      detached: Number,
    },
    { token: () => "9" },
  );
  const live = createClient(
    { market },
    { onError: (problem) => result.reject(problem.cause ?? problem.message) },
  );
  try {
    const { quote, frame, detached } = live.events.market;
    const data: unknown[] = [];
    quote("NOVA").on(() => {});
    frame.on((value) => data.push(value));
    detached.on(() => result.resolve());
    await result.promise;
    expect(quote("NOVA").value.getSnapshot()).toBe("page:9");
    expect(data).toHaveLength(2);
    expect(data[1]).toEqual(new Uint8Array([11, 12]));
    expect(data[0]).toBe((data[1] as Uint8Array).buffer);
    expect(detached.value.getSnapshot()).toBe(0);
  } finally {
    live.end();
  }
});

test("a short view leaves the rest of its buffer in the worker", async () => {
  const result = Promise.withResolvers<number>();
  const market = fromWorker(
    open,
    { frame: (raw: unknown) => raw, detached: Number },
    { token: () => "partial" },
  );
  const live = createClient({ market }, { onError: result.reject });
  try {
    const { frame, detached } = live.events.market;
    frame.on(() => {});
    detached.on(result.resolve);
    expect(await result.promise).toBe(2);
    expect(frame.value.getSnapshot()).toEqual(new Uint8Array([11]));
  } finally {
    live.end();
  }
});

test("a failed check in the worker reports the original cause on only that channel", async () => {
  const options = setup();
  const result = Promise.withResolvers<void>();
  const market = fromWorker(
    open,
    { quote: keyed(latest(Number)) },
    { token: () => "4", decode: "worker" },
  );
  const live = createClient(
    { market },
    {
      ...options,
      onError(problem) {
        options.onError(problem);
        if (problem.code !== "decode") result.reject(problem.cause ?? problem.message);
      },
    },
  );
  try {
    const { quote } = live.events.market;
    quote("reject").on(() => result.reject(new Error("Unexpected input.")));
    quote("NOVA").on(() => result.resolve());
    await result.promise;
    expect(options.errors).toHaveLength(1);
    expect(options.errors[0]).toMatchObject({ code: "decode", source: "market", event: "quote" });
    expect(String(options.errors[0]!.cause)).toContain("Check the price.");
    expect(quote("reject").status.getSnapshot().freshness).toBe("stale");
    expect(quote("NOVA").value.getSnapshot()).toBe(5);
  } finally {
    live.end();
  }
});

test("unexpected Bun worker exit breaks the connection and names the cause", async () => {
  const options = setup();
  const result = Promise.withResolvers<void>();
  const market = fromWorker(open, { quote: keyed(Number) }, { token: () => "4" });
  const live = createClient(
    { market },
    {
      ...options,
      onError(problem) {
        options.onError(problem);
        result.resolve();
      },
    },
  );
  try {
    live.events.market.quote("exit").on(() => {});
    await result.promise;
    expect(live.status.market.getSnapshot()).toMatchObject({ phase: "waiting", failures: 1 });
    expect(options.errors[0]!.code).toBe("transport");
    expect(String(options.errors[0]!.cause)).toContain("close");
  } finally {
    live.end();
  }
  expect(options.clock.pending()).toBe(0);
});

for (const name of ["missing", "market"] as const) {
  test(`a real worker reports the missing ${name === "market" ? "token provider" : "source"} without retrying`, async () => {
    const options = setup();
    const result = Promise.withResolvers<void>();
    const live = createClient(
      { [name]: fromWorker(open, { quote: keyed(Number) }) },
      {
        ...options,
        onError(problem) {
          options.onError(problem);
          result.resolve();
        },
      },
    );
    try {
      live.events[name]!.quote("NOVA").on(() => {});
      await result.promise;
      expect(options.errors).toHaveLength(1);
      const problem = options.errors[0]!;
      expect(problem).toMatchObject({ source: name, code: "unsupported" });
      expect(problem.message).toContain(name === "market" ? "token function" : "same source name");
      expect(live.status[name]!.getSnapshot().phase).toBe("ended");
      expect(options.clock.pending()).toBe(0);
    } finally {
      live.end();
    }
  });
}

async function simulated(token?: WorkerOptions["token"]) {
  const options = setup();
  const worker = new WorkerPeer();
  const feed = fromWorker(
    worker.open,
    { count: latest(Number) },
    {
      answerTimeoutMs: 30,
      connectTimeoutMs: 50,
      ...(token && { token }),
    },
  );
  const live = createClient({ feed }, options);
  const { count } = live.events.feed;
  count.status.subscribe(() => {});
  expect(worker.sent).toEqual([]);
  count.on(() => {});
  await Promise.resolve();
  return { ...options, worker, live, count };
}

test("an empty worker credential is still text and only the worker decides whether to refuse it", async () => {
  const { worker, live, count, errors, clock } = await simulated(() => "");
  try {
    worker.reply("token");
    await Promise.resolve();
    expect(worker.sent).toContainEqual(["token", ""]);
    worker.reply(["fail", "refused", undefined]);
    expect(live.status.feed.getSnapshot().phase).toBe("refused");
    expect(count.status.getSnapshot().phase).toBe("refused");
    expect(errors.map((problem) => problem.code)).toEqual(["refused"]);
    expect(worker.stops).toBe(1);
    expect(clock.pending()).toBe(0);
  } finally {
    live.end();
  }
});

test("a remote flag cannot bypass a decoder that belongs to the page", async () => {
  const { worker, live, count } = await simulated();
  try {
    worker.reply(["ready", false, 1]);
    worker.reply(["joined", 1]);
    worker.reply(["batch", [[1, "7", 3, 5000, true]]]);
    expect(count.value.getSnapshot()).toBe(7);
  } finally {
    live.end();
  }
});

test("a worker source applies inherited key limits on the page", () => {
  class Options {
    #max = 1;
    get maxKeys() {
      return this.#max;
    }
  }
  const feed = fromWorker(open, { quote: keyed(Number) }, new Options());
  const live = createClient({ feed }, setup());
  const { quote } = live.events.feed;
  quote("red").status.subscribe(() => {});
  expect(() => quote("blue").status.subscribe(() => {})).toThrow(/maxKeys/);
  live.end();
});

test("a worker cannot accept routes before the page sends its opening request", async () => {
  const worker = new WorkerPeer();
  const options = setup();
  const feed = fromWorker(worker.open, { count: Number });
  const live = createClient({ feed }, options);
  try {
    const seen: number[] = [];
    live.events.feed.count.on((value) => seen.push(value));
    worker.reply(["ready", false]);
    worker.reply(["joined", 1]);
    worker.reply(["batch", [[1, 7, 1, 50, false]]]);
    await Promise.resolve();
    expect(seen).toEqual([]);
    expect(options.errors.map((problem) => problem.code)).toEqual(["decode"]);
    expect(worker.stops).toBe(1);
  } finally {
    live.end();
  }
  expect(options.clock.pending()).toBe(0);
});

test("a worker that never starts cannot hold the connection past its opening deadline", async () => {
  const { worker, clock, live, errors } = await simulated();
  clock.advance(50);
  expect(errors.map((e) => e.code)).toEqual(["timeout"]);
  expect(worker.stops).toBe(1);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("a quiet server is healthy but an unanswered worker check cannot be cured by late data", async () => {
  const { worker, clock, live, errors, count } = await simulated();
  worker.reply(["ready", false, 1]);
  worker.reply(["joined", 1]);
  worker.reply(["batch", [[1, "4", 1, 5000, false]]]);
  expect(count.status.getSnapshot().freshness).toBe("current");
  clock.advance(30);
  expect(worker.sent.at(-1)).toBe("ping");
  worker.reply("pong");
  clock.advance(30);
  expect(errors).toHaveLength(0);
  clock.jump(30);
  worker.reply(["batch", [[1, "5", 1, 5000, false]]]);
  expect(count.value.getSnapshot()).toBe(4);
  expect(count.status.getSnapshot().freshness).toBe("stale");
  expect(String(errors[0]?.cause)).toContain("stopped answering");
  expect(worker.stops).toBe(1);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("logout during credential lookup removes worker listeners and never posts a late token", async () => {
  const deferred = Promise.withResolvers<string>();
  let calls = 0;
  const { worker, clock, live, errors } = await simulated(() => {
    calls++;
    return deferred.promise;
  });
  worker.reply("token");
  worker.reply("token");
  expect(calls).toBe(1);
  live.end();
  const messages = worker.sent.length;
  deferred.resolve("previous");
  await deferred.promise;
  worker.dispatchEvent(new Event("error"));
  worker.reply("token");
  expect(worker.sent).toHaveLength(messages);
  expect(worker.stops).toBe(1);
  expect(errors).toEqual([]);
  expect(clock.pending()).toBe(0);
});

test("credentials that settle past the worker deadline stay in the page", async () => {
  const deferred = Promise.withResolvers<string>();
  const { worker, clock, live, errors } = await simulated(() => deferred.promise);
  try {
    worker.reply(["ready", false, 1]);
    worker.reply("token");
    clock.advance(30);
    clock.jump(30);
    deferred.resolve("late");
    await deferred.promise;
    expect(worker.sent).not.toContainEqual(["token", "late"]);
    expect(String(errors[0]?.cause)).toContain("stopped answering");
    expect(worker.stops).toBe(1);
  } finally {
    live.end();
  }
  expect(clock.pending()).toBe(0);
});

test("a worker construction error or unreadable message is a retryable connection loss", async () => {
  const problem = new Error("Cannot load the script.");
  const options = setup();
  const market = fromWorker(
    () => {
      throw problem;
    },
    { price: Number },
  );
  const live = createClient({ market }, options);
  live.events.market.price.on(() => {});
  expect(options.errors[0]).toMatchObject({ code: "transport", cause: problem });
  live.end();
  for (const type of ["messageerror", "error"]) {
    const { worker, live, errors, clock } = await simulated();
    worker.dispatchEvent(new Event(type));
    expect(String(errors[0]?.cause)).toContain(type);
    expect(worker.stops).toBe(1);
    live.end();
    expect(clock.pending()).toBe(0);
  }
});

test("activity between two samples cannot detach their shared storage", async () => {
  const result = Promise.withResolvers<void>();
  const checks = fromWorker(open, { frame: (raw: unknown) => raw });
  const live = createClient({ checks }, { onError: result.reject });
  try {
    const seen: unknown[] = [];
    live.events.checks.frame.on((value) => {
      seen.push(value);
      if (seen.length === 2) result.resolve();
    });
    await result.promise;
    expect(seen[0]).toEqual(new Uint8Array([1, 2, 3]).buffer);
    expect(seen[1]).toBe(seen[0]);
  } finally {
    live.end();
  }
});

test("a second session cannot claim the same worker or answer its token request", async () => {
  const worker = open();
  const options = setup();
  const requests: string[] = [];
  const market = (name: string) =>
    fromWorker(
      () => worker,
      { quote: keyed(Number) },
      {
        token() {
          requests.push(name);
          return "3";
        },
      },
    );
  const first = createClient({ market: market("first") }, options);
  const second = createClient({ market: market("second") }, options);
  const result = Promise.withResolvers<number>();
  try {
    first.events.market.quote("A").on(result.resolve);
    second.events.market.quote("B").on(() => result.reject(new Error("Unexpected delivery.")));
    expect(await result.promise).toBe(3);
    expect(requests).toEqual(["first"]);
    expect(options.errors.map((p) => p.code)).toEqual(["unsupported"]);
    expect(second.status.market.getSnapshot().phase).toBe("ended");
    expect(first.status.market.getSnapshot().phase).toBe("open");
  } finally {
    first.end();
    second.end();
  }
  expect(options.clock.pending()).toBe(0);
});

test("a borrowed worker adapter reopens on the same owner with new upstream tickets", async () => {
  const result = Promise.withResolvers<void>();
  const borrowed = fromWorker(open, { tick: latest(Number) });
  const live = createClient({ borrowed }, { onError: result.reject });
  try {
    const seen: number[] = [];
    const { tick } = live.events.borrowed;
    tick.on((value) => {
      seen.push(value);
      if (seen.length === 2) result.resolve();
    });
    await result.promise;
    expect(seen).toEqual([1, 2]);
    expect(tick.status.getSnapshot()).toMatchObject({ ready: 2, losses: 1, freshness: "current" });
    expect(live.status.borrowed.getSnapshot().failures).toBe(0);
  } finally {
    live.end();
  }
});

test("the worker drains nested receives in order and isolates decoder failures", async () => {
  const result = Promise.withResolvers<void>();
  const options = setup();
  const checks = fromWorker(
    open,
    { nested: Number, promise: Number, invalid: Number, ok: Number },
    { decode: "worker" },
  );
  const live = createClient(
    { checks },
    {
      ...options,
      onError(p) {
        options.onError(p);
        if (p.code !== "decode") result.reject(p);
      },
    },
  );
  try {
    const seen: number[] = [];
    const { nested, promise, invalid, ok } = live.events.checks;
    nested.on((value) => seen.push(value));
    promise.on(() => {});
    invalid.on(() => {});
    ok.on(() => result.resolve());
    await result.promise;
    expect(seen).toEqual([1, 2]);
    expect(options.errors.map((p) => p.event)).toEqual(["promise", "invalid"]);
    expect(options.errors[0]?.message).toContain("Use a synchronous decoder.");
    expect(options.errors[1]?.message).not.toContain("Invalid input.");
    expect(live.status.checks.getSnapshot().phase).toBe("open");
  } finally {
    live.end();
  }
});

for (const [fault, rows] of Object.entries({
  count: [
    [1, 2, 1, 50, false],
    [1, 3, 1, 50, false],
  ],
  bytes: [
    [1, 2, 2, 50, false],
    [1, 3, 2, 50, false],
  ],
  deadline: [
    [1, 2, 1, 50, false],
    [1, 3, 1, NaN, false],
  ],
  ticket: [
    [1, 2, 1, 50, false],
    [0, 3, 1, 50, false],
  ],
  decoded: [
    [1, 2, 1, 50, false],
    [1, 3, 1, 50, 1],
  ],
  shape: [[1, 2, 1, 50, false], []],
  control: [
    [1, 2, 1, 50, false],
    ["joined", 2],
  ],
  missingTicket: [
    [1, 2, 1, 50, false],
    ["commit", new Array<number>(1), "active", undefined],
  ],
  duplicateReady: [
    [1, 2, 1, 50, false],
    ["ready", false],
  ],
  afterDisconnect: [[1, 2, 1, 50, false], ["down"], [1, 3, 1, 50, false]],
  charge: [
    [1, 2, 1, 50, false],
    [1, new Uint8Array(8).subarray(0, 1), 1, 50, false],
  ],
})) {
  test(`no prefix of a malformed worker batch reaches a listener: ${fault}`, async () => {
    const worker = new WorkerPeer();
    const options = setup();
    const feed = fromWorker(
      worker.open,
      { count: Number },
      {
        limits: { count: fault === "count" ? 1 : 2, bytes: 3, ageMs: 50 },
      },
    );
    const live = createClient({ feed }, options);
    try {
      const seen: number[] = [];
      live.events.feed.count.on((value) => seen.push(value));
      await Promise.resolve();
      worker.reply(["ready", false, 1]);
      worker.reply(["joined", 1]);
      worker.reply(["batch", rows]);
      expect(seen).toEqual([]);
      expect(options.errors).toHaveLength(1);
      expect(worker.stops).toBe(1);
    } finally {
      live.end();
    }
    expect(options.clock.pending()).toBe(0);
  });
}

test("a malformed terminal reply cannot turn a lost connection into a permanent refusal", async () => {
  const { worker, live, count, errors, clock } = await simulated();
  try {
    worker.reply(["ready", false]);
    worker.reply(["joined", 1]);
    worker.reply(["batch", [[1, 3, 1, 50, false]]]);
    worker.reply(["fail", "refused", undefined, "extra"]);
    expect(errors.map((problem) => problem.code)).toEqual(["decode"]);
    expect(live.status.feed.getSnapshot().phase).toBe("waiting");
    expect(count.value.getSnapshot()).toBe(3);
  } finally {
    live.end();
  }
  expect(clock.pending()).toBe(0);
});

for (const action of ["stop", "remount", "throw", "logout"] as const) {
  test(`a reentrant stream refusal stays behind its input during ${action}`, async () => {
    const options = setup();
    const worker = new WorkerPeer();
    const feed = fromWorker(worker.open, { count: Number, other: Number });
    const live = createClient({ feed }, options);
    const { count, other } = live.events.feed;
    const seen: number[] = [];
    try {
      const stop = count.on((n) => {
        seen.push(n);
        if (n !== 1) return;
        worker.reply([
          "batch",
          [
            [1, 2, 1, 5000, false],
            ["finish", 1, "Denied."],
          ],
        ]);
        if (action === "throw") throw new Error("A handler failed.");
        if (action === "logout") return live.end();
        stop();
        if (action === "remount") count.on((next) => seen.push(next));
      });
      other.on(() => {});
      await Promise.resolve();
      worker.reply(["ready", false]);
      worker.reply(["joined", 1]);
      worker.reply(["joined", 2]);
      worker.reply(["batch", [[1, 1, 1, 5000, false]]]);
      options.clock.advance(0);
      expect(seen).toEqual(action === "throw" ? [1, 2] : [1]);
      expect(count.status.getSnapshot().phase).toBe(action === "logout" ? "ended" : "refused");
      expect(options.errors.filter((e) => e.code === "refused").map((e) => e.cause)).toEqual(
        action === "logout" ? [] : ["Denied."],
      );
    } finally {
      live.end();
    }
    expect(options.clock.pending()).toBe(0);
  });
}

test("a real worker preserves server errors before decoded partial values and decoder failures", async () => {
  const done = Promise.withResolvers<void>();
  const sequence: unknown[] = [];
  const checks = fromWorker(open, { partial: Number, ok: Number }, { decode: "worker" });
  const live = createClient(
    { checks },
    {
      onError({ code, cause }) {
        if (code !== "decode") done.reject(cause);
        else sequence.push(cause instanceof Error ? cause.message : cause);
      },
    },
  );
  try {
    live.events.checks.partial.on((value) => sequence.push(value));
    live.events.checks.ok.on(() => done.resolve());
    await done.promise;
    expect(sequence).toEqual(["Empty.", "Incomplete.", 4, "Invalid.", "Invalid result."]);
  } finally {
    live.end();
  }
});

test("the page applies an inherited return policy to a worker opening", () => {
  const time = setup();
  let peer: WorkerPeer;
  let wake: () => void = () => {};
  class Options {
    get retryOnReturn() {
      return true;
    }
  }
  const feed = fromWorker(() => (peer = new WorkerPeer()).open(), { count: Number }, new Options());
  const live = createClient(
    { feed },
    {
      ...time,
      lifecycle(controls) {
        wake = controls.wake;
        return () => {};
      },
    },
  );
  live.events.feed.count.on(() => {});
  peer!.reply(["fail", "retry", null]);
  time.clock.advance(125);
  wake();
  peer!.reply(["fail", "retry", null]);
  expect(live.status.feed.getSnapshot().retryAt).toBe(250);
  live.end();
});
