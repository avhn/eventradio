import { expect, test } from "bun:test";
import { createClient, latest, type Lifecycle } from "eventradio";
import { poll, type Answer, type PollOptions, type PollRequest } from "eventradio/poll";
import { setup } from "./helper.js";

type Reply = Answer<"count" | "note">;

for (const phase of ["decode", "publish"]) {
  test(`a held poll compares only committed inputs after a stop during ${phase}`, async () => {
    const time = setup();
    const cursors: (string | undefined)[] = [];
    const seen: number[] = [];
    let replace: (() => void) | undefined;
    const feed = poll(
      ({ cursor }) => {
        cursors.push(cursor);
        return { nextMs: 10, cursor: "done", change: { event: "count", raw: 7 } };
      },
      {
        count: latest((raw) => {
          if (phase === "decode") replace?.();
          return Number(raw);
        }),
      },
      { equal: Object.is },
    );
    const live = createClient({ feed }, time);
    const { count } = live.events.feed;
    const stop = count.on((n) => {
      seen.push(n);
      if (phase === "publish") replace?.();
    });
    replace = () => {
      replace = undefined;
      stop();
      count.on((n) => seen.push(n));
    };
    await Promise.resolve();
    expect(count.status.getSnapshot().losses).toBe(phase === "decode" ? 1 : 0);
    expect(seen).toEqual(phase === "decode" ? [] : [7]);
    time.clock.advance(10);
    await Promise.resolve();
    time.clock.advance(10);
    expect(cursors).toEqual([undefined, undefined, "done"]);
    expect(seen).toEqual([7]);
    expect(count.value.getSnapshot()).toBe(7);
    live.end();
    expect(time.clock.pending()).toBe(0);
  });
}

function pending(input: PollRequest) {
  const { promise, resolve, reject } = Promise.withResolvers<Reply>();
  return {
    ...input,
    promise,
    async reply(answer: Reply) {
      resolve(answer);
      await promise;
    },
    async break(cause: unknown) {
      reject(cause);
      await promise.catch(() => {});
    },
  };
}

function polling(options: PollOptions = {}, hidden = false) {
  const time = setup();
  const calls: ReturnType<typeof pending>[] = [];
  const decoded: unknown[] = [];
  const feed = poll(
    (input) => {
      const call = pending(input);
      calls.push(call);
      return call.promise;
    },
    {
      count: latest((raw) => {
        decoded.push(raw);
        if (typeof raw !== "number") throw new Error("feed.count: Send a number.");
        return raw;
      }),
      note: String,
    },
    { keepMs: 0, ...options },
  );
  let controls: Parameters<Lifecycle>[0];
  const live = createClient(
    { feed },
    {
      ...time,
      lifecycle(actions) {
        controls = actions;
        if (hidden) actions.pause();
        return () => {};
      },
    },
  );
  const { count, note } = live.events.feed;
  const seen: number[] = [];
  function listen() {
    return count.on((n) => seen.push(n));
  }
  function end() {
    live.end();
    expect(time.clock.pending()).toBe(0);
  }
  return {
    ...time,
    live,
    feed,
    count,
    note,
    seen,
    decoded,
    calls,
    controls: controls!,
    status: live.status.feed.getSnapshot,
    listen,
    end,
  };
}

const change = { event: "count", raw: 4 } as const;

test("polling starts on visible demand, waits from settlement and shares one ready interval", async () => {
  const { count, listen, controls, clock, calls, decoded, seen, status, errors, end } = polling(
    { silenceMs: 10, connectTimeoutMs: 100 },
    true,
  );
  count.status.subscribe(() => {});
  controls.resume();
  expect(calls).toHaveLength(0);
  controls.pause();
  listen();
  listen();
  expect(calls).toHaveLength(0);
  controls.resume();
  const first = calls[0]!;
  expect(first.clock).toBe(clock);
  expect(first.cursor).toBeUndefined();
  expect(status().phase).toBe("connecting");
  clock.advance(75);
  await first.reply({ nextMs: 90000, cursor: '"one"' });
  expect(status()).toMatchObject({ phase: "open", ready: 1 });
  expect(count.status.getSnapshot().freshness).toBe("unknown");
  controls.wake();
  clock.advance(89999);
  expect(calls).toHaveLength(1);
  clock.advance(1);
  const second = calls[1]!;
  expect(second.cursor).toBe('"one"');
  expect(second.signal).not.toBe(first.signal);
  await second.reply({ nextMs: 25, change, cursor: "two" });
  expect(seen).toEqual([4, 4]);
  expect(decoded).toEqual([4]);
  expect(count.status.getSnapshot().freshness).toBe("current");
  clock.advance(25);
  expect(calls[2]!.cursor).toBe("two");
  await calls[2]!.reply({ nextMs: 100, change });
  expect(seen).toEqual([4, 4, 4, 4]);
  expect(status().ready).toBe(1);
  expect(errors).toEqual([]);
  end();
});

test("304 and equal inputs stay quiet per event, but still advance the cursor and cadence", async () => {
  const { calls, note, listen, seen, decoded, clock, errors, end } = polling({ equal: Object.is });
  const notes: string[] = [];
  listen();
  note.on((text) => notes.push(text));
  await calls[0]!.reply({ nextMs: 10, change, cursor: "a" });
  clock.advance(10);
  await calls[1]!.reply({ nextMs: 20, status: 304, change: { event: "count", raw: 9 } });
  clock.advance(20);
  expect(calls[2]!.cursor).toBe("a");
  await calls[2]!.reply({ nextMs: 30, change: { event: "note", raw: 4 } });
  clock.advance(30);
  await calls[3]!.reply({ nextMs: 40, change, cursor: "b" });
  clock.advance(40);
  expect(calls[4]!.cursor).toBe("b");
  await calls[4]!.reply({ nextMs: 50, change: { event: "count", raw: 5 }, cursor: null });
  clock.advance(50);
  expect(calls[5]!.cursor).toBeUndefined();
  expect(decoded).toEqual([4, 5]);
  expect(seen).toEqual([4, 5]);
  expect(notes).toEqual(["4"]);
  expect(errors).toEqual([]);
  end();
});

test("only a conditional answer with change can replace or clear the ETag", async () => {
  const { calls, clock, listen, end } = polling({ conditional: true });
  listen();
  await calls[0]!.reply({ nextMs: 10, change, cursor: "a" });
  for (const status of [200, 304]) {
    for (const cursor of ["b", null]) {
      clock.advance(10);
      const next = calls.at(-1)!;
      expect(next.cursor).toBe("a");
      await next.reply({ nextMs: 10, status, cursor });
    }
  }
  clock.advance(10);
  expect(calls.at(-1)!.cursor).toBe("a");
  await calls.at(-1)!.reply({ nextMs: 10, change, cursor: null });
  clock.advance(10);
  expect(calls.at(-1)!.cursor).toBeUndefined();
  end();
});

test("an interrupted snapshot cannot leave the old ETag on a new value", async () => {
  const { calls, clock, count, listen, end } = polling({ conditional: true, keepMs: 100 });
  const stop = count.on((value) => {
    if (value === 5) {
      stop();
      listen();
    }
  });
  const first = { nextMs: 10, change, cursor: '"four"' };
  await calls[0]!.reply(first);
  clock.advance(10);
  expect(calls[1]!.cursor).toBe(first.cursor);
  await calls[1]!.reply({ nextMs: 10, change: { event: "count", raw: 5 }, cursor: '"five"' });
  expect(count.value.getSnapshot()).toBe(5);
  clock.advance(10);
  const next = calls[2]!;
  await next.reply(next.cursor === first.cursor ? { nextMs: 10, status: 304 } : first);
  expect(count.value.getSnapshot()).toBe(4);
  expect(next.cursor).toBeUndefined();
  expect(count.status.getSnapshot()).toMatchObject({ freshness: "current", losses: 0 });
  end();
});

test("the shared cursor can pass an unwatched name and a rejected listener promise", async () => {
  const { calls, note, count, clock, decoded, errors, end } = polling();
  note.on((): unknown => Promise.reject(new Error("The view closed.")));
  await calls[0]!.reply({
    nextMs: 10,
    cursor: "two",
    change: [{ event: "note", raw: "one" }, change],
  });
  clock.advance(10);
  expect(calls[1]!.cursor).toBe("two");
  expect(errors).toMatchObject([{ code: "listener", event: "note" }]);
  count.on(() => {});
  expect(decoded).toEqual([]);
  expect(count.value.getSnapshot()).toBeUndefined();
  end();
});

test("a list delivers in order across names and compares each change to the last of its kind", async () => {
  const { calls, count, note, clock, decoded, end } = polling({ equal: Object.is });
  const log: (number | string)[] = [];
  count.on((n) => log.push(n));
  note.on((text) => log.push(text));
  await calls[0]!.reply({
    nextMs: 10,
    change: [change, { event: "note", raw: 4 }, change, { event: "count", raw: 5 }],
    cursor: "first",
  });
  expect(log).toEqual([4, "4", 5]);
  expect(decoded).toEqual([4, 5]);
  clock.advance(10);
  expect(calls[1]!.cursor).toBe("first");
  await calls[1]!.reply({ nextMs: 10, change: [], cursor: "second" });
  clock.advance(10);
  expect(calls[2]!.cursor).toBe("second");
  end();
});

test("a listener cannot extend the batch past its checked length", async () => {
  const { calls, count, decoded, end } = polling({ limits: { count: 1 } });
  const changes = [change];
  count.on(() => {
    if (changes.length === 1) changes.push(change);
  });
  await calls[0]!.reply({ nextMs: 10, change: changes });
  expect(decoded).toEqual([4]);
  end();
});

test("a slow listener cannot give the rest of the polling answer a new age budget", async () => {
  const { calls, count, note, clock, errors, end } = polling({ limits: { ageMs: 10 } });
  const notes: string[] = [];
  count.on(() => clock.jump(10));
  note.on((text) => notes.push(text));
  await calls[0]!.reply({
    nextMs: 500,
    change: [change, { event: "note", raw: "late" }],
    cursor: "after",
  });
  expect(notes).toEqual([]);
  expect(errors.map((error) => error.code)).toEqual(["overflow"]);
  clock.advance(490);
  expect(calls[1]!.cursor).toBeUndefined();
  end();
});

test("a pause midway through an answer keeps the old cursor and can repeat its prefix", async () => {
  const { calls, count, controls, clock, seen, end } = polling();
  count.on((n) => {
    seen.push(n);
    if (seen.length === 1) controls.pause();
  });
  await calls[0]!.reply({ nextMs: 10, cursor: "before" });
  clock.advance(10);
  const answer: Reply = {
    nextMs: 10,
    change: [change, { event: "count", raw: 5 }],
    cursor: "after",
  };
  await calls[1]!.reply(answer);
  expect(seen).toEqual([4]);
  controls.resume();
  clock.advance(10);
  expect(calls[2]!.cursor).toBe("before");
  await calls[2]!.reply(answer);
  clock.advance(10);
  expect(calls[3]!.cursor).toBe("after");
  expect(seen).toEqual([4, 4, 5]);
  end();
});

test("a rejected message does not interrupt the list or delay its cursor", async () => {
  const { calls, note, listen, clock, errors, seen, end } = polling();
  const notes: string[] = [];
  listen();
  note.on((text) => notes.push(text));
  await calls[0]!.reply({ nextMs: 10, cursor: "before" });
  clock.advance(10);
  const answer = (raw: unknown): Reply => ({
    nextMs: 125,
    change: [
      { event: "note", raw: "first" },
      { event: "count", raw },
      { event: "note", raw: "last" },
    ],
    cursor: "after",
  });
  await calls[1]!.reply(answer("bad"));
  expect(notes).toEqual(["first", "last"]);
  expect(errors).toMatchObject([{ event: "count", code: "decode" }]);
  clock.advance(125);
  expect(calls[2]!.cursor).toBe("after");
  await calls[2]!.reply(answer(4));
  expect(notes).toEqual(["first", "last", "first", "last"]);
  expect(seen).toEqual([4]);
  clock.advance(125);
  expect(calls[3]!.cursor).toBe("after");
  end();
});

test("another active name keeps its cadence after a rejected input", async () => {
  const { calls, note, listen, clock, seen, end } = polling();
  listen();
  const notes: string[] = [];
  note.on((text) => notes.push(text));
  const answer = (raw: unknown): Reply => ({
    nextMs: 10,
    change: [
      { event: "count", raw },
      { event: "note", raw: "last" },
    ],
    cursor: "after",
  });
  await calls[0]!.reply(answer("bad"));
  clock.advance(10);
  expect(calls).toHaveLength(2);
  expect(notes).toEqual(["last"]);
  expect(calls[1]!.cursor).toBe("after");
  await calls[1]!.reply(answer(4));
  expect(seen).toEqual([4]);
  expect(notes).toEqual(["last", "last"]);
  end();
});

test("leaving after a rejected input does not block the next poll", async () => {
  const { calls, note, listen, clock, end } = polling({ retryMinMs: 20, retryMaxMs: 40 });
  const stop = listen();
  const notes: string[] = [];
  note.on((text) => notes.push(text));
  await calls[0]!.reply({ nextMs: 5, change: [{ event: "count", raw: "bad" }], cursor: "after" });
  stop();
  clock.advance(5);
  expect(calls[1]!.cursor).toBe("after");
  await calls[1]!.reply({
    nextMs: 5,
    change: [change, { event: "note", raw: "last" }],
    cursor: "after",
  });
  expect(notes).toEqual(["last"]);
  clock.advance(5);
  expect(calls[2]!.cursor).toBe("after");
  end();
});

test("a subscription removed midway through a list cannot advance the cursor", async () => {
  const { calls, note, listen, clock, seen, end } = polling();
  const stop = listen();
  note.on(stop);
  await calls[0]!.reply({ nextMs: 10, cursor: "before" });
  clock.advance(10);
  await calls[1]!.reply({
    nextMs: 10,
    change: [{ event: "note", raw: "first" }, change],
    cursor: "after",
  });
  expect(seen).toEqual([]);
  clock.advance(10);
  expect(calls[2]!.cursor).toBe("before");
  end();
});

test("replacing a subscription after its delivery cannot give the new one an ETag", async () => {
  const { calls, count, note, listen, clock, seen, end } = polling({ conditional: true });
  const stop = listen();
  note.on(() => {
    stop();
    listen();
  });
  await calls[0]!.reply({
    nextMs: 10,
    change: [change, { event: "note", raw: "last" }],
    cursor: "after",
  });
  expect(count.value.getSnapshot()).toBeUndefined();
  clock.advance(10);
  expect(calls[1]!.cursor).toBeUndefined();
  await calls[1]!.reply({ nextMs: 10, change });
  expect(seen).toEqual([4, 4]);
  end();
});

test("joining after a skipped change cannot claim that answer's ETag", async () => {
  const { calls, note, listen, clock, seen, end } = polling({ conditional: true });
  note.on(listen);
  await calls[0]!.reply({
    nextMs: 10,
    change: [change, { event: "note", raw: "last" }],
    cursor: "after",
  });
  expect(seen).toEqual([]);
  clock.advance(10);
  expect(calls[1]!.cursor).toBeUndefined();
  await calls[1]!.reply({ nextMs: 10, change });
  expect(seen).toEqual([4]);
  end();
});

test("a listener stopping itself does not put other events into channel backoff", async () => {
  const { calls, count, note, clock, end } = polling();
  const stop = count.on(() => stop());
  note.on(() => {});
  await calls[0]!.reply({ nextMs: 10, change, cursor: "after" });
  clock.advance(10);
  expect(calls).toHaveLength(2);
  expect(calls[1]!.cursor).toBeUndefined();
  end();
});

test("a held listener can stop without hiding the next change from another event", async () => {
  const { calls, count, note, clock, end } = polling({ keepMs: 100 });
  const stop = count.on(() => stop());
  const notes: string[] = [];
  note.on((text) => notes.push(text));
  await calls[0]!.reply({
    nextMs: 10,
    change: [change, { event: "note", raw: "last" }],
    cursor: "after",
  });
  expect(notes).toEqual(["last"]);
  clock.advance(10);
  expect(calls[1]!.cursor).toBeUndefined();
  end();
});

for (const keepMs of [0, 100]) {
  test(`replacing a listener cannot hide later events in a batch (keepMs ${keepMs})`, async () => {
    const { calls, count, note, clock, seen, listen, end } = polling({ keepMs, equal: Object.is });
    const stop = count.on(() => {
      stop();
      listen();
    });
    const notes: string[] = [];
    note.on((text) => notes.push(text));
    const answer: Reply = {
      nextMs: 10,
      cursor: "after",
      change: [change, { event: "count", raw: 5 }, { event: "note", raw: "last" }],
    };
    await calls[0]!.reply(answer);
    expect(seen).toEqual([]);
    expect(notes).toEqual(["last"]);
    clock.advance(10);
    expect(calls[1]!.cursor).toBeUndefined();
    await calls[1]!.reply(answer);
    // A held subscription still has the first committed count.
    expect(seen).toEqual(keepMs ? [5] : [4, 5]);
    expect(notes).toEqual(["last"]);
    clock.advance(10);
    expect(calls[2]!.cursor).toBe("after");
    end();
  });
}

test("a replacement during comparison does not inherit the old raw value or backoff", async () => {
  const { calls, note, listen, clock, seen, end } = polling({
    equal() {
      stop();
      listen();
      return false;
    },
  });
  const stop = listen();
  note.on(() => {});
  await calls[0]!.reply({ nextMs: 10, change });
  clock.advance(10);
  await calls[1]!.reply({ nextMs: 10, change });
  clock.advance(10);
  expect(calls).toHaveLength(3);
  await calls[2]!.reply({ nextMs: 10, change });
  expect(seen).toEqual([4, 4]);
  end();
});

test("a listener returning during comparison cannot receive the interrupted value", async () => {
  const { calls, listen, clock, seen, end } = polling({
    keepMs: 100,
    equal() {
      stop();
      listen();
      return false;
    },
  });
  const stop = listen();
  await calls[0]!.reply({ nextMs: 10, change });
  clock.advance(10);
  await calls[1]!.reply({ nextMs: 10, change: { event: "count", raw: 5 } });
  expect(seen).toEqual([4]);
  end();
});

test("a listener added during the first delivery cannot receive the rest of that answer", async () => {
  const { calls, count, note, clock, end } = polling();
  const notes: string[] = [];
  count.on(() => note.on((text) => notes.push(text)));
  await calls[0]!.reply({
    nextMs: 10,
    change: [change, { event: "note", raw: "early" }],
    cursor: "after",
  });
  expect(notes).toEqual([]);
  clock.advance(10);
  expect(calls[1]!.cursor).toBeUndefined();
  end();
});

test("a malformed later change rejects the answer before opening any channels", async () => {
  const { calls, listen, errors, status, seen, end } = polling();
  listen();
  // @ts-expect-error A JavaScript poller can return an item without raw input.
  await calls[0]!.reply({ nextMs: 10, change: [change, { event: "count" }] });
  expect(status().ready).toBe(0);
  expect(seen).toEqual([]);
  expect(errors).toMatchObject([{ source: "feed", code: "decode" }]);
  end();
});

test("a list larger than the item limit fails before delivery", async () => {
  const { calls, listen, errors, seen, end } = polling({
    limits: { count: 1, bytes: 4096, ageMs: 50 },
  });
  listen();
  await calls[0]!.reply({ nextMs: 10, change: [change, change] });
  expect(seen).toEqual([]);
  expect(errors).toMatchObject([{ source: "feed", code: "overflow" }]);
  end();
});

test("a 429 keeps its full Retry-After through hiding, a network return and resubscription", async () => {
  const { calls, listen, controls, clock, status, errors, end } = polling();
  const stop = listen();
  await calls[0]!.reply({ status: 429, retryAfter: " 120 ", nextMs: 10, change });
  expect(status()).toMatchObject({ phase: "waiting", ready: 0, retryAt: 120000 });
  clock.advance(10000);
  controls.pause();
  expect(clock.pending()).toBe(0);
  clock.advance(20000);
  controls.resume();
  controls.wake();
  stop();
  listen();
  clock.advance(89999);
  expect(calls).toHaveLength(1);
  clock.advance(1);
  await calls[1]!.reply({ failure: "refresh", retryAfter: "Thu, 01 Jan 1970 00:02:05 GMT" });
  expect(status().retryAt).toBe(125000);
  clock.advance(5000);
  expect(calls[2]!.refresh).toBe(true);
  await calls[2]!.reply({ nextMs: 1, retryAfter: "1.5" });
  clock.advance(1);
  expect(calls[3]!.refresh).toBe(false);
  expect(errors.map(({ code }) => code)).toEqual(["transport", "transport"]);
  end();
});

test("the longer of a successful cadence and the server floor survives idle and resume", async () => {
  const { calls, listen, controls, count, clock, status, seen, end } = polling();
  const stop = listen();
  await calls[0]!.reply({ nextMs: 10, change, retryAfter: "30", cursor: "a" });
  clock.advance(29999);
  expect(calls).toHaveLength(1);
  stop();
  expect(clock.pending()).toBe(0);
  listen();
  clock.advance(1);
  expect(calls[1]!.cursor).toBe("a");
  await calls[1]!.reply({ nextMs: 40000, change, retryAfter: "3" });
  controls.pause();
  clock.advance(10000);
  controls.resume();
  controls.wake();
  expect(status().retryAt).toBe(70000);
  clock.advance(29999);
  expect(calls).toHaveLength(2);
  clock.advance(1);
  await calls[2]!.reply({ status: 304, nextMs: 20 });
  expect(status().ready).toBe(3);
  expect(count.status.getSnapshot().freshness).toBe("stale");
  expect(seen).toEqual([4, 4]);
  end();
});

test("a very long Retry-After delays the next poll by exactly one day", async () => {
  const { calls, clock, listen, status, errors, end } = polling();
  listen();
  clock.advance(100);
  await calls[0]!.reply({ nextMs: 10, retryAfter: "9".repeat(100) });
  clock.advance(86400000 - 1);
  expect(calls).toHaveLength(1);
  clock.advance(1);
  expect(calls).toHaveLength(2);
  expect(status().phase).toBe("open");
  expect(errors).toEqual([]);
  end();
});

test("abort cannot free a physical slot until the old promise settles, even across wake and idle", async () => {
  const { listen, calls, controls, clock, seen, errors, end } = polling();
  const stop = listen();
  await calls[0]!.reply({ nextMs: 10, cursor: "safe" });
  clock.advance(10);
  const late = calls[1]!;
  controls.pause();
  expect(late.signal.aborted).toBe(true);
  controls.resume();
  stop();
  const again = listen();
  controls.wake();
  controls.wake();
  clock.advance(60000);
  expect(calls).toHaveLength(2);
  expect(clock.pending()).toBe(0);
  await late.reply({ nextMs: 5000, retryAfter: "120", change, cursor: "old" });
  expect(calls).toHaveLength(3);
  expect(calls[2]!.cursor).toBe("safe");
  again();
  expect(calls[2]!.signal.aborted).toBe(true);
  await calls[2]!.break(new Error("Cancelled."));
  expect(clock.pending()).toBe(0);
  listen();
  end();
  expect(calls[3]!.signal.aborted).toBe(true);
  await calls[3]!.reply({ nextMs: 1, change });
  expect(seen).toEqual([]);
  expect(errors).toEqual([]);
  expect(clock.pending()).toBe(0);
});

test("a late wake starts once with a fresh deadline, and a late answer loses before timers run", async () => {
  const { calls, listen, clock, status, errors, seen, end } = polling({ connectTimeoutMs: 100 });
  listen();
  await calls[0]!.reply({ nextMs: 10 });
  clock.jump(60);
  clock.advance(0);
  expect(calls).toHaveLength(2);
  clock.advance(99);
  expect(calls[1]!.signal.aborted).toBe(false);
  clock.jump(1);
  await calls[1]!.reply({ nextMs: 1, change });
  expect(calls[1]!.signal.aborted).toBe(true);
  expect(seen).toEqual([]);
  expect(status().retryAt).toBe(285);
  clock.advance(125);
  clock.advance(100);
  expect(calls[2]!.signal.aborted).toBe(true);
  clock.advance(60000);
  expect(calls).toHaveLength(3);
  await calls[2]!.reply({ failure: "refused" });
  expect(calls).toHaveLength(4);
  expect(errors.map(({ code }) => code)).toEqual(["timeout", "timeout"]);
  end();
});

test("retiring one membership while another stays open fences its pending answer", async () => {
  const { calls, listen, note, clock, seen, end } = polling();
  const stop = listen();
  note.on(() => {});
  await calls[0]!.reply({ nextMs: 10 });
  clock.advance(10);
  stop();
  listen();
  await calls[1]!.reply({ change, nextMs: 10 });
  expect(seen).toEqual([]);
  clock.advance(10);
  await calls[2]!.reply({ change, nextMs: 10 });
  expect(seen).toEqual([4]);
  end();
});

test("a timer due during the last listener's hold does not start another request", async () => {
  const { calls, listen, clock, end } = polling({ keepMs: 100 });
  const stop = listen();
  await calls[0]!.reply({ nextMs: 10 });
  stop();
  clock.advance(100);
  expect(calls).toHaveLength(1);
  expect(clock.pending()).toBe(0);
  end();
});

test("a first answer during keepMs waits for a listener before polling again", async () => {
  const { calls, listen, clock, status, seen, errors, end } = polling({
    keepMs: 100,
    connectTimeoutMs: 20,
  });
  const stop = listen();
  stop();
  await calls[0]!.reply({ nextMs: 10, change: [change], cursor: "early" });
  clock.advance(50);
  expect(calls).toHaveLength(1);
  expect(errors).toEqual([]);
  listen();
  clock.advance(0);
  expect(calls).toHaveLength(2);
  expect(calls[1]!.cursor).toBeUndefined();
  await calls[1]!.reply({ nextMs: 10, change });
  expect(seen).toEqual([4]);
  expect(status().ready).toBe(1);
  end();
});

test("a reused source keeps its cursor, comparisons and physical slot private to each login", async () => {
  const { feed, listen, calls, clock, end } = polling({ equal: Object.is });
  listen();
  await calls[0]!.reply({ nextMs: 10, cursor: "first", change });
  clock.advance(10);
  end();
  const next = createClient({ feed }, { clock });
  const seen: number[] = [];
  next.events.feed.count.on((n) => seen.push(n));
  expect(calls[2]!.cursor).toBeUndefined();
  await calls[2]!.reply({ nextMs: 10, cursor: "second", change });
  await calls[1]!.reply({ nextMs: 1, cursor: "old", change: { event: "count", raw: 9 } });
  clock.advance(10);
  expect(calls[3]!.cursor).toBe("second");
  expect(seen).toEqual([4]);
  next.end();
  expect(clock.pending()).toBe(0);
});

test("pause in the comparison revokes the answer without losing the next due time", async () => {
  const { calls, listen, controls, clock, seen, end } = polling({
    equal() {
      controls.pause();
      return false;
    },
  });
  listen();
  await calls[0]!.reply({ nextMs: 10, cursor: "safe", change });
  clock.advance(10);
  await calls[1]!.reply({ nextMs: 20, cursor: "late", change });
  expect(clock.pending()).toBe(0);
  controls.resume();
  clock.advance(19);
  expect(calls).toHaveLength(2);
  clock.advance(1);
  expect(calls[2]!.cursor).toBe("safe");
  expect(seen).toEqual([4]);
  end();
});

test("a failed request reports its cause once and waits for core backoff", async () => {
  const { calls, listen, clock, errors, status, end } = polling();
  listen();
  const cause = new Error("Failed to read the response.");
  await calls[0]!.break(cause);
  expect(errors).toHaveLength(1);
  expect(errors[0]).toMatchObject({ source: "feed", code: "transport", cause });
  expect(status().retryAt).toBe(125);
  clock.advance(125);
  await calls[1]!.reply({ nextMs: 1 });
  expect(status().ready).toBe(1);
  end();
});

for (const nextMs of [0, -1, 1.5, Infinity, 2 ** 53]) {
  test(`a delay of ${nextMs} cannot open a link or dispatch a change`, async () => {
    const { calls, listen, status, seen, errors, end } = polling();
    listen();
    await calls[0]!.reply({ nextMs, change });
    expect(status()).toMatchObject({ ready: 0, failures: 1, retryAt: 125 });
    expect(errors.map(({ code }) => code)).toEqual(["decode"]);
    expect(seen).toEqual([]);
    end();
  });
}

test("rejected inputs advance the cursor without becoming the comparison value", async () => {
  const { listen, calls, clock, errors, decoded, end } = polling({ equal: Object.is });
  listen();
  for (const [index, nextMs] of [125, 250].entries()) {
    expect(calls[index]!.cursor).toBe(index ? "bad" : undefined);
    await calls[index]!.reply({ nextMs, change: { event: "count", raw: "bad" }, cursor: "bad" });
    clock.advance(nextMs);
  }
  expect(decoded).toEqual(["bad", "bad"]);
  expect(errors.map(({ code, event }) => [code, event])).toEqual([
    ["decode", "count"],
    ["decode", "count"],
  ]);
  end();
});

test("an explicit byte charge reaches the ordinary channel limit", async () => {
  const { listen, calls, errors, decoded, end } = polling({
    limits: { bytes: 4, count: 2, ageMs: 10 },
  });
  listen();
  await calls[0]!.reply({ nextMs: 10, change: { ...change, bytes: 5 } });
  expect(decoded).toEqual([]);
  expect(errors[0]).toMatchObject({ source: "feed", event: "count", code: "overflow" });
  end();
});

for (const failure of ["refused", "complete"] as const) {
  test(`${failure} stops even across resubscription and wake`, async () => {
    const { listen, calls, controls, clock, status, errors, end } = polling();
    const stop = listen();
    await calls[0]!.reply({ failure });
    controls.pause();
    controls.resume();
    stop();
    listen();
    clock.advance(60000);
    expect(status().phase).toBe(failure === "complete" ? "ended" : "refused");
    expect(errors.map(({ code }) => code)).toEqual(failure === "complete" ? [] : ["refused"]);
    expect(calls).toHaveLength(1);
    end();
  });
}

test("a fractional wall clock still gives the next request its full timeout", async () => {
  const { calls, listen, clock, errors, end } = polling({ connectTimeoutMs: 20 });
  clock.jump(0.5);
  listen();
  await calls[0]!.reply({ nextMs: 10 });
  clock.advance(10);
  expect(errors).toEqual([]);
  expect(calls).toHaveLength(2);
  clock.advance(19.5);
  expect(calls[1]!.signal.aborted).toBeFalse();
  clock.advance(1);
  expect(calls[1]!.signal.aborted).toBeTrue();
  end();
});

test("an overdue cadence starts a single new request with its full timeout", async () => {
  const { calls, listen, clock, controls, errors, end } = polling({ connectTimeoutMs: 20 });
  listen();
  await calls[0]!.reply({ nextMs: 10 });
  clock.jump(8 * 3600000);
  controls.wake();
  clock.advance(19);
  expect(errors).toEqual([]);
  expect(calls).toHaveLength(2);
  clock.advance(1);
  expect(calls[1]!.signal.aborted).toBeTrue();
  end();
});

test("a conditional cursor covers only the events it was delivered to", async () => {
  const { listen, note, calls, clock, end } = polling({ conditional: true });
  listen();
  const both = [change, { event: "note", raw: "hi" }] as const;
  await calls[0]!.reply({ nextMs: 100, change: both, cursor: "a" });
  clock.advance(100);
  expect(calls[1]!.cursor).toBe("a");
  await calls[1]!.reply({ nextMs: 100, status: 304 });
  // Nobody heard the note in that answer. A 304 would hide it from this listener.
  const notes: unknown[] = [];
  note.on((value) => notes.push(value));
  clock.advance(100);
  expect(calls[2]!.cursor).toBeUndefined();
  await calls[2]!.reply({ nextMs: 100, change: both, cursor: "b" });
  expect(notes).toEqual(["hi"]);
  clock.advance(100);
  expect(calls[3]!.cursor).toBe("b");
  end();
});

for (const [name, changes] of [
  ["empty", []],
  ["unwatched", [{ event: "note", raw: "hi" }]],
] as const) {
  test(`a fresh conditional subscription omits the ETag from an ${name} answer`, async () => {
    const { count, listen, calls, clock, end } = polling({ conditional: true, keepMs: 100 });
    const stop = listen();
    await calls[0]!.reply({ nextMs: 200, change, cursor: "first" });
    clock.advance(200);
    expect(calls[1]!.cursor).toBe("first");
    await calls[1]!.reply({ nextMs: 200, change: changes, cursor: "second" });
    stop();
    clock.advance(100);
    expect(count.value.getSnapshot()).toBeUndefined();
    listen();
    clock.advance(100);
    expect(calls[2]!.cursor).toBeUndefined();
    await calls[2]!.reply({ nextMs: 200, change, cursor: "third" });
    expect(count.value.getSnapshot()).toBe(4);
    end();
  });
}

test("a fractional poll deadline expires exactly before the timer runs", async () => {
  const { clock, calls, listen, seen, end, status } = polling({ connectTimeoutMs: 10 });
  clock.jump(0.5);
  listen();
  await calls[0]!.reply({ change, nextMs: 20 });
  clock.advance(20);
  clock.jump(10);
  await calls[1]!.reply({ change, nextMs: 20 });
  expect(seen).toEqual([4]);
  expect(status().phase).toBe("waiting");
  end();
});

test("a return waits for a timed out poll to settle and never interrupts cadence", async () => {
  const { clock, calls, controls, listen, status, end } = polling({
    retryOnReturn: true,
    connectTimeoutMs: 10,
  });
  listen();
  await calls[0]!.reply({ failure: "retry" });
  clock.advance(125);
  controls.wake();
  clock.advance(10);
  expect(status().retryAt).toBeNull();
  clock.advance(125);
  expect(calls).toHaveLength(2);
  await calls[1]!.reply({ nextMs: 1 });
  expect(calls).toHaveLength(3);
  await calls[2]!.reply({ nextMs: 60000 });
  clock.advance(30000);
  controls.wake();
  clock.advance(29999);
  expect(calls).toHaveLength(3);
  clock.advance(1);
  await calls[3]!.reply({ status: 429, retryAfter: "60", nextMs: 1 });
  expect(status().retryAt).toBe(clock.now() + 60000);
  end();
});
