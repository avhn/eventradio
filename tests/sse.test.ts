import { expect, test } from "bun:test";
import { createClient, keyed } from "eventradio";
import { sse, type StreamFetch, type StreamPlan } from "eventradio/sse";
import { retryAfter } from "../src/retry-after.js";
import { setup } from "./helper.js";
import { stream } from "./stream.js";

const url = "https://example.org/alerts";

test("one request covers all wanted names, including a later join, without replay", async () => {
  const { first, live, note, other, log, requests, status, clock, end } = stream();
  await first.reply(200, undefined, "Text/Event-Stream ; charset=utf-8");
  await first.push("event: note\ndata: before\n\n");
  const leave = note.on((text) => log.push(`note:${text}`));
  other.on((n) => log.push(n.toFixed(1)));
  await first.push("event: note\ndata: joined\n\nevent: other\ndata:3\n\n");
  leave();
  clock.advance(100);
  await first.push("event: note\ndata: after\n\ndata: default\n\n");
  expect(log).toEqual(["note:joined", "3.0", "default"]);
  expect(status()).toMatchObject({ ready: 1, phase: "open" });
  expect(requests).toHaveLength(1);
  expect(note.status.getSnapshot().phase).toBe("idle");
  end();
  expect(first.signal.aborted).toBe(true);
  expect(first.reader).toMatchObject({ stops: 1, releases: 1 });
  // @ts-expect-error A stream routes by event name, not key.
  sse(url, { note: keyed(String) });
  // @ts-expect-error A decoder must check unknown input.
  sse(url, { note: (text: string) => text });
  // @ts-expect-error Only configured event names are available.
  void live.events.feed.price;
});

test("decoded text can exceed the delivery limit while the stream stays open", async () => {
  const { first, message, note, log, errors, requests, clock, status, end } = stream();
  note.on((text) => log.push(text));
  await first.reply();
  const limit = "a".repeat(131072);
  await first.push(`data: ${limit}\n\n`);
  expect(log).toEqual([limit]);
  await first.push(`data: ${limit}a\n\nevent: note\ndata: ok\n\n`);
  expect(errors).toMatchObject([{ code: "overflow", event: "message" }]);
  expect(message.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  expect(status().phase).toBe("open");
  clock.advance(125);
  await first.push("data: back\n\n");
  expect(log).toEqual([limit, "ok", "back"]);
  expect(requests).toHaveLength(1);
  end();
});

test("each GET has fresh headers and the shared ID, never caller overrides or an old login's ID", async () => {
  let token = "one";
  const supplied = { aCCePt: "ignored", "last-EVENT-id": "ignored" };
  const { live, feed, first, requests, status, retry, end } = stream({}, () => ({
    url,
    headers: { ...supplied, Authorization: token },
    credentials: "include",
  }));
  expect(first.url).toBe(url);
  expect(first.credentials).toBe("include");
  expect(first.cache).toBe("no-store");
  expect(first.headers).toEqual({ Authorization: "one", Accept: "text/event-stream" });
  await first.reply();
  token = "two";
  await first.push("event: unobserved\nid: 17\ndata: ok\n\n");
  expect(requests).toHaveLength(1);
  await first.eof();
  expect(status().retryAt).toBe(125);
  const next = retry();
  expect(next.headers).toEqual({
    Authorization: "two",
    Accept: "text/event-stream",
    "Last-Event-ID": "17",
  });
  await next.reply();
  live.pause();
  live.resume();
  expect(requests[2]!.headers["Last-Event-ID"]).toBe("17");
  end();
  const second = createClient({ feed }, setup());
  second.events.feed.message.on(() => {});
  expect(requests[3]!.headers).not.toHaveProperty("Last-Event-ID");
  second.end();
});

test("only custom plan headers block redirects by default, not cookies or a resume ID", async () => {
  const { first, retry, end } = stream();
  expect(first.redirect).toBe("follow");
  await first.reply();
  await first.push("id: cursor\n\n");
  await first.eof();
  const second = retry();
  expect(second.redirect).toBe("follow");
  expect(second.headers["Last-Event-ID"]).toBe("cursor");
  await second.reply();
  await second.push("id:\n\n");
  await second.eof();
  expect(retry().redirect).toBe("follow");
  end();

  let plan: StreamPlan = { url, headers: { "X-Api-Key": "example" } };
  const feed = stream({}, () => plan);
  expect(feed.first.redirect).toBe("manual");
  await feed.first.reply(503);
  plan = { url, credentials: "include" };
  const cookies = feed.retry();
  expect(cookies.redirect).toBe("follow");
  await cookies.reply(503);
  plan = { url, credentials: "omit", headers: { Accept: "ignored", "Last-Event-ID": "ignored" } };
  expect(feed.retry().redirect).toBe("follow");
  feed.end();
});

test("a blocked redirect reports the remedy on each attempt and backs off without delivery", async () => {
  const { first, retry, errors, status, end } = stream({}, () => ({
    url,
    headers: { "X-Api-Key": "example" },
  }));
  await first.reply(302);
  expect(status()).toMatchObject({ phase: "waiting", retryAt: 125, ready: 0 });
  const second = retry();
  await second.reply(307);
  expect(status().retryAt).toBe(375);
  expect(errors.map((p) => p.code)).toEqual(["transport", "transport"]);
  for (const problem of errors) {
    expect(String(problem.cause)).toContain("redirect");
    expect(String(problem.cause)).toContain("final URL");
    expect(String(problem.cause)).toContain('redirect: "follow"');
  }
  await retry().reply(301, "60");
  expect(status().retryAt).toBe(60375);
  end();
});

test("a blocked redirect can refresh credentials or refuse, even when the browser hides its status", async () => {
  for (const response of [
    { status: 0, type: "opaqueredirect" },
    ...[301, 302, 303, 307, 308].map((status) => ({ status })),
    { status: 200, redirected: true },
  ]) {
    const codes: number[] = [];
    const { first, status, errors, retry, end } = stream(
      {
        classify(code) {
          codes.push(code);
          return codes.length === 1 ? "refresh" : "refused";
        },
      },
      ({ refresh }) => ({
        url,
        credentials: "include",
        redirect: "error",
        headers: refresh ? { Authorization: "new" } : {},
      }),
    );
    first.response.resolve({
      ...response,
      headers: { get: () => "text/event-stream" },
      body: first.body,
    });
    await first.response.promise;
    expect(status()).toMatchObject({ phase: "waiting", retryAt: 0, ready: 0 });
    expect(first.redirect).toBe("manual");
    expect(first.body.stops).toBe(1);
    expect(first.reader.reads).toBe(0);
    expect(String(errors[0]?.cause)).toContain("redirect");
    const second = retry();
    expect(second.headers.Authorization).toBe("new");
    await second.reply(302);
    expect(codes).toEqual([response.status, 302]);
    expect(status().phase).toBe("refused");
    end();
  }
});

test("trusted redirects are opt-in, including on the next request with a resume ID", async () => {
  const plan: StreamPlan = { url, headers: { Authorization: "example" }, redirect: "follow" };
  const { first, retry, log, end } = stream({}, () => plan);
  expect(first.redirect).toBe("follow");
  first.response.resolve({
    status: 200,
    redirected: true,
    headers: { get: (name) => (name === "content-type" ? "text/event-stream" : null) },
    body: first.body,
  });
  await first.response.promise;
  await first.push("id: 1\ndata: ok\n\n");
  expect(log).toEqual(["ok"]);
  await first.eof();
  expect(retry().redirect).toBe("follow");
  end();
  // @ts-expect-error A plan chooses the policy. Only the fetch implementation sees manual.
  sse((): StreamPlan => ({ url, redirect: "manual" }), { message: String });
});

test("ordinary network failures and non-redirect statuses still retry with private headers", async () => {
  const { first, errors, retry, end } = stream({}, () => ({
    url,
    headers: { Authorization: "example" },
  }));
  const offline = new TypeError("Failed to fetch");
  first.response.reject(offline);
  await first.response.promise.catch(() => {});
  expect(errors[0]?.cause).toBe(offline);
  await retry().reply(304);
  expect(retry().redirect).toBe("manual");
  end();
});

test("a renewable 401 asks the provider to refresh and gets at most one immediate retry", async () => {
  const flags: boolean[] = [];
  const { first, requests, clock, status, end } = stream(
    { classify: (status) => (status === 401 ? "refresh" : "refused") },
    ({ refresh, signal }) => {
      flags.push(refresh);
      return {
        url,
        headers: { Authorization: signal.aborted ? "invalid" : refresh ? "new" : "old" },
      };
    },
  );
  expect(first.credentials).toBe("same-origin");
  await first.reply(401);
  expect(first.signal.aborted).toBe(true);
  expect(first.body.stops).toBe(1);
  expect(status().retryAt).toBe(0);
  clock.advance(0);
  expect(requests[1]!.headers.Authorization).toBe("new");
  await requests[1]!.reply(401);
  expect(status().retryAt).toBe(250);
  clock.advance(250);
  expect(flags).toEqual([false, true, true]);
  await requests[2]!.reply(403);
  expect(status().phase).toBe("refused");
  clock.advance(60000);
  expect(requests).toHaveLength(3);
  end();
});

test("credential refusal never issues a request, but a rejected lookup keeps its cause and retries", async () => {
  const refused = stream({}, () => "refused");
  expect(refused.status().phase).toBe("refused");
  expect(refused.requests).toHaveLength(0);
  refused.end();
  const error = new Error("Unavailable");
  const plan = Promise.withResolvers<StreamPlan>();
  let calls = 0;
  const delayed = stream({}, () => (++calls === 1 ? plan.promise : { url }));
  plan.reject(error);
  await plan.promise.catch(() => {});
  expect(delayed.errors[0]?.cause).toBe(error);
  expect(delayed.retry().url).toBe(url);
  delayed.end();
});

test("a 204 ends the stream without a report or a classification", async () => {
  let calls = 0;
  const { live, first, status, errors, end, clock } = stream({
    classify: () => {
      calls++;
      return "retry";
    },
  });
  await first.reply(204);
  live.pause();
  live.resume();
  expect(status().phase).toBe("ended");
  expect([calls, clock.pending()]).toEqual([0, 0]);
  expect(errors).toEqual([]);
  end();
});

test("Retry-After seconds and dates set one deadline, not the next stream's retry interval", async () => {
  const { first, retry, clock, requests, status, live, end } = stream({
    classify: () => "refresh",
  });
  await first.reply(429, "120");
  expect(status().retryAt).toBe(120000);
  clock.advance(10000);
  live.pause();
  clock.advance(20000);
  live.resume();
  clock.advance(89999);
  expect(requests).toHaveLength(1);
  const second = retry();
  await second.reply(503, "Thu, 01 Jan 1970 00:03:00 GMT");
  expect(status().retryAt).toBe(180000);
  const third = retry();
  await third.reply();
  await third.eof();
  expect(status().retryAt).toBe(180500);
  end();
});

test("a one-time HTTP floor counts from the response and never shortens the retry field", async () => {
  const { first, retry, status, clock, end } = stream();
  await first.reply(200, "3");
  await first.push("retry: 1000\n");
  clock.advance(500);
  await first.eof();
  expect(status().retryAt).toBe(3000);
  await retry().reply(429, "0");
  expect(status().retryAt).toBe(4000);
  await retry().reply(503, "1.5");
  expect(status().retryAt).toBe(5000);
  await retry().reply(503, "-5");
  expect(status().retryAt).toBe(6000);
  await retry().reply(503, "9999999999999999999999");
  expect(status().retryAt).toBe(clock.now() + 86400000);
  end();
});

test("Retry-After caps seconds and HTTP dates at one day from receipt, even across pause", async () => {
  for (const wait of ["9".repeat(400), "Sat, 01 Jan 2000 00:00:00 GMT"]) {
    const { first, status, requests, live, clock, end } = stream();
    clock.advance(100);
    await first.reply(200, wait);
    clock.advance(1000);
    await first.eof();
    live.pause();
    live.resume();
    expect(status().retryAt).toBe(100 + 86400000);
    clock.advance(86400000 - 1001);
    expect(requests).toHaveLength(1);
    clock.advance(1);
    expect(requests).toHaveLength(2);
    end();
  }
});

test("an HTTP date is a whole wait even if the clock counts parts of a millisecond", () => {
  const date = "Thu, 01 Jan 1970 00:01:00 GMT";
  expect(retryAfter(date, 0.5)).toBe(60000);
  expect(retryAfter(date, 59999.5)).toBe(1);
  expect(retryAfter(date, 60000)).toBe(0);
});

test("an invented weekday cannot impose a Retry-After delay", () => {
  expect(retryAfter("Thursomething, 01-Jan-70 00:01:00 GMT", 0)).toBe(0);
  expect(retryAfter("Thursday, 01-Jan-70 00:01:00 GMT", 0)).toBe(60000);
});

test("a two-digit HTTP date uses the full timestamp at the fifty year boundary", () => {
  const now = Date.UTC(2020, 0, 1);
  expect(retryAfter("Wednesday, 01-Jan-70 00:00:00 GMT", now)).toBe(86400000);
  expect(retryAfter("Wednesday, 01-Jan-70 00:00:01 GMT", now)).toBe(0);
});

test("HTTP dates at a leap second wait through the last second of the day", () => {
  const now = Date.UTC(2016, 11, 31, 23, 59, 58);
  for (const date of [
    "Sat, 31 Dec 2016 23:59:60 GMT",
    "Saturday, 31-Dec-16 23:59:60 GMT",
    "Sat Dec 31 23:59:60 2016",
  ])
    expect(retryAfter(date, now)).toBe(2000);
  expect(retryAfter("Sat, 31 Dec 2016 23:58:60 GMT", now - 60000)).toBe(0);
});

test("obsolete HTTP dates also use GMT, and a past date cannot remove local backoff", async () => {
  const { first, retry, status, end } = stream();
  await first.reply(503, "Thursday, 01-Jan-70 00:01:00 GMT");
  expect(status().retryAt).toBe(60000);
  await retry().reply(429, "Thu Jan  1 00:02:00 1970");
  expect(status().retryAt).toBe(120000);
  await retry().reply(429, "Thu, 01 Jan 1970 00:00:05 GMT");
  expect(status().retryAt).toBe(120500);
  end();
});

test("wrong MIME, read failure and fetch failure back off once and dispose each response", async () => {
  const { first, retry, status, errors, end } = stream();
  await first.reply(200, undefined, "text/event-streaming");
  expect(first.body.stops).toBe(1);
  expect(first.reader.reads).toBe(0);
  const second = retry();
  await second.reply();
  const socket = new Error("Connection closed");
  await second.error(socket);
  expect(second.reader.releases).toBe(1);
  const third = retry();
  const network = new Error("Offline");
  third.response.reject(network);
  await third.response.promise.catch(() => {});
  expect(errors.map((problem) => problem.code)).toEqual(["decode", "transport", "transport"]);
  expect(errors.slice(1).map((problem) => problem.cause)).toEqual([socket, network]);
  expect(status()).toMatchObject({ phase: "waiting", failures: 3, ready: 1 });
  end();
});

test("bad IDs cost a loss for every name and the next attempt starts without the cursor", async () => {
  for (const id of [" abc", "abc ", "a\t", "\tab", "a\x01b", "a\x7fb", "ééé", "x".repeat(9000)]) {
    const { first, retry, message, note, log, status, errors, end } = stream({ maxIdBytes: 4 });
    note.on(() => {});
    await first.reply();
    await first.push(`id: éé\n\nid: ${id}\ndata: skip\n\ndata: late\n\n`);
    expect(log).toEqual([]);
    expect(errors.map((p) => p.code)).toEqual(["decode"]);
    for (const channel of [message, note])
      expect(channel.status.getSnapshot()).toMatchObject({ losses: 1, freshness: "stale" });
    expect(status().retryAt).toBe(125);
    expect(retry().headers).not.toHaveProperty("Last-Event-ID");
    end();
  }
});

test("a resume header preserves an interior tab in an ASCII event ID", async () => {
  const { first, retry, end } = stream({ asciiIds: true });
  await first.reply();
  await first.push("id: a\tb\n\n");
  await first.eof();
  expect(retry().headers["Last-Event-ID"]).toBe("a\tb");
  end();
});

test("the ID limit counts UTF-8 bytes and only applies to the committed value", async () => {
  const { first, retry, end } = stream({ maxIdBytes: 4 });
  await first.reply();
  await first.push("id: too long\nid: éé\n\n");
  await first.eof();
  expect(retry().headers["Last-Event-ID"]).toBe("\xc3\xa9\xc3\xa9");
  end();
  const defaultCap = stream();
  await defaultCap.first.reply();
  await defaultCap.first.push(`id:${"x".repeat(1025)}\n\n`);
  expect(defaultCap.errors[0]?.code).toBe("decode");
  defaultCap.end();
});

test("a failing event decoder loses that name but does not roll back the stream ID", async () => {
  const { first, other, message, log, errors, status, retry, end } = stream();
  other.on(() => {});
  await first.reply();
  await first.push("id: 11\nevent: other\ndata: bad number\n\ndata: still here\n\n");
  expect(errors[0]).toMatchObject({ code: "decode", source: "feed", event: "other" });
  expect(status().phase).toBe("open");
  expect(other.status.getSnapshot().losses).toBe(1);
  expect(message.status.getSnapshot().losses).toBe(0);
  expect(log).toEqual(["still here"]);
  await first.eof();
  expect(retry().headers["Last-Event-ID"]).toBe("11");
  end();
});

test("a 431 drops a sent ID before backoff, then another 431 follows normal retry policy", async () => {
  const { first, message, retry, status, requests, errors, end } = stream();
  await first.reply();
  await first.push("id: 27\ndata: current\n\n");
  await first.eof();
  const second = retry();
  expect(second.headers["Last-Event-ID"]).toBe("27");
  await second.reply(431);
  expect(requests).toHaveLength(2);
  expect(message.status.getSnapshot().losses).toBe(2);
  expect(status().retryAt).toBe(375);
  const third = retry();
  expect(third.headers).not.toHaveProperty("Last-Event-ID");
  await third.reply(431);
  expect(status().retryAt).toBe(875);
  expect(errors.map((e) => e.code)).toEqual(["transport", "decode", "transport"]);
  expect(retry().headers).not.toHaveProperty("Last-Event-ID");
  end();
});

test("only nonempty chunks count as activity, including keepalive comments", async () => {
  const { first, clock, status, errors, end } = stream({ silenceMs: 10 });
  await first.reply();
  clock.advance(9);
  await first.push(":ping\n");
  clock.advance(9);
  await first.push("");
  expect(status().phase).toBe("open");
  clock.advance(1);
  expect(errors.map((p) => p.code)).toEqual(["timeout"]);
  end();
});

test("a slow connection watcher cannot extend the age of a received chunk", async () => {
  const { first, live, clock, log, status, errors, retry, end } = stream({
    stableMs: 1,
    limits: { ageMs: 10 },
  });
  await first.reply(503);
  const next = retry();
  await next.reply();
  clock.advance(1);
  expect(status()).toMatchObject({ failures: 1, phase: "open" });
  live.status.feed.subscribe(() => {
    if (status().phase === "open" && !status().failures) clock.jump(10);
  });
  await next.push("id:1\ndata:late\n\n");
  expect(log).toEqual([]);
  expect(errors.map((p) => p.code)).toEqual(["transport", "overflow"]);
  expect(retry().headers).not.toHaveProperty("Last-Event-ID");
  end();
});

test("a paused or timed out credential provider cannot start a late GET", async () => {
  for (const pause of [true, false]) {
    const lookup = Promise.withResolvers<StreamPlan>();
    let signal: AbortSignal | undefined;
    const { requests, live, errors, clock, end } = stream({}, (attempt) => {
      signal = attempt.signal;
      return lookup.promise;
    });
    if (pause) live.pause();
    else clock.advance(10000);
    expect(signal?.aborted).toBe(true);
    lookup.resolve({ url });
    await lookup.promise;
    expect(requests).toHaveLength(0);
    expect(errors.map((p) => p.code)).toEqual(pause ? [] : ["timeout"]);
    end();
  }
});

test("an unusable body stops once and keeps the original reader error", async () => {
  const { first, status, errors, end } = stream();
  const cause = new TypeError("This body is locked.");
  first.body.getReader = () => {
    throw cause;
  };
  await first.reply();
  expect(status().phase).toBe("ended");
  expect(first.body.stops).toBe(1);
  expect(errors.map((problem) => problem.code)).toEqual(["unsupported"]);
  expect(errors[0]?.cause).toBe(cause);
  end();
});

test("a reader acquired during teardown is released without starting a read", async () => {
  const { first, live, errors, end } = stream();
  first.body.getReader = () => {
    live.pause();
    return first.reader;
  };
  first.reader.cancel = () => Promise.reject(new Error("Already cancelled"));
  await first.reply();
  expect(first.reader).toMatchObject({ releases: 1, reads: 0 });
  expect(errors).toEqual([]);
  end();
});

test("a late response is cancelled before classification or reader acquisition", async () => {
  const { live, first, requests, status, errors, end } = stream({ classify: () => "refused" });
  live.pause();
  expect(first.signal.aborted).toBe(true);
  live.resume();
  await requests[1]!.reply();
  await first.reply(403);
  expect(first.body.stops).toBe(1);
  expect(first.reader.reads).toBe(0);
  expect(status().phase).toBe("open");
  expect(errors).toEqual([]);
  end();
});

test("pausing a pending read cancels and unlocks it, even if it answers after resume", async () => {
  const { live, first, requests, log, retry, clock, end } = stream();
  await first.reply();
  await first.push("id: previous\n\ndata: partial");
  live.pause();
  expect(clock.pending()).toBe(0);
  expect(first.reader).toMatchObject({ stops: 1, releases: 1 });
  live.resume();
  const next = requests[1]!;
  await next.reply();
  await next.push("id: new\ndata: accepted\n\n");
  await first.push("\n\nid: stale\ndata: late\n\n");
  await next.eof();
  expect(log).toEqual(["accepted"]);
  expect(retry().headers["Last-Event-ID"]).toBe("new");
  expect(first.reader).toMatchObject({ stops: 1, releases: 1 });
  end();
});

test("ending during ready or the first event stops the same chunk and releases the lock once", async () => {
  for (const ready of [true, false]) {
    const { first, live, message, log, status, clock } = stream();
    if (ready)
      live.status.feed.subscribe(() => {
        if (status().phase === "open") live.end();
      });
    else message.on(live.end);
    await first.reply();
    await first.push("data: first\n\ndata: second\n\n");
    expect(log).toEqual(ready ? [] : ["first"]);
    expect(first.reader).toMatchObject({ stops: 1, releases: 1, reads: ready ? 0 : 1 });
    expect(clock.pending()).toBe(0);
  }
});

test("relative addresses, other schemes, embedded credentials and invalid limits stop before fetch", () => {
  for (const endpoint of ["/news", "not a url", "file:///news", "https://user@example.org/news"]) {
    const { requests, errors, status, end } = stream({}, () => ({ url: endpoint }));
    expect(requests).toHaveLength(0);
    expect(status().phase).toBe("ended");
    expect(errors[0]?.code).toBe("unsupported");
    end();
  }
  for (const options of [
    { maxLineBytes: 0 },
    { maxIdBytes: 1.5 },
    { maxIdBytes: 262145 },
    { maxLineBytes: Infinity },
  ]) {
    const { requests, errors, end } = stream(options);
    expect(requests).toHaveLength(0);
    expect(errors[0]?.code).toBe("unsupported");
    end();
  }
});

test("a missing body stops once and tells the caller which streaming fetch to use", async () => {
  const { first, clock, errors, requests, status, end } = stream();
  first.response.resolve({
    status: 200,
    headers: { get: (name) => (name === "content-type" ? "text/event-stream" : null) },
    body: null,
  });
  await first.response.promise;
  clock.advance(60000);
  expect(status().phase).toBe("ended");
  expect(requests).toHaveLength(1);
  expect(errors[0]).toMatchObject({ source: "feed", code: "unsupported" });
  expect(errors[0]?.message).toContain("expo/fetch");
  end();
});

test("React Native requires an explicit streaming fetch before issuing a GET", async () => {
  const product = Object.getOwnPropertyDescriptor(navigator, "product");
  const original = Object.getOwnPropertyDescriptor(globalThis, "fetch")!;
  let calls = 0;
  const buffering: StreamFetch = () => {
    calls++;
    return new Promise(() => {});
  };
  try {
    Object.defineProperty(navigator, "product", { configurable: true, value: "ReactNative" });
    Object.defineProperty(globalThis, "fetch", { configurable: true, value: buffering });
    const time = setup();
    const live = createClient({ feed: sse(url, { note: String }) }, time);
    live.events.feed.note.on(() => {});
    expect(calls).toBe(0);
    expect(time.errors[0]?.code).toBe("unsupported");
    expect(time.clock.pending()).toBe(0);
    live.end();
    const { first, log, end } = stream();
    await first.reply();
    await first.push("data: Café\n\n");
    expect(log).toEqual(["Café"]);
    end();
  } finally {
    if (product) Object.defineProperty(navigator, "product", product);
    else Reflect.deleteProperty(navigator, "product");
    Object.defineProperty(globalThis, "fetch", original);
  }
});

test("Bun fetch delivers a live event before the local server closes its response", () => {
  const result = Bun.spawnSync([process.execPath, `${import.meta.dir}/stream-server.ts`], {
    timeout: 4000,
  });
  expect(result.success, result.stderr.toString()).toBe(true);
  expect(result.stdout.toString().trim()).toBe("text/event-stream");
});

test("ASCII-only headers reject a non-ASCII ID once and resume without the cursor", async () => {
  const { first, retry, status, errors, message, end } = stream({ asciiIds: true });
  await first.reply();
  await first.push("id: ok\n\nid: été\ndata: hello\n\n");
  expect(errors.map((p) => p.code)).toEqual(["decode"]);
  expect(message.status.getSnapshot()).toMatchObject({ losses: 1, freshness: "stale" });
  expect(status().retryAt).toBe(125);
  const next = retry();
  expect(next.headers).not.toHaveProperty("Last-Event-ID");
  await next.reply(204);
  expect(status().phase).toBe("ended");
  end();
});

test("a partial block keeps its first byte's deadline through decoding", async () => {
  const { first, clock, message, errors, log, end } = stream(
    { limits: { count: 8, bytes: 512, ageMs: 50 } },
    url,
    (raw) => {
      clock.jump(3);
      return String(raw);
    },
  );
  await first.reply();
  await first.push("data: old\n");
  clock.advance(49);
  await first.push("\n");
  expect(log).toEqual([]);
  expect(message.status.getSnapshot().freshness).toBe("stale");
  expect(errors.map((p) => p.code)).toEqual(["overflow"]);
  end();
});

test("a bridge that rejects a UTF-8 header before a response cannot poison later attempts", async () => {
  for (const allowUtf8 of [false, true]) {
    const { first, retry, errors, end } = stream(allowUtf8 ? { asciiIds: false } : {});
    await first.reply();
    await first.push("id: é\n\n");
    await first.eof();
    const second = retry();
    expect(second.headers["Last-Event-ID"]).toBe("\xc3\xa9");
    const cause = new TypeError("Header rejected before sending the GET.");
    second.response.reject(cause);
    await second.response.promise.catch(() => {});
    expect(errors.at(-1)?.cause).toBe(cause);
    expect(retry().headers["Last-Event-ID"]).toBe(allowUtf8 ? "\xc3\xa9" : undefined);
    end();
  }
});
