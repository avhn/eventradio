import { QueryClient } from "@tanstack/query-core";
import { expect, test } from "bun:test";
import { createClient, source, type Attempt } from "eventradio";
import { localClock } from "../examples/recipes/local-clock.js";
import { resumeWhenOnline } from "../examples/recipes/network-return.js";
import { readOrderCount } from "../examples/recipes/timed-orders.js";
import { setup } from "./helper.js";

test("the offline pause lifts before the network wake, giving one short retry", () => {
  const time = setup();
  const attempts: Attempt[] = [];
  let report: (online: boolean | null) => void = () => {};
  const lifecycle = resumeWhenOnline((read) => {
    report = read;
    return () => {
      report = () => {};
    };
  });
  const prices = source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start: () => attempts.push(attempt),
        stop() {},
      }),
    },
    { price: Number },
    { retryOnReturn: true, retryMinMs: 1000 },
  );
  const live = createClient({ prices }, { ...time, lifecycle });
  live.events.prices.price.on(() => {});
  const status = live.status.prices.getSnapshot;
  attempts[0]!.fail("retry");
  time.clock.advance(500);
  attempts[1]!.fail("retry");
  live.pause();
  live.resume();
  expect(status().retryAt).toBe(1500);
  report(false);
  report(null);
  time.clock.advance(100);
  expect(status().phase).toBe("paused");
  report(true);
  time.clock.advance(0);
  expect(attempts).toHaveLength(3);
  attempts[2]!.fail("retry");
  expect(status()).toMatchObject({ failures: 3, retryAt: 1100 });
  live.end();
  expect(time.clock.pending()).toBe(0);
});

test("timed reads keep the arrival time, honor a server wait, and stop on refusal", async () => {
  const time = setup();
  const cache = new QueryClient({
    defaultOptions: { queries: { gcTime: Infinity } },
  });
  const calls: ReturnType<typeof Promise.withResolvers<Response>>[] = [];
  const live = readOrderCount(
    cache,
    () => {
      const next = Promise.withResolvers<Response>();
      calls.push(next);
      return next.promise;
    },
    time,
  );
  const key = ["timed-orders", "count"];
  time.clock.advance(100);
  calls[0]!.resolve(new Response(null, { headers: { "X-Open-Orders": "7" } }));
  await calls[0]!.promise;
  time.clock.advance(20);
  await Promise.resolve();
  expect(cache.getQueryData(key)).toEqual({ count: 7, receivedAt: 100 });
  time.clock.advance(5000);
  calls[1]!.resolve(new Response(null, { status: 503, headers: { "Retry-After": "10" } }));
  await calls[1]!.promise;
  await Promise.resolve();
  time.clock.advance(9999);
  expect(calls).toHaveLength(2);
  time.clock.advance(1);
  expect(calls).toHaveLength(3);
  calls[2]!.resolve(new Response(null, { status: 403 }));
  await calls[2]!.promise;
  await Promise.resolve();
  expect(live.status.orders.getSnapshot().phase).toBe("refused");
  time.clock.advance(60000);
  expect(calls).toHaveLength(3);
  live.end();
  cache.clear();
  expect(time.clock.pending()).toBe(0);
});

test("the local clock keeps fractional elapsed time from its starting point", () => {
  let elapsed = 10;
  const clock = localClock(() => elapsed);
  const before = clock.now();
  elapsed += 2.5;
  expect(clock.now() - before).toBe(2.5);
});
