// Run separately with bun run soak. Measure retained JavaScript heap, not process RSS.
import { heapSize } from "bun:jsc";
import { equal, ok } from "node:assert/strict";
import { createClient, keyed, sampled, source, type Attempt, type Sink } from "eventradio";
import { local } from "eventradio/local";
import { fakeClock } from "eventradio/testing";

const start = performance.now();
const margin = 512 * 1024;

function deadline() {
  ok(performance.now() - start < 60_000, "The soak exceeded its 60-second budget.");
}

async function collect() {
  // Leave the job that allocated or dereferenced the targets before collecting them.
  await Bun.sleep(0);
  Bun.gc(true);
  return heapSize();
}

function checkHeap(label: string, samples: readonly number[]) {
  const growth = Math.max(...samples) - samples[0]!;
  console.log(`${label}: ${samples.join(", ")} bytes after GC; peak growth ${growth} bytes.`);
  // Leave room for JIT and runtime bookkeeping after warmup. At the million-event scale
  // this allows under one retained byte per event; at 10,000 keys, about 52 bytes per key.
  ok(growth <= margin, `${label}: retained heap grew by more than ${margin} bytes.`);
}

function login(clock: ReturnType<typeof fakeClock>) {
  const routes = new Map<string, Sink>();
  let current: Attempt | undefined;
  let starts = 0;
  const feed = source(
    {
      owner: "owned",
      create: () => (attempt) => ({
        start() {
          current = attempt;
          starts++;
          attempt.ready((sink) => {
            const key = sink.key!;
            ok(!routes.has(key), "A key joined twice.");
            routes.set(key, sink);
            sink.joined();
            return () => {
              equal(routes.get(key), sink);
              routes.delete(key);
            };
          });
        },
        stop() {
          equal(routes.size, 0);
          current = undefined;
        },
      }),
    },
    { quote: keyed(Number) },
    { keepMs: 0, maxKeys: 1001 },
  );
  let reconnectReports = 0;
  let unexpected: string | undefined;
  const client = createClient(
    { feed },
    {
      clock,
      onError(problem) {
        if (
          problem.source === "feed" &&
          problem.code === "transport" &&
          problem.cause === undefined
        )
          reconnectReports++;
        else unexpected ??= problem.message;
      },
    },
  );
  return {
    client,
    routes,
    checkReports(this: void) {
      // Reports cannot throw through the library. Check them after the workload.
      equal(unexpected, undefined);
    },
    reconnect(this: void) {
      const before = starts;
      const reports = reconnectReports;
      current!.fail("retry");
      equal(reconnectReports, reports + 1);
      equal(routes.size, 0);
      const retryAt = client.status.feed.getSnapshot().retryAt;
      ok(retryAt !== null);
      clock.advance(retryAt - clock.now());
      equal(starts, before + 1);
    },
  };
}

function deliverLogin(clock: ReturnType<typeof fakeClock>, count: number) {
  const { client, routes, reconnect, checkReports } = login(clock);
  const channel = client.events.feed.quote("active");
  let received = 0;
  let ordered = true;
  let churned = 0;
  channel.on((value) => {
    if (value !== received++) ordered = false;
  });
  const retired = routes.get("active")!;
  const send = (index: number) => {
    routes.get("active")!.receive(index);
  };
  try {
    for (let index = 0; index < count; index++) {
      const offset = index % 1000;
      if (offset === 0) {
        const stop = channel.on(() => churned++);
        send(index);
        stop();
      } else {
        if (offset === 250) {
          const previous = routes.get("active")!;
          reconnect();
          previous.receive(-1);
        }
        if (offset === 750) {
          const previous = routes.get("active")!;
          client.pause();
          equal(routes.size, 0);
          previous.receive(-1);
          client.resume();
          equal(routes.size, 1);
        }
        send(index);
      }
    }
    equal(channel.value.getSnapshot(), count - 1);
  } finally {
    client.end();
  }
  retired.receive(-1);
  equal(received, count);
  equal(ordered, true);
  equal(churned, count / 1000);
  equal(channel.value.getSnapshot(), undefined);
  equal(routes.size, 0);
  equal(clock.pending(), 0);
  checkReports();
}

async function eventsAndLogins() {
  const clock = fakeClock();
  for (let warmup = 0; warmup < 10; warmup++) deliverLogin(clock, 10_000);
  const samples = [await collect()];
  for (let account = 1; account <= 100; account++) {
    deliverLogin(clock, 10_000);
    if (account % 20 === 0) {
      deadline();
      samples.push(await collect());
    }
  }
  checkHeap("1,000,000 events across 100 logins (every 20 logins)", samples);
}

function keyWave(session: ReturnType<typeof login>, prefix: string) {
  const stops = Array.from({ length: 1000 }, (_, row) =>
    session.client.events.feed.quote(`${prefix}-${row}`).on(() => {}),
  );
  equal(session.routes.size, 1001);
  for (const stop of stops) stop();
}

async function keys() {
  const clock = fakeClock();
  const session = login(clock);
  session.client.events.feed.quote("anchor").on(() => {});
  const samples: number[] = [];
  try {
    for (let wave = 0; wave <= 10; wave++) {
      keyWave(session, String(wave));
      clock.advance(0);
      equal(session.routes.size, 1);
      if (wave % 2 === 0) {
        deadline();
        samples.push(await collect());
      }
    }
  } finally {
    session.client.end();
  }
  equal(session.routes.size, 0);
  session.checkReports();
  equal(clock.pending(), 0);
  checkHeap("10,000 keyed subscriptions (every 2,000 released keys)", samples);
}

function sessionProbe(keep: "nothing" | "client" | "channel" | "stop") {
  const clock = fakeClock();
  const input = local({ quote: (value: unknown) => ({ price: Number(value) }) });
  const client = createClient({ input: input.source }, { clock });
  const channel = client.events.input.quote;
  const display = sampled(channel, 20);
  const finalized = new Set<string>();
  const registry = new FinalizationRegistry<string>((name) => finalized.add(name));
  const refs = new Map<string, WeakRef<object>>();
  function track<T extends object>(name: string, value: T): T {
    registry.register(value, name);
    refs.set(name, new WeakRef(value));
    return value;
  }
  function listener(name: string) {
    // Each registration has an identity that cannot be shared with the others.
    return track(name, () => name);
  }
  if (keep !== "client") track("client", client);
  const stop = channel.on(listener("event listener"), { onError: listener("local reporter") });
  channel.value.subscribe(listener("value listener"));
  channel.status.subscribe(listener("channel status listener"));
  client.status.input.subscribe(listener("source status listener"));
  display.subscribe(listener("sampled listener"));
  input.raw("quote", 1);
  track("sampled value", display.getSnapshot()!);
  input.raw("quote", 2);
  track("latest value", channel.value.getSnapshot()!);
  equal(display.getSnapshot()!.price, 1);
  equal(clock.pending(), 1);
  client.end();
  equal(clock.pending(), 0);
  equal(channel.value.getSnapshot(), undefined);
  equal(display.getSnapshot(), undefined);
  const retained =
    keep === "client" ? client : keep === "channel" ? channel : keep === "stop" ? stop : undefined;
  return { retained, finalized, registry, refs };
}

async function collectSessions() {
  const modes = ["nothing", "client", "channel", "stop"] as const;
  const probes = modes.map(sessionProbe);
  for (let retry = 0; retry < 80; retry++) {
    await collect();
    await Bun.sleep(10);
    if (probes.every(({ refs, finalized }) => refs.size === finalized.size)) break;
  }
  for (const [index, probe] of probes.entries()) {
    const mode = modes[index];
    for (const [name, ref] of probe.refs) {
      equal(ref.deref(), undefined, `Keeping ${mode}: ${name} is still reachable.`);
      ok(probe.finalized.has(name), `Keeping ${mode}: ${name} did not finalize.`);
    }
    // Use each retained object after collecting, and keep the registry alive for the callbacks.
    if (typeof probe.retained === "function") probe.retained();
    else if (probe.retained) {
      const scope = "scope" in probe.retained ? probe.retained.scope : probe.retained;
      equal(scope.signal.aborted, true);
    }
    console.log(`Keeping ${mode}: ${probe.finalized.size} targets collected and finalized.`);
  }
}

await eventsAndLogins();
await keys();
await collectSessions();
deadline();
console.log(`Heap soak completed in ${((performance.now() - start) / 1000).toFixed(2)} seconds.`);

// Pass the step count after --faults for a longer run with the same seed.
const flag = Bun.argv.indexOf("--faults");
const steps = flag < 0 ? 10_000 : Number(Bun.argv[flag + 1]);
ok(Number.isSafeInteger(steps) && steps > 0, "Soak: Give --faults a positive step count.");
const { faultRun } = await import("../tests/acceptance/fault-run.js");
console.log(`Faults over ${steps} steps:`, await faultRun(17, steps));
