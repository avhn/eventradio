import { expect, test } from "bun:test";
import { createClient, keyed, latest, source, type Online, type Sink } from "eventradio";
import { fakeClock, testSource } from "eventradio/testing";
import { owned, setup } from "./helper.js";

test("the clock orders equal times, repeats samples, cancels once and never undoes nested advancement", () => {
  const clock = fakeClock([0.25, 0.75], 5);
  const log: number[] = [];
  const stop = clock.after(1, () => log.push(0));
  stop();
  stop();
  clock.after(1, () => {
    log.push(1);
    clock.after(0, () => log.push(3));
    clock.advance(10);
  });
  clock.after(1, () => log.push(2));
  clock.advance(1);
  expect(log).toEqual([1, 2, 3]);
  expect(clock.now()).toBe(16);
  clock.after(2, () => log.push(clock.now()));
  clock.jump(5);
  clock.advance(0);
  expect(log.at(-1)).toBe(21);
  expect([clock.random(), clock.random(), clock.random()]).toEqual([0.25, 0.75, 0.75]);
  expect(clock.draws()).toBe(3);
  expect(clock.pending()).toBe(0);
});

test("the opening deadline includes credential lookup and expired attempts cannot become ready", () => {
  const fixture = owned(() => ({ start() {}, stop() {} }), { connectTimeoutMs: 20 });
  const { attempts, clock, status, live, errors } = fixture;
  const old = attempts[0]!;
  clock.jump(20);
  expect(status().phase).toBe("connecting");
  expect(old.live()).toBe(false);
  expect(old.signal.aborted).toBe(true);
  expect(status()).toMatchObject({ phase: "waiting", ready: 0, retryAt: 145, failures: 1 });
  clock.advance(125);
  expect(old.ready(() => () => {}).signal.aborted).toBe(true);
  old.fail("refused");
  attempts[1]!.ready((sink) => {
    sink.joined();
    return () => {};
  });
  expect(status()).toMatchObject({ phase: "open", ready: 1 });
  expect(errors.map((p) => p.code)).toEqual(["timeout"]);
  expect(clock.pending()).toBe(1);
  live.end();
});

test("policy getters govern key admission, release and connection deadlines", () => {
  class Policy {
    get maxKeys() {
      return 1;
    }
    get keepMs() {
      return 0;
    }
    get connectTimeoutMs() {
      return 10;
    }
  }
  const time = setup();
  const feed = testSource({ n: keyed(Number) }, { policy: new Policy() });
  const live = createClient({ feed: feed.source }, time);
  const { n } = live.events.feed;
  const stop = n("A").on(() => {});
  expect(() => n("B").status.subscribe(() => {})).toThrow(/maxKeys/);
  stop();
  expect(feed.at(0).stops).toBe(1);
  n("B").on(() => {});
  time.clock.advance(10);
  expect(live.status.feed.getSnapshot().phase).toBe("waiting");
  live.end();
});

test("a source uses one timer for joins, silence and holds and a busy link only moves the deadline", () => {
  const options = setup();
  const { clock } = options;
  let scheduled = 0;
  const wire = testSource(
    { tick: keyed(Number) },
    { policy: { silenceMs: 100, joinTimeoutMs: 10 }, holdAck: true },
  );
  const live = createClient(
    { wire: wire.source },
    {
      ...options,
      clock: {
        ...clock,
        after(ms, run) {
          scheduled++;
          return clock.after(ms, run);
        },
      },
    },
  );
  const { tick } = live.events.wire;
  const a = tick("A").on(() => {});
  tick("B").on(() => {});
  wire.at(0).open();
  expect(clock.pending()).toBe(1);
  for (const sink of wire.at(0).joins) sink.joined();
  const before = scheduled;
  for (let i = 0; i < 99; i++) {
    clock.advance(1);
    wire.emit("tick", ["A"], i);
  }
  expect(scheduled).toBe(before);
  a();
  expect(clock.pending()).toBe(1);
  clock.advance(99);
  expect(live.status.wire.getSnapshot().phase).toBe("open");
  clock.advance(1);
  expect(live.status.wire.getSnapshot().phase).toBe("waiting");
  expect(options.errors.map((p) => p.code)).toEqual(["timeout"]);
  live.end();
  expect(clock.pending()).toBe(0);
});

test("quiet sources stay open by default, and an explicit deadline survives other traffic", () => {
  let online: Online, route: Sink;
  const { live, status, clock, channel } = owned((a) => ({
    start() {
      online = a.ready((sink) => {
        route = sink;
        sink.joined();
        return () => {};
      });
    },
    stop() {},
  }));
  expect(clock.pending()).toBe(0);
  clock.advance(900000);
  expect(status().phase).toBe("open");
  online!.expect(clock.now() + 100);
  clock.advance(90);
  route!.receive(1);
  online!.beat();
  const current = status();
  clock.jump(10);
  expect(status()).toBe(current);
  route!.receive(2);
  expect(channel.value.getSnapshot()).toBe(1);
  expect(status().phase).toBe("waiting");
  live.end();
});

test("an overdue answer cannot rescue a probe, and a late wake skips the probe entirely", () => {
  let probes = 0,
    online: Online;
  const { live, status, clock, errors } = owned(
    (a) => ({
      start() {
        online = a.ready((sink) => {
          sink.joined();
          return () => {};
        });
      },
      probe() {
        probes++;
      },
      stop() {},
    }),
    { silenceMs: 50, answerTimeoutMs: 10 },
  );
  clock.advance(50);
  expect(probes).toBe(1);
  clock.advance(9);
  online!.beat();
  clock.advance(50);
  expect(probes).toBe(2);
  clock.jump(10);
  online!.beat();
  expect(status().phase).toBe("waiting");
  clock.advance(125);
  clock.jump(60);
  live.resume();
  expect(probes).toBe(2);
  expect(errors.map((p) => p.code)).toEqual(["timeout", "timeout"]);
  live.end();
});

test("a late ACK fails the membership even before the queued timer and never proves the new join", () => {
  const options = setup();
  const wire = testSource({ n: Number }, { holdAck: true, policy: { joinTimeoutMs: 10 } });
  const live = createClient({ wire: wire.source }, options);
  const { n } = live.events.wire;
  n.on(() => {});
  wire.at(0).open();
  const old = wire.at(0).joins[0]!;
  options.clock.jump(10);
  old.joined();
  expect(old.signal.aborted).toBe(true);
  expect(n.status.getSnapshot()).toMatchObject({ losses: 1, ready: 0, freshness: "stale" });
  options.clock.advance(100);
  wire.at(1).open();
  options.clock.advance(25);
  expect(wire.at(1).joins).toHaveLength(1);
  old.joined();
  old.receive(1);
  expect(n.status.getSnapshot().phase).toBe("joining");
  wire.at(1).joins[0]!.joined();
  expect(n.status.getSnapshot().ready).toBe(2);
  expect(options.errors.map((p) => p.code)).toEqual(["timeout"]);
  live.end();
});

test("jitter grows to the cap, and only a stable interval with inbound traffic resets the streak", () => {
  const clock = fakeClock([0, 0.5, 0.999]);
  const wire = testSource(
    { n: Number },
    { policy: { retryMinMs: 10, retryMaxMs: 30, stableMs: 100 } },
  );
  const live = createClient({ wire: wire.source }, { clock, onError() {} });
  live.events.wire.n.on(() => {});
  const read = live.status.wire.getSnapshot;
  for (const [i, delay] of [5, 15, 30, 30].entries()) {
    wire.at(i).open();
    if (i === 2) clock.advance(101);
    wire.at(i).down();
    wire.at(i).fail("retry");
    expect(read().retryAt).toBe(clock.now() + delay);
    clock.advance(delay);
  }
  wire.at(4).open();
  wire.emit("n", 1);
  clock.advance(99);
  expect(read().failures).toBe(4);
  clock.advance(1);
  expect(read().failures).toBe(0);
  expect(clock.draws()).toBe(4);
  expect(read().ready).toBe(5);
  live.end();
});

test("the retry window doubles up to a configured cap longer than 31 doublings", () => {
  const { attempts, clock, status, live } = owned(() => ({ start() {}, stop() {} }), {
    retryMinMs: 1,
    retryMaxMs: 2 ** 32,
  });
  for (let i = 0; i <= 33; i++) {
    attempts[i]!.fail("retry");
    const wait = Math.ceil(2 ** Math.min(i, 32) / 2);
    expect(status().retryAt).toBe(clock.now() + wait);
    clock.advance(wait);
  }
  live.end();
});

test("credentials are read on each attempt and now and refresh share a single immediate retry", () => {
  let revision = 1;
  const reads: number[] = [];
  const { clock, attempts, status, live } = owned((a) => ({
    start() {
      reads.push(a.refresh ? -revision : revision);
    },
    stop() {},
  }));
  revision++;
  expect(reads).toEqual([1]);
  attempts[0]!.fail("now");
  expect(status().retryAt).toBe(0);
  clock.advance(0);
  attempts[1]!.fail("refresh");
  expect(status().retryAt).toBe(250);
  clock.advance(20);
  live.pause();
  clock.advance(100);
  live.resume();
  expect(attempts).toHaveLength(2);
  expect(status().retryAt).toBe(250);
  clock.advance(130);
  expect(reads).toEqual([1, 2, -2]);
  clock.advance(10000);
  expect(attempts[2]?.signal.aborted).toBe(true);
  attempts[2]!.fail("refused");
  clock.advance(500);
  expect(reads.at(-1)).toBe(2);
  attempts[3]!.fail("refused");
  live.pause();
  live.resume();
  clock.advance(60000);
  expect(status().phase).toBe("refused");
  expect(clock.pending()).toBe(0);
  live.end();
});

test("a server floor survives a credential bypass, idle and pause, and zero clears the next floor", () => {
  const { clock, attempts, status, live, stop, channel } = owned(() => ({ start() {}, stop() {} }));
  attempts[0]!.retryAfter(1000);
  attempts[0]!.fail("refresh");
  expect(status().retryAt).toBe(1000);
  stop();
  clock.advance(100);
  expect(clock.pending()).toBe(0);
  channel.on(() => {});
  live.pause();
  clock.advance(500);
  live.resume();
  expect(status().retryAt).toBe(1000);
  clock.advance(399);
  expect(attempts).toHaveLength(1);
  clock.advance(1);
  expect(attempts[1]!.refresh).toBe(true);
  attempts[1]!.retryAfter(0);
  attempts[1]!.fail("retry");
  expect(status().retryAt).toBe(1250);
  live.end();
});

test("a small clock correction keeps the connection, but corrections add up", () => {
  const options = setup();
  const wire = testSource({ p: latest(Number) });
  const live = createClient({ wire: wire.source }, options);
  const { p } = live.events.wire;
  p.on(() => {});
  wire.at(0).open();
  options.clock.advance(5000);
  wire.emit("p", 1);
  for (const n of [2, 3]) {
    options.clock.jump(-500);
    wire.emit("p", n);
    expect(p.value.getSnapshot()).toBe(n);
    expect(p.status.getSnapshot()).toMatchObject({ freshness: "current", losses: 0 });
  }
  options.clock.jump(-1);
  wire.emit("p", 4);
  expect(p.value.getSnapshot()).toBe(3);
  expect(p.status.getSnapshot()).toMatchObject({ freshness: "stale", losses: 1 });
  live.end();
});

test("wall rollback withdraws proof and rebases the remaining cooldown", () => {
  const options = setup();
  const wire = testSource({ p: latest(Number) });
  const live = createClient({ wire: wire.source }, options);
  const { p } = live.events.wire;
  p.on(() => {});
  wire.at(0).open();
  options.clock.advance(1000);
  wire.emit("p", 1);
  options.clock.jump(-3000);
  wire.emit("p", 2);
  expect(p.status.getSnapshot().freshness).toBe("stale");
  expect(p.value.getSnapshot()).toBe(1);
  options.clock.advance(25);
  live.resume();
  options.clock.jump(-5000);
  live.resume();
  expect(live.status.wire.getSnapshot().retryAt).toBe(options.clock.now() + 100);
  options.clock.advance(100);
  expect(wire.starts).toBe(2);
  live.end();
});

test("no-leave releases coalesce at the first boundary and defer new joins until replacement", () => {
  const options = setup();
  const other = testSource({ n: Number });
  const joins: string[] = [];
  let starts = 0,
    stops = 0;
  const feed = source(
    {
      owner: "owned",
      create: () => (a) => ({
        start() {
          starts++;
          a.ready((sink) => {
            joins.push(sink.key!);
            sink.joined();
            sink.receive(1);
            return a.rebuild;
          });
        },
        stop() {
          stops++;
        },
      }),
    },
    { room: keyed(latest(Number)) },
  );
  const live = createClient({ feed, other: other.source }, options);
  live.events.other.n.on(() => {});
  other.at(0).open();
  const { room } = live.events.feed;
  const a = room("A").on(() => {});
  const b = room("B").on(() => {});
  a();
  options.clock.advance(20);
  room("C").on(() => {});
  b();
  options.clock.advance(80);
  const read = live.status.feed.getSnapshot;
  expect(read().phase).toBe("rebuilding");
  room("D").on(() => {});
  options.clock.advance(99);
  expect(joins).toEqual(["A", "B", "C"]);
  options.clock.advance(1);
  expect(joins).toEqual(["A", "B", "C", "C", "D"]);
  expect(read()).toMatchObject({ phase: "open", ready: 2, failures: 0 });
  expect(room("C").status.getSnapshot().losses).toBe(1);
  expect(room("D").status.getSnapshot().losses).toBe(0);
  expect([starts, stops, other.starts]).toEqual([2, 1, 1]);
  expect(options.errors).toEqual([]);
  live.end();
});

test("a stale denial that wakes a planned cutover cannot refuse its replacement", () => {
  const joins: Sink[] = [];
  const { attempts, channel, clock, live, errors } = owned((a) => ({
    start() {
      a.ready((sink) => {
        joins.push(sink);
        sink.joined();
        return () => {};
      });
    },
    stop() {},
  }));
  attempts[0]!.rebuild();
  clock.jump(100);
  joins[0]!.refuse();
  expect(joins).toHaveLength(2);
  expect(channel.status.getSnapshot()).toMatchObject({ phase: "active", ready: 2 });
  expect(errors).toEqual([]);
  live.end();
});

test("a failure cancels a planned rebuild and a source refusal erases every protected value", () => {
  const { attempts, channel, status, clock, live } = owned((a) => ({
    start() {
      a.ready((sink) => {
        sink.joined();
        sink.receive(1);
        return () => {};
      });
    },
    stop() {},
  }));
  attempts[0]!.rebuild();
  attempts[0]!.fail("retry");
  clock.advance(100);
  expect(status().phase).toBe("waiting");
  clock.advance(25);
  expect(channel.value.getSnapshot()).toBe(1);
  attempts[1]!.fail("refused");
  expect(channel.value.getSnapshot()).toBeUndefined();
  expect(channel.status.getSnapshot().phase).toBe("refused");
  live.pause();
  live.resume();
  clock.advance(50000);
  expect(attempts).toHaveLength(2);
  live.end();
});

test("an answer that arrives during a slow probe still loses at its wall deadline", () => {
  const time = setup();
  let sink: Sink;
  const feed = source(
    {
      owner: "owned",
      create: () => (a) => ({
        start() {
          a.ready((s) => {
            sink = s;
            s.joined();
            return () => {};
          });
        },
        probe() {
          time.clock.jump(10);
          sink.receive(2);
        },
        stop() {},
      }),
    },
    { price: latest(Number) },
    { silenceMs: 50, answerTimeoutMs: 10 },
  );
  const live = createClient({ feed }, time);
  const log: number[] = [];
  const { price } = live.events.feed;
  price.on((n) => log.push(n));
  sink!.receive(1);
  time.clock.advance(50);
  const freshness = price.status.getSnapshot().freshness;
  live.end();
  expect({ log, freshness, errors: time.errors.map((p) => p.code) }).toEqual({
    log: [1],
    freshness: "stale",
    errors: ["timeout"],
  });
});

test("answering a probe reinstates an earlier silence deadline", () => {
  let online: Online;
  let probes = 0;
  const { clock, live } = owned(
    (a) => ({
      start() {
        online = a.ready((s) => {
          s.joined();
          return () => {};
        });
      },
      probe() {
        probes++;
      },
      stop() {},
    }),
    { silenceMs: 10, answerTimeoutMs: 100 },
  );
  clock.advance(11);
  expect(probes).toBe(1);
  online!.beat();
  clock.advance(10);
  live.end();
  expect(probes).toBe(2);
});

test("setting the clock back rebases a pending membership retry as well as the source retry", () => {
  const options = setup();
  const { clock } = options;
  clock.jump(3600000);
  const wire = testSource({ n: Number });
  const live = createClient({ feed: wire.source }, options);
  live.events.feed.n.on(() => {});
  wire.at(0).open();
  wire.at(0).joins[0]!.lost();
  live.pause();
  clock.jump(-3600000);
  live.resume();
  wire.at(1).open();
  clock.advance(124);
  expect(wire.at(1).joins).toHaveLength(0);
  clock.advance(1);
  const joined = wire.at(1).joins.length;
  live.end();
  expect(joined).toBe(1);
});

test("stopping one key in backoff frees its slot immediately when there is no connection to hold", () => {
  const time = setup();
  const wire = testSource({ room: keyed(Number) }, { policy: { maxKeys: 2 } });
  const live = createClient({ feed: wire.source }, time);
  const { room } = live.events.feed;
  const first = room("A").on(() => {});
  room("B").on(() => {});
  wire.at(0).open();
  wire.at(0).down();
  expect(wire.at(0).stops).toBe(1);
  first();
  try {
    expect(() => room("C").on(() => {})).not.toThrow();
    time.clock.advance(125);
    wire.at(1).open();
    expect(wire.at(1).joins.map((s) => s.key)).toEqual(["B", "C"]);
  } finally {
    live.end();
  }
});

test("a failed join cannot ask for a rebuild of a connection opened by the error handler", () => {
  const time = setup();
  const wire = testSource({ price: Number }, { holdAck: true });
  const live = createClient(
    { feed: wire.source },
    {
      clock: time.clock,
      onError(problem) {
        if (problem.code !== "loss") return;
        live.pause();
        live.resume();
        wire.at(1).open();
      },
    },
  );
  live.events.feed.price.on(() => {});
  wire.at(0).open();
  wire.at(0).joins[0]!.receive(1);
  expect(wire.starts).toBe(2);
  time.clock.advance(125);
  const result = { starts: wire.starts, joins: wire.at(1).joins.length, stops: wire.at(1).stops };
  live.end();
  expect(result).toEqual({ starts: 2, joins: 1, stops: 0 });
});

test("a server floor delays a planned replacement without reporting an outage", () => {
  const { attempts, clock, status, live } = owned((a) => ({
    start() {
      a.ready((sink) => {
        sink.joined();
        return () => {};
      });
    },
    stop() {},
  }));
  attempts[0]!.retryAfter(1000, "now");
  attempts[0]!.rebuild();
  expect(status().phase).toBe("rebuilding");
  clock.advance(100);
  const phase = status().phase;
  clock.advance(899);
  expect(attempts).toHaveLength(1);
  clock.advance(1);
  expect(attempts).toHaveLength(2);
  expect(status()).toMatchObject({ phase: "open", ready: 2, failures: 0 });
  live.end();
  expect(phase).toBe("rebuilding");
});

test("a slow first join cannot time out the next channel before its join is attempted", () => {
  const time = setup();
  const wire = testSource({ first: Number, second: Number }, { policy: { joinTimeoutMs: 10 } });
  const live = createClient({ feed: wire.source }, time);
  const { first, second } = live.events.feed;
  first.on(() => {});
  second.on(() => {});
  first.status.subscribe(() => {
    if (first.status.getSnapshot().phase === "active") time.clock.jump(10);
  });
  const peer = wire.at(0);
  peer.open();
  const result = {
    joins: peer.joins.map((s) => s.event),
    errors: time.errors.map((p) => [p.event, p.code]),
    second: second.status.getSnapshot().phase,
  };
  live.end();
  expect(result).toEqual({ joins: ["first", "second"], errors: [], second: "active" });
});

for (const start of [0, 0.5]) {
  for (const delta of [-0.25, 0, 0.25, -2000]) {
    test(`fractional deadline at ${start} checks ingress at offset ${delta}`, () => {
      const { attempts, clock, live, status, channel } = owned(() => ({ start() {}, stop() {} }));
      clock.jump(start);
      let sink: Sink | undefined;
      const seen: number[] = [];
      channel.on((n) => seen.push(n));
      const link = attempts[0]!.ready((s) => {
        sink = s;
        s.joined();
        return () => {};
      });
      link.expect(start + 11);
      link.expect(start + 10.25);
      link.expect(start + 10.5);
      expect(status().phase).toBe("open");
      clock.jump(10.5 + delta);
      sink!.receive(1);
      expect(seen).toEqual(delta === -0.25 ? [1] : []);
      live.end();
    });
  }
}
