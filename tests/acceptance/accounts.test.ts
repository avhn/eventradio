import { expect, test } from "bun:test";
import fc from "fast-check";
import { fakeClock } from "eventradio/testing";
import { login } from "./app.js";
import { ledger } from "./ledger.js";

type Bank = ReturnType<typeof ledger>;
type App = Awaited<ReturnType<typeof login>>;
const faults = ["disconnect", "delay", "repeat", "sleep", "tick", "push"] as const;
type Script = readonly (typeof faults)[number][];

function pair(bank: Bank, seq: number) {
  return { at: { epoch: 3, seq }, state: bank.balance(seq) };
}

function join(app: App, bank: Bank, kind: "snapshot" | "replay") {
  const count = bank.requests.length;
  const socket = app.account.sockets.at(-1)!;
  socket.open();
  expect(socket.sent).toHaveLength(1);
  const text = socket.sent[0];
  const frame: unknown = typeof text === "string" ? JSON.parse(text) : undefined;
  if (!frame || typeof frame !== "object" || !("id" in frame) || typeof frame.id !== "number") {
    throw new Error("account.change: Include a numeric ID in the join message.");
  }
  expect(frame).toMatchObject({ join: "change" });
  expect(bank.requests).toHaveLength(count);
  socket.message(JSON.stringify({ type: "joined", id: frame.id }));
  expect(bank.requests).toHaveLength(count + 1);
  const request = bank.requests[count]!;
  expect(request.kind).toBe(kind);
  if (kind === "replay") expect(request.after).toEqual({ epoch: 3, seq: 41 });
  return request;
}

function current(app: App, bank: Bank, seq: number) {
  expect(app.wallet.value.getSnapshot()).toEqual(pair(bank, seq));
  expect(app.wallet.status.getSnapshot().freshness).toBe("current");
}

function waiting(app: App, bank: Bank, seeded: boolean) {
  expect(app.wallet.value.getSnapshot()).toEqual(seeded ? pair(bank, 41) : undefined);
  const freshness = app.wallet.status.getSnapshot().freshness;
  if (seeded) expect(freshness).toBe("stale");
  else expect(freshness).not.toBe("current");
  expect(app.log.history).toEqual([]);
  expect(app.log.audit).toEqual([]);
  expect(app.log.current).toEqual([]);
}

// All four experiments start with one outstanding response. A dropped attempt can
// still return its old response while the replacement request is in flight.
async function disturb(
  app: App,
  bank: Bank,
  clock: ReturnType<typeof fakeClock>,
  script: Script,
  late: ReturnType<Bank["post"]>,
  alerts: string[],
) {
  const kind = bank.requests.at(-1)!.kind;
  const seeded = kind === "replay";
  const check = () => {
    waiting(app, bank, seeded);
    expect(app.log.alerts).toEqual(alerts);
    expect(app.log.hints).toEqual(alerts);
  };
  const send = () =>
    app.account.sockets.at(-1)!.message(JSON.stringify({ event: "change", data: late }));
  let ticks = app.log.trades.length;
  check();
  for (const action of script) {
    switch (action) {
      case "disconnect": {
        const old = bank.requests.at(-1)!;
        app.account.sockets.at(-1)!.drop();
        check();
        expect(old.signal.aborted).toBe(true);
        clock.advance(10);
        join(app, bank, kind);
        check();
        await old.reply();
        break;
      }
      case "delay":
        clock.advance(17);
        break;
      case "repeat":
        send();
        check();
        send();
        break;
      case "sleep":
        clock.jump(200);
        clock.advance(0);
        break;
      case "tick":
        await app.tick();
        ticks++;
        break;
      case "push":
        for (const id of alerts) app.hint(id);
        break;
    }
    check();
    expect(app.log.depth.at(-1)).toBe(10 + ticks);
    expect(app.log.trades).toHaveLength(ticks);
    expect(app.log.notices).toHaveLength(ticks);
    if (ticks) {
      expect(app.log.trades.at(-1)).toBe((10 + ticks) * 2);
      expect(app.log.notices.at(-1)).toBe(`N${10 + ticks}`);
    }
  }
  return bank.requests.at(-1)!;
}

function finish(app: App, clock: ReturnType<typeof fakeClock>) {
  const { client, account, errors, log } = app;
  expect(app.readers.size).toBe(1);
  expect(app.streams).toHaveLength(1);
  expect(app.trades.sockets).toHaveLength(1);
  expect(app.pushes).toHaveLength(1);
  for (const source of ["book", "market", "notices", "hints"] as const) {
    expect(client.status[source].getSnapshot()).toMatchObject({ phase: "open", ready: 1 });
  }
  expect(client.status.account.getSnapshot().ready).toBe(account.sockets.length);
  const joins = account.sockets.map((s) => s.sent.length);
  expect(joins.every((n) => n === 1)).toBe(true);
  expect(errors.map(({ source, code }) => [source, code])).toEqual(
    account.sockets.slice(1).map(() => ["account", "transport"]),
  );
  const status = app.wallet.status.getSnapshot();
  const timers = clock.pending();
  client.end();
  expect(app.readers.size).toBe(0);
  expect(app.pushes).toHaveLength(0);
  expect(app.streams[0]!.signal.aborted).toBe(true);
  expect(app.wallet.value.getSnapshot()).toBeUndefined();
  expect(clock.pending()).toBe(0);
  return { joins, status, log, errors: errors.map((p) => p.code), timers, draws: clock.draws() };
}

function codes(app: App, source = "account") {
  return app.recorder
    .read()
    .rows.filter((row) => row.source === source)
    .map((row) => row.code);
}

function checkOutageTrace(app: App, script: Script) {
  expect(codes(app, "hints")).toContain("hint");
  const account = app.recorder.read().rows.filter((row) => row.source === "account");
  const down = account.findIndex((row) => row.code === "down");
  expect(down).toBeGreaterThan(-1);
  const reopened = account.findIndex((row, i) => i > down && row.code === "open");
  expect(reopened).toBeGreaterThan(down);
  const changes = account.slice(reopened).filter((row) => row.event === "change");
  const decisions = changes.map((row) => row.code);
  if (script.length) {
    // A disconnect can discard live 43 before the replay that would match it.
    expect(decisions).toContain("replay");
    expect(decisions).toContain("buffer");
    expect(decisions.filter((code) => code === "accept")).toHaveLength(2);
    expect(decisions).toContain("current");
    return;
  }
  expect(decisions).toEqual([
    "join",
    "joined",
    "replay",
    "gap",
    "buffer",
    "accept",
    "duplicate",
    "accept",
    "current",
  ]);
  expect(changes.find((row) => row.code === "gap")?.distance).toBe(2);
}

async function outage(script: Script, traced: boolean) {
  const clock = fakeClock();
  const bank = ledger(100);
  const app = await login(bank, "first", clock, traced);
  await join(app, bank, "snapshot").reply();
  current(app, bank, 41);
  expect(app.log.current.splice(0)).toEqual([pair(bank, 41)]);
  app.account.sockets[0]!.drop();
  waiting(app, bank, true);
  bank.post("D7", 25);
  app.hint("D7");
  app.hint("D7");
  expect(app.log.alerts).toEqual(["D7"]);
  waiting(app, bank, true);
  await app.tick();
  expect(app.log.depth).toEqual([10, 11]);
  expect(app.log.trades).toEqual([22]);
  expect(app.log.notices).toEqual(["N11"]);
  waiting(app, bank, true);
  const receipt = bank.post("R8", 0);
  clock.advance(10);
  join(app, bank, "replay");
  waiting(app, bank, true);
  app.account.sockets[1]!.message(JSON.stringify({ event: "change", data: receipt }));
  const page = await disturb(app, bank, clock, script, receipt, ["D7"]);
  await page.reply();
  current(app, bank, 43);
  expect(app.log.history).toEqual([42, 43]);
  expect(app.log.audit).toEqual(["D7", "R8"]);
  expect(app.log.balances).toEqual([pair(bank, 42), pair(bank, 43)]);
  expect(app.log.current).toEqual([pair(bank, 43)]);
  expect(app.log.alerts).toEqual(["D7"]);
  if (traced) checkOutageTrace(app, script);
  return finish(app, clock);
}

async function switchAccount(script: Script, traced: boolean) {
  const clock = fakeClock();
  const bank = ledger(100);
  const old = await login(bank, "first", clock, traced);
  join(old, bank, "snapshot");
  const deposit = bank.post("D7", 25);
  const pending = await disturb(old, bank, clock, script, deposit, []);
  const message = old.account.sockets.at(-1)!.listeners.get("message")!;
  const push = old.pushes[0]!;
  const first = finish(old, clock);
  expect(pending.signal.aborted).toBe(true);
  const retired = JSON.stringify([old.log, old.errors, old.recorder.read()]);

  const other = ledger(700);
  const app = await login(other, "second", clock, traced);
  const cut = join(app, other, "snapshot");
  const before = app.recorder.read();
  await pending.reply();
  waiting(app, other, false);
  message({ data: JSON.stringify({ event: "change", data: deposit }) });
  push({ audience: "first", id: "D7" });
  app.hint("D7", "first");
  waiting(app, other, false);
  expect(app.recorder.read()).toEqual(before);
  await cut.reply();
  current(app, other, 41);
  clock.jump(60_000);
  clock.advance(0);
  message({ data: JSON.stringify({ event: "change", data: deposit }) });
  expect(JSON.stringify([old.log, old.errors, old.recorder.read()])).toBe(retired);
  expect(old.wallet.value.getSnapshot()).toBeUndefined();
  expect(app.log.current).toEqual([pair(other, 41)]);
  expect(app.log.history).toEqual([]);
  expect(app.log.alerts).toEqual([]);
  expect(app.log.hints).toEqual([]);
  current(app, other, 41);

  // The new user can legitimately have the same operation ID and sequence.
  const own = other.post("D7", 8);
  app.hint(own.id);
  app.account.sockets[0]!.message(JSON.stringify({ event: "change", data: own }));
  current(app, other, 42);
  expect(app.log.history).toEqual([42]);
  expect(app.log.balances).toEqual([pair(other, 42)]);
  expect(app.log.alerts).toEqual(["D7"]);
  if (traced) {
    expect(codes(old)).toContain("snapshot");
    expect(codes(old)).toContain("end");
    expect(codes(app)).toContain("current");
  }
  return [first, finish(app, clock)];
}

async function cold(script: Script, traced: boolean, hinted: boolean) {
  const clock = fakeClock();
  const bank = ledger(100);
  const original = await login(bank, "first", clock, traced);
  await join(original, bank, "snapshot").reply();
  current(original, bank, 41);
  const saved = original.wallet.value.getSnapshot();
  const first = finish(original, clock);
  bank.post("D7", 25);
  const receipt = bank.post("R8", 0);
  bank.expire();
  clock.jump(60_000);
  // The notification owner may have shown D7 while the app was closed.
  const alerts = hinted ? ["D7"] : [];
  const app = await login(bank, "return", clock, traced, saved, [...alerts]);
  join(app, bank, "replay");
  waiting(app, bank, true);
  if (hinted) app.hint("D7");
  const page = await disturb(app, bank, clock, script, receipt, alerts);
  await page.reply();
  waiting(app, bank, true);
  const snapshot = bank.requests.at(-1)!;
  expect(snapshot.kind).toBe("snapshot");
  await snapshot.reply();
  current(app, bank, 43);
  expect(app.log.current).toEqual([pair(bank, 43)]);
  expect(app.log.history).toEqual([]);
  expect(app.log.audit).toEqual([]);
  expect(app.log.alerts).toEqual(alerts);
  if (traced) {
    const events = codes(app);
    expect(events).toContain("replay");
    expect(events).toContain("expired");
    expect(events).toContain("snapshot");
    expect(events).toContain("current");
    expect(events).not.toContain("accept");
  }
  return [first, finish(app, clock)];
}

test("an overdue replay cannot make a balance current before the wake timer runs", async () => {
  const clock = fakeClock();
  const bank = ledger(100);
  const app = await login(bank, "return", clock, false, pair(bank, 41));
  bank.post("D7", 25);
  const page = join(app, bank, "replay");
  clock.jump(60_000);
  await page.reply();
  waiting(app, bank, true);
  expect(page.signal.aborted).toBe(true);
  expect(app.errors.length).toBeGreaterThan(0);
  app.client.end();
  expect(clock.pending()).toBe(0);
});

for (const [name, run] of [
  ["only the account drops, then live 43 beats replay 42 and 43", outage],
  ["late replies and callbacks from the previous login cannot reach the new user", switchAccount],
  ["expired history restores a saved balance without a second alert", (s, t) => cold(s, t, true)],
  ["expired history restores a saved balance even without push", (s, t) => cold(s, t, false)],
] satisfies [string, (script: Script, traced: boolean) => Promise<unknown>][]) {
  test(name, async () => {
    async function compare(script: Script) {
      const plain = await run(script, false);
      expect(await run(script, true)).toEqual(plain);
    }
    await compare([]);
    await fc.assert(
      fc.asyncProperty(fc.array(fc.constantFrom(...faults), { maxLength: 12 }), compare),
      { seed: 2743, numRuns: 40 },
    );
  });
}
