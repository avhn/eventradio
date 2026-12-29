import { handles, closed, type Host } from "./channel.js";
import { list, probe, reporter, type Run, type Probe } from "./list.js";
import type { Definition, Plan } from "./rules.js";
import { delay, settings, timestamp } from "./time.js";
import type { Adapter, Attempt, Connection, Link, Online, Sink, Stop } from "./types.js";

export const disconnected: Connection = { phase: "idle", failures: 0, ready: 0, retryAt: null };
const ended: Connection = { ...disconnected, phase: "ended" };
// Devices correct their clocks by small steps. Only a larger one leaves the elapsed time unknown.
const slack = 1000;

// Internal capabilities for the built-in transports. A borrowed namespace can have
// an application deadline even though the owner controls the network connection.
export type Gate = Host["gate"] & {
  buffered?: boolean;
  expect(at?: number): void;
  down(cause?: unknown): void;
  held?: Stop | undefined;
  update: Stop;
  name: string;
  report: Host["report"];
  slots: Host["slots"];
  prepare?: Stop | undefined;
  borrow: Stop;
  network?: Stop;
  follow?: (link: Outage) => void;
};
// This is where a connection held elsewhere stands while this source waits for it.
export type Outage = Pick<Connection, "phase" | "retryAt">;

/** Read the binding shared by the attempts of a built-in adapter.
 * @example
 * const name = (attempt: Attempt) => gateOf(attempt).name;
 */
export function gateOf(attempt: Attempt) {
  return (attempt as Attempt & { gate: Gate }).gate;
}

/** Keep a physical request slot until settlement, even if the request ignores abort.
 * @example
 * const start = (attempt: Attempt) => hold(attempt);
 */
export function hold(attempt: Attempt): Stop {
  const gate = gateOf(attempt);
  function release() {
    if (gate.held !== release) return;
    gate.held = undefined;
    if (attempt.signal.aborted) gate.update();
  }
  if (attempt.live()) gate.held = release;
  return release;
}

type Phase = Connection["phase"];
type Failure = Parameters<Attempt["fail"]>[0] | "timeout" | "adapter";
export function entries<T>(map: Readonly<Record<string, T>>): [string, T][] {
  return Reflect.ownKeys(map).map((name) => {
    const field = Object.getOwnPropertyDescriptor(map, name)!;
    if (typeof name !== "string" || !name || !("value" in field))
      throw new TypeError(`Check "${String(name)}". Use a plain value and a nonempty name.`);
    return [name, field.value as T];
  });
}

export function bind(name: string, spec: Definition, run: Run) {
  const adapter = spec["eventradio.v1.adapter"];
  let owned = adapter?.owner === "owned";
  function invalid(event?: string): never {
    throw new TypeError(`${name}${event ? `.${event}` : ""}: Use a compatible source or rule.`);
  }
  if ((!owned && adapter?.owner !== "borrowed") || typeof adapter.create !== "function") invalid();
  const policy = settings(name, spec.policy);
  const { clock } = run;
  const trace = probe(run, name);
  const report = reporter(run, name, trace);
  const watchers = list(run, report);
  const slots: Host["slots"] = new Set();
  const gate: Gate = {
    update,
    name,
    slots,
    report,
    expect(at = clock.now() + policy.connectTimeoutMs) {
      explicit = true;
      if (!timestamp(at) || at <= clock.now()) return fail("timeout");
      deadline = at;
      // A wake that is already earlier will recheck the latest deadline.
      if (at < wakeAt) schedule();
    },
    down(cause) {
      const lost = gate.buffered;
      retire(wanted() ? "offline" : "idle", "down");
      if (lost) report("loss", undefined, cause);
    },
    // A dedicated worker can identify its adapter only after the script starts.
    borrow() {
      if (interval || !owned) return;
      owned = false;
      deadline = Infinity;
      show("offline");
      schedule();
    },
    follow(link) {
      outage = link;
      if (current && !interval) show("offline");
    },
  };
  let factory: ReturnType<Adapter["create"]> | undefined;
  let current: AbortController | undefined,
    interval: AbortController | undefined,
    link: Link | undefined,
    join: ((sink: Sink) => Stop) | undefined,
    snapshot = disconnected,
    outage: Outage = { phase: "offline", retryAt: null };
  let ready = 0,
    failures = 0,
    bypass = true,
    refresh = false;
  let windows = 0,
    extraAt = Infinity,
    extraBypass = false,
    shortRetry = false,
    nextReturn = -Infinity;
  let returnFailure: number | undefined;
  let localAt = -Infinity,
    serverAt = -Infinity,
    minimum = 0;
  let deadline = Infinity,
    stable = Infinity,
    rebuildAt = Infinity;
  let explicit = false,
    probing = false,
    evidence = false;
  let last = -Infinity,
    wakeAt = Infinity,
    cancel: Stop | undefined;
  let checking = false,
    joining = 0,
    retiring = false,
    reconcile = false;

  const running = () => !run.dead && !run.paused;
  const terminal = () => closed[snapshot.phase];
  const retryTime = () => Math.max(Math.min(localAt, extraAt), serverAt);
  function show(phase: Phase, decision?: "attempt" | "open" | "rebuild" | false) {
    let retryAt = phase === "waiting" && !gate.held ? retryTime() : null;
    if (phase === "offline") ({ phase, retryAt } = outage);
    const previous = snapshot.phase;
    if (
      previous !== phase ||
      snapshot.ready !== ready ||
      snapshot.failures !== failures ||
      snapshot.retryAt !== retryAt
    ) {
      snapshot = { phase, ready, failures, retryAt };
      watchers.mark();
    }
    if (previous === "paused" && running()) trace?.("resume");
    if (decision) trace?.(decision);
    if (decision !== false) watchers.flush();
    return previous;
  }
  function wanted(held?: boolean) {
    for (const slot of slots) if (slot.wants(held)) return true;
    return false;
  }
  function schedule(): void {
    if (joining) return;
    let due = Infinity;
    if (running() && !terminal()) {
      // With a link attached, the retry belongs to whoever holds the connection.
      const retryAt = current ? null : snapshot.retryAt;
      due = Math.min(deadline, rebuildAt, retryAt ?? Infinity, stable);
      if (current && extraAt !== Infinity) due = Math.min(due, localAt);
      let settled = failures && evidence && interval && stable === Infinity;
      for (const slot of slots) {
        due = Math.min(due, slot.due(!!join && rebuildAt === Infinity));
        if (
          settled &&
          slot.wants() &&
          !slot.health().joinFailure &&
          slot.health().phase !== "active"
        )
          settled = false;
      }
      if (settled) {
        failures = windows = 0;
        bypass = true;
        show(snapshot.phase);
        return schedule();
      }
    }
    if (due === wakeAt) return;
    cancel?.();
    wakeAt = due;
    cancel = undefined;
    if (due !== Infinity) {
      const stop = clock.after(Math.max(0, due - clock.now()), () => {
        if (stop !== cancel) return;
        wakeAt = Infinity;
        update(false, false, true);
      });
      cancel = stop;
    }
  }
  function check(received?: number) {
    if (running()) {
      const now = (run.now = received ?? clock.now());
      run.swept = false;
      run.guard?.(now);
      // Check every deadline, but avoid rewriting the same timestamp several times per event.
      if (now >= deadline || now < last - slack || (!checking && now >= wakeAt)) {
        update();
        run.now = clock.now();
        run.swept = true;
      } else if (extraAt === Infinity && now !== last) last = Math.max(last, now);
    }
    return running();
  }
  function silence() {
    return (gate.received ?? last) + policy.silenceMs;
  }
  function beat() {
    if (deadline !== Infinity && !explicit) {
      probing = false;
      deadline = silence();
    }
    // Settle the first receipt after it enters the channel gate. A watcher can send another.
    const settle = deadline < wakeAt || (!evidence && failures && stable === Infinity);
    evidence = true;
    return settle ? schedule : undefined;
  }
  function rebuild(serial = ready) {
    if (ready !== serial || !owned || !interval || rebuildAt !== Infinity || !running()) return;
    rebuildAt = clock.now() + policy.keepMs;
    show("rebuilding", "rebuild");
    schedule();
  }
  function cleanup(link?: Link) {
    try {
      link?.stop();
    } catch (cause) {
      report("adapter", undefined, cause);
    }
  }
  function retire(phase: Phase, reason?: Failure | "down") {
    shortRetry = false;
    if (phase !== "waiting" && extraAt !== Infinity) {
      refresh = false;
      extraAt = Infinity;
    }
    const invalid = reason === "overflow" || reason === "decode";
    const old = current,
      online = interval,
      previous = link;
    const lostAll = invalid || gate.buffered;
    gate.buffered = false;
    interval = join = undefined;
    const detach = phase !== "offline";
    if (detach) current = link = undefined;
    delete gate.received;
    delete gate.until;
    delete gate.closing;
    deadline = stable = rebuildAt = Infinity;
    const before = show(phase, false);
    // Abort and leave callbacks may request another attempt before the old link has stopped.
    retiring = true;
    const pending: Stop[] = [];
    const end = terminal();
    for (const slot of slots) {
      if (end) pending.push(slot.retire(end.phase));
      else if (slot.wants())
        pending.push(
          slot.retire(
            "waiting",
            lostAll || (!!online && slot.health().phase !== "waiting"),
            invalid,
          ),
        );
      else if (slot.wants(true)) pending.push(slot.retire("idle"));
    }
    if (phase === "paused" && phase !== before) trace?.("pause");
    if (reason) {
      trace?.("down");
      if (reason === "refresh") trace?.("refresh");
      if (phase === "waiting") trace?.("retry");
    }
    schedule();
    online?.abort();
    if (detach) old?.abort();
    for (const finish of pending) finish();
    if (detach) cleanup(previous);
    watchers.flush();
    retiring = false;
    if (reconcile) {
      reconcile = false;
      update();
    }
  }
  function fail(failure: Failure, detail?: unknown) {
    if (!current || !running()) return;
    const [reason, cause] = gate.closing ?? [failure, detail];
    if (reason === "refused" || reason === "unsupported" || reason === "complete") {
      retire(reason === "refused" ? "refused" : "ended", reason);
      if (reason !== "complete") report(reason, undefined, cause);
      return;
    }
    const now = clock.now();
    const extra = extraAt !== Infinity;
    failures++;
    const credentials = reason === "refresh" || reason === "now";
    // Only ordinary failures advance the plan. Even a credential retry inside
    // the extra opening borrows time from the same window, not the next one.
    if (extra) {
      extraAt = credentials && extraBypass ? now : Infinity;
      extraBypass = false;
    } else {
      returnFailure = run.returning ? now : undefined;
      windows++;
      localAt = now;
      if (!credentials || !bypass) {
        const sample = clock.random();
        localAt += delay(policy, windows, clock, sample);
        if (shortRetry && owned && (reason === "retry" || reason === "timeout")) {
          extraAt = now + delay(policy, 1, clock, sample);
          extraBypass = bypass;
        }
      }
      if (credentials) bypass = false;
    }
    refresh = reason === "refresh";
    if (!extra || minimum) serverAt = Math.max(serverAt, now + minimum);
    retire(wanted() ? "waiting" : "idle", reason);
    report(credentials || reason === "retry" ? "transport" : reason, undefined, cause);
  }
  function open(now: number) {
    if (now >= localAt) extraAt = Infinity;
    const attempt = (current = new AbortController());
    owned = adapter.owner === "owned";
    deadline = owned ? now + policy.connectTimeoutMs : Infinity;
    const live = () => attempt === current && check() && attempt === current;
    const request: Attempt & { gate: Gate; trace: Probe | undefined } = {
      gate,
      trace,
      signal: attempt.signal,
      clock,
      limits: policy.limits,
      refresh,
      live,
      fail(reason, cause) {
        if (live()) fail(reason, cause);
      },
      rebuild() {
        if (live()) rebuild();
      },
      retryAfter(ms, from) {
        if (!live()) return;
        if (ms < 0 || !Number.isSafeInteger(ms)) return fail("decode");
        if (from !== "now") minimum = ms;
        else if (ms || extraAt === Infinity) serverAt = Math.max(serverAt, clock.now() + ms);
      },
      ready(acquire): Online {
        const next = new AbortController();
        const online = () => next === interval && check() && next === interval;
        if (!live() || interval) next.abort();
        else {
          if (extraAt !== Infinity) {
            localAt = now;
            last = Math.max(last, clock.now());
          }
          shortRetry = false;
          extraAt = Infinity;
          interval = next;
          join = acquire;
          gate.buffered = explicit = probing = evidence = false;
          ready++;
          deadline = owned ? silence() : Infinity;
          stable = failures ? last + policy.stableMs : Infinity;
          show("open", "open");
          if (online()) update();
        }
        return {
          signal: next.signal,
          beat() {
            if (online()) beat()?.();
          },
          expect(at) {
            if (owned && online()) gate.expect(at);
          },
          down() {
            if (!online()) return;
            if (owned) fail("retry");
            else gate.down();
          },
        };
      },
    };
    show(snapshot.phase === "rebuilding" ? "rebuilding" : "connecting", "attempt");
    schedule();
    if (!live()) return;
    try {
      factory ??= adapter.create(host.scope);
      if (!live()) return;
      refresh = false;
      const next = factory(request);
      if (!live()) return cleanup(next);
      link = next;
      link.start();
      if (live() && !owned && !interval) show("offline");
    } catch (cause) {
      if (live()) fail("adapter", cause);
    }
  }
  function expire(now: number, timed?: boolean) {
    const delta = now - last;
    if (delta < -slack) {
      last = now;
      nextReturn += delta;
      extraAt += delta;
      localAt += delta;
      serverAt += delta;
      for (const slot of slots) slot.retry += delta;
      if (current) return fail("timeout");
    } else if (!timed || extraAt === Infinity || now >= localAt) {
      // Extra timers must not move the reference point for a later clock correction.
      last = Math.max(last, now);
    }
    if (current && extraAt !== Infinity && now >= localAt) {
      extraAt = Infinity;
      return retire("waiting");
    }
    if (now >= deadline && current) {
      const probe = interval && link?.probe;
      if (!probe || explicit || probing || now >= deadline + policy.answerTimeoutMs)
        return fail(!owned && interval ? "retry" : "timeout");
      probing = true;
      deadline += policy.answerTimeoutMs;
      const old = current;
      try {
        probe();
      } catch (cause) {
        if (old === current) fail("adapter", cause);
      }
    }
  }
  function update(wake?: boolean, network?: boolean, timed?: boolean) {
    if (run.dead) {
      watchers.clear();
      gate.held = undefined;
      factory = undefined;
      retire("ended");
      trace?.("end");
      return;
    }
    if (terminal()) return;
    if (wake) trace?.("wake");
    const now = clock.now();
    // Give one opening a short retry, never a second connector. The wake itself works
    // as it does without the option. Do not save a chance behind a server wait.
    if (network && policy.retryOnReturn && running()) {
      gate.network?.();
      const opening = current ? !interval : !gate.held && returnFailure !== now;
      if (
        owned &&
        failures &&
        opening &&
        wanted() &&
        !retiring &&
        snapshot.phase !== "rebuilding" &&
        now >= Math.max(nextReturn, serverAt)
      ) {
        shortRetry = true;
        nextReturn = now + policy.retryMaxMs;
      }
    }
    // A second signal for this return must not waive a failure caused by the first.
    const expedite =
      wake &&
      (!current || extraAt !== Infinity) &&
      wanted() &&
      localAt >= now &&
      returnFailure !== now;
    if (expedite) {
      localAt = now;
      if (!current && extraAt !== Infinity) {
        refresh = false;
        extraAt = Infinity;
      }
    }
    if (retiring) {
      reconcile = true;
      return;
    }
    run.guard?.(now);
    if (run.paused) return retire("paused");
    // A probe can receive a synchronous reply. Its answer deadline still applies.
    if (checking) return expire(now);
    checking = true;
    expire(now, timed);
    for (const slot of slots) slot.tick(now);
    if (now >= stable) stable = Infinity;
    if ((timed || policy.keepMs) && now >= rebuildAt) retire(wanted() ? "rebuilding" : "idle");
    checking = false;
    if (!running() || terminal()) return;
    if (!wanted()) {
      shortRetry = false;
      if (!current || (!gate.closing && !wanted(true))) return retire("idle");
    } else if (!current) {
      if (!expedite && !gate.held && now >= retryTime()) return open(now);
      else if (snapshot.phase === "rebuilding") deadline = serverAt;
      else show("waiting");
    } else {
      // A remote adapter needs the routes before the first frame can make it ready.
      if (!join) gate.prepare?.();
      // Synchronous join answers share the final deadline sweep.
      joining++;
      for (const slot of slots) {
        if (!join || rebuildAt !== Infinity) break;
        slot.join(join);
      }
      joining--;
    }
    schedule();
    if (!joining) gate.flush?.();
  }
  const host: Host = {
    name,
    scope: { signal: run.signal, clock },
    run,
    policy,
    gate,
    report,
    slots,
    keys: 0,
    check,
    schedule,
    update,
    beat,
    rebuild,
    terminal,
    claim: spec.claim,
    connected: () => !!current,
    ready: () => ready,
  };
  const events = Object.create(null) as Record<string, unknown>;
  for (const [event, definition] of entries(spec["eventradio.v1.source"])) {
    const keyed = typeof definition === "object" && definition && "key" in definition;
    const rule = (keyed ? definition.rule : definition) as Plan | ((raw: unknown) => unknown);
    const plan = typeof rule === "function" ? undefined : rule;
    const decode = typeof rule === "function" ? rule : rule?.decode;
    if (
      typeof decode !== "function" ||
      (plan && typeof plan["eventradio.v1.project"] !== "function")
    )
      invalid(event);
    const handle = handles(host, event, decode, plan, !!keyed);
    if (keyed) {
      if (typeof definition.key !== "function") invalid(event);
      events[event] = (...args: never[]) => handle(definition.key(...args));
    } else events[event] = handle();
  }
  run.jobs.add(update);
  return {
    events,
    status: {
      "eventradio.v1.channel": { host },
      getSnapshot: () => (run.dead ? ended : snapshot),
      subscribe: watchers.add,
    },
  };
}
