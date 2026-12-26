import { dispatch } from "./dispatch.js";
import { list, noop, type Report, type Run } from "./list.js";
import type { Plan } from "./rules.js";
import { delay, type settings } from "./time.js";
import type {
  Channel,
  Connection,
  Decoder,
  Health,
  Options,
  Problem,
  Scope,
  Sink,
  Stop,
} from "./types.js";

export const idle: Health = { phase: "idle", ready: 0, losses: 0, freshness: "unknown" };
export const closed: Partial<Record<Connection["phase"] | Health["phase"], Health>> = {
  ended: { ...idle, phase: "ended" },
  refused: { ...idle, phase: "refused" },
};
type Phase = Health["phase"];
type Handle = (value: unknown) => void;
type Join = (sink: Sink) => Stop;

export interface Host {
  name: string;
  scope: Scope;
  run: Run;
  policy: ReturnType<typeof settings>;
  report: Report;
  keys: number;
  slots: Set<Slot>;
  claim: ((scope: Scope, label: string) => void) | undefined;
  check: () => boolean;
  update: Stop;
  schedule: Stop;
  beat(): Stop | undefined;
  rebuild(ready: number): void;
  connected(): boolean;
  terminal(): Health | undefined;
  ready(): number;
}
type Slot = ReturnType<typeof channel>;

// Built-in inputs can pass an already checked value or an earlier buffer deadline.
// Keep these arguments off receive, which an adapter can pass straight to a native API.
export interface Delivery extends Sink {
  deliver(raw: unknown, bytes?: number, decoded?: boolean, deadline?: number, expire?: Stop): void;
  needed(): boolean;
}

interface Identity {
  host: Host;
  label: string;
  event: string;
  key: string | undefined;
}

export function identity(handle: object): Identity {
  return (handle as { "eventradio.v1.channel": Identity })["eventradio.v1.channel"];
}

// A handle created during render owns no data. Equal keys find the same slot only
// when watched or acquired. Even a discarded handle can read a later subscription.
export function handles(host: Host, event: string, rule: Decoder<unknown> | Plan, keyed: boolean) {
  const { run, scope } = host;
  const slots = new Map<string | undefined, Slot>();
  const label = `${host.name}.${event}`;
  function handle(key?: string): Channel<unknown> {
    if (keyed && typeof key !== "string") throw new TypeError(`${label}: Use a string key.`);
    const meta = { host, label, event, key };
    function register(kind: "status" | "value" | "on") {
      return (fn: Handle, options?: Pick<Options, "onError">) => {
        if (kind !== "status") host.check();
        if (run.dead || host.terminal()) return noop;
        let slot = slots.get(key);
        if (!slot && keyed && host.keys >= host.policy.maxKeys) {
          host.report("overflow", event);
          throw new RangeError(`${label}: Raise maxKeys or release a key.`);
        }
        if (kind !== "status") host.claim?.(scope, label);
        if (!slot) {
          slot = channel(host, event, key, rule, () => {
            if (slots.delete(key) && keyed) host.keys--;
          });
          if (keyed) host.keys++;
          slots.set(key, slot);
          host.slots.add(slot);
        }
        return slot.listen(kind, fn, options?.onError);
      };
    }
    const result = {
      "eventradio.v1.channel": meta,
      scope,
      status: {
        "eventradio.v1.channel": meta,
        getSnapshot: () =>
          run.dead ? closed.ended! : (slots.get(key)?.health() ?? host.terminal() ?? idle),
        subscribe: register("status"),
      },
      on: register("on"),
      value: {
        getSnapshot: () => (run.dead ? undefined : slots.get(key)?.value()),
        subscribe: register("value"),
      },
    };
    return result;
  }
  return handle;
}

function channel(
  host: Host,
  event: string,
  key: string | undefined,
  rule: Decoder<unknown> | Plan,
  remove: Stop,
) {
  const { run, policy, report } = host;
  const { clock } = run;
  const plan = typeof rule === "function" ? undefined : rule["eventradio.v1.project"](key, report);
  const decode = typeof rule === "function" ? rule : rule.decode;
  const listeners = {
    on: list(run, report, event),
    value: list(run, report, event),
    status: list(run, report, event),
  };
  let publishing = false;
  let health = idle,
    value: unknown;
  let demand = 0,
    failures = 0;
  let hold = Infinity,
    joining = Infinity,
    retry = -Infinity,
    skipped = false;
  let lease: AbortController | undefined,
    release: Stop | undefined,
    work: ReturnType<typeof dispatch> | undefined;
  function set(phase: Phase, freshness = health.freshness, loss = false) {
    if (!loss && phase === health.phase && freshness === health.freshness) return;
    health = {
      phase,
      freshness,
      ready: phase === "active" ? host.ready() : health.ready,
      losses: health.losses + Number(loss),
    };
    listeners.status.mark();
  }
  function assign(state: unknown) {
    if (!Object.is(value, state)) listeners.value.mark();
    value = state;
  }
  // A listener can change either cell, even while that cell's readers are running.
  // Coalesce to the latest commit and keep its registration ceiling.
  function notify(change?: unknown) {
    if (publishing) return;
    publishing = true;
    if (change !== undefined) listeners.on.send(change);
    while (listeners.value.flush() || listeners.status.flush()) {
      // Either walk can change the other cell.
    }
    publishing = false;
  }
  function drop() {
    if (
      run.dead ||
      (key !== undefined &&
        !listeners.status.size() &&
        !demand &&
        health.phase === "idle" &&
        !plan?.stop)
    ) {
      host.slots.delete(slot);
      remove();
    }
  }
  // Commit losses for all the affected channels before the first abort, leave or notification.
  function retire(phase: Phase, loss = false) {
    const old = lease,
      stop = release,
      previous = work;
    lease = release = work = undefined;
    joining = hold = Infinity;
    const erase = phase !== "waiting";
    if (erase) assign(undefined);
    set(phase, erase ? "unknown" : loss ? "stale" : health.freshness, loss);
    drop();
    return () => {
      previous?.stop();
      old?.abort();
      stop?.();
      plan?.stop?.(phase === "ended" ? "end" : erase ? "release" : "loss");
      if (run.dead) {
        for (const group of Object.values(listeners)) group.clear();
      } else notify();
    };
  }
  function fault(code: Problem["code"], cause?: unknown) {
    if (!lease || run.dead || run.paused) return;
    const denied = code === "refused";
    const uncertain = joining !== Infinity && !denied && host.ready();
    if (!denied) retry = clock.now() + delay(policy, ++failures, clock);
    retire(denied ? "refused" : demand ? "waiting" : "idle", !denied)();
    report(code, event, cause);
    if (uncertain) host.rebuild(uncertain);
    host.update();
  }
  function start() {
    if (!demand || work || health.phase !== "active") return;
    const next: ReturnType<typeof dispatch> = dispatch(
      run,
      policy.limits,
      decode,
      plan,
      () => work === next && host.check() && work === next,
      (state, freshness, change) => {
        failures = 0;
        assign(state);
        set("active", freshness);
        notify(change);
      },
      (code = "loss", cause) => {
        if (work === next) fault(code, cause);
      },
      host.schedule,
      () => publishing,
    );
    work = next;
    // A store can still change during keepMs. Only this lease may withdraw its proof.
    const joined = lease;
    plan?.joined?.(next.writer, () => {
      if (lease === joined && health.freshness === "current") {
        set(health.phase, "stale");
        notify();
      }
    });
  }
  function interrupt() {
    if (skipped) return;
    skipped = true;
    set(health.phase, "stale", true);
    notify();
  }
  function acquire(join: Join) {
    if (lease || !slot.wants()) return;
    const now = clock.now();
    if (now < retry) return;
    retry = -Infinity;
    const ready = host.ready();
    const current = (lease = new AbortController());
    joining = now + policy.joinTimeoutMs;
    function live() {
      if (lease !== current || !host.check() || lease !== current) return false;
      if (joining !== Infinity && clock.now() >= joining) fault("timeout");
      return lease === current;
    }
    function deliver(
      raw: unknown,
      bytes?: number,
      decoded?: boolean,
      deadline?: number,
      expire?: Stop,
    ) {
      if (!live()) return;
      const settle = host.beat();
      if (joining !== Infinity) fault("loss");
      else if (!demand) interrupt();
      else work?.enter(raw, bytes, decoded, deadline, expire);
      settle?.();
    }
    const sink: Delivery = {
      id: ++run.ticket,
      event,
      ...(key !== undefined && { key }),
      signal: current.signal,
      deliver,
      receive: (raw, bytes) => deliver(raw, bytes),
      needed() {
        if (!live()) return false;
        if (demand) return true;
        retire("idle")();
        host.update();
        return false;
      },
      joined() {
        if (!live() || joining === Infinity) return;
        joining = Infinity;
        set("active");
        start();
        notify();
        host.schedule();
      },
      lost() {
        if (live()) fault("loss");
      },
      refuse() {
        if (live()) fault("refused");
      },
    };
    set("joining");
    notify();
    if (!live()) return;
    try {
      const stop = join(sink);
      function leave() {
        try {
          stop();
        } catch (cause) {
          report("adapter", event, cause);
          host.rebuild(ready);
        }
      }
      if (lease === current) release = leave;
      else leave();
    } catch (cause) {
      if (live()) fault("adapter", cause);
    }
  }
  const slot = {
    health: () => health,
    value: () => value,
    wants: (held?: boolean) => (demand > 0 || (held && hold !== Infinity)) && !closed[health.phase],
    retire,
    due(canJoin: boolean) {
      return Math.min(
        hold,
        joining,
        work?.due() ?? Infinity,
        canJoin && retry !== -Infinity && slot.wants() ? retry : Infinity,
      );
    },
    tick(now: number) {
      if (now >= hold) retire("idle")();
      else if (now >= joining) fault("timeout");
      else work?.tick(now);
    },
    rebase(delta: number) {
      retry += delta;
    },
    join: acquire,
    listen(kind: keyof typeof listeners, fn: Handle, error?: Options["onError"]) {
      if (closed[health.phase]) return noop;
      const removeSlot = listeners[kind].add(fn, error);
      if (kind !== "status" && ++demand === 1) {
        hold = Infinity;
        skipped = false;
        if (health.phase === "idle") {
          set("waiting");
          notify();
        } else start();
        host.update();
      }
      return () => {
        if (!removeSlot()) return;
        if (kind === "status") drop();
        else if (!--demand && !closed[health.phase]) {
          const old = work;
          work = undefined;
          hold = host.connected() ? clock.now() + policy.keepMs : -Infinity;
          if (old?.stop()) interrupt();
          plan?.stop?.("interrupt");
          host.update();
        }
      };
    },
  };
  return slot;
}
