import { dispatch } from "./dispatch.js";
import { list, noop, probe, type Probe, type Report, type Run } from "./list.js";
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

// Built-in inputs can pass an already checked value, a deferred failure or an earlier
// deadline. Keep these off receive, which can be passed straight to a native API.
export interface Delivery extends Sink {
  trace?: Probe | undefined;
  deliver(
    raw: unknown,
    bytes?: number,
    decoded?: boolean | Stop,
    deadline?: number,
    expire?: Stop,
  ): void;
  needed(): boolean;
  demand?: (active: boolean) => void;
  skipped?: (loss: boolean) => void;
}

interface Identity {
  host: Host;
  label: string;
  event: string;
  key: string | undefined;
  trace?: Probe | undefined;
}

export function identity(handle: object): Identity {
  return (handle as { "eventradio.v1.channel": Identity })["eventradio.v1.channel"];
}

// A handle created during render owns no data. Equal keys find the same slot only
// when watched or acquired. Even a discarded handle can read a later subscription.
export function handles(
  host: Host,
  event: string,
  decode: Decoder<unknown>,
  rule: Plan | undefined,
  keyed: boolean,
) {
  const { run, scope } = host;
  const slots = new Map<string | undefined, Slot>();
  const label = `${host.name}.${event}`;
  function handle(key?: string): Channel<unknown> {
    if (keyed && typeof key !== "string") throw new TypeError(`${label}: Use a string key.`);
    const meta: Identity = {
      host,
      label,
      event,
      key,
      trace: probe(run, host.name, event, slots, key),
    };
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
          slot = channel(meta, decode, rule, () => {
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
  { host, event, key, trace }: Identity,
  decode: Decoder<unknown>,
  rule: Plan | undefined,
  remove: Stop,
) {
  const { run, policy } = host;
  const report: Report = trace
    ? (code, name, cause, local) => host.report(code, name, cause, local, trace)
    : host.report;
  const { clock } = run;
  const plan = rule?.["eventradio.v1.project"](key, report, event, policy, (loss) => {
    set("recovering", "stale", loss);
    if (!loss) confirm();
    return notify;
  });
  const limits = plan?.limits ?? policy.limits;
  const earlier = policy.limits.ageMs - limits.ageMs;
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
  let member: Delivery | undefined,
    lease: AbortController | undefined,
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
    return freshness === "current";
  }
  function assign(state: unknown) {
    if (!Object.is(value, state)) listeners.value.mark();
    value = state;
  }
  // A listener can change either cell, even while that cell's readers are running.
  // Coalesce to the latest commit and keep its registration ceiling.
  function notify(change?: unknown, current = false) {
    if (publishing) return;
    publishing = true;
    if (change !== undefined) {
      listeners.on.mark();
      trace?.("accept");
    }
    if (current && health.freshness === "current") trace?.("current");
    if (change !== undefined) listeners.on.flush(change);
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
        !plan?.retain)
    ) {
      host.slots.delete(slot);
      remove();
    }
  }
  // Commit losses for all the affected channels before the first abort, leave or notification.
  function retire(phase: Phase, loss = false, invalid = false) {
    const old = lease,
      stop = release,
      previous = work;
    member = lease = release = work = undefined;
    if (invalid) plan?.invalid?.();
    joining = hold = Infinity;
    const erase = phase !== "waiting";
    if (erase) assign(undefined);
    set(phase, erase ? "unknown" : loss ? "stale" : health.freshness, loss);
    drop();
    return () => {
      if (old) trace?.("leave");
      if (loss) trace?.("loss");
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
    retire(denied ? "refused" : demand ? "waiting" : "idle", !denied, true)();
    if (!denied) trace?.("retry");
    report(code, event, cause);
    if (uncertain) host.rebuild(uncertain);
    host.update();
  }
  // Ordered joins initialize their projection inside the gate. Wait for that barrier
  // before calling a hook that can immediately deliver another packet.
  let pending: Probe | undefined;
  function confirm() {
    const ack = pending;
    pending = undefined;
    ack?.("joined");
  }
  function start() {
    if (!demand || work || !lease || joining !== Infinity) return;
    const next: ReturnType<typeof dispatch> = dispatch(
      run,
      limits,
      decode,
      plan,
      () => work === next && host.check() && work === next,
      (state, freshness, change) => {
        failures = 0;
        const recovering = health.phase === "recovering";
        assign(state);
        const current = set(freshness === "stale" ? health.phase : "active", freshness);
        notify(change, current);
        if (recovering && current) host.schedule();
      },
      (code = "loss", cause) => {
        if (work === next) fault(code, cause);
      },
      host.schedule,
      () => publishing,
      trace,
    );
    work = next;
    if (!plan?.drained) confirm();
    if (work !== next) return;
    // A store can still change during keepMs. Only this lease may withdraw its proof.
    const joined = lease;
    plan?.joined?.(
      next.writer,
      () => {
        if (lease === joined && health.freshness === "current") {
          set(health.phase, "stale");
          notify();
        }
      },
      health.freshness === "current",
    );
  }
  function interrupt(loss = true) {
    if (skipped && loss && health.freshness === "stale") return;
    skipped = loss;
    set(health.phase, "stale", loss);
    if (loss) trace?.("loss");
    notify();
  }
  function acquire(join: Join) {
    if (lease || !slot.eligible()) return;
    const now = clock.now();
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
      decoded?: boolean | Stop,
      deadline?: number,
      expire?: Stop,
    ) {
      if (!live()) return;
      const settle = host.beat();
      if (joining !== Infinity) fault("loss");
      else if (!demand) interrupt();
      else {
        // Both limits run from first receipt, including time spent waiting for readiness.
        if (deadline !== undefined && earlier > 0) {
          deadline -= earlier;
          expire = undefined;
        }
        work?.enter(raw, bytes, decoded, deadline, expire);
      }
      settle?.();
    }
    const sink: Delivery = {
      id: ++run.ticket,
      trace,
      event,
      ...(key !== undefined && { key }),
      signal: current.signal,
      deliver,
      skipped: interrupt,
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
        pending = trace;
        start();
        confirm();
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
    trace?.("join");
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
      if (lease === current) {
        release = leave;
        member = sink;
        // The last listener can stop in the joining notification, before join runs.
        if (!demand) sink.demand?.(false);
      } else leave();
    } catch (cause) {
      if (live()) fault("adapter", cause);
    }
  }
  const slot = {
    event,
    key,
    health: () => health,
    value: () => value,
    wants: (held = false) => (demand > 0 || (held && hold !== Infinity)) && !closed[health.phase],
    eligible: (): boolean => slot.wants() && clock.now() >= retry,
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
        member?.demand?.(true);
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
          member?.demand?.(false);
          if (old?.stop() || health.phase === "recovering") interrupt();
          plan?.stop?.("interrupt");
          host.update();
        }
      };
    },
  };
  return slot;
}
