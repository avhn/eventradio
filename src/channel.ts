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
  gate: {
    /** Use the arrival of a batch, not the start of each handler. */
    received?: number;
    /** Preserve the current frame's age even when a listener receives another frame. */
    until?: number | undefined;
    /** Keep a confirmed terminal answer while earlier records are delivered. */
    closing?: ["complete" | "refused" | "retry", unknown];
    /** A shared subscription outlives individual leases, including during decoder backoff. */
    track?: (slot: Slot, host: Host) => Stop;
    /** Send shared requests after registering every wanted route. */
    flush?: Stop;
  };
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
  demand?: (active: boolean) => void;
  skipped?: (loss: boolean) => void;
  /** Before an unconfirmed join, hold synchronous replies until its write succeeds. */
  needed(holdReplies?: boolean): boolean;
  /** A shared join can expire every member together with one retry deadline. */
  timeout?: Stop;
  /** A timeout before this join reaches the wire needs only a local retry. */
  preparing?: boolean;
  /** Retire other leases that depend on this one before reporting its failure. */
  recover?: (retryAt: number) => void;
  /** Commit the group before running pending callbacks. Share the first retry time with the rest. */
  commit(
    pending: Stop[],
    answer: "active" | "loss" | "decode" | "retry",
    cause?: unknown,
    retryAt?: number,
  ): number | undefined;
  /** Apply a terminal answer even if the last listener interrupts the delivery queue. */
  finishing?: Stop;
  /** Refuse the join now. Discard anything that arrived before this answer. */
  refuse(cause?: unknown): void;
  /** End just this subscription, either cleanly or with the server's refusal. */
  finish(cause?: unknown): void;
  /** Report a problem and deliver any usable data as one result. */
  problem(
    cause: unknown,
    data?: unknown,
    bytes?: number,
    decoded?: boolean | Stop,
    deadline?: number,
    expire?: Stop,
  ): void;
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
    skipped = false;
  let untrack: Stop | undefined;
  let lease: AbortController | undefined,
    membership: Delivery | undefined,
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
    if (closed[health.phase]) listeners.on.clear();
    publishing = false;
  }
  function drop() {
    if (
      run.dead ||
      (key !== undefined &&
        !listeners.status.size() &&
        !demand &&
        (health.phase === "ended" || (health.phase === "idle" && !plan?.retain)))
    ) {
      host.slots.delete(slot);
      untrack?.();
      remove();
    }
  }
  // Commit losses for all the affected channels before the first abort, leave or notification.
  function retire(
    phase: Phase,
    loss = false,
    invalid = false,
    notice?: Parameters<Delivery["deliver"]>,
  ) {
    const old = lease,
      stop = release,
      previous = work;
    lease = membership = release = work = undefined;
    if (invalid) plan?.invalid?.();
    joining = hold = Infinity;
    const erase = phase !== "waiting";
    if (erase) assign(undefined);
    set(phase, erase ? "unknown" : loss ? "stale" : health.freshness, loss);
    drop();
    return () => {
      // A final diagnostic still goes through the decoder, but cannot restore erased state.
      if (notice && previous && demand && !run.dead) {
        const last = prepare(true);
        last.enter(...notice);
        last.stop();
        work = undefined;
      }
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
  function fault(
    code: Problem["code"] | "retry",
    cause?: unknown,
    pending?: Stop[],
    retryAt?: number,
  ) {
    if (!membership || run.dead || run.paused) return;
    if (code === "timeout" && membership.timeout) return membership.timeout();
    const { recover } = membership;
    const denied = code === "refused";
    const uncertain = joining !== Infinity && !membership.preparing && !denied && host.ready();
    if (!denied) {
      failures++;
      slot.retry = retryAt ?? clock.now() + delay(policy, failures, clock);
    }
    const cleanup = retire(denied ? "refused" : demand ? "waiting" : "idle", !denied, true);
    function finish() {
      cleanup();
      if (!denied) trace?.("retry");
      // A shared failure is reported by the member that detected it.
      if (code !== "retry") report(code, event, cause);
      if (uncertain) host.rebuild(uncertain);
      host.update();
    }
    if (pending) pending.push(finish);
    else {
      recover?.(slot.retry);
      finish();
    }
  }
  // Ordered joins initialize their projection inside the gate. Wait for that barrier
  // before calling a hook that can immediately deliver another packet.
  let unconfirmed: Probe | undefined;
  function confirm() {
    const ack = unconfirmed;
    unconfirmed = undefined;
    ack?.("joined");
  }
  function prepare(final = false) {
    const next: ReturnType<typeof dispatch> = dispatch(
      run,
      limits,
      decode,
      plan,
      () => work === next && host.check() && work === next,
      (state, freshness, change) => {
        if (final) return notify(change);
        failures = 0;
        const recovering = health.phase === "recovering";
        assign(state);
        const current = set(freshness === "stale" ? health.phase : "active", freshness);
        notify(change, current);
        if (recovering && current) host.schedule();
      },
      (code = "loss", cause) => {
        if (work !== next) return;
        if (final) return report(code, event, cause);
        // A failed decoder can interrupt the queue, but cannot undo a terminal answer.
        if (membership?.finishing && joining === Infinity) {
          membership.finishing();
          report(code, event, cause);
        } else fault(code, cause);
      },
      host.schedule,
      () => publishing || joining !== Infinity,
      trace,
    );
    work = next;
    return next;
  }
  function start(pending?: Stop[]) {
    if (!demand || !lease || joining !== Infinity) return;
    const next = work ?? prepare();
    // A store can still change during keepMs. Only this lease may withdraw its proof.
    const joined = lease;
    function attach() {
      if (!plan?.drained) confirm();
      if (work !== next) return;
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
    if (pending) pending.push(attach);
    else attach();
  }
  function interrupt(loss = true) {
    if (skipped && loss && health.freshness === "stale") return;
    skipped = loss;
    set(health.phase, "stale", loss);
    if (loss) trace?.("loss");
    notify();
  }
  function acquire(join: Join) {
    // A status watcher can predate the first attempt and its room registry.
    untrack ??= host.gate.track?.(slot, host);
    if (lease || !slot.eligible()) return;
    const now = clock.now();
    slot.retry = -Infinity;
    const ready = host.ready();
    const current = (lease = new AbortController());
    joining = now + policy.joinTimeoutMs;
    let holding = false;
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
      // A listener can stop and return while the join is still waiting for its answer.
      if (holding && demand && joining !== Infinity) work ?? prepare();
      if (joining !== Infinity && !work && !holding) fault("loss");
      else if (!demand) interrupt();
      else {
        // Both limits run from first receipt, including time spent waiting for readiness.
        deadline ??= host.gate.until;
        if (deadline !== undefined && earlier > 0) {
          deadline -= earlier;
          expire = undefined;
        }
        work?.enter(raw, bytes, decoded, deadline, expire);
      }
      settle?.();
    }
    function activate(pending?: Stop[]) {
      if (joining === Infinity) return;
      const buffered = work;
      joining = Infinity;
      set("active");
      unconfirmed = trace;
      start(pending);
      function announce() {
        confirm();
        notify();
        if (buffered && run.depth < 32) buffered.tick(clock.now());
        host.schedule();
      }
      if (pending) pending.push(announce);
      else announce();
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
      needed(holdReplies) {
        if (!live()) return false;
        if (demand) {
          if (holdReplies && joining !== Infinity) prepare();
          holding = !!holdReplies;
          return true;
        }
        retire("idle")();
        host.update();
        return false;
      },
      finish(cause) {
        if (!live() || sink.finishing) return;
        function complete() {
          if (!live()) return;
          delete sink.finishing;
          if (cause !== undefined) return fault("refused", cause);
          retire("ended")();
          host.update();
        }
        // A listener can receive the final item and its completion before it returns.
        sink.finishing = complete;
        if (work) work.writer.run(complete);
        else complete();
      },
      problem(cause, data, bytes = 1, decoded, deadline = host.gate.until, expire) {
        if (!live()) return;
        const settle = host.beat();
        function problem() {
          if (!demand) interrupt();
          else {
            set(health.phase, "stale", true);
            trace?.("loss");
            notify();
          }
          report("decode", event, cause);
          return decoded;
        }
        if (work) work.enter(data, bytes, { problem }, deadline, expire);
        else problem();
        settle?.();
      },
      commit(pending, answer, cause, retryAt) {
        // The caller checked the whole group at ingress. Do not run timers between members.
        if (lease !== current) return;
        if (answer === "active") activate(pending);
        else {
          joining = Infinity;
          fault(answer, cause, pending, retryAt);
          return slot.retry;
        }
      },
      joined() {
        if (live()) activate();
      },
      lost() {
        if (live()) fault("loss");
      },
      refuse(cause) {
        if (live()) fault("refused", cause);
      },
    };
    membership = sink;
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
    retry: -Infinity,
    health: () => health,
    value: () => value,
    wants: (held = false) => (demand > 0 || (held && hold !== Infinity)) && !closed[health.phase],
    eligible: (): boolean => slot.wants() && clock.now() >= slot.retry,
    retire,
    due(canJoin: boolean) {
      return Math.min(
        hold,
        joining === Infinity ? (work?.due() ?? Infinity) : joining,
        canJoin && slot.retry !== -Infinity && slot.wants() ? slot.retry : Infinity,
      );
    },
    tick(now: number) {
      if (now >= hold) retire("idle")();
      else if (now >= joining) fault("timeout");
      else work?.tick(now);
    },
    rebase(delta: number) {
      slot.retry += delta;
    },
    join: acquire,
    listen(kind: keyof typeof listeners, fn: Handle, error?: Options["onError"]) {
      untrack ??= host.gate.track?.(slot, host);
      if (closed[health.phase] && !(health.phase === "ended" && kind === "status")) return noop;
      const removeSlot = listeners[kind].add(fn, error);
      if (kind !== "status" && ++demand === 1) {
        hold = Infinity;
        skipped = false;
        membership?.demand?.(true);
        if (health.phase === "idle") {
          set("waiting");
          notify();
        } else start();
        host.update();
      }
      return () => {
        if (!removeSlot()) return;
        if (kind === "status") drop();
        else if (!--demand) {
          if (closed[health.phase]) return drop();
          if (membership?.finishing && joining === Infinity) return membership.finishing();
          const old = work;
          work = undefined;
          hold =
            !membership?.finishing && host.connected() ? clock.now() + policy.keepMs : -Infinity;
          membership?.demand?.(false);
          if (old?.stop() || health.phase === "recovering") interrupt();
          plan?.stop?.("interrupt");
          host.update();
        }
      };
    },
  };
  return slot;
}
