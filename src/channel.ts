import { dispatch, type Action } from "./dispatch.js";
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
    /** A join can expire inside its first status notification, before the adapter runs. */
    prepareRoom?: (sink: LocalDelivery) => void;
    /** Use the arrival of a batch, not the start of each handler. */
    received?: number;
    /** Preserve the current frame's age even when a listener receives another frame. */
    until?: number | undefined;
    /** Keep a confirmed terminal answer while earlier records are delivered. */
    closing?: ["complete" | "refused" | "retry", unknown];
    /** A shared subscription outlives individual leases, including during retries. */
    track?: (slot: Slot, host: Host) => Stop;
    /** Send shared requests after registering every wanted route. */
    flush?: Stop;
  };
  report: Report;
  keys: number;
  slots: Set<Slot>;
  claim: ((scope: Scope, label: string) => void) | undefined;
  check: (now?: number) => boolean;
  update: Stop;
  schedule: Stop;
  beat(): Stop | undefined;
  rebuild(ready: number): void;
  connected(): boolean;
  terminal(): Health | undefined;
  ready(): number;
}
type Slot = ReturnType<typeof channel>;

export interface LocalDelivery extends Delivery {
  /** Write the selected request after opening input has drained. */
  askRoom?: Stop;
  /** A checked room can expire before its join timeout when its first input ages out. */
  readonly joinBy: number;
  shorten(at: number): void;
  park(reason: NonNullable<Health["joinFailure"]>): void;
}

// Built-in inputs can pass an already checked value, a deferred failure or an earlier
// deadline. Keep these off receive, which can be passed straight to a native API.
export interface Delivery extends Sink {
  room?: (data: unknown, bytes: number, deadline: number) => void;
  trace?: Probe | undefined;
  deliver(
    raw: unknown,
    bytes?: number,
    decoded?: boolean | Stop,
    deadline?: number,
    expire?: Stop,
  ): void;
  /** Forget a rejected poll input before comparing the next response. */
  rejected?: Stop;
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

// A lookup retains nothing. The first subscription owns the handle until the slot
// goes away. Even a discarded handle can read a later subscription.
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
    const active = slots.get(key);
    if (active) return active.handle;
    const meta: Identity = {
      host,
      label,
      event,
      key,
      trace: probe(run, host.name, event, slots, key),
    };
    function register(kind: "status" | "value" | "on") {
      const acquire = kind !== "status";
      return (fn: Handle, options?: Pick<Options, "onError">) => {
        if (acquire) host.check();
        let slot = slots.get(key);
        // A release can call us midway through a sweep or while another source pauses.
        if (acquire && !run.dead && slot?.expire(run.paused ? run.clock.now() : run.now))
          slot = slots.get(key);
        if (run.dead || host.terminal()) return noop;
        if (!slot && keyed && host.keys >= host.policy.maxKeys) {
          host.report("overflow", event);
          throw new RangeError(`${label}: Raise maxKeys or release a key.`);
        }
        if (acquire) host.claim?.(scope, label);
        if (!slot) {
          slot = channel(meta, result, decode, rule, () => {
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
  handle: Channel<unknown>,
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
    membership: LocalDelivery | undefined,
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
    invalid: boolean | Health["joinFailure"] = false,
    notice?: Parameters<Delivery["deliver"]>,
  ) {
    const old = lease,
      stop = release,
      previous = work;
    lease = membership = release = work = undefined;
    const denied = invalid === "denied";
    if (invalid) plan?.invalid?.(denied);
    joining = hold = Infinity;
    const erase = phase !== "waiting" || denied;
    if (health.joinFailure) {
      // A parked room has no coverage to lose on a later disconnect.
      loss = false;
      if (erase || health.joinFailure === "retryable") slot.retry = -Infinity;
    }
    if (erase) assign(undefined);
    set(phase, erase ? "unknown" : loss ? "stale" : health.freshness, loss);
    drop();
    return () => {
      // A final diagnostic still goes through the decoder, but cannot restore erased state.
      if (notice && previous && demand && !run.dead) {
        const last = prepare(true);
        if (last.writer.active()) last.enter(...notice);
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
      (code = "loss", cause, skip) => {
        if (work !== next) return;
        if (!final) {
          if (skip) {
            membership?.rejected?.();
            stale(true);
          } else if (membership?.finishing && joining === Infinity) membership.finishing();
          else return fault(code, cause);
        }
        report(code, event, cause);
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
          if (lease === joined && health.freshness === "current") stale(false);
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
    stale(loss);
  }
  function stale(loss: boolean) {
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
    function live(received?: number) {
      if (lease !== current || !host.check(received)) return false;
      if (run.now >= joining && lease === current) fault("timeout");
      return lease === current;
    }
    function receipt(now: number) {
      if (!live(now)) return false;
      const settle = host.beat();
      return run.swept && !live() ? false : settle;
    }
    function deliver(
      raw: unknown,
      bytes?: number,
      decoded?: Action,
      deadline?: number,
      expire?: Stop,
    ) {
      // Ignore late input before the dispatcher inspects its size.
      if (lease !== current || run.dead || run.paused) return;
      // A listener can stop and return while the join is still waiting for its answer.
      if (holding && demand && joining !== Infinity) work ?? prepare();
      if (!work) {
        if (!live()) return;
        const settle = host.beat();
        if (typeof decoded === "object") {
          interrupt();
          report("decode", event, decoded[0]);
        } else if (joining !== Infinity && !holding) fault("loss");
        else interrupt();
        settle?.();
      } else {
        // Apply the channel age from receipt. A buffered opening or batch can expire sooner.
        deadline ??= host.gate.until;
        if (deadline !== undefined && (earlier > 0 || (!expire && earlier < 0))) {
          deadline -= earlier;
          expire = undefined;
        }
        work.enter(raw, bytes, decoded, deadline, expire, receipt);
      }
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
    const sink: LocalDelivery = {
      id: ++run.ticket,
      joinBy: joining,
      shorten(at) {
        if (lease === current && joining !== Infinity && at < joining) {
          joining = at;
          host.schedule();
        }
      },
      park(reason) {
        if (lease !== current) return;
        if (!demand) {
          retire("idle", false, reason)();
          return host.update();
        }
        const finish = retire("waiting", reason === "retryable", reason);
        health = { ...health, joinFailure: reason };
        slot.retry = Infinity;
        finish();
        host.schedule();
      },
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
        // A checked answer can arrive during the hold, before a listener returns.
        if (sink.room && run.now < hold) return true;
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
      problem: (cause, data, bytes = 1, decoded, deadline, expire) =>
        deliver(data, bytes, [cause, decoded], deadline, expire),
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
    host.gate.prepareRoom?.(sink);
    if (lease !== current) return;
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
    handle,
    event,
    key,
    retry: -Infinity,
    starts: 0,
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
    expire(now: number) {
      if (now < hold) return false;
      retire("idle")();
      return true;
    },
    tick(now: number) {
      if (slot.expire(now)) return;
      if (now >= joining) fault("timeout");
      else work?.tick(now);
    },
    join: acquire,
    listen(kind: keyof typeof listeners, fn: Handle, error?: Options["onError"]) {
      untrack ??= host.gate.track?.(slot, host);
      if (closed[health.phase] && !(health.phase === "ended" && kind === "status")) return noop;
      const removeSlot = listeners[kind].add(fn, error);
      if (kind !== "status" && ++demand === 1) {
        slot.starts++;
        hold = Infinity;
        skipped = false;
        if (!run.paused) membership?.demand?.(true);
        if (health.phase === "idle") {
          set("waiting");
          notify();
        } else if (!run.paused) start();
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
            !health.joinFailure && !membership?.finishing && host.connected()
              ? clock.now() + policy.keepMs
              : -Infinity;
          const joined = membership;
          // Releasing the held input also releases its earlier expiry, not the join deadline.
          if (joined?.room && joining !== Infinity) joining = joined.joinBy;
          joined?.demand?.(false);
          const discarded = old?.stop();
          if (discarded) joined?.rejected?.();
          if (discarded || health.phase === "recovering") interrupt();
          plan?.stop?.("interrupt");
          host.update();
        }
      };
    },
  };
  return slot;
}
