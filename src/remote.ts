import type { Delivery } from "./channel.js";
import { noop } from "./list.js";
import { batch, inspect, isSample, type Control, type Reply } from "./remote-batch.js";
import { mirror, type rooms, settle, type RoomGate } from "./rooms.js";
import type { Definition } from "./rules.js";
import { gateOf, type Gate } from "./source.js";
import { positive, size } from "./time.js";
import type {
  Adapter,
  Attempt,
  Events,
  Failure,
  Limits,
  Link,
  Online,
  Route,
  Scope,
  Sink,
  Source,
  Stop,
} from "./types.js";

/** Carry one attempt in order. Both ends must belong to the same login.
 * @example
 * const disconnect = (port: Port) => port.close();
 */
export interface Port {
  /** Send one message to the other end. */
  send(message: unknown): void;
  /** Listen until the returned function is called. */
  listen(handle: (message: unknown) => void): Stop;
  /** Release this end of the connection. */
  readonly close: Stop;
}

type Command =
  | ["start", Limits, boolean, Route[]]
  | ["join", Route]
  | ["recover", number, number]
  | ["leave" | "rejected", number]
  | ["hold" | "resume", number]
  | ["probe" | "stop" | "ack" | "drain" | "flush"];

type Relay = RoomGate & {
  drain: Stop;
  announce: (...answer: NonNullable<Gate["closing"]>) => void;
};

/** Include the other tabs in the worker's opening snapshot.
 * @example
 * const group = (attempt: Attempt): Shared => ({ gate: gateOf(attempt), peers: new Map() });
 */
export interface Shared {
  /** Read demand from the owner, not the upstream control subscription. */
  readonly gate: ReturnType<typeof gateOf>;
  /** Keep each peer's pending routes until the port closes. */
  readonly peers: Map<ReadonlyMap<number, Route>, Relay>;
  /** Check peer demand against the owner's catalog and key limit before the worker opens. */
  readonly accepts?: (event: string, key: string | undefined, keys: number) => boolean;
}
type Connect = (attempt: Attempt, decode: boolean) => Port;
type Check = boolean | ((failure: unknown) => never);

/** Keep acquisition, decoding and retry decisions here. Connect once per attempt.
 * @example
 * const relay = (source: Source<Events>, port: Port) => remote(source, () => port);
 */
export function remote<E extends Events>(
  source: Source<E>,
  connect: Connect,
  check: Check = false,
): Source<E> {
  const spec = source as Source<E> & Partial<Definition>;
  const adapter: Adapter = {
    owner: spec["eventradio.v1.adapter"]?.owner ?? "owned",
    create: () => (attempt) => client(attempt, connect, check),
  };
  const result = { ...source, "eventradio.v1.adapter": adapter };
  return result;
}

function client(attempt: Attempt & { shared?: Shared }, connect: Connect, check: Check): Link {
  const { fail, live, clock, shared } = attempt;
  const inner = gateOf(attempt) as Gate & Partial<Relay>;
  const gate = shared?.gate ?? inner;
  // Each tab validates its own raw input. Never trust a flag on a broadcast channel.
  const checked = !shared && check;
  const sinks = new Map<number, Delivery>();
  const held = new Map<number, number>();
  let groups: ReturnType<typeof rooms> | undefined,
    timeout = false;
  function group(sink: Sink) {
    return groups?.get(groups.name(sink));
  }
  let draining: Stop | undefined;
  const pending = new Map<string, Map<string | undefined, Route>>();
  let port: Port | undefined, online: Online | undefined;
  let unlisten: Stop = noop,
    opening = -1,
    next = 0;

  function send(command: Command) {
    try {
      port?.send(command);
    } catch (cause) {
      fail("retry", cause);
    }
  }
  function route(event: string, key: string | undefined, id = ++next): Route {
    return { id, event, ...(key !== undefined && { key }) };
  }
  function reserve(entry: Route) {
    let keys = pending.get(entry.event);
    if (!keys) pending.set(entry.event, (keys = new Map<string | undefined, Route>()));
    keys.set(entry.key, entry);
  }
  // A socket can deliver a snapshot in the same frame as ready. Send demand before
  // opening, then match those provisional tickets to the sinks the client accepts.
  function prepare(initial?: Route[]) {
    if (online || !gate?.slots) return;
    const wanted = new Set<Route>();
    const additions = initial ?? [];
    let keyed = 0;
    function want(event: string, key: string | undefined) {
      let entry = pending.get(event)?.get(key);
      if (entry && wanted.has(entry)) return;
      if (key !== undefined) keyed++;
      if (!entry) {
        entry = route(event, key);
        reserve(entry);
        additions.push(entry);
      }
      wanted.add(entry);
    }
    for (const slot of gate.slots) if (slot.eligible()) want(slot.event, slot.key);
    if (shared) {
      for (const routes of shared.peers.keys()) {
        for (const { event, key } of routes.values())
          if (shared.accepts?.(event, key, keyed) !== false) want(event, key);
      }
    }
    // A released keyed slot may already be gone from the source's set.
    for (const keys of pending.values()) {
      for (const [key, entry] of keys) {
        if (wanted.has(entry)) continue;
        keys.delete(key);
        send(["leave", entry.id]);
      }
    }
    // The worker can become ready between commands. Free displaced keys first.
    if (!initial) for (const entry of additions) send(["join", entry]);
  }
  function join(sink: Sink): Stop {
    const keys = pending.get(sink.event);
    const prior = keys?.get(sink.key);
    const entry = prior ?? route(sink.event, sink.key);
    const { id } = entry;
    const member = sink as Delivery;
    sinks.set(id, member);
    const room = group(sink);
    if (room && timeout) member.timeout = () => settle(room, "timeout");
    else if (room) {
      // The signer knows whether the request actually reached the wire.
      member.preparing = true;
      member.recover = (at) => send(["recover", id, at]);
    }
    // A remount cannot accept data that was already in flight at the last stop.
    member.demand = (active) => {
      if (!active) held.set(id, (held.get(id) ?? 0) + 1);
      send([active ? "resume" : "hold", id]);
    };
    member.rejected = () => send(["rejected", id]);
    if (prior) keys?.delete(sink.key);
    else {
      send(["join", entry]);
      // A synchronous signer can answer before a sibling's join crosses the port.
      if (room)
        inner.flush = () => {
          delete inner.flush;
          send(["flush"]);
        };
    }
    return () => {
      held.delete(id);
      if (sinks.delete(id) && live()) send(["leave", id]);
    };
  }
  // Retire data immediately, but leave the ordered return path open for an already
  // issued refusal or server floor. A dead host cannot keep the attempt alive.
  function drain() {
    if (draining) return;
    draining = clock.after(attempt.limits.ageMs, () => fail("overflow"));
    for (const sink of sinks.values()) sink.skipped?.(false);
    if (live()) send(["drain"]);
  }
  function control(message: Control, notice?: Parameters<Delivery["deliver"]>) {
    if (draining && !["retryAfter", "refuse", "finish", "commit"].includes(message[0])) return;
    switch (message[0]) {
      case "ready":
        // A join issued during login can still be in flight when ready passes the
        // snapshot barrier. Never claim that the later join covered that snapshot.
        for (const keys of pending.values())
          for (const entry of keys.values()) if (entry.id > (message[2] ?? opening)) return drain();
        if (message[1]) link.probe = () => send(["probe"]);
        online = attempt.ready(join);
        for (const keys of pending.values())
          for (const entry of keys.values()) send(["leave", entry.id]);
        pending.clear();
        break;
      case "listener":
        inner.report("listener");
        break;
      case "beat":
        online?.beat();
        break;
      case "down":
        // A borrowed owner can reconnect immediately. Keep the ordered port routes,
        // not the old sinks. The host issues new upstream tickets on each ready.
        for (const [id, sink] of sinks) reserve(route(sink.event, sink.key, id));
        sinks.clear();
        held.clear();
        if (online) online.down();
        else inner.down();
        online = undefined;
        if (live()) prepare();
        break;
      case "expect":
        // A borrowed socket has deadlines too, even before it is ready.
        inner.expect(message[1]);
        break;
      case "buffered":
        inner.buffered = true;
        break;
      case "skipped":
        sinks.get(message[1])?.skipped?.(true);
        online?.beat();
        break;
      case "resumed": {
        const id = message[1];
        const remaining = (held.get(id) ?? 0) - 1;
        if (remaining > 0) held.set(id, remaining);
        else held.delete(id);
        break;
      }
      case "closing": {
        inner.closing = [message[1], message[2]];
        inner.announce?.(...inner.closing);
        break;
      }
      case "rooms":
        groups = mirror(attempt, message[1]);
        timeout = message[2];
        break;
      case "finish":
      case "refuse":
        sinks.get(message[1])?.[message[0]](message[2]);
        break;
      case "commit": {
        const [, ids, answer, cause] = message;
        const pending: Stop[] = [];
        let at = message[4];
        for (const id of ids) {
          const sink = sinks.get(id);
          if (!sink) continue;
          const room = group(sink);
          if (answer === "refused" || answer === "ended" || (timeout && answer === "loss")) {
            if (room) settle(room, answer === "loss" ? "retry" : answer, cause, notice);
            break;
          }
          at = sink.commit(pending, answer, cause, at) ?? at;
        }
        for (const finish of pending) finish();
        break;
      }
      case "prepare":
        sinks.get(message[1])?.needed(true);
        break;
      case "joined":
      case "lost":
        sinks.get(message[1])?.[message[0]]();
        break;
      case "rebuild":
        attempt.rebuild();
        break;
      case "retryAfter":
        attempt.retryAfter(message[1], message[2]);
    }
  }
  function receive(message: Reply) {
    if (!live()) return;
    // After a missed snapshot the host can be ready while the client only drains decisions.
    const due = inspect(message, attempt.limits, next, draining ? undefined : !!online);
    if (typeof due === "string") return fail(due);
    if (message[0] === "fail") return fail(message[1], message[2]);
    if (opening < 0) return fail("decode");
    if (message[0] !== "batch") control(message);
    else {
      if (clock.now() >= due) drain();
      for (const item of message[1]) {
        if (!live()) return;
        if (!isSample(item)) control(item);
        else {
          const [id, raw, charge, deadline, decoded, problem, terminal] = item;
          const sink = sinks.get(id);
          if (!draining && clock.now() >= deadline) drain();
          // Dispatch a decoder failure at the sample's place in the channel queue.
          const action =
            decoded === false && typeof checked === "function"
              ? () => checked(raw)
              : !!checked && !!decoded;
          if (terminal) {
            control(
              terminal,
              !draining && sink && !held.has(id) ? [raw, charge, action, deadline] : undefined,
            );
          } else if (!draining && sink) {
            if (held.has(id)) sink.skipped?.(true);
            else {
              const room = group(sink);
              if (room) room.failures = 0;
              if (item.length === 6) sink.problem(problem, raw, charge, action, deadline, drain);
              else sink.deliver(raw, charge, action, deadline, drain);
            }
          }
        }
      }
    }
    if (!draining && live()) send(["ack"]);
  }
  const link: { start: Stop; stop: Stop; probe?: Stop } = {
    start() {
      let connected: Port;
      try {
        connected = connect(attempt, !!checked);
      } catch (cause) {
        return fail("retry", cause);
      }
      if (!live()) return connected.close();
      port = connected;
      const detach = port.listen((message) => {
        try {
          receive(message as Reply);
        } catch (cause) {
          fail("decode", cause);
        }
      });
      if (!live()) return detach();
      unlisten = detach;
      // Include sibling subscriptions made in the same turn, even if start is synchronous.
      queueMicrotask(() => {
        if (!port || !live()) return;
        const routes: Route[] = [];
        prepare(routes);
        opening = next;
        if (gate) gate.prepare = prepare;
        send(["start", attempt.limits, attempt.refresh, routes]);
      });
    },
    stop() {
      if (gate?.prepare === prepare) gate.prepare = undefined;
      draining?.();
      held.clear();
      sinks.clear();
      pending.clear();
      try {
        unlisten();
        send(["stop"]);
      } finally {
        port?.close();
        port = undefined;
      }
    },
  };
  return link;
}

interface Lease {
  recover?: Delivery["recover"];
  rejected?: Delivery["rejected"];
  held?: boolean;
  skipped?: boolean;
  controller: AbortController;
  release: Stop;
}

/** Run the connection here for a client on the other end of the port.
 * @example
 * const serve = (source: Source<Events>, port: Port, scope: Scope) => host(source, port, scope);
 */
export function host(
  source: Source<Events>,
  port: Port,
  scope: Scope,
  decode?: (event: string, raw: unknown) => unknown,
  shared?: Shared,
): Stop {
  const spec = source as Definition;
  if (spec.localOnly) throw new TypeError(spec.localOnly);
  const { clock } = scope;
  const controller = new AbortController();
  const leases = new Map<number, Lease>();
  const routes = new Map<number, Route>();
  let ticket = 0,
    revision = 0,
    closing = false;
  let join: ((sink: Sink) => Stop) | undefined, online: AbortController | undefined;
  let link: Link | undefined,
    unlisten: Stop = noop;
  let queue: ReturnType<typeof batch> | undefined;
  type Commit = Extract<Control, ["commit", ...unknown[]]>;
  let group: Commit | undefined;
  function safe(cause: unknown) {
    try {
      return structuredClone(cause);
    } catch {
      return new TypeError("Check the input.");
    }
  }
  function flushGroup() {
    const message = group;
    group = undefined;
    if (message) send(message);
  }
  const gate: Relay & Omit<Gate, "slots" | "name" | "borrow" | "follow"> = {
    update: noop,
    // Never forward callback arguments or application errors over the port.
    report: () => send(["listener"]),
    drain: () => queue?.flush(),
    announce: (reason, cause) => send(["closing", reason, cause]),
    rooms: (fallback, timeout) => send(["rooms", fallback, timeout]),
    endRoom(events, answer, cause, notice) {
      const ids: number[] = [];
      let system: number | undefined;
      for (const { id, event, key } of routes.values()) {
        const sink = events.get(event);
        if (sink && sink.key === key && leases.has(id)) {
          ids.push(id);
          if (event === "system") system = id;
        }
      }
      if (!ids.length) return;
      const reply: Commit = [
        "commit",
        ids,
        answer === "ended" || answer === "refused" ? answer : "loss",
        safe(cause),
      ];
      if (system && notice) queue!.push(system, ...notice, false, undefined, { terminal: reply });
      else send(reply);
    },
    set buffered(_: true) {
      send(["buffered"]);
    },
    expect: (at?: number) => send(at === undefined ? ["expect"] : ["expect", at]),
    down: () => send(["down"]),
  };
  const live = () => !closing && !controller.signal.aborted && !scope.signal.aborted;

  function stop() {
    if (controller.signal.aborted) return;
    scope.signal.removeEventListener("abort", stop);
    controller.abort();
    if (shared?.peers.delete(routes)) shared.gate.prepare?.();
    queue?.clear();
    unlisten();
    try {
      disconnect();
    } finally {
      try {
        link?.stop();
      } finally {
        port.close();
      }
    }
  }
  function post(reply: Reply) {
    if (controller.signal.aborted || scope.signal.aborted) return;
    try {
      port.send(reply);
    } catch {
      try {
        port.send([
          "fail",
          reply[0] === "fail" ? reply[1] : "retry",
          "Check that the port can clone the input.",
        ]);
      } catch {
        // A dead port cannot carry its own failure. Its owner detects the disconnect.
      } finally {
        stop();
      }
    }
  }
  function send(reply: Control) {
    if (live()) queue?.control(reply);
  }
  function fail(reason: Failure, cause?: unknown) {
    if (!live()) return;
    closing = true;
    const finish = () => {
      post(["fail", reason, cause]);
      stop();
    };
    if (queue) queue.finish(reason === "overflow", finish);
    else finish();
  }
  function leave(id: number, reconnect = false) {
    if (!reconnect) routes.delete(id);
    const lease = leases.get(id);
    if (!lease) return;
    leases.delete(id);
    lease.controller.abort();
    lease.release();
  }
  function disconnect() {
    join = undefined;
    online?.abort();
    online = undefined;
    for (const id of routes.keys()) {
      try {
        leave(id, live());
      } catch (cause) {
        fail("retry", cause);
      }
    }
  }
  function acquire(route: Route) {
    const { id } = route;
    if (!live() || !join || leases.has(id)) return;
    const lease: Lease = { controller: new AbortController(), release: noop };
    leases.set(id, lease);
    const needed = () => live() && !!join && leases.get(id) === lease;
    let holding = false;
    function accepts() {
      if (!needed()) return false;
      // A held lease drops its values, so the page has nothing to prepare for yet.
      if (holding && !lease.held) {
        holding = false;
        send(["prepare", id]);
      }
      return true;
    }
    function forwards() {
      if (!accepts()) return false;
      flushGroup();
      if (!lease.held) return true;
      if (!lease.skipped) {
        lease.skipped = true;
        send(["skipped", id]);
      } else send(["beat"]);
      return false;
    }
    function deliver(
      raw: unknown,
      bytes = size(raw),
      decoded: boolean | Stop = false,
      deadline?: number,
    ) {
      if (forwards()) queue!.push(id, raw, bytes, decoded === true, deadline ?? gate.until);
    }
    const sink: Delivery = {
      ...route,
      id: ++ticket,
      signal: lease.controller.signal,
      needed(hold) {
        holding = !!hold;
        return needed() && !lease.held;
      },
      finish(cause) {
        if (accepts()) send(["finish", id, safe(cause)]);
      },
      problem(cause, data, bytes = 1, _decoded, deadline = gate.until) {
        if (forwards()) queue!.push(id, data, bytes, false, deadline, { problem: safe(cause) });
      },
      commit(pending, answer, cause, at) {
        if (!needed()) return;
        if (!pending.length || !group || group[2] !== answer) {
          flushGroup();
          group = ["commit", [], answer, safe(cause)];
          if (at !== undefined) group.push(at);
          pending.push(flushGroup);
        }
        group[1].push(id);
      },
      deliver,
      receive: (raw, bytes) => deliver(raw, bytes),
      joined: () => {
        holding = false;
        if (needed()) send(["joined", id]);
      },
      lost: () => {
        if (needed()) send(["lost", id]);
      },
      refuse(cause) {
        if (needed()) send(["refuse", id, safe(cause)]);
      },
    };
    try {
      const release = join(sink);
      lease.recover = sink.recover;
      lease.rejected = sink.rejected;
      if (needed()) lease.release = release;
      else release();
    } catch (cause) {
      fail("retry", cause);
    }
  }
  function ready(acquireSink: (sink: Sink) => Stop): Online {
    const interval = new AbortController();
    const active = () => live() && interval === online;
    if (!live() || online) interval.abort();
    else {
      online = interval;
      join = acquireSink;
      // The opening routes were sent together. Only later joins need a revision.
      send(revision ? ["ready", !!link?.probe, revision] : ["ready", !!link?.probe]);
      for (const route of routes.values()) acquire(route);
      gate.flush?.();
    }
    return {
      signal: interval.signal,
      beat() {
        if (active()) send(["beat"]);
      },
      expect(at) {
        if (spec["eventradio.v1.adapter"].owner === "owned" && active()) send(["expect", at]);
      },
      down() {
        if (!active()) return;
        disconnect();
        send(["down"]);
      },
    };
  }
  function add(route: Route) {
    if (!route) return false;
    const { id, event, key } = route;
    if (
      !positive(id) ||
      routes.has(id) ||
      typeof event !== "string" ||
      !event ||
      (key !== undefined && typeof key !== "string")
    )
      return false;
    routes.set(id, { id, event, ...(key !== undefined && { key }) });
    return true;
  }
  function receive(command: Command) {
    if (!live()) return;
    switch (command[0]) {
      case "start": {
        if (queue) return;
        const [, limits, refresh, initial] = command;
        if (
          command.length !== 4 ||
          !limits ||
          !positive(limits.bytes) ||
          !positive(limits.count) ||
          !positive(limits.ageMs) ||
          typeof refresh !== "boolean" ||
          !Array.isArray(initial)
        )
          return fail("decode");
        for (const route of initial) if (!add(route)) return fail("decode");
        shared?.peers.set(routes, gate);
        shared?.gate.prepare?.();
        queue = batch(scope, limits, post, () => fail("overflow"), routes, decode);
        const attempt = {
          clock,
          limits,
          refresh,
          live,
          ready,
          fail,
          signal: controller.signal,
          gate,
          rebuild: () => send(["rebuild"]),
          retryAfter: (ms: number, from: "now" | "failure" = "failure") =>
            send(["retryAfter", ms, from]),
        };
        const create = spec["eventradio.v1.adapter"].create(scope);
        if (!live()) return;
        const next = create(attempt);
        if (!live()) return next.stop();
        link = next;
        next.start();
        break;
      }
      case "join":
        if (!queue || command.length !== 2 || !add(command[1])) return fail("decode");
        revision = command[1].id;
        shared?.gate.prepare?.();
        acquire(routes.get(revision)!);
        break;
      case "flush":
        gate.flush?.();
        break;
      case "recover":
        leases.get(command[1])?.recover?.(command[2]);
        break;
      case "rejected":
        leases.get(command[1])?.rejected?.();
        break;
      case "hold":
      case "resume": {
        const lease = leases.get(command[1]);
        if (!lease) break;
        lease.held = command[0] === "hold";
        lease.skipped = false;
        if (!lease.held) send(["resumed", command[1]]);
        break;
      }
      case "drain":
        fail("overflow");
        break;
      case "leave":
        leave(command[1]);
        shared?.gate.prepare?.();
        break;
      case "stop":
        stop();
        break;
      case "ack":
        queue?.ack();
        break;
      case "probe":
        link?.probe?.();
    }
  }
  if (scope.signal.aborted) stop();
  else {
    scope.signal.addEventListener("abort", stop);
    unlisten = port.listen((message) => {
      try {
        receive(message as Command);
      } catch (cause) {
        fail("retry", cause);
      }
    });
    if (!live()) unlisten();
  }
  return stop;
}
