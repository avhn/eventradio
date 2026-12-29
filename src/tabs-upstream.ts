import { identity, type Delivery } from "./channel.js";
import { createClient } from "./client.js";
import { noop } from "./list.js";
import type { Shared } from "./remote.js";
import { mirror, type RoomGate, settle } from "./rooms.js";
import { keyed, source, type Definition } from "./rules.js";
import { entries, gateOf, type Gate, type Outage } from "./source.js";
import { policy, size } from "./time.js";
import type { Attempt, Channel, Link, Online, Scope, Stop } from "./types.js";

type Input = Parameters<Delivery["deliver"]> | { problem: Parameters<Delivery["problem"]> };
type Notice = "wait" | "problem" | "end" | "link";
/** These phases describe a connection that is down without having ended. */
export const outages: readonly Outage["phase"][] = [
  "connecting",
  "waiting",
  "rebuilding",
  "offline",
];
type Publish = (kind: Notice, body: unknown) => void;

// Mirror the catalog without running the application rules. Only a receiving
// tab can decode or project a sample for its own listeners.
function catalog(spec: Definition) {
  const rules = spec["eventradio.v1.source"];
  let control = "control";
  while (Object.hasOwn(rules, control)) control += "_";
  const input = (raw: unknown) => raw as Input;
  const byKey = keyed(input);
  const events = Object.create(null) as Record<string, typeof input | typeof byKey>;
  events[control] = input;
  for (const [event, rule] of entries(rules))
    events[event] = typeof rule === "object" && "key" in rule ? byKey : input;
  return { control, events };
}

/** Keep one retry policy and one set of upstream joins for a login in this tab.
 * @example
 * const share = (spec: Definition, scope: Scope, attempt: Attempt) => upstream(spec, scope, gateOf(attempt));
 */
export function upstream(spec: Definition, scope: Scope, gate: ReturnType<typeof gateOf>) {
  const { name, report } = gate;
  const shared: Shared = {
    gate,
    peers: new Map(),
    accepts: (event, key, keys) =>
      available(event, key) &&
      (key === undefined || keys < identity(connection).host.policy.maxKeys),
  };
  const { clock } = scope;
  const { control, events } = catalog(spec);
  const adapter = spec["eventradio.v1.adapter"];
  const waiting = new Set<Stop>();
  let owner: Attempt["live"] | undefined,
    publish: Publish = noop;
  let slots: typeof gate.slots;
  let groups: ReturnType<typeof mirror> | undefined;
  let register: ((attempt: Attempt, local: boolean) => void) | undefined;
  // Resolve a terminal answer against the leases that were present at receipt.
  const destinations = new Map<
    Delivery,
    {
      local: boolean;
      failed?: boolean;
      cause?: unknown;
      commit: (pending: Stop[], at?: number) => void;
    }
  >();
  function flush() {
    for (const relay of shared.peers.values()) relay.drain();
  }
  let until = -Infinity;
  // The upstream lease of each channel. Its adapter hears when a tab rejects a value.
  const inputs = new Set<Delivery>();
  let terminal: { reason: "complete" | "refused" | "unsupported"; cause: unknown } | undefined;

  function wait(at: number) {
    // A custom adapter can ask for a delay that ends past the last safe time.
    const time = Math.min(at, Number.MAX_SAFE_INTEGER);
    if (Number.isFinite(at) && time > until) {
      until = time;
      publish("wait", time);
    }
    return time;
  }
  const feed = source(
    {
      owner: adapter.owner,
      create() {
        let make: ReturnType<typeof adapter.create> | undefined;
        return (attempt) => {
          // A retry can run before the stolen lock's rejection on a waking page.
          const live = () => attempt.live() && !!owner?.();
          const idle = { start: noop, stop: noop };
          if (!live()) return idle;
          // The core commits retryAt before abort, then notifies listeners. One
          // of those listeners can pause this tab before a status watch runs.
          attempt.signal.addEventListener("abort", remember, { once: true });
          make ??= adapter.create(scope);
          if (!live()) return idle;
          const request: Attempt & { shared: typeof shared } = {
            ...attempt,
            shared,
            live,
            retryAfter(ms, from) {
              if (!live()) return;
              attempt.retryAfter(ms, from);
              if (from === "now" && live()) wait(clock.now() + ms);
            },
            fail(reason, cause) {
              if (!live()) return;
              if (reason === "refused" || reason === "complete" || reason === "unsupported") {
                terminal = { reason, cause };
                // The owner's last listener may leave synchronously during fail.
                flush();
                publish("end", reason);
              }
              attempt.fail(reason, cause);
            },
            ready(join) {
              // Register every waiting destination before the first upstream join
              // can synchronously supply its snapshot. Later subscribers get no replay.
              slots = gateOf(attempt).slots;
              if (live()) for (const open of waiting) open();
              return attempt.ready((sink) => {
                if (sink.event === control) {
                  sink.joined();
                  return noop;
                }
                const input = sink as Delivery;
                const original = { ...input };
                inputs.add(input);
                input.signal.addEventListener("abort", () => inputs.delete(input), { once: true });
                const deliver: Delivery["deliver"] = (...args) => {
                  if (live())
                    original.deliver(args, args[1] ?? size(args[0]), false, args[3], args[4]);
                };
                // Every tab gets the same cause, and the same order of last value and answer.
                function answered(cause: unknown, failed = false) {
                  if (!live() || sink.signal.aborted) return false;
                  for (const [target, state] of destinations)
                    if (target.event === input.event && target.key === input.key)
                      Object.assign(state, { cause, failed });
                  return true;
                }
                // Keep the lease itself: the adapter also writes timeout and recovery hooks.
                Object.assign(input, {
                  deliver,
                  receive: (raw, bytes) => deliver(raw, bytes),
                  problem(...problem) {
                    if (live()) original.deliver({ problem }, problem[2] ?? 1);
                  },
                  finish(error) {
                    if (answered(error, error !== undefined)) original.finish(error);
                  },
                  refuse(error) {
                    if (answered(error)) original.refuse(error);
                  },
                } satisfies Partial<Delivery>);
                return live() ? join(input) : noop;
              });
            },
          };
          const inner = gateOf(attempt) as Gate & RoomGate & { announce?: Stop };
          inner.announce = () => {
            gate.closing = inner.closing!;
            for (const relay of shared.peers.values()) relay.announce(gate.closing[0], undefined);
          };
          inner.rooms = (fallback) => {
            register = (attempt, local) => {
              if (local) groups = mirror(attempt, fallback);
              else (gateOf(attempt) as RoomGate).rooms?.(fallback, false);
            };
            // The synthetic connection subscription must not join the default room.
            const track = inner.track!;
            inner.track = (slot, host) => (slot.event === control ? noop : track(slot, host));
          };
          inner.endRoom = (events, answer, cause, notice) => {
            if (answer !== "ended" && answer !== "refused") return;
            for (const relay of shared.peers.values())
              relay.endRoom?.(events, answer, cause, notice);
            flush();
            const group = groups?.get(groups.name(events.values().next().value!));
            if (group) settle(group, answer, cause, notice);
          };
          const link = make(request);
          return {
            ...(link.probe && {
              probe() {
                if (live()) link.probe?.();
              },
            }),
            start() {
              if (live()) link.start();
            },
            stop: () => link.stop(),
          };
        };
      },
    },
    events,
    { ...policy(spec.policy), keepMs: 0 },
  );
  const client = createClient(
    { [name]: feed },
    {
      clock,
      lifecycle({ wake }) {
        // Only this tab's active lease can wake the upstream connection.
        gate.network = () => {
          if (owner) wake();
        };
        return () => {
          delete gate.network;
        };
      },
      onError({ code, event, cause }) {
        // A terminal answer already reports through the receiving client.
        if (code === "refused" || code === "unsupported") return;
        publish("problem", [code, event]);
        report(code, event, cause);
      },
    },
  );
  scope.signal.addEventListener("abort", client.end, { once: true });
  const status = client.status[name]!;
  // Every tab shows why there is no connection. It reads open when its own link is ready.
  let outage: Outage | undefined;
  function share({ phase, retryAt }: Outage) {
    outage = undefined;
    if (!outages.includes(phase)) return;
    outage = { phase, retryAt: retryAt === null ? null : wait(retryAt) };
    gate.follow?.(outage);
    publish("link", outage);
  }
  status.subscribe(remember);
  function remember() {
    // Tell the tabs before they lose their links, so none of them shows offline in between.
    share(status.getSnapshot());
  }
  const channels = client.events[name]!;
  const connection = channels[control] as Channel<Input>;

  function available(event: string, key: string | undefined) {
    const entry = channels[event];
    return (
      !!entry &&
      event !== control &&
      (typeof entry === "function" ? typeof key === "string" : key === undefined)
    );
  }
  function join(sink: Delivery, live: Attempt["live"], local: boolean) {
    const { event, key } = sink;
    if (!available(event, key)) {
      sink.refuse();
      return noop;
    }
    const entry = channels[event]!;
    const channel = typeof entry === "function" ? entry(key!) : entry;
    const losses = channel.status.getSnapshot().losses;
    let answer: "active" | "retry" | "refused" | "ended" | undefined;
    function commit(pending: Stop[], at?: number) {
      const health = channel.status.getSnapshot();
      if (at === undefined) {
        if (answer || health.phase !== "active") return;
        answer = "active";
      } else {
        if (answer === "retry" || health.losses === losses || health.phase !== "waiting") return;
        answer = "retry";
      }
      sink.commit(pending, answer, undefined, at);
    }
    function check() {
      if (!live() || sink.signal.aborted) return;
      const health = channel.status.getSnapshot();
      if (answer === health.phase || answer === "retry") return;
      if (health.phase === "refused" || health.phase === "ended") {
        answer = health.phase;
        function finish(target: Delivery, state = destinations.get(target)) {
          if (answer === "ended" || state?.failed) target.finish(state?.cause);
          else target.refuse(state?.cause);
        }
        // The owner's callback may immediately give the lock back.
        for (const [peer, state] of destinations) {
          if (!state.local && peer.event === event && peer.key === key) {
            destinations.delete(peer);
            finish(peer, state);
          }
        }
        if (local) {
          flush();
          finish(sink);
        }
      } else {
        let at: number | undefined;
        if (health.phase !== "active") {
          if (health.losses === losses || connection.status.getSnapshot().phase !== "active")
            return;
          for (const slot of slots)
            if (slot.event === event && slot.key === key && Number.isFinite(slot.retry)) {
              at = slot.retry;
              break;
            }
          if (at === undefined) return sink.lost();
        } else if (!groups) {
          answer = "active";
          return sink.joined();
        }
        // Upstream commits the room before the first observer runs. Mirror that barrier
        // in every tab, including the owner, before releasing any notifications.
        const pending: Stop[] = [];
        if (groups) {
          const room = groups.name(sink);
          for (const [target, state] of destinations)
            if (groups.name(target) === room) state.commit(pending, at);
        } else commit(pending, at);
        for (const finish of pending) finish();
      }
    }
    sink.rejected = () => {
      for (const input of inputs)
        if (input.event === event && input.key === key) input.rejected?.();
    };
    const unwatch = channel.status.subscribe(check);
    destinations.set(sink, { local, commit });
    try {
      const leave = channel.on((value) => {
        // A presence roster can publish before the corresponding status notification.
        if (!answer) check();
        if (!live() || sink.signal.aborted) return;
        if (Array.isArray(value)) sink.deliver(...value);
        else sink.problem(...value.problem);
      });
      check();
      return () => {
        destinations.delete(sink);
        unwatch();
        leave();
      };
    } catch (error) {
      destinations.delete(sink);
      unwatch();
      throw error;
    }
  }
  function attach(attempt: Attempt, send?: Publish): Link {
    let online: Online | undefined;
    let detach = noop,
      stop = noop;
    function open() {
      if (!attempt.live() || online) return;
      register?.(attempt, !!send);
      online = attempt.ready((sink) => join(sink as Delivery, attempt.live, !!send));
      if (!attempt.live()) online.down();
    }
    function change() {
      if (!attempt.live()) return;
      const { phase } = connection.status.getSnapshot();
      if (phase === "active") open();
      else if (terminal) attempt.fail(terminal.reason, send ? terminal.cause : undefined);
      else if (phase !== "joining") {
        const old = online;
        online = undefined;
        old?.down();
      }
    }
    function start() {
      if (!attempt.live()) return;
      waiting.add(open);
      detach = connection.status.subscribe(change);
      // Only the owner opens the control subscription. The peers register
      // their demand even while a new owner is waiting out a server minimum.
      if (send) {
        owner = attempt.live;
        publish = send;
        connect();
      }
      change();
    }
    function connect() {
      const ms = until - clock.now();
      if (!attempt.live()) return;
      if (ms > 0) share({ phase: "waiting", retryAt: until });
      if (!attempt.live()) return;
      const release = ms > 0 ? clock.after(ms, connect) : connection.on(noop);
      if (!attempt.live()) return release();
      stop = release;
    }
    return {
      start,
      stop() {
        waiting.delete(open);
        detach();
        if (send) {
          owner = undefined;
          publish = noop;
        }
        online?.down();
        stop();
      },
    };
  }
  return { attach, shared, wait, deadline: () => until, outage: () => outage };
}
