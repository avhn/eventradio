import type { Delivery } from "./channel.js";
import { createClient } from "./client.js";
import { noop } from "./list.js";
import { keyed, source, type Definition } from "./rules.js";
import { entries, type gateOf } from "./source.js";
import { size } from "./time.js";
import type { Attempt, Channel, Link, Online, Route, Scope, Sink, Stop } from "./types.js";

type Input = Parameters<Delivery["deliver"]>;
type Notice = "wait" | "problem" | "end" | "deny";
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
  const shared = { gate, peers: new Set<ReadonlyMap<number, Route>>() };
  const { clock } = scope;
  const { control, events } = catalog(spec);
  const adapter = spec["eventradio.v1.adapter"];
  const waiting = new Set<Stop>();
  let owner: Attempt["live"] | undefined,
    publish: Publish = noop;
  let until = -Infinity;
  let terminal: { reason: "complete" | "refused" | "unsupported"; cause: unknown } | undefined;

  function wait(at: number) {
    if (Number.isFinite(at) && at > until) {
      until = at;
      publish("wait", at);
    }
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
                publish("end", reason);
              }
              attempt.fail(reason, cause);
            },
            ready(join) {
              // Register every waiting destination before the first upstream join
              // can synchronously supply its snapshot. Later subscribers get no replay.
              if (live()) for (const open of waiting) open();
              return attempt.ready((sink) => {
                if (sink.event === control) {
                  sink.joined();
                  return noop;
                }
                const input = sink as Delivery;
                const deliver: Delivery["deliver"] = (...args) => {
                  if (live())
                    input.deliver(args, args[1] ?? size(args[0]), false, args[3], args[4]);
                };
                const route: Delivery = {
                  ...input,
                  deliver,
                  receive: (raw, bytes) => deliver(raw, bytes),
                  refuse() {
                    if (!live() || sink.signal.aborted) return;
                    publish("deny", [sink.event, sink.key]);
                    sink.refuse();
                  },
                };
                return live() ? join(route) : noop;
              });
            },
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
    { ...spec.policy, keepMs: 0 },
  );
  const client = createClient(
    { [name]: feed },
    {
      clock,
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
  function remember() {
    const at = status.getSnapshot().retryAt;
    if (at !== null) wait(at);
  }
  const channels = client.events[name]!;
  const connection = channels[control] as Channel<Input>;

  function join(sink: Sink, live: Attempt["live"]) {
    const { event, key } = sink;
    const entry = channels[event];
    if (
      !entry ||
      event === control ||
      (typeof entry === "function" ? typeof key !== "string" : key !== undefined)
    ) {
      sink.refuse();
      return noop;
    }
    const channel = typeof entry === "function" ? entry(key!) : entry;
    const losses = channel.status.getSnapshot().losses;
    let answer: "active" | "refused" | undefined;
    function check() {
      if (!live()) return;
      const health = channel.status.getSnapshot();
      if (health.phase === "active" || health.phase === "refused") {
        if (answer === health.phase) return;
        answer = health.phase;
        if (health.phase === "active") sink.joined();
        else sink.refuse();
      } else if (health.losses !== losses && connection.status.getSnapshot().phase === "active")
        sink.lost();
    }
    const unwatch = channel.status.subscribe(check);
    try {
      const leave = channel.on((value) => {
        if (live()) (sink as Delivery).deliver(...value);
      });
      check();
      return () => {
        unwatch();
        leave();
      };
    } catch (error) {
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
      online = attempt.ready((sink) => join(sink, attempt.live));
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
  return { attach, shared, wait, deadline: () => until };
}
