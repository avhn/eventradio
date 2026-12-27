import type { Delivery } from "./channel.js";
import type { Definition, Plan } from "./rules.js";
import type { Attempt, Events, Health, Scope, Sink, Source, Stop } from "./types.js";

export interface Input {
  data: unknown;
  bytes?: number | undefined;
  deadline?: number | undefined;
  expire?: Stop | undefined;
  send: (corrupt?: boolean) => void;
}

type Receive = (input: Input) => void;
type Join = (attempt: Attempt, route: Pick<Sink, "event" | "key" | "signal">) => Receive;

interface Sampling {
  active?: boolean;
  bind?: (signal: AbortSignal) => Receive;
}

// A store reads from its projector. Its decoder and input are the same no-op,
// even if the store came from another copy of the package.
function samples(plan: Plan, store: Sampling): Plan {
  return {
    ...plan,
    "eventradio.v1.project"(...args) {
      const observer = plan["eventradio.v1.project"](...args);
      if (!observer.joined || observer.input !== plan.decode) return observer;
      store.active = true;
      let version = 0,
        delivered = false;
      let health: Health["freshness"];
      return {
        ...observer,
        joined(writer, invalidate, ...rest) {
          const receive = store.bind!(writer.signal);
          function sample(state: unknown, freshness: Health["freshness"], change?: unknown) {
            health = freshness;
            if (change === undefined) {
              if (delivered) writer.publish(state, freshness);
              return;
            }
            delivered = false;
            const current = ++version;
            function commit() {
              if (!writer.live()) return;
              delivered = current === version;
              (writer.commit ?? writer.publish)(state, delivered ? health : "stale", change);
            }
            // An immediate change is already in the channel's serial queue.
            // A timer must enter it again, even if another listener ran that timer.
            let inline = true;
            receive({
              data: change,
              send(corrupt) {
                if (corrupt) {
                  if (writer.live()) writer.lost("decode");
                } else if (inline) commit();
                else writer.run(commit);
              },
            });
            inline = false;
          }
          observer.joined!(
            { ...writer, publish: sample, commit: sample },
            () => {
              health = "stale";
              invalidate();
            },
            ...rest,
          );
        },
      };
    },
  };
}

// Local producers bypass the decoder for checked values. Buffered packets can also
// carry an earlier deadline and their own expiry action. Preserve both paths.
// Keep the lease itself, because the adapter adds its hooks to the object it gets.
function wrap(attempt: Attempt, sink: Delivery, receive: Receive): Delivery {
  const original = { ...sink };
  const deliver: Delivery["deliver"] = (data, bytes, decoded, deadline, expire) => {
    if (sink.signal.aborted || !attempt.live() || sink.signal.aborted) return;
    receive({
      data,
      bytes,
      deadline,
      expire,
      send(corrupt) {
        original.deliver(corrupt ? null : data, bytes, !corrupt && decoded, deadline, expire);
      },
    });
  };
  return Object.assign(sink, {
    deliver,
    receive: (raw: unknown, bytes?: number) => deliver(raw, bytes),
  });
}

// Keep the original attempt's private fields, the producer claim and the exact
// delivery capability. The wrapper's log belongs to one session.
export function intercept<E extends Events>(
  source: Source<E>,
  start: (scope: Scope) => Join,
): Source<E> {
  const spec = source as Source<E> & Definition;
  const adapter = spec["eventradio.v1.adapter"];
  const events = spec["eventradio.v1.source"];
  const update = Object.getOwnPropertyDescriptor(events, "update")?.value as Plan | undefined;
  const store: Sampling = {};
  let owner: Scope | undefined;
  const wrapped: Definition & Source<E> = {
    ...spec,
    claim(scope, label) {
      if (owner && owner !== scope)
        throw new Error(`${label}: Make a fresh test wrapper for each session.`);
      spec.claim?.(scope, label);
      owner = scope;
    },
    "eventradio.v1.adapter": {
      owner: adapter.owner,
      create(scope) {
        const attach = start(scope);
        const make = adapter.create(scope);
        return (attempt) =>
          make({
            ...attempt,
            ready: (join) =>
              attempt.ready((sink) => {
                if (store.active && sink.event === "update") {
                  store.bind = (signal) => attach(attempt, { event: sink.event, signal });
                  sink.signal.addEventListener(
                    "abort",
                    () => {
                      delete store.bind;
                    },
                    { once: true },
                  );
                  return join(sink);
                }
                return join(wrap(attempt, sink as Delivery, attach(attempt, sink)));
              }),
          });
      },
    },
  };
  if (typeof update?.["eventradio.v1.project"] === "function") {
    const fields = Object.getOwnPropertyDescriptors(events);
    Object.assign(wrapped, {
      "eventradio.v1.source": Object.create(null, {
        ...fields,
        update: { ...fields.update, value: samples(update, store) },
      }) as E,
    });
  }
  return wrapped;
}
