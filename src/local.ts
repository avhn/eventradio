import { input } from "./input.js";
import { source, type InputRule } from "./rules.js";
import type { Checked, Limits, Payload, Source } from "./types.js";

/** Make a local input for one session. Attach its source to the client before sending events.
 * @example
 * const bus = local({ count: Number });
 * const client = createClient({ desk: bus.source });
 * client.events.desk.count.on(console.log);
 * bus.emit("count", 3);
 * client.end();
 */
export function local<const E extends Readonly<Record<string, InputRule>>>(
  events: Checked<E>,
  limits?: Partial<Limits>,
): {
  /** Add this source to one client. Create a new input for the next login. */
  readonly source: Source<E>;
  /** Supply a trusted value that has already passed the decoder. */
  readonly emit: (
    ...args: {
      [K in keyof E & (string | number)]: [event: `${K}`, value: Payload<E[K]>, bytes?: number];
    }[keyof E & (string | number)]
  ) => void;
  /** Pass external input through the decoder. The optional size is in bytes. */
  readonly raw: (event: `${keyof E & (string | number)}`, input: unknown, bytes?: number) => void;
} {
  const bus = input();
  const spec = source<E>(
    {
      owner: "borrowed",
      create: () => (attempt) => ({
        start() {
          attempt.ready((sink) => {
            const leave = bus.join(sink);
            sink.joined();
            return leave;
          });
        },
        stop() {},
      }),
    },
    events,
    limits && { limits },
  );
  return {
    source: Object.assign(spec, { claim: bus.claim }),
    emit: (event: string, value: unknown, bytes?: number) =>
      bus.send(event, undefined, value, bytes, true),
    raw: (event, value, bytes) => bus.send(event, undefined, value, bytes, false),
  };
}
