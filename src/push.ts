import { identifier, readHint } from "./hint.js";
import { noop } from "./list.js";
import { projection, source, type Projector } from "./rules.js";
import { bounded } from "./time.js";
import type { Limits, Projection, Source, Stop } from "./types.js";

/** A push can ask the app to refresh. It contains no event data or position.
 * Use 1 to 128 ASCII letters, digits, underscores or hyphens for each identifier.
 * @example
 * const notice: Hint = { audience: "login_7", id: "D7" };
 */
export interface Hint {
  /** This opaque identifier changes on every login, even for the same account. */
  readonly audience: string;
  /** Use the same identifier for repeated notices of one operation. */
  readonly id: string;
}

/** Listen for hints from the service worker that currently controls this page.
 * On a first visit without a controller, accept only the active worker registered for this page.
 * This never registers a worker, subscribes to push or asks for permission.
 * @example
 * const alerts = push(serviceWorker, { audience: "login_7" });
 */
export function serviceWorker(receive: (raw: unknown) => void): Stop {
  const workers = navigator.serviceWorker;
  let listening = true;
  function message({ source, origin, data }: MessageEvent<unknown>) {
    if (!source || origin !== location.origin) return;
    const hint = readHint(data);
    if (!hint) return;
    function check(registration?: ServiceWorkerRegistration) {
      if (listening && source === (workers.controller ?? registration?.active)) receive(hint);
    }
    if (workers.controller) check();
    else void workers.getRegistration().then(check, noop);
  }
  workers.addEventListener("message", message);
  return () => {
    listening = false;
    workers.removeEventListener("message", message);
  };
}

/** Pass a function that subscribes to a producer and returns its cleanup.
 * Pass the notification's data. Only audience and id reach listeners. Other audiences are ignored.
 * A hint never proves freshness. Refresh independently after any loss, even if no hint arrives.
 * Duplicate suppression is local to this session. For one alert across tabs and restarts,
 * claim the operation in shared storage before showing it.
 * @example
 * const alerts = push(serviceWorker, { audience: "login_7" });
 * const desk = createClient({ alerts });
 * desk.events.alerts.hint.on(({ id }) => console.log("Check operation", id));
 * desk.end();
 * @example
 * declare function listen(read: (notice: { data?: unknown }) => void): Stop;
 * const alerts = push(receive => listen(notice => receive(notice.data)), { audience: "login_8" });
 */
export function push(
  listen: (receive: (raw: unknown) => void) => Stop,
  options: {
    /** Accept only hints for this login. End the client before switching accounts. */
    readonly audience: string;
    /** Limit recent hints and pending deliveries. Defaults are 256 hints, 64 KiB and ten minutes. */
    readonly limits?: Partial<Limits>;
  },
): Source<{
  /** Listen for operations to check with the server. */
  readonly hint: Projection<Hint, Hint>;
}> {
  const { audience } = options;
  const limits = bounded(options.limits, { count: 256, bytes: 65536, ageMs: 600000 });
  if (!identifier(audience))
    throw new TypeError("Push hint: Use 1 to 128 ASCII letters, digits, _ or - for the login.");
  return source(
    {
      owner: "borrowed",
      create: () => (attempt) => ({
        start() {
          attempt.ready((sink) => {
            sink.joined();
            if (sink.signal.aborted) return noop;
            return listen((raw) => {
              if (sink.signal.aborted) return;
              const hint = readHint(raw);
              if (hint?.audience === audience) sink.receive(hint, audience.length + hint.id.length);
            });
          });
        },
        stop: noop,
      }),
    },
    {
      hint: projection<Hint, Hint>({
        // Ingress already checked the audience before charging the channel's queue.
        decode: (raw) => raw,
        "eventradio.v1.project": recentHints,
      }),
    },
    { limits },
  );
}

// The channel outlives a listener or a pause. Only admitted hints consume an id.
function recentHints(): Projector {
  const recent = new Map<string, number>();
  let bytes = 0,
    last = -Infinity;
  return {
    input(value, writer) {
      const hint = value as Hint;
      const { limits } = writer;
      const now = writer.clock.now();
      if (now < last) {
        recent.clear();
        bytes = 0;
      }
      last = now;
      for (const [id, expires] of recent) {
        if (expires > now) break;
        recent.delete(id);
        bytes -= hint.audience.length + id.length;
      }
      if (recent.has(hint.id)) return writer.trace?.("duplicate");
      const size = hint.audience.length + hint.id.length;
      if (recent.size >= limits.count || bytes + size > limits.bytes)
        return writer.lost("overflow");
      bytes += size;
      recent.set(hint.id, now + limits.ageMs);
      writer.publish(hint, "unknown", hint);
      writer.trace?.("hint");
    },
    stop(reason) {
      if (reason === "end") recent.clear();
    },
  };
}
