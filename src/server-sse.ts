import { noop, thenable } from "./list.js";
import {
  natural,
  type HistoryOptions,
  type ServerData,
  type ServerPosition,
} from "./server-history.js";
import { streamHistory, type StreamEntry, type StreamStore } from "./stream-history.js";
import { streamReader, type StreamFrame, type StreamReader } from "./stream-reader.js";
import { defaults, whole } from "./time.js";
import type { Clock, Keyed, Limits, Rule, Stop, Valid } from "./types.js";

export type { HistoryOptions, ServerPosition } from "./server-history.js";
export type { StreamEntry, StreamStore } from "./stream-history.js";

/** Set the retention and delivery limits separately. Use one stream per audience.
 * @example
 * const settings: StreamServerOptions = { history: { epoch: 3, count: 64 }, retryMs: 1000 };
 */
export type StreamServerOptions<Numbered extends boolean = boolean> = {
  /** Allow 256 pending blocks, 262144 wire bytes and 30 seconds per reader by default.
   * As in the sse source, each event must also fit at twice the length of its data string,
   * including the JSON envelope when history is enabled.
   * Shared publishers reserve room for the longest possible position before committing.
   * The opening block has its own slot. An empty queue always admits one control block.
   * Disconnect a slow reader rather than retaining more data. */
  readonly limits?: Partial<Limits> & {
    /** Allow at most this many open responses. The default is 1024. */
    readonly maxClients?: number;
  };
  /** Send this reconnect delay in milliseconds. The default is 3000. */
  readonly retryMs?: number;
  /** Send a comment after this many idle milliseconds. The default is 15000.
   * Set the HTTP server's idle timeout above this delay or disable it for the route. */
  readonly heartbeatMs?: number;
  /** Use this clock for deadlines and retention. Without history the initial id uses the clock time. */
  readonly clock?: Clock;
} & (Numbered extends true
  ? {
      /** Keep a bounded log or supply a shared store. Use a greater epoch after losing the log. */
      readonly history: HistoryOptions | StreamStore;
      /** After a local commit, tell peers to call refresh on the same shared store.
       * Send the notification synchronously. Call refresh after reconnecting to recover missed notices. */
      readonly notify?: Stop;
    }
  : {
      /** Omit history to send JSON values directly without a numbered envelope. */
      readonly history?: never;
      /** Notifications require a shared store. */
      readonly notify?: never;
    });

type StreamPublication<E, Numbered extends boolean> = {
  [K in keyof E & (string | number)]: E[K] extends Keyed<never[], Rule>
    ? never
    : [event: Exclude<`${K}`, "expired" | "">, data: ServerData<E[K], Numbered>];
}[keyof E & (string | number)];

/** Serve one audience. All event names on this stream share one sequence.
 * @example
 * const send = (stream: Stream<{ note: string }>) => stream.publish("note", "Ready");
 */
export interface Stream<E extends object, Numbered extends boolean = false> {
  /** Return a streaming GET response. Only a synchronous true admits a filtered event, including replay. */
  readonly respond: {
    (request: Request, filter?: (...args: StreamPublication<E, Numbered>) => boolean): Response;
    (request: Request, filter: (event: StreamPublication<E, Numbered>[0]) => boolean): Response;
  };
  /** Commit a JSON value and queue it for every connected reader. With history, publish only
   * the data field of a numbered client event. If delivery or notification fails after the
   * commit, follow the error's retry instructions instead of publishing again. */
  readonly publish: (...args: StreamPublication<E, Numbered>) => ServerPosition;
  /** Deliver commits from other processes without republishing them. */
  readonly refresh: Stop;
  /** Read one complete cut of raw SSE data strings. Only expose it to the full authorized audience. */
  readonly replay: (after: number | ServerPosition) =>
    | "expired"
    | {
        /** This is the latest committed position at the start of the read. */
        readonly head: ServerPosition;
        /** A complete reply ends at its head. */
        readonly end: ServerPosition;
        /** Decode each string exactly as for a live event. */
        readonly items: readonly string[];
      };
  /** Read a complete state synchronously at this exact position, without publishing changes. */
  readonly snapshot: <S>(read: (at: ServerPosition) => S & Valid<S>) => {
    /** The state includes every commit through this position. */
    readonly at: ServerPosition;
    /** This is the state returned by the application. */
    readonly state: S;
  };
}

function valid(at: ServerPosition) {
  return !!at && natural(at.epoch) && natural(at.seq);
}

function id(at: ServerPosition) {
  return `${at.epoch}:${at.seq}`;
}

// Two safe integers of up to 16 digits and one colon.
const maxIdLength = 33;

function parse(value: string) {
  if (value.length > maxIdLength) return;
  const [epoch, seq] = value.split(":");
  const at = { epoch: Number(epoch), seq: Number(seq) };
  return valid(at) && id(at) === value ? at : undefined;
}

function checkName(event: string) {
  if (
    typeof event !== "string" ||
    !event ||
    event.length > 256 ||
    event === "expired" ||
    /[\p{Cc}\p{Cs}\u2028\u2029]/u.test(event)
  )
    throw new TypeError(
      "SSE: Use a name of 1 to 256 characters without controls. Reserve expired.",
    );
}

function encode(event: string, data: unknown): StreamEntry {
  checkName(event);
  try {
    // JSON escapes CR, LF and C0. Escape the remaining control and line separator characters too.
    const json = JSON.stringify(data).replace(
      /[\x7f-\x9f\u2028\u2029]/g,
      (c) => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`,
    );
    return { event, json };
  } catch {
    throw new TypeError(`SSE.${event} cannot encode this value. Publish JSON data.`);
  }
}

// A stored fragment must form one JSON value before it can go inside an envelope.
function checkEntry({ event, json }: StreamEntry) {
  checkName(event);
  if (typeof json === "string" && !/[\p{Cc}\p{Cs}\u2028\u2029]/u.test(json)) {
    try {
      JSON.parse(json);
      return;
    } catch {
      // Do not include the stored data in the error.
    }
  }
  throw new TypeError(`Store the original JSON for SSE.${event}.`);
}

function payload({ event, json }: StreamEntry, at: ServerPosition) {
  return `{"at":${JSON.stringify(at)},"event":${JSON.stringify(event)},"data":${json}}`;
}

function expired(head: ServerPosition) {
  return `id: ${id(head)}\nevent: expired\ndata: ${JSON.stringify({ head })}\n\n`;
}

function synchronous<T>(value: T, message = "Read SSE state and notify synchronously."): T {
  if (thenable(value)) {
    Promise.resolve(value).catch(noop);
    throw new TypeError(message);
  }
  return value;
}

/** Serve named events as JSON text. With history each value becomes `{ at, event, data }`.
 * A single id covers all names. For dense ordering, use one event name without filtering.
 * Publish JSON values. A filter sees a fresh copy decoded from that same JSON.
 * Authenticate every request before calling respond. A resume id is not proof of access.
 * The reserved event `expired` asks the reader to fetch a snapshot and resumes at the new head.
 * @example
 * const notices = createStream<{ note: string }>({ history: { epoch: 3, count: 100 } });
 * const serve = (request: Request) => notices.respond(request);
 * notices.publish("note", "Ready");
 */
export function createStream<E extends object>(options: StreamServerOptions<true>): Stream<E, true>;
export function createStream<E extends object>(options?: StreamServerOptions<false>): Stream<E>;
export function createStream<E extends object>(
  options: StreamServerOptions = {},
): Stream<E, boolean> {
  const { clock = defaults, history, retryMs = 3000, heartbeatMs = 15000 } = options;
  const { count = 256, bytes = 262144, ageMs = 30000, maxClients = 1024 } = options.limits ?? {};
  const limits = { count, bytes, ageMs, maxClients };
  for (const option in limits)
    whole("createStream", `limits.${option}`, limits[option as keyof typeof limits]);
  const delays = { heartbeatMs, retryMs };
  for (const option in delays) {
    const ms = delays[option as keyof typeof delays];
    whole("createStream", option, ms);
    if (ms > 2147483647) throw new RangeError(`createStream: Set ${option} to at most 2147483647.`);
  }
  const shared = history && "append" in history;
  const { notify } = options;
  if (notify && !shared) throw new TypeError("Notify peers using a shared SSE store.");
  const store = shared ? history : streamHistory(clock, history);
  const readers = new Set<StreamReader>();
  const open = streamReader(readers, clock, { count, bytes, ageMs }, heartbeatMs);
  const encoder = new TextEncoder();
  let seen = head();

  function head(position = synchronous(store.head())) {
    if (!valid(position)) throw new RangeError("Check the SSE history epoch and sequence.");
    return { epoch: position.epoch, seq: position.seq };
  }
  function frame(entry: StreamEntry, at: ServerPosition, limit = bytes): StreamFrame | undefined {
    if (2 * entry.json.length > limit) return;
    const data = history ? payload(entry, at) : entry.json;
    if (2 * data.length > limit) return;
    const wire = encoder.encode(`id: ${id(at)}\nevent: ${entry.event}\ndata: ${data}\n\n`);
    if (wire.length <= limit) return { entry, bytes: wire };
  }
  function cut(after: ServerPosition, through: ServerPosition) {
    if (!valid(after) || after.epoch !== through.epoch || after.seq > through.seq) return "expired";
    if (after.seq === through.seq) return [];
    const items = synchronous(store.read({ epoch: after.epoch, seq: after.seq }, through));
    if (items === "expired" || items.length !== through.seq - after.seq) return "expired";
    if (shared) for (const item of items) checkEntry(item);
    return items;
  }
  // Stage the whole cut before delivering any of it, both on resume and on a delayed refresh.
  // A partial response would disconnect at exactly the same cursor on every retry.
  function resume(after: ServerPosition, through: ServerPosition) {
    if (through.seq - after.seq > count) return;
    const entries = cut(after, through);
    if (entries === "expired") return;
    const frames: StreamFrame[] = [];
    let total = 0;
    for (const [i, entry] of entries.entries()) {
      const block = frame(entry, { epoch: through.epoch, seq: after.seq + i + 1 });
      if (!block || total + block.bytes.length > bytes) return;
      total += block.bytes.length;
      frames.push(block);
    }
    return frames;
  }
  function broadcast(block: StreamFrame) {
    for (const send of readers) send(block);
  }
  function catchUp(through: ServerPosition) {
    if (readers.size) {
      const frames = resume(seen, through);
      if (frames) for (const block of frames) broadcast(block);
      else broadcast({ bytes: encoder.encode(expired(through)) });
    }
    seen = through;
  }

  return {
    publish(event: string, data: unknown) {
      const entry = encode(event, data);
      const next = { epoch: seen.epoch, seq: seen.seq + 1 };
      // A concurrent append or epoch reset can add digits to both the id and the data.
      const reserve = shared ? 2 * (maxIdLength - id(next).length) : 0;
      const block = frame(entry, next, bytes - reserve);
      if (!block)
        throw new RangeError(`SSE.${event} exceeds the byte limit. Publish a smaller event.`);
      let at = store.append(entry);
      if (shared)
        synchronous(at, "Append SSE history synchronously. Check the store before retrying.");
      let delivery: Error | undefined;
      try {
        at = head(at);
        if (at.epoch !== next.epoch || at.seq !== next.seq) catchUp(head());
        else {
          seen = next;
          broadcast(block);
        }
      } catch (cause) {
        delivery = new Error(`SSE.${event} was committed. Call refresh to retry delivery.`, {
          cause,
        });
      }
      try {
        if (notify) synchronous(notify());
      } catch (cause) {
        if (delivery)
          throw new AggregateError(
            [delivery.cause, cause],
            `${delivery.message} Retry the notification.`,
            { cause },
          );
        throw new Error(`SSE.${event} was committed. Retry only the notification.`, { cause });
      }
      if (delivery) throw delivery;
      return at;
    },
    respond(request, filter) {
      if (request.method !== "GET")
        return new Response(null, { status: 405, headers: { Allow: "GET" } });
      if (request.signal.aborted) return new Response(null, { status: 204 });
      if (readers.size >= maxClients) return new Response(null, { status: 503 });
      const last = request.headers.get("Last-Event-ID");
      const through = head();
      // All live queues must cover the same cut before attaching this reader. A delayed
      // notification must not replay its opening cut or expire it with an older reader.
      catchUp(through);
      const after = last === null ? through : parse(last);
      const replay = after && resume(after, through);
      const first = after && replay ? `id: ${id(after)}\n\n` : expired(through);
      return open(
        request,
        { bytes: encoder.encode(`retry: ${retryMs}\n${first}`) },
        replay ?? [],
        filter as ((event: string, data: unknown) => boolean) | undefined,
      );
    },
    refresh: () => catchUp(head()),
    replay(position) {
      const after = typeof position === "number" ? { epoch: 0, seq: position } : position;
      const through = head();
      const entries = cut(after, through);
      if (entries === "expired") return "expired";
      const items = entries.map((entry, i) =>
        payload(entry, { epoch: through.epoch, seq: after.seq + i + 1 }),
      );
      return { head: through, end: through, items };
    },
    snapshot(read) {
      const at = head();
      return { at, state: synchronous(read(at)) };
    },
  };
}
