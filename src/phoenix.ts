import type { Delivery } from "./channel.js";
import { rooms, settle } from "./rooms.js";
import { source } from "./rules.js";
import { badInterval, object, socketLink } from "./socket-link.js";
import { positive, size } from "./time.js";
import type { Attempt, Checked, Decision, Events, Online, Sink, Source, Stop } from "./types.js";
import type { Frame, SocketOptions, webSocket } from "./websocket.js";

/** Use the key as the Phoenix topic. Events on one topic share a join and its parameters.
 * @example
 * const options: PhoenixOptions = { topic: "room:lobby", params: () => ({ limit: 20 }) };
 */
export interface PhoenixOptions extends Omit<SocketOptions, "protocol" | "ping" | "silenceMs"> {
  /** Join this topic for unkeyed events. The default is the event name. */
  readonly topic?: string;
  /** Send a heartbeat this often in milliseconds. Use a positive integer. The default is 25000. */
  readonly heartbeatMs?: number;
  /** This is the earlier name of heartbeatMs, which wins if you set both.
   * @deprecated Use heartbeatMs, the name in every source that has this option. */
  readonly heartbeatIntervalMs?: number;
  /** Return the join payload for each new subscription, including after reconnecting.
   * For Supabase Realtime, include config and the current access_token here. Throw to retry
   * just this topic. */
  readonly params?: (topic: string) => Readonly<Record<string, unknown>>;
  /** Classify a rejected join instead of using the default rules. Return "refused" or "retry"
   * for this topic only. Return "refresh" or "now" to reconnect with new credentials. */
  readonly joinError?: (response: unknown, topic: string) => Decision;
}

type Registry = ReturnType<typeof rooms>;

interface Topic {
  readonly topic: string;
  readonly group: ReturnType<Registry["get"]>;
  readonly ref: string;
  readonly events: Map<string, Delivery>;
  active: boolean;
  rejecting?: boolean;
  filters?: Record<string, unknown>[];
  ids?: Map<number, Record<string, unknown>[]>;
}

function invalid(): never {
  throw new TypeError("Check the Phoenix version 2 frame.");
}

function parse(text: string): unknown {
  return JSON.parse(text);
}

// Phoenix server pushes, replies and broadcasts have different length headers. Supabase
// adds kind 4 with optional JSON metadata and a choice of binary or JSON body.
function binary(frame: ArrayBuffer) {
  const view = new DataView(frame);
  const kind = view.getUint8(0);
  const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
  let at = kind === 0 ? 4 : kind === 2 ? 3 : 5;
  let field = 1;
  function text() {
    const length = view.getUint8(field++);
    const value = decoder.decode(new Uint8Array(frame, at, length));
    at += length;
    return value;
  }
  const join = kind < 2 ? text() : null;
  const ref = kind === 1 ? text() : null;
  const topic = text();
  const event = text();
  if (kind === 4 && topic.startsWith("realtime:")) {
    const meta = text();
    const encoding = view.getUint8(4);
    if (encoding > 1) invalid();
    return [
      null,
      null,
      topic,
      "broadcast",
      {
        event,
        type: "broadcast",
        ...(meta && { meta: parse(meta) }),
        payload: encoding ? parse(decoder.decode(new Uint8Array(frame, at))) : frame.slice(at),
      },
    ];
  }
  if (kind > 2) invalid();
  const data = frame.slice(at);
  return kind === 1
    ? [join, ref, topic, "phx_reply", { status: event, response: data }]
    : [join, ref, topic, event, data];
}

function identity(
  { event, schema, table, filter, select }: Record<string, unknown>,
  projection = select,
) {
  return JSON.stringify([event, schema, table, filter, projection]);
}

// Use the JSON that went on the wire, not mutable parameters or a second call to toJSON.
// Realtime collapses duplicate filters before assigning ids in request order.
function subscription(room: Topic, frame: string) {
  const request = parse(frame) as unknown[];
  const params = request[4];
  const config = object(params) && params.config;
  if (!object(config) || !Array.isArray(config.postgres_changes)) return frame;
  const unique = new Set<string>();
  const filters: Record<string, unknown>[] = [];
  for (const filter of config.postgres_changes) {
    if (!object(filter)) invalid();
    const key = identity(filter);
    if (!unique.has(key)) filters.push(filter);
    unique.add(key);
  }
  room.filters = filters;
  if (filters.length === config.postgres_changes.length) return frame;
  config.postgres_changes = filters;
  return JSON.stringify(request);
}

function matches(room: Topic, changes: unknown) {
  const { filters = [] } = room;
  if (changes === undefined) return !filters.length;
  if (!Array.isArray(changes)) invalid();
  if (filters.length !== changes.length) return false;
  room.ids = new Map();
  for (const [index, change] of changes.entries()) {
    if (
      !object(change) ||
      typeof change.id !== "number" ||
      !Number.isSafeInteger(change.id) ||
      change.id < 0
    )
      invalid();
    const filter = filters[index]!;
    if (identity(filter) !== identity(change, change.select ?? filter.select)) return false;
    // Realtime derives the id from the filter. Distinct filters can share it.
    const group = room.ids.get(change.id);
    if (group) group.push(filter);
    else room.ids.set(change.id, [filter]);
  }
  delete room.filters;
  return true;
}

function covers(filter: Record<string, unknown>, data: Record<string, unknown>) {
  const { event, schema, table } = filter;
  return (
    typeof data.type === "string" &&
    (event === "*" ||
      (typeof event === "string" && event.toUpperCase() === data.type.toUpperCase())) &&
    (schema == null || schema === "*" || !("schema" in data) || schema === data.schema) &&
    (table == null || table === "*" || !("table" in data) || table === data.table)
  );
}

function rejection(reason: unknown, realtime: boolean): Decision {
  if (typeof reason !== "string") return "retry";
  if (/^(unauthorized|forbidden|unmatched topic)$/i.test(reason)) return "refused";
  if (!realtime) return "retry";
  if (/^(InvalidJWT(Expiration|Token): .*expired|Token has expired)/i.test(reason))
    return "refresh";
  // A token check on an active channel returns a message without the join error code.
  if (/^Fields .*required in JWT|^JWT claim .* is invalid/.test(reason)) return "refused";
  switch (reason.split(":", 1)[0]) {
    case "You no longer have permission to read from this Channel topic":
    case "The token provided is not a valid JWT":
    case "Failed to validate JWT signature":
    case "Token expiration time is invalid":
    case "Unauthorized":
    case "MalformedJWT":
    case "JwtSignatureError":
    case "InvalidJWTExpiration":
    case "InvalidJWTToken":
    case "TopicNameRequired":
    case "TenantNotFound":
    case "RealtimeDisabledForTenant":
    case "RealtimeDisabledForConfiguration":
    case "PrivateOnly":
    case "InvalidJoinPayload":
      return "refused";
    default:
      return "retry";
  }
}

function session(
  attempt: Attempt,
  options: PhoenixOptions,
  write: (frame: Frame) => void,
  registry: Registry,
  interval: number,
) {
  const topics = new Map<string, Topic>();
  const gate = registry.bind(attempt, true);
  const requests = new Set<Topic>();
  const { clock, live, fail } = attempt;
  const timeout = options.answerTimeoutMs ?? 10000;
  let online: Online | undefined, cancel: Stop | undefined, pending: string | undefined;
  let pulse = 0,
    next = 0;

  // Only a reply with the outstanding ref proves liveness. The source enforces the
  // deadline even if a sleeping tab delays the timer or the reply arrives late.
  function heartbeat() {
    if (!live() || !online) return;
    const now = clock.now();
    if (now < next) {
      online.expect(next + timeout);
      if (live()) cancel = clock.after(next - now, heartbeat);
    } else {
      online.expect(now + timeout);
      next = now + interval;
      pending = `h${++pulse}`;
      send(JSON.stringify([null, pending, "phoenix", "heartbeat", {}]));
    }
  }

  function send(frame: Frame) {
    try {
      if (live()) write(frame);
    } catch (cause) {
      fail("retry", cause);
    }
  }
  function leave({ topic, ref }: Topic) {
    send(JSON.stringify([ref, `l${ref}`, topic, "phx_leave", {}]));
  }
  function join(sink: Sink) {
    const { event, id } = sink;
    const topic = registry.name(sink);
    let room = topics.get(topic);
    if (!room) {
      room = {
        topic,
        group: registry.get(topic),
        ref: String(id),
        events: new Map(),
        active: false,
      };
      topics.set(topic, room);
      if (!requests.size) gate.flush = flush;
      requests.add(room);
    }
    const { events } = room;
    const member = sink as Delivery;
    member.timeout = () => end(room, "timeout");
    events.set(event, member);
    if (room.active) sink.joined();
    return () => {
      if (events.get(event) !== sink || topics.get(topic) !== room) return;
      events.delete(event);
      if (events.size) return;
      topics.delete(topic);
      if (!requests.delete(room)) leave(room);
    };
  }

  // A wire may synchronously answer a join and push its snapshot from inside send.
  function flush() {
    delete gate.flush;
    for (const room of requests) {
      const { topic, ref } = room;
      try {
        const params = options.params?.(topic) ?? {};
        if (!live()) return;
        for (const member of room.events.values()) member.needed();
        if (!requests.has(room)) continue;
        const frame = JSON.stringify([ref, ref, topic, "phx_join", params]);
        if (!live() || !requests.delete(room)) continue;
        if (size(frame) > attempt.limits.bytes) return fail("overflow");
        send(topic.startsWith("realtime:") ? subscription(room, frame) : frame);
      } catch (cause) {
        end(room, "retry", cause);
      }
    }
  }

  function end(
    room: Topic,
    how: Decision | "ended" | "rejoin" | "timeout",
    cause?: unknown,
    notice?: [unknown, number],
  ) {
    const { topic, group } = room;
    if (!live() || topics.get(topic) !== room) return;
    if (how === "refresh" || how === "now") return fail(how, cause);
    topics.delete(topic);
    const sent = !requests.delete(room);
    const before = sent && (how === "rejoin" || how === "timeout") ? () => leave(room) : undefined;
    gate.endRoom?.(room.events, how, cause, notice);
    if (!group) return before?.();
    settle(group, how, cause, gate.endRoom ? undefined : notice, before);
  }

  function read(frame: Frame, bytes: number) {
    const input = typeof frame === "string" ? parse(frame) : binary(frame);
    if (!Array.isArray(input) || input.length !== 5) invalid();
    const [joinRef, ref, topic, event, payload] = input as unknown[];
    if (
      (joinRef !== null && typeof joinRef !== "string") ||
      (ref !== null && typeof ref !== "string") ||
      typeof topic !== "string" ||
      !topic ||
      typeof event !== "string" ||
      !event
    )
      invalid();
    if (topic === "phoenix" && joinRef === null && ref !== null) {
      if (event === "heartbeat") {
        if (!object(payload)) invalid();
        send(JSON.stringify([null, ref, topic, "phx_reply", { status: "ok", response: {} }]));
      }
      if (
        event === "phx_reply" &&
        ref === pending &&
        object(payload) &&
        payload.status === "ok" &&
        object(payload.response)
      ) {
        pending = undefined;
        heartbeat();
      }
      return;
    }
    const room = topics.get(topic);
    if (!room || (joinRef !== null && joinRef !== room.ref) || requests.has(room)) return;
    const { events } = room;
    const member = events.get(event);
    const realtime = topic.startsWith("realtime:");
    if (
      room.active &&
      realtime &&
      event === "system" &&
      object(payload) &&
      (payload.status === "error" || payload.status === "timeout")
    ) {
      if (payload.extension === "system") {
        const { message } = payload;
        const how = rejection(message, true);
        // A permission denial outranks a retry, even inside the warning listener.
        if (how === "refused") return end(room, how, message, [payload, bytes]);
        if (room.rejecting) return;
        room.rejecting = true;
        member?.receive(payload, bytes);
        if (message === "Server requested disconnect") return fail("retry", message);
        if (topics.get(topic) !== room) return;
        return end(room, how, message);
      }
      // The server retries database subscriptions without interrupting broadcasts.
      if (!room.rejecting && payload.extension === "postgres_changes")
        events.get("postgres_changes")?.problem(payload.message);
    }
    if (room.rejecting) return;
    if (event === "phx_reply") {
      if (room.active || ref !== room.ref) return;
      if (!object(payload) || !("response" in payload)) invalid();
      const response = object(payload.response) ? payload.response : undefined;
      // Phoenix has no channel process to provide a join ref for an unmatched topic.
      if (!joinRef && !(payload.status === "error" && response?.reason === "unmatched topic"))
        return;
      if (payload.status === "error") {
        // The classifier can reenter the wire. This join already has its answer.
        room.rejecting = true;
        let how: Decision;
        try {
          how =
            options.joinError?.(payload.response, topic) ?? rejection(response?.reason, realtime);
        } catch (cause) {
          return end(room, "retry", cause);
        }
        return end(room, how, payload.response);
      }
      if (payload.status !== "ok" || !response) invalid();
      if (realtime && !matches(room, response.postgres_changes)) return end(room, "rejoin");
      const pending: Stop[] = [];
      room.active = true;
      for (const member of events.values()) member.commit(pending, "active");
      for (const finish of pending) finish();
      return;
    }
    if (event === "phx_error" || event === "phx_close") {
      if (!joinRef || (ref !== null && ref !== room.ref)) return;
      if (!object(payload)) invalid();
      return end(room, event === "phx_close" ? "ended" : "retry", payload);
    }
    if (event.startsWith("phx_")) return;
    if (!room.active) {
      if (member) end(room, "rejoin");
      return;
    }
    if (
      realtime &&
      event === "broadcast" &&
      (!object(payload) ||
        payload.type !== "broadcast" ||
        typeof payload.event !== "string" ||
        !("payload" in payload) ||
        ("meta" in payload && !object(payload.meta)))
    )
      invalid();
    if (realtime && event === "postgres_changes") {
      if (!object(payload) || !Array.isArray(payload.ids) || !object(payload.data)) invalid();
      if (!payload.ids.length) return end(room, "rejoin");
      let covered = false;
      let checked: Set<number> | undefined;
      for (const id of payload.ids) {
        const filters = typeof id === "number" && room.ids?.get(id);
        if (!filters) return end(room, "rejoin");
        if (covered || checked?.has(id)) continue;
        if (filters.length > 1) (checked ??= new Set()).add(id);
        for (const filter of filters) {
          if (covers(filter, payload.data)) {
            covered = true;
            break;
          }
        }
      }
      if (!covered) return;
    }
    if (member) {
      if (room.group) room.group.failures = 0;
      member.receive(payload, bytes);
    }
  }

  // One join ref covers several event sinks. Keep their lifetimes together rather than
  // asking the server to replace a topic each time another event gets a listener.
  return {
    open(login?: Frame) {
      if (!live() || online) return;
      if (login !== undefined) send(login);
      if (!live()) return;
      online = attempt.ready(join);
      next = clock.now() + interval;
      heartbeat();
    },
    receive(frame: Frame) {
      if (!live()) return;
      const bytes = size(frame);
      if (bytes > attempt.limits.bytes) return fail("overflow");
      try {
        read(frame, bytes);
        online?.beat();
      } catch (cause) {
        fail("decode", cause);
      }
    },
    stop() {
      cancel?.();
      if (gate.flush === flush) delete gate.flush;
      requests.clear();
      topics.clear();
    },
  };
}

/** Receive Phoenix Channels messages. Give the full WebSocket URL with vsn=2.0.0. Use wire
 * event names and the topic as the key. For presence, listen for presence_state and
 * presence_diff. The decoder receives the payload of each message, not a merged list.
 *
 * Topics starting with `realtime:` use Supabase Realtime. The decoder receives the full
 * broadcast or postgres_changes payload. Put all requested filters in config.postgres_changes.
 * Identical filters share a binding. A change must match a confirmed binding's operation
 * and any schema and table named in the change. Listen for system messages to see database
 * subscription errors. The server can retry those while broadcasts continue.
 *
 * A heartbeat needs a matching answer within answerTimeoutMs. Set heartbeatMs
 * to change the default interval of 25000 ms.
 * A crash retries the whole topic together. An unmatched topic or permission denial erases
 * its values and stops all its events for this login. A final system message still reaches
 * listeners but is not cached. Other join errors back off unless joinError says otherwise.
 * A clean channel close ends that topic. A socket close retries unless close says otherwise.
 * An expired Realtime token asks the endpoint for fresh credentials before rejoining.
 * @example
 * const chat = phoenix("wss://example.org/socket/websocket?vsn=2.0.0", { line: keyed(String) });
 * const live = createClient({ chat });
 * live.events.chat.line("room:lobby").on(console.log);
 * @example
 * declare function readChange(raw: unknown): { text: string };
 * const db = phoenix("wss://db.example/realtime/v1/websocket?apikey=public&vsn=2.0.0",
 *   { postgres_changes: readChange }, {
 *     topic: "realtime:notes",
 *     params: () => ({ config: { postgres_changes: [{ event: "INSERT", schema: "public", table: "notes" }] } }),
 *   });
 * const live = createClient({ db });
 * live.events.db.postgres_changes.on(change => console.log(change.text));
 */
export function phoenix<const E extends Events>(
  endpoint: Parameters<typeof webSocket>[0],
  events: Checked<E>,
  options: PhoenixOptions = {},
): Source<E> {
  return source(
    {
      owner: "owned",
      create() {
        const registry = rooms(options.topic);
        const option = options.heartbeatMs === undefined ? "heartbeatIntervalMs" : "heartbeatMs";
        const { [option]: interval = 25000 } = options;
        return (attempt) => {
          if (!positive(interval)) return badInterval(attempt, option);
          return socketLink(attempt, endpoint, options, (write) =>
            session(attempt, options, write, registry, interval),
          );
        };
      },
    },
    events,
    options,
  );
}
