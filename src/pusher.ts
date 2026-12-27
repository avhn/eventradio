import type { Delivery } from "./channel.js";
import { address, unresolved } from "./address.js";
import { noop } from "./list.js";
import { rooms } from "./rooms.js";
import { source } from "./rules.js";
import { object, socketLink } from "./socket-link.js";
import { positive, size } from "./time.js";
import { version } from "./version.js";
import type { Attempt, Checked, Decision, Events, Online, Sink, Source, Stop } from "./types.js";
import type { Frame, SocketOptions } from "./websocket.js";

type Credentials = {
  /** Sign the request for this connection, not the previous one. */
  readonly socketId: string;
  /** Cancel the request when it is no longer needed. */
  readonly signal: AbortSignal;
  /** Refresh the login before signing this request. Other signers wait for this one. */
  readonly refresh: boolean;
};

type Result<T> = T | "refused" | "refresh" | PromiseLike<T | "refused" | "refresh">;

/** Ask your server for signatures. Never put an app secret in the client. Return "refresh"
 * for an expired login and "refused" for a permanent denial. Throw for a temporary failure.
 * @example
 * const options: PusherOptions = { channel: "news", silenceMs: 30000 };
 */
export interface PusherOptions extends Omit<SocketOptions, "protocol" | "ping" | "close"> {
  /** Use this channel for unkeyed events. The default is the event's name. */
  readonly channel?: string;
  /** Sign in the user on each connection before joining any channels. */
  readonly signIn?: (request: Credentials) => Result<{
    /** Return the signature from the user authentication endpoint. */
    readonly auth: string;
    /** Keep the signed JSON string, including the user's string id, unchanged. */
    readonly user_data: string;
  }>;
  /** Authorize each private or presence channel once per subscription, including after reconnects.
   * Return "refused" to stop just this channel. Throw to retry it. Return "refresh" to reconnect
   * with fresh credentials for all channels. */
  readonly authorize?: (
    request: Credentials & {
      /** Send this full channel name, including the prefix, to your server. */
      readonly channel: string;
    },
  ) => Result<{
    /** Return the signature for the channel and socket id. */
    readonly auth: string;
    /** For presence, return the signed JSON string containing user_id or use signIn. */
    readonly channel_data?: string;
  }>;
}

const success = "pusher_internal:subscription_succeeded";
const signed = /^(private|presence)-/;

interface Subscription {
  readonly channel: string;
  readonly events: Map<string, Delivery>;
  readonly request: AbortController;
  state: "preparing" | "joining" | "active" | "refused" | "retry";
}

function unpack(data: unknown): unknown {
  if (typeof data !== "string") return data;
  try {
    return JSON.parse(data);
  } catch {
    // Application data can also be plain text.
    return data;
  }
}

function user(data: unknown) {
  if (typeof data !== "string") return;
  const value = unpack(data);
  if (object(value) && typeof value.id === "string") return value.id;
}

function member(data: string) {
  const value = unpack(data);
  if (!object(value)) return false;
  const id = value.user_id;
  return typeof id === "string" ? !!id : Number.isSafeInteger(id);
}

function roster(data: unknown) {
  if (!object(data) || !object(data.presence)) return false;
  const { hash, count } = data.presence;
  return object(hash) && count === Object.keys(hash).length;
}

function session(
  attempt: Attempt,
  options: PusherOptions,
  url: URL,
  registry: ReturnType<typeof rooms>,
) {
  const { live, fail, clock, signal } = attempt;
  const gate = registry.bind(attempt);
  const { authorize, signIn } = options;
  const subscriptions = new Map<string, Subscription>();
  const waiting = new Set<Subscription>();
  let refresh = attempt.refresh && !signIn;
  let refreshing: Subscription | undefined;
  let opened = false,
    socketId = "",
    signingIn: string | undefined,
    online: Online | undefined;
  const timeout = options.answerTimeoutMs ?? 30000;
  let idle = 0,
    due = Infinity,
    scheduled = Infinity,
    timer: Stop | undefined;

  function close(code: number): Decision {
    if (code === 4000 && url.protocol === "ws:") {
      url.protocol = "wss:";
      return "now";
    }
    if (code >= 4000 && code < 4100) return "refused";
    if (code >= 4100 && code < 4200) attempt.retryAfter(1000, "now");
    return code >= 4200 && code < 4300 ? "now" : "retry";
  }

  function create(write: (frame: Frame) => void) {
    function send(event: string, data: unknown = {}) {
      if (!live()) return;
      try {
        write(JSON.stringify({ event: `pusher:${event}`, data }));
      } catch (cause) {
        fail("retry", cause);
      }
    }

    // The server's idle clock starts before sign-in. Until ready, the source is still
    // enforcing the opening deadline, so check the answer deadline here as well.
    function active() {
      if (!live()) return false;
      if (online || clock.now() < due + timeout) return true;
      fail("retry");
      return false;
    }
    function schedule(at: number) {
      if (at >= scheduled || !live()) return;
      timer?.();
      scheduled = at;
      timer = clock.after(Math.max(0, at - clock.now()), probe);
    }
    function probe() {
      if (!active()) return;
      scheduled = Infinity;
      if (clock.now() < due) return schedule(due);
      if (!online) schedule(due + timeout);
      send("ping");
    }
    function activity(at: number) {
      due = at + idle;
      online?.expect(due + timeout);
      schedule(due);
    }

    function answer(
      room: Subscription,
      state: "active" | "refused" | "retry",
      cause?: unknown,
      initial?: Stop,
    ) {
      room.state = state;
      const pending: Stop[] = [];
      if (state === "refused") {
        const group = registry.get(room.channel);
        gate.endRoom?.(room.events, "refused", cause);
        if (!group) return;
        group.refused = true;
        // Include passive watchers and events waiting for their next delivery lease.
        for (const slot of group.members) {
          const wanted = slot.wants(true);
          pending.push(slot.retire("refused"));
          if (wanted) pending.push(() => group.host.report("refused", slot.event, cause));
        }
        pending.push(group.host.update);
      } else {
        let retryAt: number | undefined;
        for (const sink of room.events.values())
          retryAt = sink.commit(pending, state === "retry" ? "loss" : state, cause, retryAt);
        initial?.();
      }
      for (const finish of pending) finish();
    }
    // A shared signature or roster cannot be replaced for just one member.
    function renew(room: Subscription, invalid?: Delivery, retryAt?: number) {
      const subscribed = room.state === "active" || room.state === "joining";
      room.state = "retry";
      const pending: Stop[] = [];
      for (const sink of room.events.values())
        retryAt =
          sink.commit(pending, sink === invalid ? "decode" : "retry", undefined, retryAt) ??
          retryAt;
      if (subscribed) send("unsubscribe", { channel: room.channel });
      for (const finish of pending) finish();
    }
    function needed(room: Subscription) {
      // Signing can finish during keepMs. Only a listener can start a new subscription.
      for (const sink of room.events.values()) if (sink.needed()) return true;
      return false;
    }
    // Register every wanted event before a synchronous signer or wire can answer the room.
    function flush() {
      delete gate.flush;
      for (const room of waiting) {
        if (refreshing && signed.test(room.channel)) continue;
        if (waiting.delete(room) && needed(room)) void subscribe(room);
      }
    }
    function resume(room: Subscription) {
      if (refreshing !== room) return;
      refreshing = undefined;
      if (live()) flush();
    }
    async function subscribe(room: Subscription) {
      const {
        channel,
        request: { signal },
      } = room;
      try {
        let auth = "",
          channel_data: string | undefined;
        if (signed.test(channel)) {
          const event = room.events.keys().next().value;
          if (!authorize) return answer(room, "refused", new Error(`Set authorize for ${event}.`));
          const renewLogin = refresh;
          if (renewLogin) {
            refresh = false;
            refreshing = room;
          }
          const result = await authorize({ socketId, channel, signal, refresh: renewLogin });
          if (!live() || signal.aborted) return;
          if (typeof result !== "string") ({ auth, channel_data } = result);
          if (!needed(room)) return;
          if (result === "refused") return answer(room, "refused");
          if (result === "refresh") return fail(result);
          if (
            typeof auth !== "string" ||
            !auth ||
            (channel_data !== undefined && typeof channel_data !== "string") ||
            (channel.startsWith("presence-") &&
              (channel_data === undefined ? !signIn : !member(channel_data)))
          )
            return answer(
              room,
              "refused",
              new Error(`Return a signature and signed presence data for ${event}.`),
            );
        }
        room.state = "joining";
        for (const sink of room.events.values()) sink.preparing = false;
        send("subscribe", { channel, auth, channel_data });
      } catch (cause) {
        if (live() && !signal.aborted && needed(room)) answer(room, "retry", cause);
      } finally {
        resume(room);
      }
    }
    function join(input: Sink) {
      const sink = input as Delivery;
      const { event } = sink;
      const channel = registry.name(sink);
      const encrypted = channel.startsWith("private-encrypted-");
      if (encrypted || !/^[\w=@,.;-]{1,164}$/.test(channel)) {
        const reason = encrypted
          ? `Encrypted channels are not supported. Check ${event}.`
          : `Check the Pusher channel name for ${event}.`;
        sink.finish(new Error(reason));
        return noop;
      }
      const previous = subscriptions.get(channel);
      const room: Subscription = previous ?? {
        channel,
        events: new Map(),
        request: new AbortController(),
        state: "preparing",
      };
      const baseline = event === success && channel.startsWith("presence-");
      sink.preparing = room.state === "preparing";
      sink.recover = (retryAt) => {
        if (room.state === "preparing" || (baseline && room.state === "active"))
          renew(room, undefined, retryAt);
      };
      room.events.set(event, sink);
      if (!previous) {
        subscriptions.set(channel, room);
        waiting.add(room);
        gate.flush = flush;
      } else if (room.state === "active") {
        if (baseline) renew(room);
        else sink.joined();
      } else if (room.state === "retry") {
        sink.preparing = true;
        sink.lost();
      }
      return () => {
        if (room.events.get(event) !== sink) return;
        room.events.delete(event);
        if (room.events.size) return;
        subscriptions.delete(channel);
        waiting.delete(room);
        if (room.state === "active") send("unsubscribe", { channel });
        // A reply names only the channel. It must not confirm a later subscription.
        if (room.state === "joining") attempt.rebuild();
        room.request.abort();
        resume(room);
      };
    }
    async function login(authenticate: NonNullable<PusherOptions["signIn"]>) {
      try {
        const result = await authenticate({ socketId, signal, refresh: attempt.refresh });
        if (!active()) return;
        if (typeof result === "string") return fail(result);
        const { auth, user_data } = result;
        signingIn = user(user_data);
        if (!signingIn || typeof auth !== "string" || !auth)
          return fail("unsupported", "Return a signature and a string user id.");
        send("signin", { auth, user_data });
      } catch (cause) {
        fail("retry", cause);
      }
    }
    function read(message: unknown, bytes: number, at: number) {
      if (!object(message)) return fail("decode");
      const { event, channel, data } = message;
      if (
        typeof event !== "string" ||
        !event ||
        (channel !== undefined && (typeof channel !== "string" || !channel))
      )
        return fail("decode");
      const room = channel === undefined ? undefined : subscriptions.get(channel);
      if (event === "pusher:error") {
        const info = unpack(data);
        if (!object(info)) return fail("decode");
        const { code } = info;
        // A message alone has no retry policy. The following close may supply one.
        if (code === undefined && typeof info.message === "string") return;
        if (typeof code !== "number" || !Number.isInteger(code)) return fail("decode");
        // Soketi also uses the watchlist warning code for a failed presence join.
        if (room?.state === "joining" && code === 4302 && info.type === "ServerError")
          return answer(room, "retry");
        if (channel && code === 4009) {
          if (room?.state === "joining" || room?.state === "active") answer(room, "refused");
          return;
        }
        if (code < 4300) fail(close(code));
        return;
      }
      if (event === "pusher:connection_established") {
        const info = unpack(data);
        if (
          socketId ||
          channel ||
          !object(info) ||
          typeof info.socket_id !== "string" ||
          !/^\d+\.\d+$/.test(info.socket_id) ||
          typeof info.activity_timeout !== "number" ||
          !positive(info.activity_timeout * 1000)
        )
          return fail("decode");
        socketId = info.socket_id;
        idle = Math.min(options.silenceMs ?? 120000, info.activity_timeout * 1000);
        activity(at);
        if (signIn) return void login(signIn);
      } else if (event === "pusher:signin_success") {
        const info = unpack(data);
        if (!signingIn || channel || !object(info) || user(info.user_data) !== signingIn)
          return fail("decode");
        signingIn = undefined;
      } else {
        if (!socketId) return fail("decode");
        if (event === "pusher:ping") return send("pong");
        if (!room || (room.state !== "joining" && room.state !== "active")) return;
        if (event === "pusher:subscription_error") {
          if (room.state !== "joining") return;
          const info = unpack(data);
          const status = object(info) ? info.status : undefined;
          return answer(
            room,
            status === 401 || status === 403 || status === 4009 ? "refused" : "retry",
          );
        }
        const sink = room.events.get(event);
        if (event === success) {
          if (room.state !== "joining") return;
          const initial = unpack(data);
          if (room.channel.startsWith("presence-") && !roster(initial))
            return renew(room, sink ?? room.events.values().next().value);
          return answer(room, "active", undefined, () => {
            if (initial !== undefined) sink?.receive(initial, bytes);
          });
        }
        if (!sink) return;
        // Reverb sends a cache miss with just the event and channel.
        if (data === undefined && event !== "pusher:cache_miss") return fail("decode");
        return sink.receive(unpack(data), bytes);
      }
      online = attempt.ready(join);
      online.expect(due + timeout);
    }
    function receive(frame: Frame) {
      if (!active()) return;
      const at = clock.now();
      const bytes = size(frame);
      if (bytes > attempt.limits.bytes) return fail("overflow");
      if (!opened || typeof frame !== "string") return fail("decode");
      try {
        if (idle) activity(at);
        read(JSON.parse(frame), bytes, at);
        online?.beat();
      } catch (cause) {
        fail("decode", cause);
      }
    }
    return {
      open() {
        opened = true;
      },
      receive,
      stop() {
        timer?.();
        if (gate.flush === flush) delete gate.flush;
        waiting.clear();
      },
    };
  }
  return socketLink(attempt, url.href, options, create, undefined, close);
}

/** Receive Pusher Channels protocol 7 events. Laravel Reverb and Soketi serve this protocol too.
 * Give the socket URL through `/app/KEY`. Use wire event names and the channel name as the key.
 * Events on the same channel share one subscription. For a presence roster and its changes,
 * listen for pusher_internal:subscription_succeeded, pusher_internal:member_added and
 * pusher_internal:member_removed. Encrypted channels are not supported.
 *
 * A close from 4000 to 4099 stops retries, except that 4000 upgrades ws to wss once.
 * Codes from 4100 to 4199 wait at least a second. Codes from 4200 to 4299 request an
 * immediate retry. Repeated failures still back off until the connection is stable.
 * The shorter of silenceMs (120000 by default) and the server's activity timeout determines
 * when to ping. Any message within answerTimeoutMs (30000 by default) answers the ping.
 * @example
 * const feed = pusher("wss://example.org/app/key", { price: keyed(Number) });
 * const live = createClient({ feed });
 * live.events.feed.price("stocks").on(console.log);
 */
export function pusher<const E extends Events>(
  endpoint: string,
  events: Checked<E>,
  options: PusherOptions = {},
): Source<E> {
  return source(
    {
      owner: "owned",
      create() {
        const registry = rooms(options.channel);
        const url = address(endpoint);
        if (!url)
          return ({ fail }) => ({ start: () => fail("unsupported", unresolved), stop: noop });
        url.protocol = url.protocol.replace("http", "ws");
        url.searchParams.set("protocol", "7");
        url.searchParams.set("client", "js-eventradio");
        url.searchParams.set("version", version);
        return (attempt) => session(attempt, options, url, registry);
      },
    },
    events,
    options,
  );
}
