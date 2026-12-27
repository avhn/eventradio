import { socketAddress } from "./address.js";
import { noop } from "./list.js";
import { protocol, type Packet } from "./protocol.js";
import type { Shared } from "./remote.js";
import { source } from "./rules.js";
import type { Gate } from "./source.js";
import { badInterval, object, socketLink } from "./socket-link.js";
import { policy, positive, size } from "./time.js";
import type {
  Attempt,
  Checked,
  CredentialRequest,
  Events,
  Policy,
  Route,
  Source,
  Stop,
} from "./types.js";
import type { Frame, SocketOptions } from "./websocket.js";

/** Call a hub method with positional arguments.
 * @example
 * const call: HubCall = { target: "Join", arguments: ["red"] };
 */
export interface HubCall {
  /** Name a method on the hub. */
  readonly target: string;
  /** Send these values in order. The default is an empty list. */
  readonly arguments?: readonly unknown[];
}

/** Choose how to sign in, join groups and start server streams.
 * @example
 * const options: SignalROptions = {
 *   join: ({ key }) => ({ target: "Join", arguments: [key] }),
 *   leave: ({ key }) => ({ target: "Leave", arguments: [key] }),
 * };
 */
export interface SignalROptions
  extends Omit<Policy, "answerTimeoutMs">, Pick<SocketOptions, "make" | "close"> {
  /** Supply a short-lived token for the access_token query parameter on every attempt.
   * Use a secure URL and keep query strings out of logs. Return null to refuse the connection.
   * Any string is sent as a token. */
  readonly accessToken?: (request: CredentialRequest) => string | null | PromiseLike<string | null>;
  /** Call a method and wait for its completion. Values that the hub sends before that are
   * kept in order and delivered after it. A completion with an error refuses only this
   * channel. Return nothing for unsolicited broadcasts. */
  readonly join?: (route: Route) =>
    | (HubCall & {
        /** Start a server stream instead. It becomes active on send and ends on completion. */
        readonly stream?: boolean;
      })
    | undefined;
  /** Call this method to leave a group. A new join for the same channel waits for its
   * completion. Without it, leaving a group reconnects. Streams always send a cancellation. */
  readonly leave?: (route: Route) => HubCall | undefined;
  /** Send a ping this often in milliseconds. Use a positive integer. The default is 15000. */
  readonly heartbeatMs?: number;
  /** This is the earlier name of heartbeatMs, which wins if you set both.
   * @deprecated Use heartbeatMs, the name in every source that has this option. */
  readonly keepAliveMs?: number;
}

const separator = "\x1e";

function encode(message: object) {
  return JSON.stringify(message) + separator;
}

function name({ event, key }: { event: string; key?: string | undefined }) {
  return JSON.stringify([event, key]);
}

function invoke(call: HubCall, type: number, invocationId?: string) {
  return encode({ type, invocationId, target: call.target, arguments: call.arguments ?? [] });
}

function invalid(): never {
  throw new TypeError("Check the SignalR JSON and separators.");
}

function hub(
  attempt: Attempt,
  events: Events,
  options: SignalROptions,
  everyMs: number,
  write: (frame: Frame) => void,
) {
  const { fail, limits, live, clock, gate, shared } = attempt as Attempt & {
    gate: Gate & { announce?: (...answer: NonNullable<Gate["closing"]>) => void };
    shared?: Shared;
  };
  // A group waits for one completion. A stream takes items until its completion instead.
  // A leave keeps the name of its channel.
  const pending = new Map<string, boolean | string>();
  // Until the hub completes a leave, its channel can still receive values from the old group.
  const leaving = new Map<string, Stop>();
  const slots = (shared?.gate ?? gate).slots;
  // Each waiting slot or peer route can claim exactly one join id in the handshake.
  type Demand = { slot: Parameters<typeof slots.has>[0]; starts: number };
  let opening: Map<string, Demand | "peer" | number> | undefined;
  let requested = false,
    ready = false,
    first = false;

  function close(error: unknown, reconnect?: boolean) {
    gate.closing = [reconnect ? "retry" : error ? "refused" : "complete", error];
    gate.announce?.(...gate.closing);
    return noop;
  }

  function read(record: string): Packet | ((ceiling: number) => void) {
    // A later record in the same frame cannot undo an explicit close.
    if (gate.closing) return noop;
    const message: unknown = JSON.parse(record);
    if (!object(message)) invalid();
    const {
      type,
      error,
      target,
      arguments: args,
      invocationId,
      allowReconnect,
      minorVersion,
    } = message;
    if (!ready || type === 7 || type === 3) {
      if (error !== undefined && (typeof error !== "string" || (!error && type !== 7))) invalid();
    }
    if (!ready) {
      if ("type" in message || (minorVersion !== undefined && !Number.isSafeInteger(minorVersion)))
        invalid();
      if (error) return close(error);
      ready = true;
      return { type: "ready" };
    }
    if (typeof type !== "number" || !positive(type)) invalid();
    if (type === 7) {
      if (allowReconnect !== undefined && typeof allowReconnect !== "boolean") invalid();
      return close(error || undefined, allowReconnect);
    }
    if (type > 3) return noop;
    if (invocationId !== undefined && (typeof invocationId !== "string" || !invocationId))
      invalid();
    if (type === 1) {
      if (typeof target !== "string" || !target || !Array.isArray(args)) invalid();
      if (invocationId)
        return () =>
          session.send(
            encode({
              type: 3,
              invocationId,
              error: "Send notifications without an invocation id.",
            }),
          );
      if (!Object.hasOwn(events, target) || session.routes.get(target)?.size === 0) return noop;
      const rule = events[target];
      let values: readonly unknown[] = args;
      let key: string | undefined;
      if (typeof rule === "object" && "key" in rule) {
        if (typeof values[0] !== "string") invalid();
        key = values[0];
        values = values.slice(1);
      }
      const find = () => session.routes.get(target)?.get(key);
      const early = first;
      // The page announces readiness before assigning join ids. Snapshot demand before any
      // observer can add a channel. A worker already receives its opening routes together.
      if (early && !opening && slots) {
        opening = new Map();
        for (const slot of slots)
          if (slot.eligible()) opening.set(name(slot), { slot, starts: slot.starts });
        if (shared)
          for (const routes of shared.peers.keys())
            for (const route of routes.values()) opening.set(name(route), "peer");
      }
      // A completion earlier in this frame can start a new join. This value is not for it.
      const found = early ? undefined : find();
      return (ceiling) => {
        const sink = early ? find() : found;
        if (!sink || sink.id > ceiling) return;
        if (
          early &&
          (session.tickets.has(sink.id) || (opening && opening.get(name(sink)) !== sink.id))
        )
          return;
        sink.receive(values.length === 1 ? values[0] : values, size(record) + 1);
      };
    }
    if (!invocationId) invalid();
    const stream = pending.get(invocationId);
    const id = Number(invocationId);
    const sink = session.tickets.get(id);
    if (type === 2) {
      if (!("item" in message) || stream === false) invalid();
      if (!sink || !stream) return noop;
      return () => {
        if (pending.has(invocationId)) sink.receive(message.item, size(record) + 1);
      };
    }
    if ("result" in message && (stream === true || error !== undefined)) invalid();
    if (typeof stream === "string")
      return () => {
        if (!pending.delete(invocationId)) return;
        // The hub may still have this connection in the group. Only a new one is certain.
        if (error !== undefined) return attempt.rebuild();
        const next = leaving.get(stream);
        leaving.delete(stream);
        next?.();
      };
    if (!sink || stream === undefined) return noop;
    return () => {
      if (!pending.delete(invocationId)) return;
      if (!stream && error === undefined) sink.joined();
      else {
        session.tickets.delete(id);
        // The last item of a stream still counts. A refused group never had a value.
        if (stream) sink.finish(error);
        else sink.refuse(error);
      }
    };
  }

  const session = protocol<Frame | Stop>(
    attempt,
    {
      waitForReady: true,
      hello() {
        requested = true;
        return [encode({ protocol: "json", version: 1 })];
      },
      heartbeat: {
        everyMs,
        frame: () => encode({ type: 6 }),
      },
      confirms: true,
      join(route) {
        if (opening) {
          const key = name(route);
          const wanted = opening.get(key);
          // A status watcher can keep the slot while its listener is replaced. Without a new
          // listener the lease still claims the frame, so that it counts what it missed.
          if (
            wanted === "peer" ||
            (typeof wanted === "object" &&
              slots.has(wanted.slot) &&
              wanted.slot.starts === wanted.starts)
          )
            opening.set(key, route.id);
        }
        const call = options.join?.(route);
        if (!live() || !call) return;
        if (gate.closing) return noop;
        const id = String(route.id);
        const stream = !!call.stream;
        const frame = invoke(call, stream ? 4 : 1, id);
        return () => {
          const sink = session.tickets.get(route.id)!;
          const keys = session.routes.get(route.event)!;
          const old = name(route);
          function ask() {
            let next = noop;
            // Hold early values on this lease until its write or completion succeeds. This can
            // release a lease that nobody wants. Its join was never sent, so its leave is not.
            if (!stream) leaving.set(old, noop);
            sink.needed(true);
            if (!stream) {
              next = leaving.get(old)!;
              leaving.delete(old);
            }
            if (sink.signal.aborted) return next();
            if (!stream) keys.set(route.key, sink);
            pending.set(id, stream);
            session.send(frame);
            if (stream) sink.joined();
          }
          if (!stream && !leaving.has(old)) return ask();
          keys.delete(route.key);
          if (stream) ask();
          else leaving.set(old, ask);
        };
      },
      leave(route) {
        const invocationId = String(route.id);
        const stream = pending.get(invocationId);
        pending.delete(invocationId);
        if (stream) return encode({ type: 5, invocationId });
        const old = name(route);
        // This join was still waiting for an earlier leave and never reached the hub.
        if (leaving.has(old)) {
          leaving.set(old, noop);
          return noop;
        }
        const call = options.leave?.(route);
        if (!live() || !call) return;
        if (leaving.size >= limits.count) {
          fail("overflow");
          return noop;
        }
        leaving.set(old, noop);
        pending.set(`-${invocationId}`, old);
        return invoke(call, 1, `-${invocationId}`);
      },
      read(frame) {
        if (typeof frame !== "string") invalid();
        const records = frame.split(separator, Math.min(limits.count + 2, frame.length + 1));
        const tail = records.pop();
        // The hub packs whatever is waiting into one frame, often hundreds of records.
        if (records.length > limits.count) {
          fail("overflow");
          return;
        }
        // Joins start after the handshake, so its frame cannot look up their channels yet.
        first = !ready;
        const packets = records.map(read);
        if (!records.length || (tail && !gate.closing)) invalid();
        return packets;
      },
    },
    (frame) => {
      if (gate.closing) return;
      if (typeof frame === "function") batch(frame);
      else write(frame);
    },
    null,
  );

  // A handler or a join write can receive another frame synchronously. Only that new
  // frame extends silence. Restore the earlier frame's age, then apply its final close.
  function batch(input: Frame | Stop) {
    const { closing, until: outer } = gate;
    if (!requested || closing || !live()) return;
    const at = clock.now();
    gate.until = at + limits.ageMs;
    if (typeof input === "function") input();
    else {
      const handshake = !ready;
      session.receive(input, size(input), at);
      if (handshake) opening = undefined;
    }
    if (!live()) return;
    gate.until = outer;
    if (outer === undefined && gate.closing) fail(...gate.closing);
  }
  return { ...session, receive: batch };
}

/** Connect directly to an ASP.NET Core SignalR hub over WebSockets with JSON protocol version 1.
 * This skips negotiation. It does not support Azure SignalR redirects or stateful reconnect.
 * Each new connection asks for the channels again. By default, 30000 milliseconds of silence
 * triggers a retry. A hub close stops retries unless the server sets allowReconnect to true.
 * Use close to classify WebSocket codes, not hub messages.
 *
 * Match the target name exactly. Send notifications without an invocation id. For keyed events,
 * send the key as the first argument. A single remaining argument goes to the decoder as is.
 * Otherwise it receives the argument list. A stream takes only items with its invocation id.
 * @example
 * const prices = signalR("https://example.org/prices", { Quote: keyed(Number) }, {
 *   join: ({ key }) => ({ target: "Prices", arguments: [key], stream: true }),
 * });
 */
export function signalR<const E extends Events>(
  url: string,
  events: Checked<E>,
  options: SignalROptions = {},
): Source<E> {
  const { accessToken } = options;
  function connect(attempt: Attempt) {
    const option = options.heartbeatMs === undefined ? "keepAliveMs" : "heartbeatMs";
    const everyMs = options[option] ?? 15000;
    if (!positive(everyMs)) return badInterval(attempt, option);
    // An injected wire can supply its own base for a relative hub address.
    const target = options.make ? url : (socketAddress(url) ?? url);
    const address = target.replace(/^http(?=s?:)/i, "ws");
    const endpoint = accessToken
      ? async (request: CredentialRequest) => {
          const token = await accessToken(request);
          if (!attempt.live() || token === null) return "refused" as const;
          const url = address.replace(/\?[^#]*|(?=#|$)/, (query) => {
            const params = new URLSearchParams(query);
            params.set("access_token", token);
            return `?${params}`;
          });
          return { url };
        }
      : address;
    return socketLink(attempt, endpoint, options, (write) =>
      hub(attempt, events, options, everyMs, write),
    );
  }
  return source(
    { owner: "owned", create: () => connect },
    events,
    policy(options, { silenceMs: 30000 }),
  );
}
