import { protocol, type Packet, type Protocol } from "./protocol.js";
import { source } from "./rules.js";
import { buffer, positive, size } from "./time.js";
import type { Adapter, Checked, Decision, Events, Policy, Source, Stop } from "./types.js";

export type { Packet, Protocol } from "./protocol.js";

/** Read text and binary messages in the order the server sends them.
 * @example
 * const heartbeat: Frame = "ping";
 */
export type Frame = string | ArrayBuffer;

type Listen = {
  (name: "open", listener: Stop): void;
  (name: "error", listener: Stop): void;
  (name: "message", listener: (event: { readonly data?: unknown }) => void): void;
  (name: "close", listener: (event: { readonly code?: number | undefined }) => void): void;
};

/** Supply a socket of your own if the platform has no WebSocket.
 * @example
 * const make = (url: string): Wire => new WebSocket(url);
 */
export interface Wire {
  /** Use the WebSocket states from 0 for connecting to 3 for closed. */
  readonly readyState: number;
  /** Report queued bytes if available. Without this count only individual writes are bounded. */
  readonly bufferedAmount?: number | undefined;
  /** The client asks for array buffers so a binary message cannot fall behind a text message. */
  binaryType?: string | undefined;
  /** Listen for open, message, error and close. */
  readonly addEventListener: Listen;
  /** Remove the exact listener that was added. */
  readonly removeEventListener: Listen;
  /** Send a frame on the open socket. */
  readonly send: (frame: Frame) => void;
  /** Stop the connection, even if it is still opening. */
  readonly close: Stop;
}

/** Return a fresh address and credentials for each connection.
 * @example
 * const plan: SocketPlan = { url: "wss://example.org/feed", protocols: ["prices"] };
 */
export interface SocketPlan {
  /** Open this address. Do not put long-lived credentials in the URL. */
  readonly url: string;
  /** Offer these subprotocols to the server. */
  readonly protocols?: readonly string[];
  /** Send this before hello. By default the client waits for a ready packet. With either
   * built-in protocol, answer with `{"type":"ready"}`. */
  readonly login?: Frame;
}

/** Match the server's messages and decide what to do on close.
 * @example
 * const options: SocketOptions = { close: code => code === 4403 ? "refused" : "retry" };
 */
export interface SocketOptions extends Policy {
  /** By default the server sends JSON events and the client sends nothing. */
  readonly protocol?: Protocol<Frame>;
  /** Replace the built-in WebSocket constructor. Return a new socket on every call. */
  readonly make?: (url: string, protocols?: string[]) => Wire;
  /** Send a probe after silenceMs. Any incoming message answers it. */
  readonly ping?: () => Frame;
  /** Classify a close code. A missing code or 1006 always leads to a retry. */
  readonly close?: (code: number) => Decision;
}

function packet(value: unknown, confirms: boolean): value is Packet {
  if (!value || typeof value !== "object") return false;
  if (!("type" in value))
    return (
      "data" in value &&
      "event" in value &&
      typeof value.event === "string" &&
      value.event.length > 0 &&
      (!("key" in value) || typeof value.key === "string")
    );
  if ("data" in value) return false;
  return (
    value.type === "ready" ||
    (confirms &&
      (value.type === "joined" || value.type === "denied") &&
      "id" in value &&
      typeof value.id === "number" &&
      positive(value.id))
  );
}

function read(frame: Frame, confirms = false): Packet {
  const value: unknown = typeof frame === "string" && JSON.parse(frame);
  if (packet(value, confirms)) return value;
  throw new TypeError("Send a JSON event or a supported control message.");
}

/** Join and leave by name. For example, answer `{"join":"quote","key":"NOVA","id":7}`
 * with `{"type":"joined","id":7}` or `{"type":"denied","id":7}`. Send data as usual.
 * @example
 * const market = webSocket("wss://example.org/feed", { quote: keyed(Number) }, { protocol: channels });
 */
export const channels: Protocol<Frame> = {
  read: (frame) => read(frame, true),
  join: ({ event, key, id }) => JSON.stringify({ join: event, key, id }),
  leave: ({ event, key, id }) => JSON.stringify({ leave: event, key, id }),
  confirms: true,
};

/** Open one socket when the first listener subscribes. By default each JSON message has an
 * event name, an optional key and data for the decoder. Supply a protocol for other formats.
 * @example
 * const market = webSocket("wss://example.org/market", { trade: Number });
 */
export function webSocket<const E extends Events>(
  endpoint:
    | string
    | ((request: {
        /** Stop looking up credentials when this attempt ends. */
        readonly signal: AbortSignal;
        /** Refresh the credential before opening this connection. */
        readonly refresh: boolean;
      }) => SocketPlan | "refused" | PromiseLike<SocketPlan | "refused">),
  events: Checked<E>,
  options: SocketOptions = {},
): Source<E> {
  const create: Adapter["create"] = () => (attempt) => {
    const { live, fail, limits, clock } = attempt;
    const { ping } = options;
    let wire: Wire | undefined, login: Frame | undefined, cancel: Stop | undefined;
    const session = protocol(attempt, options.protocol ?? { read }, write, options.answerTimeoutMs);
    function write(frame: Frame) {
      if (!wire || wire.readyState !== 1) return fail("retry");
      const queued = wire.bufferedAmount ?? 0;
      if (!Number.isSafeInteger(queued) || queued < 0 || queued + size(frame) > limits.bytes)
        return fail("overflow");
      wire.send(frame);
    }
    function open() {
      session.open(login);
      login = undefined;
    }
    function message({ data }: { data?: unknown }) {
      if (typeof data === "string" || buffer(data)) session.receive(data);
      else fail("decode");
    }
    function error() {
      // A close code can explain an error. Some hosts only fire the error.
      if (live()) cancel ??= clock.after(1000, () => fail("retry"));
    }
    function close({ code }: { code?: number | undefined }) {
      if (!live()) return;
      try {
        fail(code === undefined || code === 1006 ? "retry" : (options.close?.(code) ?? "retry"));
      } catch (cause) {
        fail("retry", cause);
      }
    }
    function listen(socket: Wire, method: "addEventListener" | "removeEventListener") {
      socket[method]("open", open);
      socket[method]("message", message);
      socket[method]("error", error);
      socket[method]("close", close);
    }
    async function connect() {
      try {
        const result =
          typeof endpoint === "string"
            ? { url: endpoint }
            : endpoint({ signal: attempt.signal, refresh: attempt.refresh });
        const plan = typeof result !== "string" && "then" in result ? await result : result;
        if (!live()) return;
        if (plan === "refused") return fail("refused");
        if (!options.make && typeof WebSocket === "undefined")
          return fail("unsupported", "Supply a WebSocket with the make option.");
        const protocols = plan.protocols && [...plan.protocols];
        const socket = options.make
          ? options.make(plan.url, protocols)
          : new WebSocket(plan.url, protocols);
        if (!live()) return socket.close();
        wire = socket;
        login = plan.login;
        socket.binaryType = "arraybuffer";
        listen(socket, "addEventListener");
        if (socket.readyState === 1) open();
        else if (socket.readyState !== 0) fail("retry");
      } catch (cause) {
        fail("retry", cause);
      }
    }
    return {
      start: () => void connect(),
      ...(ping && {
        probe: () => {
          const frame = ping();
          if (live()) write(frame);
        },
      }),
      stop() {
        session.stop();
        cancel?.();
        login = undefined;
        const socket = wire;
        wire = undefined;
        if (!socket) return;
        try {
          listen(socket, "removeEventListener");
        } finally {
          if (socket.readyState < 2) socket.close();
        }
      },
    };
  };
  return source({ owner: "owned", create }, events, options);
}
