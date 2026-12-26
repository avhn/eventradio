import { protocol, type Packet, type Protocol } from "./protocol.js";
import { source, type InputEvents } from "./rules.js";
import { socketLink } from "./socket-link.js";
import { positive } from "./time.js";
import type { Adapter, Checked, Decision, Policy, Source, Stop } from "./types.js";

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

function read(frame: Frame, answers = false): Packet {
  const value: unknown = typeof frame === "string" && JSON.parse(frame);
  if (value && typeof value === "object") {
    const type = "type" in value && value.type;
    const answer = answers && (type === "joined" || type === "denied");
    const control = answer || type === "ready";
    if ("data" in value) {
      const event = "event" in value ? value.event : !control && type;
      if (
        typeof event === "string" &&
        event &&
        (!("key" in value) || typeof value.key === "string")
      ) {
        if (!("type" in value)) return value as Packet;
        return { event, data: value.data, ...("key" in value && { key: value.key as string }) };
      }
    } else if (
      control &&
      (!answer || ("id" in value && typeof value.id === "number" && positive(value.id)))
    ) {
      return value as Packet;
    }
  }
  throw new TypeError("Check the JSON.");
}

/** Join and leave by name. For example, answer `{"join":"quote","key":"NOVA","id":7}`
 * with `{"type":"joined","id":7}` or `{"type":"denied","id":7}`. Control frames have no data.
 * On frames with data, `type` can name the event when `event` is absent, except for `ready`,
 * `joined` and `denied`.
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
 * `event`, an optional `key` and `data` for the decoder. On frames with data, `type` can
 * name the event if `event` is absent, except for `ready`. Supply a protocol for other formats.
 * Relative addresses use the page base and its matching WebSocket scheme. Without a page
 * base, use an absolute address.
 * @example
 * const market = webSocket("wss://example.org/market", { trade: Number });
 */
export function webSocket<const E extends InputEvents>(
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
    return socketLink(attempt, endpoint, options, (write) =>
      protocol(
        attempt,
        options.protocol ?? { read: (frame) => read(frame) },
        write,
        options.answerTimeoutMs,
      ),
    );
  };
  return source({ owner: "owned", create }, events, options);
}
