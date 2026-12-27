import { protocol, type Protocol } from "./protocol.js";
import { source, type InputEvents } from "./rules.js";
import { size } from "./time.js";
import type {
  Adapter,
  Attempt,
  Checked,
  CredentialRequest,
  Decision,
  Policy,
  Source,
  Stop,
} from "./types.js";

/** Keep the event name and all its arguments in one frame.
 * @example
 * const join: SocketFrame = ["join", "NOVA"];
 */
export type SocketFrame = readonly [name: string, ...args: unknown[]];

/** Use the same protocol as a WebSocket, with tuples instead of text or binary frames.
 * @example
 * const rooms: SocketProtocol = {
 *   join: ({ key }) => ["join", key],
 *   leave: ({ key }) => ["leave", key],
 *   read: ([key, data]) => ({ event: "quote", key, data }),
 * };
 */
export type SocketProtocol = Protocol<SocketFrame>;

type SocketListener = {
  (name: "connect", listener: Stop): void;
  (name: "disconnect", listener: (reason: string) => void): void;
  (name: "connect_error", listener: (error: Error) => void): void;
};

/** Pass a Socket.IO 4 namespace socket, not the Manager that connects it.
 * @example
 * const online = (socket: Socket) => socket.connected;
 */
export interface Socket {
  /** This is true once the namespace is connected. */
  readonly connected: boolean;
  /** This is true while the socket follows its Manager. */
  readonly active: boolean;
  /** Only an owned socket gives eventradio control of its Manager. */
  readonly io: {
    /** Turn off automatic retries for an owned socket. */
    readonly reconnection: (enabled: boolean) => unknown;
    /** Listen for transport activity. */
    readonly on: (event: "ping", listener: Stop) => unknown;
    /** Remove that activity listener. */
    readonly off: (event: "ping", listener: Stop) => unknown;
  };
  /** Listen for connection changes. */
  readonly on: SocketListener;
  /** Remove one connection listener. */
  readonly off: SocketListener;
  /** Receive incoming events, including buffered events before connect. */
  readonly onAny: (listener: (...frame: SocketFrame) => void) => unknown;
  /** Remove just the listener that was installed. */
  readonly offAny: (listener: (...frame: SocketFrame) => void) => unknown;
  /** Start an owned connection. */
  readonly connect: Stop;
  /** Release an owned connection. */
  readonly disconnect: Stop;
  /** Send a protocol frame with the event names the server accepts. */
  emit(...frame: SocketFrame): unknown;
  /** Limit how long the socket keeps a heartbeat callback. */
  readonly timeout: (ms: number) => Pick<Socket, "emit">;
}

/** Describe one namespace and how it signals a refusal.
 * @example
 * const options: SocketIOOptions = {
 *   classify: reason => typeof reason !== "string" && reason.data === "blocked" ? "refused" : "retry",
 * };
 */
export interface SocketIOOptions extends Policy {
  /** Read the first argument as data by default. Supply a protocol to use other arguments,
   * route by key or send control frames. Set heartbeat.confirms to require an acknowledgement or pong. */
  readonly protocol?: SocketProtocol;
  /** Charge each incoming frame in bytes. By default the name and arguments count separately. */
  readonly bytes?: (frame: SocketFrame) => number;
  /** Classify a disconnect reason or the original connect_error. Only a refusal stops a borrowed source. */
  readonly classify?: (
    reason:
      | string
      | (Error & {
          /** The server may include extra information about a rejected connection. */
          readonly data?: unknown;
        }),
  ) => Decision;
  /** Tell the owner once when a borrowed socket needs attention. The reason is "inactive"
   * if the socket was already stopped. Only a successful connection resets this notification. */
  readonly needsOwner?: (reason: string | Error) => void;
}

const reserved = /^(connect|connect_error|disconnect|disconnecting|newListener|removeListener)$/;
const direct: SocketProtocol = { read: ([event, data]) => ({ event, data }) };

function bytes(frame: SocketFrame) {
  let total = 0;
  for (const value of frame) total += size(value);
  return total;
}

// The socket owns its timeout. Its callback must not retain a detached session.
function confirmation(answer: Stop) {
  const pending = {
    answer: answer as Stop | undefined,
    receive(this: void, error: unknown) {
      const accept = pending.answer;
      pending.answer = undefined;
      if (!error) accept?.();
    },
  };
  return pending;
}

function connection(
  peer: Socket,
  attempt: Attempt,
  owner: Adapter["owner"],
  options: SocketIOOptions,
  state: { notified: boolean },
) {
  const owned = owner === "owned";
  const { live, fail } = attempt;
  const { protocol: codec = direct, answerTimeoutMs = 10000, bytes: measure = bytes } = options;
  let pending: ReturnType<typeof confirmation> | undefined;
  function write(frame: SocketFrame, acknowledge?: Stop) {
    if (!peer.connected) return fail("retry");
    if (bytes(frame) > attempt.limits.bytes) return fail("overflow");
    if (!acknowledge || pending?.answer) peer.emit(...frame);
    else {
      pending = confirmation(acknowledge);
      peer.timeout(answerTimeoutMs).emit(...frame, pending.receive);
    }
  }
  // Socket.IO drains its receive buffer before it emits connect. Arm a fresh protocol
  // while offline so a saved callback cannot feed a later interval.
  function arm() {
    // A decoder can drop a borrowed connection and then throw. Its error belongs to that interval.
    const current: Attempt = {
      ...attempt,
      fail(reason, cause) {
        if (input.receive === receive) fail(reason, cause);
      },
    };
    const session = protocol(current, codec, write, answerTimeoutMs, owner, bytes);
    function receive(...frame: [name: string, ...args: unknown[]]) {
      if (input.receive !== receive) return;
      // Checking the link and measuring the frame can take time. Count the age from arrival.
      const at = attempt.clock.now();
      if (!live()) return;
      const name = frame[0];
      if (typeof name !== "string" || !name) return fail("decode");
      if (reserved.test(name)) return;
      // The owner answers acknowledgements. Its callback is not part of the event.
      if (typeof frame.at(-1) === "function") frame.pop();
      try {
        session.receive(frame, measure(frame), at);
      } catch (cause) {
        current.fail("decode", cause);
      }
    }
    return { session, receive };
  }
  let input = arm();
  function connect() {
    if (!live() || !peer.connected) return;
    state.notified = false;
    input.session.open();
  }
  function notify(reason: string | Error) {
    if (!peer.active && !state.notified && live()) {
      state.notified = true;
      options.needsOwner?.(reason);
    }
  }
  function down(cause: string | Error) {
    if (pending) pending.answer = undefined;
    if (!live()) return input.session.stop();
    const old = input;
    try {
      const how = options.classify?.(cause) ?? "retry";
      if (old !== input || !live()) return;
      if (owned || how === "refused") return fail(how, cause);
      input = arm();
      try {
        peer.offAny(old.receive);
        peer.onAny(input.receive);
      } finally {
        old.session.stop(cause);
      }
      notify(cause);
    } catch (error) {
      fail("retry", error);
    }
  }
  function listen(method: "on" | "off") {
    peer[method]("connect", connect);
    peer[method]("connect_error", down);
    peer[method]("disconnect", down);
    if (owned) peer.io[method]("ping", input.session.beat);
  }
  function stop() {
    if (pending) pending.answer = undefined;
    try {
      peer.offAny(input.receive);
    } finally {
      try {
        listen("off");
      } finally {
        input.session.stop();
      }
    }
  }
  return {
    start() {
      if (owned) peer.io.reconnection(false);
      peer.onAny(input.receive);
      listen("on");
      // Registering can end the session before every listener is in place.
      if (!live()) return stop();
      if (peer.connected) connect();
      else if (!owned) notify("inactive");
      else if (!peer.active) peer.connect();
    },
    stop,
  };
}

/** Listen on one Socket.IO namespace. A socket stays under its owner's control. Keep using it
 * to send messages with acknowledgements. If the server asks for an acknowledgement, answer it
 * with your own listener on the socket. eventradio reads the event and never calls the callback.
 * Use a separate socket for each login.
 * Leave Socket.IO packet retries off unless the server acknowledges every control frame,
 * including joins. An unanswered frame can block later app messages in the same queue.
 * Packet retries are separate from Manager reconnection.
 *
 * A factory gives eventradio ownership. Return a fresh socket with a dedicated Manager on each
 * attempt. Set forceNew to true and autoConnect to false so listeners are installed before login.
 * The adapter disables Manager reconnection and retries even after an io server disconnect.
 * @example
 * declare const socket: Socket;
 * const chat = socketIO(socket, { message: String });
 * @example
 * declare function freshSocket(signal: AbortSignal, refresh: boolean): Promise<Socket>;
 * const inbox = socketIO(({ signal, refresh }) => freshSocket(signal, refresh), { unread: Number });
 */
export function socketIO<const E extends InputEvents>(
  endpoint:
    Socket | ((request: CredentialRequest) => Socket | "refused" | PromiseLike<Socket | "refused">),
  events: Checked<E>,
  options: SocketIOOptions = {},
): Source<E> {
  const owned = typeof endpoint === "function";
  const owner = owned ? "owned" : "borrowed";
  const create: Adapter["create"] = () => {
    const state = { notified: false };
    return (attempt) => {
      const { live, fail } = attempt;
      let socket: Socket | undefined, link: ReturnType<typeof connection> | undefined;

      async function start() {
        try {
          const result = owned
            ? endpoint({ signal: attempt.signal, refresh: attempt.refresh })
            : endpoint;
          const peer = result !== "refused" && "then" in result ? await result : result;
          if (peer === "refused") return fail("refused");
          if (!live()) {
            if (owned) peer.disconnect();
            return;
          }
          socket = peer;
          link = connection(peer, attempt, owner, options, state);
          link.start();
        } catch (cause) {
          fail("retry", cause);
        }
      }
      return {
        start: () => void start(),
        stop() {
          try {
            link?.stop();
          } finally {
            if (owned) socket?.disconnect();
          }
        },
      };
    };
  };
  return source({ owner, create }, events, options);
}
