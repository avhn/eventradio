import { noop, thenable } from "./list.js";
import type { LocalDelivery } from "./channel.js";
import { gateOf } from "./source.js";
import { protocol, type Protocol } from "./protocol.js";
import { source, type InputEvents } from "./rules.js";
import { bounded, positive, size } from "./time.js";
import type {
  Adapter,
  Attempt,
  Checked,
  CredentialRequest,
  Decision,
  Limits,
  Policy,
  Route,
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

/** Check replies to outgoing Socket.IO messages on the connection owner.
 * @example
 * const checks: SocketAcks = { heartbeat: { accept: args => args[0] === "ok" } };
 */
export interface SocketAcks {
  /** Select a room synchronously on an owned socket. Return undefined for ordinary routes.
   * The room stays joined for keepMs. Waiting for cleanup counts against joinTimeoutMs.
   * Do not share this source across tabs or run it in a worker. */
  readonly room?: (route: Route) =>
    | undefined
    | {
        /** Send this frame to join. The library appends the callback. */
        readonly join: SocketFrame;
        /** Confirm cleanup before another opening of this event and key. */
        readonly leave: SocketFrame;
        /** Check the server arguments synchronously. Only joined releases held input.
         * Return denied only when the server confirms there is no membership to leave. */
        readonly classifyJoin: (args: readonly unknown[]) => "joined" | "retryable" | "denied";
        /** Only a timely true permits reuse. A new opening can retry cleanup once
         * if time remains in joinTimeoutMs after the previous leave fails. */
        readonly acceptLeave: (args: readonly unknown[]) => boolean;
        /** Tighten the source limits for messages held before confirmation. */
        readonly limits?: Partial<Limits>;
      };
  /** Require a timely callback instead of a pong. Set protocol.heartbeat.confirms
   * to true. An error, a rejected answer or a throw leaves the timeout in place. */
  readonly heartbeat?: {
    /** Check the server arguments without the transport error. Return true synchronously. */
    readonly accept: (args: readonly unknown[]) => boolean;
    /** Receive elapsed milliseconds from emit to callback entry after acceptance.
     * A clock correction can make the measurement unavailable. */
    readonly onRoundTrip?: (ms: number) => void;
  };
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
  /** Check server callbacks on the socket owner. With this option joinTimeoutMs and
   * answerTimeoutMs must not exceed 2147483647. Without it a pong can also confirm a heartbeat. */
  readonly acks?: SocketAcks;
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

// Even a valid duration can have a longer remainder after a wall clock correction.
const timerLimit = 2147483647;
const remainingMs = (ms: number) => Math.min(timerLimit, Math.ceil(ms));

// The socket owns its timeout. Its callback must not retain a detached session.
function confirmation(answer: (error: unknown, args: readonly unknown[]) => void) {
  const pending = {
    answer: answer as typeof answer | undefined,
    receive(this: void, error: unknown, ...args: unknown[]) {
      const accept = pending.answer;
      pending.answer = undefined;
      accept?.(error, args);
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
  check: SocketAcks["heartbeat"],
  select: SocketAcks["room"],
) {
  const owned = owner === "owned";
  const { live, fail } = attempt;
  const { protocol: codec = direct, answerTimeoutMs = 10000, bytes: measure = bytes } = options;
  let pendingBeat: ReturnType<typeof confirmation> | undefined;
  function report(cause: unknown) {
    gateOf(attempt).report("listener", undefined, cause);
  }
  // An observer can return a promise, but a check must answer synchronously.
  function invoke<T>(read: () => T, sync?: string, reject = report): T | undefined {
    try {
      const result = read();
      if (!thenable(result)) return result;
      Promise.resolve(result).then(() => {
        if (sync) reject(new TypeError(`${sync} must return synchronously.`));
      }, reject);
    } catch (cause) {
      reject(cause);
    }
  }
  function write(frame: SocketFrame, acknowledge?: () => boolean, deadline = Infinity) {
    if (!peer.connected) return fail("retry");
    if (bytes(frame) > attempt.limits.bytes) return fail("overflow");
    if (!acknowledge || pendingBeat?.answer) peer.emit(...frame);
    else if (!check) {
      pendingBeat = confirmation((error) => {
        if (!error) acknowledge();
      });
      peer.timeout(answerTimeoutMs).emit(...frame, pendingBeat.receive);
    } else {
      const { clock } = attempt;
      const interval = input;
      // The worker can receive the answer before the page runs its timeout.
      const timely = () =>
        live() && interval === input && pendingBeat === ticket && clock.now() < deadline;
      const ticket = confirmation((error, args) => {
        const received = clock.now();
        if (!timely() || error != null || received >= deadline) return;
        const accepted = invoke(() => check.accept(args), "acks.heartbeat.accept");
        if (!timely() || accepted !== true || !acknowledge()) return;
        const ms = received - sent;
        if (Number.isFinite(ms) && ms >= 0) invoke(() => check.onRoundTrip?.(ms));
      });
      pendingBeat = ticket;
      const remaining = deadline - clock.now();
      if (remaining <= 0) return;
      const writer = peer.timeout(remainingMs(remaining));
      if (!timely()) return;
      const sent = clock.now();
      if (sent < deadline) writer.emit(...frame, ticket.receive);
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
    // A frame can both announce readiness and carry data. Even its last
    // packet arrived before any request made while processing that frame.
    let latest = 0,
      arrival = { id: 0, at: 0 };
    const session = protocol(current, codec, write, answerTimeoutMs, owner, bytes, !!check);
    if (select)
      checkedRooms(
        peer,
        attempt,
        select,
        options,
        // Report setup errors, but not errors that can contain the server's private reply.
        (read, setup) =>
          setup ? invoke(read, "acks.room") : invoke(read, undefined, () => report(undefined)),
        session.beat,
        () => latest,
        () => arrival,
      );
    function receive(...frame: [name: string, ...args: unknown[]]) {
      if (input.receive !== receive) return;
      // Checking the link and measuring the frame can take time. Count the age from arrival.
      const id = select ? ++latest : 0;
      const at = attempt.clock.now();
      if (!live()) return;
      const name = frame[0];
      if (typeof name !== "string" || !name) return fail("decode");
      if (reserved.test(name)) return;
      // The owner answers acknowledgements. Its callback is not part of the event.
      if (typeof frame.at(-1) === "function") frame.pop();
      const previous = arrival;
      if (select) arrival = { id, at };
      try {
        session.receive(frame, measure(frame), at);
      } catch (cause) {
        current.fail("decode", cause);
      } finally {
        arrival = previous;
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
    if (pendingBeat) pendingBeat.answer = undefined;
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
    if (pendingBeat) pendingBeat.answer = undefined;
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
  const { acks } = options;
  if (acks) {
    for (const key of ["joinTimeoutMs", "answerTimeoutMs"] as const) {
      if ((options[key] ?? 0) > timerLimit)
        throw new RangeError(`With acks, set ${key} to at most ${timerLimit} ms.`);
    }
  }
  const select = acks?.room;
  const localOnly = "Use acks.room on an owned Socket.IO socket without tabs or a worker.";
  if (select && typeof endpoint !== "function") throw new TypeError(localOnly);
  const check = acks?.heartbeat;
  if (check && options.protocol?.heartbeat?.confirms !== true)
    throw new TypeError("For acks.heartbeat, set protocol.heartbeat.confirms to true.");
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
          link = connection(peer, attempt, owner, options, state, check, select);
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
  const feed = source({ owner, create }, events, options);
  return select ? Object.assign(feed, { localOnly }) : feed;
}

type SelectRoom = NonNullable<SocketAcks["room"]>;
type Room = NonNullable<ReturnType<SelectRoom>>;

// Reserve the eventual leave before writing a join. A failed cleanup keeps its
// place until another opening proves that this route is clear or the link ends.
type Fence = {
  frame: SocketFrame;
  accept: Room["acceptLeave"];
  charge: number;
  cancel?: Stop;
  check?: Stop;
  waiting?: Stop;
  failed?: boolean;
};

function checkedRooms(
  peer: Socket,
  attempt: Attempt,
  select: SelectRoom,
  { answerTimeoutMs = 10000, maxKeys = 4096 }: SocketIOOptions,
  invoke: <T>(read: () => T, setup?: boolean) => T | undefined,
  beat: Stop,
  latest: () => number,
  arrival: () => { id: number; at: number },
) {
  const { clock, live, limits } = attempt;
  const gate = gateOf(attempt);
  gate.prepareRoom = prepare;
  const fences = new Map<string, Fence>();
  const waiting = new Set<Stop>();
  let reservedBytes = 0,
    leaving = 0,
    draining = false,
    again = false;
  attempt.signal.addEventListener(
    "abort",
    () => {
      if (gate.prepareRoom === prepare) delete gate.prepareRoom;
      for (const fence of fences.values()) fence.cancel?.();
      fences.clear();
      waiting.clear();
    },
    { once: true },
  );

  function release(key: string, fence: Fence, denied?: LocalDelivery) {
    fences.delete(key);
    reservedBytes -= fence.charge;
    denied?.park("denied");
    // A write can release a place for an earlier opening. Walk again rather
    // than starting another walk inside a synchronous answer.
    again = true;
    if (draining) return;
    draining = true;
    while (again) {
      again = false;
      for (const start of waiting) {
        start();
        if (again) break;
      }
    }
    draining = false;
  }

  function leave(key: string, fence: Fence) {
    const due = clock.now() + answerTimeoutMs;
    const ticket = confirmation((error, args) => {
      if (!current()) return;
      const accepted = error == null && invoke(() => fence.accept(args)) === true;
      if (current()) finish(accepted);
    });
    function current() {
      if (!live() || fence.cancel !== cancel) return false;
      if (clock.now() < due) return true;
      finish(false);
      return false;
    }
    function finish(clear: boolean) {
      cancel();
      const next = fence.waiting;
      delete fence.waiting;
      if (clear) release(key, fence);
      else {
        fence.failed = true;
        next?.();
      }
    }
    let timer: Stop = noop;
    leaving++;
    function cancel() {
      leaving--;
      ticket.answer = undefined;
      delete fence.cancel;
      delete fence.check;
      timer();
    }
    function check() {
      if (current()) timer = clock.after(due - clock.now(), check);
    }
    fence.failed = false;
    fence.cancel = cancel;
    fence.check = current;
    check();
    try {
      if (current())
        peer.timeout(remainingMs(due - clock.now())).emit(...fence.frame, ticket.receive);
    } catch {
      if (current()) finish(false);
    }
  }

  function valid(frame: SocketFrame) {
    return (
      Array.isArray(frame) &&
      typeof frame[0] === "string" &&
      !!frame[0] &&
      !reserved.test(frame[0]) &&
      !frame.some((value) => typeof value === "function") &&
      bytes(frame) <= limits.bytes
    );
  }

  // Select once before a status observer can advance the join deadline.
  function prepare(sink: LocalDelivery) {
    const { id, event, key: name } = sink;
    const route = name === undefined ? { id, event } : { id, event, key: name };
    // A selector can reenter the deadline sweep. The channel checks again
    // after selection, once it knows whether to park or retry normally.
    sink.timeout = noop;
    const selected = invoke(() => {
      const spec = select(route);
      if (spec === undefined) return "ordinary";
      if (thenable(spec)) return spec;
      const { join, leave, classifyJoin, acceptLeave } = spec;
      const budget = bounded(spec.limits, limits);
      if (!valid(join) || !valid(leave))
        throw new TypeError("acks.room: Check join and leave frames.");
      if (typeof classifyJoin !== "function" || typeof acceptLeave !== "function")
        throw new TypeError("acks.room: Supply classifyJoin and acceptLeave functions.");
      if (!positive(budget.count) || !positive(budget.bytes) || !positive(budget.ageMs))
        throw new RangeError("acks.room: Set limits to positive integers.");
      return {
        join: [...join] as SocketFrame,
        leave: [...leave] as SocketFrame,
        classifyJoin,
        acceptLeave,
        budget,
      };
    }, true);
    if (selected === "ordinary" || sink.signal.aborted) {
      delete sink.timeout;
      return;
    }
    const fail = () => sink.park("retryable");
    sink.timeout = sink.askRoom = fail;
    sink.room = noop;
    if (!selected || !("budget" in selected)) return;
    const room = selected;
    const { budget } = room;
    const key = JSON.stringify([sink.event, sink.key]);
    const charge = bytes(room.leave);
    let sent: number | undefined,
      retried = false,
      listening = true,
      delivered = 0,
      used = 0;
    let held: [unknown, number, number][] | undefined = [];
    sink.demand = (active) => {
      listening = active;
      if (!active && held?.length) {
        // A remount inside delivery must not append to the old reader's queue.
        const skipped = delivered < held.length;
        held.length = used = 0;
        if (delivered) held = undefined;
        if (skipped) sink.skipped?.(true);
      }
    };
    const ticket = confirmation((error, args) => {
      if (!sink.needed()) return;
      const answer = error == null && invoke(() => room.classifyJoin(args));
      if (!sink.needed()) return;
      if (answer === "joined" || answer === "denied") {
        beat();
        // A status listener or an overdue deadline can end this attempt here.
        if (!sink.needed()) return;
      }
      if (answer === "denied") {
        // A current denial proves there is nothing to leave. Retire the
        // reservation before notifying observers that might open another key.
        sent = undefined;
        return release(key, fences.get(key)!, sink);
      }
      if (answer !== "joined") return fail();
      sink.joined();
      // Keep appending during activation and publication. A nested arrival
      // cannot overtake an older item or escape this opening's limits.
      for (const [data, size, until] of held!) {
        if (!sink.needed()) return;
        if (clock.now() >= until) return fail();
        delivered++;
        sink.deliver(data, size, false, until, fail);
      }
      held = undefined;
    });
    sink.room = (data, size, deadline) => {
      const frame = arrival();
      if (sent === undefined || frame.id <= sent || !sink.needed()) return;
      if (!held) return sink.deliver(data, size, false, deadline);
      if (!listening) return sink.skipped?.(true);
      const until = Math.min(deadline, frame.at + budget.ageMs);
      if (
        held.length >= Math.min(budget.count, limits.count) ||
        (used += size) > Math.min(budget.bytes, limits.bytes) ||
        clock.now() >= until
      )
        return fail();
      held.push([data, size, until]);
      sink.shorten(until);
    };
    function start() {
      if (!sink.needed()) return;
      if (!peer.connected) return fail();
      const old = fences.get(key);
      if (old) {
        waiting.add(start);
        old.waiting = retry;
        if (old.failed) retry();
        else old.check?.();
        return;
      }
      if (fences.size >= Math.min(maxKeys, limits.count) || reservedBytes + charge > limits.bytes) {
        // The channel's original join deadline also bounds the wait for space.
        if (leaving) waiting.add(start);
        else fail();
        return;
      }
      waiting.delete(start);
      try {
        const writer = peer.timeout(remainingMs(sink.joinBy - clock.now()));
        if (!sink.needed()) return;
        fences.set(key, { frame: room.leave, accept: room.acceptLeave, charge });
        reservedBytes += charge;
        sent = latest();
        writer.emit(...room.join, ticket.receive);
      } catch {
        if (ticket.answer) fail();
      }
    }
    function retry() {
      if (!sink.needed()) return;
      if (retried) return fail();
      retried = true;
      const old = fences.get(key)!;
      old.waiting = retry;
      leave(key, old);
    }
    sink.signal.addEventListener(
      "abort",
      () => {
        ticket.answer = undefined;
        waiting.delete(start);
        const fence = fences.get(key);
        if (!fence) return;
        if (fence.waiting === retry) delete fence.waiting;
        if (sent !== undefined && live()) {
          if (peer.connected) leave(key, fence);
          else fence.failed = true;
        }
      },
      { once: true },
    );
    sink.askRoom = start;
  }
}
