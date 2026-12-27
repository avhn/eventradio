import { socketAddress, unresolved } from "./address.js";
import { buffer, size } from "./time.js";
import type { Attempt, Decision, Link, Stop } from "./types.js";
import type { Frame, SocketOptions, Wire, webSocket } from "./websocket.js";

/** Check a decoded JSON object before reading its fields.
 * @example
 * const valid = object(JSON.parse("{}"));
 */
export function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

/** Stop before opening a socket because a timer cannot use the interval in this option.
 * @example
 * const connect = (attempt: Attempt) => badInterval(attempt, "heartbeatMs");
 */
export function badInterval(attempt: Attempt, option: string): Link {
  return {
    start: () => attempt.fail("unsupported", `Set ${option} to a positive integer.`),
    stop() {},
  };
}

/** Run one session on an owned socket. The session checks incoming frames before decoding them.
 * @example
 * const connect = (attempt: Attempt) => socketLink(attempt, "wss://example.org/feed", {},
 *   send => protocol(attempt, channels, send));
 */
export function socketLink(
  attempt: Attempt,
  endpoint: Parameters<typeof webSocket>[0],
  options: SocketOptions,
  create: (write: (frame: Frame) => void) => {
    /** Start after the socket opens. */
    open(login?: Frame): void;
    /** Check and handle an incoming frame. */
    receive(frame: Frame, bytes?: number, received?: number): void;
    /** Retire the session before the socket closes. */
    stop: Stop;
  },
  // Some protocols require a close code. Send it only after detaching the listeners.
  closeWire: (socket: { close(code?: number): void }) => void = (socket) => socket.close(),
  classify: (code: number) => Decision | undefined = (code) => options.close?.(code),
): Link {
  const { live, fail, limits, clock } = attempt;
  const { ping } = options;
  let wire: Wire | undefined, login: Frame | undefined, cancel: Stop | undefined;
  let closing = false,
    probing = false;
  const session = create(write);
  function write(frame: Frame) {
    if (closing) return;
    if (wire?.readyState !== 1) return fail("retry");
    const queued = wire.bufferedAmount ?? 0;
    if (!Number.isSafeInteger(queued) || queued < 0 || queued + size(frame) > limits.bytes)
      return fail("overflow");
    wire.send(frame);
  }
  function open() {
    const frame = login;
    login = undefined;
    session.open(frame);
  }
  function message({ data }: { data?: unknown }) {
    // A custom wire can answer inside the login write, but not before it starts.
    if (closing || login !== undefined) return;
    // Run a late silence check first. Only another frame can answer a probe, not another
    // packet in the frame that was being delivered when the probe went out.
    const at = clock.now();
    if (ping && !live()) return;
    probing = false;
    if (typeof data === "string" || buffer(data)) session.receive(data, undefined, at);
    else fail("decode");
  }
  function error() {
    // A close code can explain an error. Some hosts only fire the error.
    if (live()) cancel ??= clock.after(1000, () => fail("retry"));
  }
  function close({ code }: { code?: number | undefined }) {
    if (closing || !live()) return;
    closing = true;
    try {
      const decision = code === undefined || code === 1006 ? undefined : classify(code);
      fail(decision ?? "retry");
    } catch (cause) {
      fail("retry", cause);
    }
  }
  const removals: Stop[] = [];
  function listen(
    socket: Wire,
    apply: (method: "addEventListener" | "removeEventListener") => void,
  ) {
    if (wire !== socket) return;
    const remove = () => apply("removeEventListener");
    try {
      apply("addEventListener");
    } finally {
      // A custom wire can end the session before it finishes registering this listener.
      if (wire === socket) removals.push(remove);
      else remove();
    }
  }
  function detach(socket: Wire) {
    // Unwind at most four registrations. A throwing removal cannot skip the rest.
    const remove = removals.pop();
    if (remove) {
      try {
        remove();
      } finally {
        detach(socket);
      }
    } else if (socket.readyState < 2) closeWire(socket);
  }
  async function connect() {
    try {
      const result =
        typeof endpoint === "string"
          ? { url: endpoint }
          : endpoint({ signal: attempt.signal, refresh: attempt.refresh });
      const plan = result !== "refused" && "then" in result ? await result : result;
      if (!live()) return;
      if (plan === "refused") return fail("refused");
      const { make } = options;
      if (!make && typeof WebSocket === "undefined") return fail("unsupported", "Set make.");
      // An injected socket may have its own way to read an address.
      const url = make ? plan.url : socketAddress(plan.url);
      if (!url) return fail("unsupported", unresolved);
      const protocols = plan.protocols && [...plan.protocols];
      const socket: Wire = make
        ? make.call(options, url, protocols)
        : new WebSocket(url, protocols);
      if (!live()) return socket.close();
      wire = socket;
      login = plan.login;
      socket.binaryType = "arraybuffer";
      listen(socket, (method) => socket[method]("message", message));
      listen(socket, (method) => socket[method]("error", error));
      listen(socket, (method) => socket[method]("close", close));
      listen(socket, (method) => socket[method]("open", open));
      if (wire !== socket) return;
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
        if (probing || closing) return;
        probing = true;
        const frame = ping.call(options);
        if (live()) write(frame);
      },
    }),
    stop() {
      session.stop();
      cancel?.();
      login = undefined;
      const socket = wire;
      wire = undefined;
      if (socket) detach(socket);
    },
  };
}
