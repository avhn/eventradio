import { memory, position, query, type HubMemory, type HubStore } from "./hub-history.js";
import { address, bytes, command, encode, fits, record, recoverable } from "./hub-wire.js";
import { work } from "./hub-work.js";
import { noop, thenable } from "./list.js";
import { natural, type ServerData } from "./server-history.js";
import { defaults, positive, whole } from "./time.js";
import type { Clock, Events, Keyed, Rule, Stop } from "./types.js";

export type { HubMemory, HubReply, HubStore } from "./hub-history.js";
export type { HistoryOptions, ServerData, ServerPosition } from "./server-history.js";

/** Pass an open server socket. The hub never keeps its own send queue.
 * @example
 * const socket: HubSocket = { send: () => true, close() {} };
 */
export interface HubSocket {
  /** Report queued bytes when the transport exposes them. Otherwise only each write is bounded. */
  readonly bufferedAmount?: number;
  /** Supply a method instead when the transport uses one to count queued bytes. */
  readonly getBufferedAmount?: () => number;
  /** Take the text synchronously. Return nothing, true or a positive byte count for success,
   * or -1 if the transport queued it. Anything else closes the connection. */
  readonly send: (text: string) => void | number | boolean;
  /** Close the underlying connection with this application code. */
  readonly close: (code: number) => void;
}

/** Route one socket's callbacks to this handle, never to a lookup by user.
 * @example
 * const disconnected = (client: HubConnection) => client.close();
 */
export interface HubConnection {
  /** Pass each incoming frame as received. Only text commands are accepted. */
  readonly message: (frame: unknown) => void;
  /** Release the socket on close or error. Repeating this has no effect. */
  readonly close: Stop;
}

/** Give each hub a policy for live joins and history reads.
 * @example
 * const policy: HubOptions<string> = { authorize: (user, event, key) => event === "inbox" && user === key };
 */
export type HubOptions<User = unknown, Numbered extends boolean = boolean> = {
  /** Check the event and key against the authenticated user. Return false only for permanent denial.
   * Treat both strings as untrusted. Stop pending work when the signal aborts. */
  readonly authorize: (
    user: User,
    event: string,
    key: string | undefined,
    signal: AbortSignal,
  ) => boolean | Promise<boolean>;
  /** Limit one user's share of limits.pending across sockets and HTTP requests.
   * Without this option only the socket and hub limits apply. */
  readonly pendingPerUser?: {
    /** Return the same nonempty string for every request and socket of one authenticated user. */
    readonly id: (user: User) => string;
    /** Allow this many outstanding joins and history reads. Use a positive integer below limits.pending. */
    readonly limit: number;
  };
  /** Forward each serialized publication to the other processes, never back to this one.
   * Preserve order, use a shared store for history and reconnect clients if the link loses events. */
  readonly broadcast?: (frame: string) => void | Promise<void>;
  /** Require input within this many milliseconds. Clients can send the text ping and expect pong.
   * Leave this unset for quiet channels or when the transport sends its own heartbeats. */
  readonly heartbeatMs?: number;
  /** Use this clock for deadlines and heartbeats. */
  readonly clock?: Clock;
  /** Bound resource use. Every limit must be a positive safe integer. */
  readonly limits?: {
    /** Accept at most this many open sockets, by default 65536. */
    readonly maxClients?: number;
    /** Limit memberships and outstanding checks per socket, each to 64 by default. */
    readonly channels?: number;
    /** Accept this many commands per socket in each one-second window, including pings. The default is 256. */
    readonly commandsPerSecond?: number;
    /** Limit a command or history URL to this many UTF-8 bytes, by default 4096. */
    readonly frameBytes?: number;
    /** Limit queued UTF-8 bytes including the outgoing frame, by default 262144.
     * The WebSocket client charges three bytes per UTF-16 code unit. Give it three times
     * this limit to accept even an all-ASCII frame that fills the queue. */
    readonly bytes?: number;
    /** Limit outstanding permission checks and reads across the hub, by default 4096. */
    readonly pending?: number;
    /** Give a join or HTTP read this long to complete, by default 10000 milliseconds. */
    readonly ageMs?: number;
  };
} & (Numbered extends true
  ? {
      /** Number changes as { at, data } and serve them over HTTP. Use well-formed Unicode
       * for names and keys so the same channel can be addressed in a URL. */
      readonly history: HubMemory | HubStore;
    }
  : {
      /** Omit history to send each value directly to the decoder. */
      readonly history?: never;
    });

type Publication<E extends object, Numbered extends boolean> = {
  [K in keyof E & (string | number)]: E[K] extends Events[string]
    ? [
        event: `${K}`,
        ...key: E[K] extends Keyed<never[], Rule> ? [key: string] : [],
        data: ServerData<E[K], Numbered>,
      ]
    : [event: `${K}`, data: E[K]] | [event: `${K}`, key: string, data: E[K]];
}[keyof E & (string | number)];

/** One hub serves one set of channels and their history.
 * @example
 * const post = (hub: Hub<{ note: typeof String }, string>) => hub.publish("note", "Hello");
 */
export interface Hub<E extends object, User = unknown, Numbered extends boolean = false> {
  /** Call this after authentication. A new socket gets a separate set of joins. */
  readonly open: (socket: HubSocket, user: User) => HubConnection;
  /** Pass a canonical string key for keyed channels. If a client decodes { at, data } and you
   * enable history, publish just data. Await the write before publishing the next change to
   * the same channel. A failed broadcast does not undo a committed write. */
  readonly publish: (...args: Publication<E, Numbered>) => Promise<void>;
  /** Accept a frame from a trusted peer's broadcast. Never use this for client input. */
  readonly receive: (frame: string) => void;
  /** Serve a GET with event and optional key. Add after for replay, then head and next for
   * subsequent pages. Encode positions as JSON. A number stands for a sequence in epoch zero. */
  readonly respond: (request: Request, user: User) => Promise<Response>;
}

interface Group {
  prefix: string;
  members: Set<Member>;
}

function envelope(event: string, key: string | undefined) {
  return `${JSON.stringify({ event, key }).slice(0, -1)},"data":`;
}

interface Member {
  serial: number;
  signal: AbortSignal;
  send: (text: string, length: number, signal: AbortSignal) => void;
}
interface Join {
  id: number;
  controller: AbortController;
  denied?: boolean;
  member?: Member;
}

/** Serve the channels protocol. Use the client's event map or a map of payload types. With
 * history, publish the payload and the hub wraps it in a numbered envelope. A new join
 * replaces the old membership. Give every join on a socket a distinct positive id.
 * Close codes are 4000 for timeout, 4002 for invalid input, 4008 for overload or backpressure
 * and 4011 for a failed check or write.
 * @example
 * const events = { quote: keyed(Number) };
 * const hub = createHub<typeof events>({ authorize: (_, event, key) => event === "quote" && key === "NOVA" });
 * await hub.publish("quote", "NOVA", 42);
 */
export function createHub<E extends object, User = unknown>(
  options: HubOptions<User, true>,
): Hub<E, User, true>;
export function createHub<E extends object, User = unknown>(
  options: HubOptions<User, false>,
): Hub<E, User>;
export function createHub<User>(options: HubOptions<User>) {
  const { authorize, broadcast, clock = defaults, heartbeatMs, history } = options;
  const {
    maxClients = 65536,
    channels = 64,
    commandsPerSecond = 256,
    frameBytes = 4096,
    bytes: limit = 262144,
    pending = 4096,
    ageMs = 10000,
  } = options.limits ?? {};
  const limits = {
    maxClients,
    channels,
    commandsPerSecond,
    frameBytes,
    bytes: limit,
    pending,
    ageMs,
  };
  for (const option in limits)
    whole("createHub", `limits.${option}`, limits[option as keyof typeof limits]);
  whole("createHub", "heartbeatMs", heartbeatMs ?? 1);
  if (broadcast && history && !("append" in history))
    throw new TypeError("server.history: Use a shared store.");
  const store = history && ("append" in history ? history : memory(history, clock));
  const local = !store && !broadcast;
  const run = work(clock, pending, options.pendingPerUser);
  const groups = new Map<string, Group>();
  let serial = 0,
    openCount = 0;

  function open(socket: HubSocket, user: User): HubConnection {
    const joins = new Map<string, Join>();
    let closed = false,
      checking = 0,
      commands = 0,
      reset = -Infinity;
    let due = heartbeatMs ? clock.now() + heartbeatMs : Infinity;
    let cancel: Stop | undefined;
    function release(name: string, join: Join) {
      if (joins.get(name) === join) joins.delete(name);
      if (join.member) {
        const { members } = groups.get(name)!;
        members.delete(join.member);
        if (!members.size) groups.delete(name);
      }
      join.controller.abort();
    }
    function close() {
      if (closed) return;
      closed = true;
      openCount--;
      cancel?.();
      for (const [name, join] of joins) release(name, join);
    }
    function drop(code: number) {
      if (closed) return;
      close();
      try {
        socket.close(code);
      } catch {
        // The socket may have closed while writing.
      }
    }
    function live() {
      if (!closed && heartbeatMs && clock.now() >= due) drop(4000);
      return !closed;
    }
    function heartbeat() {
      if (live()) cancel = clock.after(due - clock.now(), heartbeat);
    }
    function send(
      text: string,
      length: number,
      signal?: AbortSignal,
      deadline?: number,
      activate?: () => void,
    ) {
      if (!live()) return;
      try {
        const queued = socket.bufferedAmount ?? socket.getBufferedAmount?.() ?? 0;
        const write = socket.send;
        // Reading the transport can synchronously close the socket or replace this join.
        if (!live() || signal?.aborted) return;
        if (deadline !== undefined && clock.now() >= deadline) return drop(4000);
        if (!natural(queued) || queued + length > limit) return drop(4008);
        // A publication from the answer write is covered. One from the queue read is not.
        activate?.();
        const sent = write.call(socket, text);
        // Bun returns -1 for a queued message. The next write checks how much is waiting.
        if (sent !== undefined && sent !== true && sent !== -1 && (!sent || !positive(sent)))
          drop(4008);
      } catch {
        drop(4011);
      }
    }
    function message(frame: unknown) {
      if (!live()) return;
      const now = clock.now();
      if (now >= reset) {
        reset = now + 1000;
        commands = 0;
      } else if (reset > now + 1000) reset = now + 1000;
      if (++commands > commandsPerSecond) return drop(4008);
      if (typeof frame !== "string" || !fits(frame, frameBytes)) return drop(4002);
      if (heartbeatMs) {
        const previous = due;
        due = now + heartbeatMs;
        // Extensions can wait for the old timer, but a clock rollback can move it too late.
        if (due < previous) {
          cancel?.();
          heartbeat();
        }
      }
      if (frame === "ping") return send("pong", 4);
      let input;
      try {
        input = command(frame);
      } catch {
        return drop(4002);
      }
      if (!input) return drop(4002);
      const { event, key, id, joining } = input;
      if (store && !recoverable(event, key)) return drop(4002);
      const name = address(event, key);
      const old = joins.get(name);
      if (!joining) {
        if (old?.id === id) release(name, old);
        return;
      }
      // A client can start a second join from a status listener before it sends the first one.
      let occupied = 0;
      for (const active of joins.values()) {
        if (active.id === id) return drop(4002);
        if (active !== old && !active.denied) occupied++;
      }
      if (occupied >= channels || checking >= channels) return drop(4008);
      const join: Join = { id, controller: new AbortController() };
      const { signal } = join.controller;
      joins.set(name, join);
      // Reserve the check before an abort handler can start another one.
      checking++;
      if (old) release(name, old);
      if (signal.aborted) {
        checking--;
        return;
      }
      const deadline = now + ageMs;
      run(
        user,
        join.controller,
        deadline,
        () => authorize(user, event, key, signal),
        (allowed, failure) => {
          if (!live() || joins.get(name) !== join) return;
          if (typeof allowed !== "boolean") return drop(failure ?? 4011);
          const answer = JSON.stringify({ type: allowed ? "joined" : "denied", id });
          if (!allowed) {
            // Keep the ticket cancellable through the queue read without holding a channel.
            join.denied = true;
            send(answer, answer.length, signal, deadline);
            if (!signal.aborted) release(name, join);
            return;
          }
          send(answer, answer.length, signal, deadline, () => {
            let group = groups.get(name);
            if (!group) {
              group = { prefix: envelope(event, key), members: new Set() };
              groups.set(name, group);
            }
            join.member = { serial: ++serial, send, signal };
            group.members.add(join.member);
          });
        },
        () => {
          checking--;
        },
      );
    }
    if (++openCount > maxClients) drop(4008);
    else if (heartbeatMs) heartbeat();
    return { message, close };
  }

  function deliver(name: string, text: string) {
    const group = groups.get(name);
    if (!group) return;
    const length = bytes(text);
    const ceiling = serial;
    for (const member of group.members) {
      if (member.serial > ceiling) break;
      member.send(text, length, member.signal);
    }
  }

  async function publish(event: string, ...args: [unknown] | [string, unknown]) {
    if (local && !groups.size) return;
    const key = args.length === 2 ? args[0] : undefined;
    if (store && !recoverable(event, key))
      throw new TypeError(`server.${event}: Use a nonempty name and valid Unicode.`);
    const name = address(event, key);
    const group = groups.get(name);
    if (local && !group) return;
    const json = encode(event, args.at(-1));
    const prefix = group?.prefix ?? envelope(event, key);
    // Reserve the largest possible position before committing the event.
    if (!fits(prefix + json + "}", limit - (store ? 64 : 0)))
      throw new RangeError(`server.${event}: Publish fewer bytes.`);
    let data = json;
    if (store) {
      const saved = store.append(event, key, json);
      const result = thenable(saved) ? await saved : saved;
      const at = { epoch: result?.epoch, seq: result?.seq };
      if (!position(at) || !at.seq) throw new RangeError(`server.${event}: Check the position.`);
      data = `{"at":{"epoch":${at.epoch},"seq":${at.seq}},"data":${json}}`;
    }
    const text = prefix + data + "}";
    deliver(name, text);
    if (broadcast) await broadcast(text);
  }

  function receive(frame: string) {
    if (!fits(frame, limit)) return;
    try {
      const value: unknown = JSON.parse(frame);
      if (!record(value) || "type" in value || !("data" in value)) return;
      const { event, key, data } = value;
      if (typeof event !== "string" || !event || (key !== undefined && typeof key !== "string"))
        return;
      if (store && (!record(data) || !position(data.at) || !("data" in data))) return;
      deliver(address(event, key), frame);
    } catch {
      // A peer frame is not a client command.
    }
  }

  async function respond(request: Request, user: User): Promise<Response> {
    const headers = { "Cache-Control": "private, no-store" };
    const failed = (status = 503) => new Response(null, { status, headers });
    if (!store) return failed(404);
    const input = query(request, frameBytes);
    if (!input) return failed(400);
    if (request.signal.aborted) return failed();
    const { event, key, after, head, next } = input;
    return new Promise((resolve) => {
      const controller = new AbortController();
      const abort = () => {
        controller.abort();
        resolve(failed());
      };
      request.signal.addEventListener("abort", abort, { capture: true, once: true });
      run(
        user,
        controller,
        clock.now() + ageMs,
        async (live) => {
          const allowed = await authorize(user, event, key, controller.signal);
          if (!live() || request.signal.aborted || typeof allowed !== "boolean") return;
          const result = allowed
            ? await store.read(event, key, controller.signal, after, head, next)
            : "refused";
          if (!live()) return;
          return Response.json(result, { status: result === "refused" ? 403 : 200, headers });
        },
        (response) => {
          request.signal.removeEventListener("abort", abort, { capture: true });
          resolve(response && !request.signal.aborted ? response : failed());
        },
        noop,
      );
    });
  }
  return { open, publish, receive, respond };
}
