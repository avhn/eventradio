import type { Gate } from "./source.js";
import type { Delivery, LocalDelivery } from "./channel.js";
import { keysFor, noop, type Probe } from "./list.js";
import { buffer, positive, size } from "./time.js";
import type { Adapter, Attempt, Decision, Online, Route, Sink, Stop } from "./types.js";

/** Return data for one channel or an answer from the server. An answer by name applies to
 * the newest join for that name and key. For ordered channels, always use the join id.
 * @example
 * const answer: Packet = { type: "joined", id: 7 };
 * const price: Packet = { event: "quote", key: "NOVA", data: 24 };
 */
export type Packet =
  | {
      /** Only control packets have a type. */
      readonly type?: never;
      /** Use the event name from the source. */
      readonly event: string;
      /** Include the key only for a keyed event. */
      readonly key?: string;
      /** The channel's decoder checks this value. */
      readonly data: unknown;
    }
  | ({
      /** Send data in a separate event packet. */
      readonly data?: never;
    } & (
      | {
          /** Confirm or refuse just this subscription. */
          readonly type: "joined" | "denied";
          /** Echo the id that came with the join. */
          readonly id: number;
        }
      | {
          /** Answer the most recent join by name when the server cannot echo an id. */
          readonly type: "joined" | "denied";
          /** Name the event that was requested. */
          readonly event: string;
          /** Match the key from the request. */
          readonly key?: string;
        }
      | {
          /** Allow subscriptions to start or answer a heartbeat. */
          readonly type: "ready" | "pong";
        }
      | {
          /** End this connection. */
          readonly type: "fail";
          /** Choose how the client should reconnect. */
          readonly how: Decision;
        }
    ));

/** Describe the messages a server sends and understands. A frame may carry several packets.
 * @example
 * const lines: Protocol = {
 *   waitForReady: true,
 *   read: frame => frame === "start" ? { type: "ready" } : { event: "line", data: frame },
 * };
 */
export interface Protocol<F = string | ArrayBuffer> {
  /** Check a frame once. Return packets in order or nothing to ignore it. Limit any expansion
   * yourself. Early input counts once per frame in bytes and once per packet in items. */
  readonly read: (frame: F) => Packet | readonly Packet[] | undefined;
  /** Send these frames on opening, before asking for channels. */
  readonly hello?: () => readonly F[];
  /** Hold early events until ready. A route without confirmations can receive a snapshot
   * before its join is sent. Other routes require the join answer first. */
  readonly waitForReady?: boolean;
  /** Ask for one channel. Return nothing if the server sends it without being asked. */
  readonly join?: (route: Route) => F | undefined;
  /** Give a joined channel back. Without a leave message, only an owned link reconnects.
   * On a borrowed link, the owner must manage any remaining server subscriptions. */
  readonly leave?: (route: Route) => F | undefined;
  /** Wait for a joined or denied packet instead of accepting a join when it is sent. */
  readonly confirms?: boolean;
  /** Check the connection at regular intervals. Set answerTimeoutMs on the source. */
  readonly heartbeat?: {
    /** Send a heartbeat this often in milliseconds. */
    readonly everyMs: number;
    /** Send the first heartbeat after early input and join requests, without waiting
     * for join answers. By default the first send waits one period. */
    readonly immediate?: boolean;
    /** Make a fresh message for each heartbeat. */
    readonly frame: () => F;
    /** Require a pong or a transport acknowledgement. Otherwise any incoming message counts. */
    readonly confirms?: boolean;
  };
}

type Data = Extract<Packet, { data: unknown }>;

/** Give each connected interval its own callbacks, even on a borrowed socket.
 * @example
 * const lines = (attempt: Attempt, send: (text: string) => void) =>
 *   protocol<string>(attempt, { read: data => ({ event: "line", data }) }, send);
 */
export function protocol<F>(
  attempt: Attempt,
  codec: Omit<Protocol<F>, "read"> & {
    // Internal codecs can interleave actions, such as ending one stream, with ordinary events.
    read(frame: F): Packet | readonly (Packet | ((ceiling: number) => void))[] | undefined;
  },
  write: (frame: F, acknowledge?: () => boolean, deadline?: number) => void,
  // A one-way keepalive has no answer deadline. It must not renew incoming activity.
  answerTimeoutMs: number | null = 10000,
  owner: Adapter["owner"] = "owned",
  writeSize: (frame: F) => number = size,
  callbackOnly = false,
  room?: (member: LocalDelivery, route: Route) => Stop | undefined,
) {
  const { live, fail, limits, clock, gate } = attempt as Attempt & { gate: Gate };
  const routes = new Map<string, Map<string | undefined, Sink>>();
  const tickets = new Map<number, Delivery>();
  const early: [packet: Data, bytes: number][] = [];
  const pending: Stop[] = [];
  let interval: Online | undefined,
    opened = false,
    announced = false,
    ready = false,
    stopped = false;
  let incoming = 0,
    outgoing = 0,
    queuedRooms = 0,
    due = Infinity,
    newest = 0;
  let cancel: Stop | undefined, answer: Stop | undefined;

  function active() {
    if (stopped || !live() || interval?.signal.aborted) return false;
    if (due === Infinity || clock.now() < due) return true;
    overflow();
    return false;
  }
  function overflow() {
    fail("overflow");
  }
  function expire() {
    if (active() && due !== Infinity) cancel = clock.after(due - clock.now(), expire);
  }
  function send(frame: F, acknowledge?: () => boolean, deadline?: number) {
    if (!active()) return;
    try {
      write(frame, acknowledge, deadline);
    } catch (cause) {
      fail("retry", cause);
    }
  }
  function join(sink: Sink): Stop {
    const member = sink as LocalDelivery;
    const { id, event, key } = sink;
    const route = key === undefined ? { id, event } : { id, event, key };
    // A failure building the request leaves no uncertain membership on the server.
    member.preparing = true;
    const selected = room?.(member, route);
    const frame = selected ? undefined : codec.join?.(route);
    if (!active() || sink.signal.aborted) return noop;
    const keys = keysFor(routes, event);
    keys.set(key, sink);
    newest = Math.max(newest, id);
    if (selected) {
      if (!early.length) selected();
      // Room pressure must not turn the next ordinary request into a link failure.
      else if (queuedRooms >= limits.count) member.park("retryable");
      else {
        queuedRooms++;
        pending.push(selected);
      }
    } else if (frame === undefined) sink.joined();
    else {
      const ask = () => {
        if (!member.needed(!codec.confirms)) return;
        member.preparing = false;
        tickets.set(id, member);
        send(frame);
        if (!codec.confirms) sink.joined();
      };
      if (!early.length) ask();
      else if (
        pending.length - queuedRooms >= limits.count ||
        (outgoing += writeSize(frame)) > limits.bytes
      )
        overflow();
      else pending.push(ask);
    }
    return () => {
      if (keys.get(key) === sink) keys.delete(key);
      if (!tickets.delete(id) || stopped || (owner === "owned" && !active())) return;
      // Detaching revokes delivery first. The owner's socket may still hold this room.
      const leave = codec.leave?.(route);
      if (leave === undefined) attempt.rebuild();
      else if (!stopped && owner === "borrowed") write(leave);
      else send(leave);
    };
  }
  function heartbeat(online: Online, beat: NonNullable<Protocol<F>["heartbeat"]>) {
    const { everyMs } = beat;
    let next = clock.now() + (beat.immediate ? 0 : everyMs);
    function arm(at: number) {
      if (answerTimeoutMs !== null) gate.expect(at + answerTimeoutMs);
    }
    function schedule() {
      next = Math.max(next, clock.now());
      arm(next);
      if (active()) cancel = clock.after(Math.max(0, next - clock.now()), tick);
    }
    function tick() {
      if (!active()) return;
      const now = clock.now();
      if (now < next) return schedule();
      // In a worker the page enforces the watchdog. Do not renew an expired
      // question while the page is still asleep.
      if (callbackOnly && answerTimeoutMs !== null && now >= next + answerTimeoutMs) return;
      if (now > next) arm(now);
      next = now + everyMs;
      // A pong has no id. Keep only one question outstanding, even with a long timeout.
      const acknowledge = () => {
        if (answer !== acknowledge || !active()) return false;
        answer = undefined;
        cancel?.();
        online.beat();
        if (!active()) return false;
        schedule();
        return true;
      };
      try {
        if (answerTimeoutMs === null) {
          send(beat.frame());
          return schedule();
        }
        answer = acknowledge;
        send(
          beat.frame(),
          callbackOnly || beat.confirms ? acknowledge : undefined,
          now + answerTimeoutMs,
        );
      } catch (cause) {
        fail("retry", cause);
      }
    }
    if (beat.immediate) {
      arm(next);
      tick();
    } else schedule();
  }
  function start() {
    if (ready) return fail("decode");
    // Socket.IO may flush the server's ready packet before the transport reports connect.
    announced = true;
    if (!opened) return;
    ready = true;
    interval = attempt.ready(join);
    // A join can synchronously disconnect the owner before ready returns its handle.
    if (stopped) return interval.down();
    if (!active()) return;
    // An early handler may replace another subscription. Its new id cannot receive old input.
    const ceiling = newest;
    for (const [packet, bytes] of early) {
      if (!active()) return;
      dispatch(packet, bytes, ceiling, due, true);
    }
    for (const ask of pending) {
      if (!active()) return;
      ask();
    }
    early.length = pending.length = 0;
    due = Infinity;
    cancel?.();
    if (codec.heartbeat && active()) heartbeat(interval, codec.heartbeat);
    return ceiling;
  }
  function dispatch(
    packet: Packet,
    bytes: number,
    ceiling: number,
    deadline: number,
    buffered = false,
  ) {
    if (packet.type === undefined) {
      if (!ready) {
        if (deadline < due) {
          gate.buffered = true;
          due = deadline;
          const remaining = due - clock.now();
          if (remaining <= 0) return overflow();
          cancel?.();
          cancel = clock.after(remaining, expire);
        }
        if (early.length >= limits.count || incoming > limits.bytes) return overflow();
        early.push([packet, bytes]);
        // The packet name comes from the wire, not from a configured channel.
        (attempt as Attempt & { trace?: Probe }).trace?.("buffer");
        return;
      }
      const sink = routes.get(packet.event)?.get(packet.key);
      if (!sink || sink.id > ceiling) return interval?.beat();
      const hold = (sink as Delivery).room;
      if (hold) {
        if (!buffered) hold(packet.data, bytes, deadline);
        return;
      }
      if (buffered && !codec.confirms) sink.joined();
      (sink as Delivery).deliver(
        packet.data,
        bytes,
        false,
        deadline,
        buffered ? overflow : undefined,
      );
      return;
    }
    if (packet.type === "fail") return fail(packet.how);
    if (packet.type === "ready") return start();
    if (!ready) return fail("decode");
    interval?.beat();
    if (packet.type === "pong") {
      if (!callbackOnly) answer?.();
    } else if ("id" in packet || "event" in packet) {
      const sink =
        "id" in packet ? tickets.get(packet.id) : routes.get(packet.event)?.get(packet.key);
      if (!sink || sink.id > ceiling || !tickets.has(sink.id)) return;
      if (packet.type === "joined") sink.joined();
      else {
        tickets.delete(sink.id);
        sink.refuse();
      }
    }
  }
  return {
    // Remove an id-only subscription from named broadcasts before sending its request.
    routes,
    // A server can address results by join id alone. Delete its ticket before remote completion
    // so that releasing the channel does not send a second leave.
    tickets,
    // A reply sent while reading a message can fail independently of decoding it.
    send,
    open(login?: F) {
      if (!active() || opened) return;
      opened = true;
      if (owner === "borrowed" && codec.waitForReady) gate.expect();
      try {
        if (codec.heartbeat && !positive(codec.heartbeat.everyMs))
          return fail("unsupported", "Check heartbeat.everyMs.");
        if (login !== undefined) send(login);
        if (active() && codec.hello) for (const frame of codec.hello()) send(frame);
        if (active() && !ready && (announced || !(codec.waitForReady ?? login !== undefined)))
          start();
      } catch (cause) {
        fail("retry", cause);
      }
    },
    receive(frame: F, bytes = size(frame), received = clock.now()) {
      // The check below can run overdue callbacks. Their time counts toward the frame's age.
      if (!active()) return;
      if (!positive(bytes) || bytes > limits.bytes) return overflow();
      try {
        let ceiling = newest;
        // A nested frame can renew silence, but cannot make this batch younger.
        gate.received = received;
        const deadline = received + limits.ageMs;
        const packets = codec.read(frame);
        // For an ordinary event the sink or beat checks liveness again before delivery.
        if (
          ready &&
          !answer &&
          due === Infinity &&
          packets &&
          "data" in packets &&
          packets.type === undefined
        )
          return dispatch(packets, bytes, ceiling, deadline);
        if (!active()) return;
        if (answer && !callbackOnly && !codec.heartbeat?.confirms) answer();
        if (packets === undefined) return interval?.beat();
        if (!ready) incoming += bytes;
        if ("data" in packets || "type" in packets)
          return dispatch(packets, bytes, ceiling, deadline);
        if (!packets.length) return interval?.beat();
        if (packets.length > limits.count) return overflow();
        // Values share the size of their frame. Text and binary data count in full, so a large
        // value cannot hide behind small ones.
        const share = Math.ceil(bytes / packets.filter((packet) => "data" in packet).length);
        for (const packet of packets) {
          if (!active()) return;
          if (typeof packet === "function") {
            interval?.beat();
            if (active()) packet(ceiling);
          } else {
            const data = "data" in packet ? packet.data : undefined;
            const known = typeof data === "string" || ArrayBuffer.isView(data) || buffer(data);
            const charge = known ? Math.max(share, size(data)) : share;
            ceiling = dispatch(packet, charge, ceiling, deadline) ?? ceiling;
          }
        }
      } catch (cause) {
        fail("decode", cause);
      }
    },
    beat: () => {
      if (!interval || !active()) return;
      gate.received = clock.now();
      interval.beat();
    },
    stop(cause?: unknown) {
      stopped = true;
      answer = undefined;
      cancel?.();
      early.length = pending.length = 0;
      routes.clear();
      tickets.clear();
      if (owner === "borrowed" && !ready && live()) gate.down(cause);
      else interval?.down();
    },
  };
}
