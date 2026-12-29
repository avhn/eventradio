import { noop } from "./list.js";
import { host, remote, type Port } from "./remote.js";
import type { Definition } from "./rules.js";
import { gateOf, type Gate, type Outage } from "./source.js";
import { outages, upstream } from "./tabs-upstream.js";
import type {
  Adapter,
  Attempt,
  Events,
  Link,
  Online,
  Problem,
  Scope,
  Source,
  Stop,
} from "./types.js";

/** Elect one owner for listening tabs on the same site and in the same browser storage partition.
 * Include the source and account in the name. End the client before switching accounts and use a
 * new name. Use a different name if the events or their meanings change. Try the
 * [tabs recipe](recipes.md#sharing-a-connection-between-tabs) on HTTPS or localhost.
 *
 * Any script on the same origin in that partition can discover the name, read subscriptions
 * and raw events, and send messages. This is not an access control boundary. Never put
 * credentials in the name. Inputs must support structured cloning. Use raw inputs only.
 * Keep local and test emitters in one tab. With fromWorker, each tab checks the raw
 * input itself, even if you selected worker decoding for a dedicated connection.
 *
 * If either Web Locks or BroadcastChannel is missing, each tab connects directly. When the
 * owner closes, freezes or stops answering, a listening tab can take over and rejoin. The old
 * connection can overlap the new one until it closes. A retained value stays stale until a
 * complete value arrives or ordered recovery proves it current. Repeated relay messages are
 * ignored. The server must number events to recognize repeats across connections.
 *
 * Each tab shows where the shared connection stands. After a failure all of them read waiting
 * with the same retryAt. While a tab opens the connection or looks for an owner, it reads
 * connecting. Offline means that a client the app controls is down, or that the user left this
 * page or the browser froze it. The tab then gives up its connection until the page returns.
 * Each tab counts ready for itself, and failures stays at zero because the owner does the
 * retrying.
 * @example
 * function price(raw: unknown) {
 *   if (typeof raw !== "number" || !Number.isFinite(raw))
 *     throw new TypeError("market.quote: Send a finite number as data.");
 *   return raw;
 * }
 * const prices = webSocket("wss://example.org/prices", { quote: keyed(latest(price)) });
 * const market = tabs(prices, { name: "prices:account-42" });
 * const desk = createClient({ market });
 * desk.events.market.quote("NOVA").on(console.log);
 * window.addEventListener("pagehide", () => desk.end(), { once: true });
 */
export function tabs<E extends Events>(
  feed: Source<E>,
  options: {
    /** Use one nonsecret name per source and login. */
    readonly name: string;
  },
): Source<E> {
  const { name } = options;
  if (typeof name !== "string" || !name.trim())
    throw new TypeError("Shared source: Include the source and account in the tab name.");
  const spec = feed as Source<E> & Definition;
  if (spec.localOnly) throw new TypeError(spec.localOnly);
  let locks: LockManager;
  try {
    if (!globalThis.window || !globalThis.navigator?.locks || !globalThis.BroadcastChannel)
      return feed;
    locks = navigator.locks;
  } catch {
    return feed;
  }
  if (spec.claim) throw new TypeError("Shared source: Keep local and test emitters in one tab.");
  const adapter: Adapter = {
    owner: "borrowed",
    create(scope) {
      const page = lifecycle(scope);
      let hub: ReturnType<typeof upstream> | undefined;
      return (attempt) => {
        const gate = gateOf(attempt);
        hub ??= upstream(spec, scope, gate);
        const shared = {
          ...feed,
          "eventradio.v1.adapter": { owner: "borrowed", create: () => hub!.attach },
        };
        return participate(`eventradio:tabs:2:${name}`, locks, shared, hub, page, gate, attempt);
      };
    },
  };
  const result = { ...feed, "eventradio.v1.adapter": adapter };
  return result;
}

// Remember both blockers across pauses, retries and periods without demand.
function lifecycle({ signal }: Scope) {
  let away = false,
    frozen = false;
  const page = { blocked: () => away || frozen, change: noop };
  function change(event: Event) {
    if (event.type === "pagehide") away = true;
    if (event.type === "pageshow") away = false;
    if (event.type === "freeze") frozen = true;
    if (event.type === "resume") frozen = false;
    page.change();
  }
  function listen(method: "addEventListener" | "removeEventListener") {
    for (const name of ["pagehide", "pageshow"]) window[method](name, change);
    for (const name of ["freeze", "resume", "visibilitychange"]) document[method](name, change);
  }
  listen("addEventListener");
  signal.addEventListener("abort", () => listen("removeEventListener"), { once: true });
  return page;
}

const problems: readonly Problem["code"][] = [
  "transport",
  "adapter",
  "timeout",
  "decode",
  "loss",
  "overflow",
];
const period = 1500;
const lease = 4 * period;
let serial = 0;
const deadline = (at: unknown): at is number =>
  typeof at === "number" && Math.abs(at) <= Number.MAX_SAFE_INTEGER;
type Kind =
  "hello" | "leader" | "present" | "bye" | "reset" | "data" | "wait" | "end" | "problem" | "link";
interface Packet {
  v: number;
  from: string;
  to: string;
  at: number;
  kind: Kind;
  seq: number;
  body: unknown;
}

// BroadcastChannel excludes its sender. Only other tabs need a port. Each direction
// has its own serial, independent of join tickets and of every other tab's traffic.
function endpoint(write: (seq: number, body: unknown) => void, reset: Stop) {
  let sent = 0,
    read = 0;
  let receive: (message: unknown) => void = noop;
  const port: Port = {
    send: (message) => write(++sent, message),
    listen(handle) {
      receive = handle;
      return () => {
        receive = noop;
      };
    },
    close: noop,
  };
  return {
    port,
    last: 0,
    stop: noop,
    sent: () => sent,
    push({ kind, seq, body }: Packet) {
      if (seq <= read) return;
      // A presence check carries the last command number, not another command.
      // It also catches a lost leave when there is nothing more to send.
      if (kind !== "data" || seq !== read + 1) return reset();
      read = seq;
      receive(body);
    },
  };
}

function participate(
  name: string,
  locks: LockManager,
  feed: Source<Events>,
  hub: ReturnType<typeof upstream>,
  page: ReturnType<typeof lifecycle>,
  { follow: show, slots, report }: Gate,
  attempt: Attempt,
): Link {
  const { clock } = attempt;
  let stopped = false;
  let close: Stop | undefined, check: Stop | undefined;

  function leave() {
    const old = close;
    close = check = undefined;
    old?.();
  }
  function start(takeover = false) {
    if (stopped || page.blocked() || close || !attempt.live()) return;
    // Until an owner answers, this tab is looking for a connection. The network can be fine.
    show?.({ phase: "connecting", retryAt: null });
    // Serial numbers are local to a realm. Reserve the address before the first
    // broadcast, even when two pages draw exactly the same random numbers.
    const id = `${++serial}:${clock.now()}:${clock.random()}`;
    if (!attempt.live() || stopped || page.blocked() || close) return;
    let releaseId = noop;
    const pending = () => releaseId();
    close = pending;
    function fallback() {
      if (close !== pending) return;
      leave();
      alone();
    }
    try {
      void locks
        .request(`participant:${id}:${name}`, { ifAvailable: true }, (lock) => {
          if (!attempt.live() || close !== pending) return;
          if (!lock) {
            leave();
            return start(takeover);
          }
          const held = new Promise<void>((resolve) => {
            releaseId = resolve;
          });
          let channel: BroadcastChannel;
          try {
            channel = new BroadcastChannel(name);
          } catch {
            return fallback();
          }
          if (!attempt.live() || close !== pending) return channel.close();
          connect(id, channel, releaseId, takeover);
          return held;
        })
        .catch(fallback);
    } catch {
      fallback();
    }
  }
  function connect(id: string, channel: BroadcastChannel, releaseId: Stop, takeover: boolean) {
    const peers = new Map<string, ReturnType<typeof endpoint>>();
    let leader = "",
      closed = false,
      informed = false;
    let link: Link | undefined,
      online: Online | undefined,
      incoming: ReturnType<typeof endpoint> | undefined;
    let cancel = noop,
      release: Stop | undefined;
    const active = () => attempt.live() && close === finish;
    close = finish;
    check = tick;
    let last = clock.now(),
      challengeAt = last + (takeover ? period : lease);
    if (!active()) return;

    function post(kind: Kind, to = "", seq = 0, body?: unknown) {
      const at = clock.now();
      if (closed) return;
      channel.postMessage({
        v: 2,
        from: id,
        to,
        at,
        kind,
        seq,
        body,
      } satisfies Packet);
    }
    function finish() {
      cancel();
      if (leader) post("bye", leader === id ? "" : leader, 0, hub.deadline());
      closed = true;
      channel.close();
      releaseId();
      link?.stop();
      for (const peer of peers.values()) peer.stop();
      release?.();
      online?.down();
    }
    function restart(force = false) {
      if (close !== finish) return;
      leave();
      // Let our own lock callback settle before trying the free lock again.
      if (leader === id) queueMicrotask(() => start());
      else start(force);
    }
    function current() {
      if (!active()) return false;
      const now = clock.now();
      // A stolen lock does not interrupt a suspended callback. Fence queued
      // messages and upstream input even if they run before the rejection.
      if (now < last - 1000 || (leader && now - last >= lease)) {
        restart(leader !== id && now >= last);
        return false;
      }
      return !closed;
    }
    function follow(from: string) {
      leader = from;
      incoming = endpoint((seq, body) => {
        if (active()) post("data", from, seq, body);
      }, restart);
      const relay = remote(feed, () => incoming!.port) as Definition;
      link = relay["eventradio.v1.adapter"].create(attempt)({
        ...attempt,
        live: current,
        ready(join) {
          online = attempt.ready(join);
          if (!current()) online.down();
          return online;
        },
      });
      link.start();
    }
    // Owners before 0.9 send the time of a retry, but not the phase. Rely on it until a phase comes.
    function guess() {
      if (informed || !active()) return;
      const at = hub.deadline();
      show?.(
        at > clock.now()
          ? { phase: "waiting", retryAt: at }
          : { phase: "connecting", retryAt: null },
      );
    }
    function forget(from: string) {
      const peer = peers.get(from);
      peers.delete(from);
      peer?.stop();
    }
    function accept(packet: Packet) {
      const { from, kind, at, seq } = packet;
      if (kind === "bye") return forget(from);
      if (kind !== "data" && kind !== "present") return;
      let peer = peers.get(from);
      if (!peer) {
        if (kind !== "data" || seq !== 1) return post("reset", from);
        const pair = endpoint(
          (n, body) => {
            if (current() && peers.get(from) === pair) post("data", from, n, body);
          },
          () => {
            forget(from);
            if (active()) post("reset", from);
          },
        );
        peers.set(from, pair);
        pair.stop = host(feed, pair.port, attempt, undefined, hub.shared);
        peer = pair;
      }
      peer.last = at;
      peer.push(packet);
    }
    function announce() {
      last = clock.now();
      for (const [from, peer] of peers) if (last - peer.last >= lease) forget(from);
      if (active()) post("leader", "", 0, hub.deadline());
    }
    channel.onmessage = ({ data: packet }: MessageEvent<Packet>) => {
      if (
        !packet ||
        packet.v !== 2 ||
        typeof packet.from !== "string" ||
        !packet.from ||
        !Number.isFinite(packet.at) ||
        !Number.isSafeInteger(packet.seq) ||
        (packet.kind === "data" || packet.kind === "present"
          ? packet.seq <= 0
          : packet.seq !== 0) ||
        (packet.to !== "" && packet.to !== id)
      )
        return;
      const { kind, from, to, at, body } = packet;
      const now = clock.now();
      if (at > now + 1000) return;
      // A queued minimum can outlive the owner's lease. It does not renew that lease.
      if (
        from === leader &&
        leader !== id &&
        (kind === "wait" || kind === "bye") &&
        deadline(body) &&
        body > now &&
        active()
      )
        hub.wait(body);
      if (now - at >= lease || !current()) return;
      if (leader === id) {
        if (kind === "hello") {
          // A new reservation can reuse a discarded tab's address. A health
          // check, unlike an initial greeting, names the owner it is probing.
          if (!to) forget(from);
          announce();
          const link = hub.outage();
          if (link && active()) post("link", "", 0, link);
        } else if (to === id) accept(packet);
      } else if (kind === "leader") {
        if (leader && leader !== from) return;
        last = at;
        if (deadline(body)) hub.wait(body);
        if (!leader) follow(from);
        // The port starts in a microtask. The owner cannot renew an unknown peer.
        const seq = incoming?.sent();
        if (seq && active()) post("present", from, seq);
        guess();
      } else if (from === leader) {
        if (kind === "wait") guess();
        else if (kind === "bye" || kind === "reset") restart();
        else if (kind === "data" && to === id) incoming?.push(packet);
        // These decisions must outlive a pending batch and the owner's last join.
        else if (
          kind === "end" &&
          (body === "refused" || body === "complete" || body === "unsupported")
        )
          attempt.fail(body);
        else if (kind === "link" && body !== null && typeof body === "object") {
          const { phase, retryAt } = body as Outage;
          if (
            outages.includes(phase) &&
            (retryAt === null || (phase === "waiting" && deadline(retryAt)))
          ) {
            informed = true;
            show?.({ phase, retryAt });
          }
        } else if (kind === "problem" && Array.isArray(body)) {
          const [code, event] = body as [Problem["code"], string | undefined];
          if (!problems.includes(code)) return;
          if (event === undefined) return report(code);
          for (const slot of slots)
            if (slot.event === event && slot.wants(true)) return report(code, event);
        }
      }
    };
    channel.onmessageerror = () => restart();

    function tick() {
      if (!current()) return;
      const now = clock.now();
      if (leader === id) announce();
      else if (!leader && now >= challengeAt) {
        challengeAt = now + lease;
        claim(true);
      }
      // Hidden tabs can process messages long before their next timer gets a turn.
      else if (now - last >= 2 * period) post("hello", leader);
      schedule();
    }
    function schedule() {
      cancel();
      if (!active()) return;
      const stop = clock.after(period, tick);
      if (active()) cancel = stop;
      else stop();
    }
    function granted(lock: Lock | null, requested: number) {
      if (!lock || leader || !current()) return;
      // A lock may have been stolen while the grant task was suspended.
      if (clock.now() - requested >= lease) return restart();
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      leader = id;
      announce();
      try {
        link = hub.attach({ ...attempt, live: current }, (kind, body) => {
          if (current()) post(kind, "", 0, body);
        });
        link.start();
      } catch (cause) {
        attempt.fail("retry", cause);
      }
      return held;
    }
    function denied(cause: unknown) {
      if (!active()) return;
      if (release || (cause instanceof DOMException && cause.name === "AbortError"))
        return restart();
      leave();
      alone();
    }
    function claim(steal: boolean) {
      const at = clock.now();
      const grant = (lock: Lock | null) => granted(lock, at);
      try {
        if (!steal) {
          void locks.request(name, { ifAvailable: true }, grant).catch(denied);
          return;
        }
        // Hold the election lock through the grant, not just until the request
        // is sent. A frozen contender cannot block the next round.
        const round = `election:${Math.floor(at / lease)}:${name}`;
        void locks
          .request(round, { ifAvailable: true }, (lock) => {
            if (lock && !leader && current() && clock.now() - at < lease)
              return locks.request(name, { steal: true }, grant);
          })
          .catch(denied);
      } catch (cause) {
        denied(cause);
      }
    }
    post("hello");
    schedule();
    // Even after a timeout, try a free lock and let a new owner answer first.
    if (active()) claim(false);
  }

  function alone() {
    if (stopped || page.blocked() || !attempt.live()) return;
    const link = hub.attach(attempt, noop);
    close = link.stop;
    link.start();
  }
  function change() {
    if (page.blocked()) {
      show?.({ phase: "offline", retryAt: null });
      leave();
      // A status listener can bring the page back before the old link is released.
      if (!page.blocked()) start();
    } else if (close) check?.();
    else start();
  }
  return {
    start() {
      page.change = change;
      // The page can already be frozen, if the app resumes the client before the user returns.
      change();
    },
    stop() {
      stopped = true;
      page.change = noop;
      leave();
    },
  };
}
