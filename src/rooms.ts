import type { Delivery, Host } from "./channel.js";
import { delay } from "./time.js";
import type { Attempt, Stop } from "./types.js";

type Outcome = "refused" | "ended" | "timeout" | "rejoin" | "retry";

/** Relay room answers to the binding that owns the slots.
 * @example
 * const gate: RoomGate = { rooms: name => console.log(name) };
 */
export interface RoomGate {
  /** Register the fallback name before opening the first route. */
  rooms?(fallback: string | undefined, timeout: boolean): void;
  /** Apply one answer to all leases of the same membership. */
  endRoom?(
    events: Map<string, Delivery>,
    answer: Outcome,
    cause: unknown,
    notice?: [unknown, number],
  ): void;
}

interface Group {
  readonly host: Host;
  readonly members: Host["slots"];
  failures: number;
  refused: boolean;
}

/** Keep a room's permissions and retry time across connection attempts and delivery leases.
 * @example
 * const registry = rooms("news");
 * const name = registry.name({ event: "line" });
 */
export function rooms(fallback?: string) {
  const all = new Map<string, Group>();
  function name({ key, event }: { event: string; key?: string | undefined }) {
    return key ?? fallback ?? event;
  }
  const track: NonNullable<Host["gate"]["track"]> = (slot, host) => {
    const room = name(slot);
    let group = all.get(room);
    if (!group) {
      group = { host, members: new Set(), failures: 0, refused: false };
      all.set(room, group);
    }
    const { members, refused, failures } = group;
    if (refused) slot.retire("refused")();
    else if (failures) slot.retry = members.values().next().value!.retry;
    members.add(slot);
    // Refused slots count against maxKeys until logout. Other keys can be released.
    return () => {
      members.delete(slot);
      if (!members.size) all.delete(room);
    };
  };
  function bind(attempt: Attempt, timeout = false) {
    const { gate } = attempt as Attempt & { gate: Host["gate"] & RoomGate };
    gate.track = track;
    gate.rooms?.(fallback, timeout);
    return gate;
  }
  return { name, bind, get: (room: string) => all.get(room) };
}

/** Retire a whole room before notifying its first observer.
 * @example
 * const registry = rooms("news");
 * const group = registry.get("news");
 * if (group) settle(group, "timeout");
 */
export function settle(
  group: Group,
  how: Outcome,
  cause?: unknown,
  notice?: Parameters<Delivery["deliver"]>,
  before?: Stop,
) {
  const { host, members } = group;
  const { clock } = host.scope;
  group.refused = how === "refused";
  const retry = how !== "refused" && how !== "ended";
  const code = how === "timeout" ? how : retry ? "loss" : "refused";
  const at = retry ? clock.now() + delay(host.policy, ++group.failures, clock) : -Infinity;
  const pending: Stop[] = [];
  for (const slot of members) {
    slot.retry = at;
    const wanted = slot.wants(true);
    if (!wanted && !group.refused) continue;
    const phase = retry ? (slot.wants() ? "waiting" : "idle") : how;
    const final = slot.event === "system" ? notice : undefined;
    const cleanup = slot.retire(phase, retry, retry, final);
    if (final) pending.unshift(cleanup);
    else pending.push(cleanup);
    if (wanted && how !== "ended") pending.push(() => host.report(code, slot.event, cause));
  }
  before?.();
  for (const finish of pending) finish();
  host.update();
}

/** Reuse the page registry when a worker restarts or a follower takes over.
 * @example
 * const connect = (attempt: Attempt) => mirror(attempt, "news");
 */
export function mirror(attempt: Attempt, fallback?: string) {
  const { gate } = attempt as Attempt & { gate: { registry?: ReturnType<typeof rooms> } };
  const registry = (gate.registry ??= rooms(fallback));
  registry.bind(attempt);
  return registry;
}
