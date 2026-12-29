import { buffer, positive, size, timestamp } from "./time.js";
import type { Failure, Limits, Route, Scope, Stop } from "./types.js";

type Sample = [
  id: number,
  raw: unknown,
  bytes: number,
  deadline: number,
  // Null means there was no data to decode, not a decoder rejection.
  decoded: boolean | null,
  problem?: unknown,
  terminal?: Extract<Control, ["commit", ...unknown[]]>,
];
/** A control takes effect at its position among the samples in a task.
 * @example
 * const activity: Control = ["beat"];
 */
export type Control =
  | ["ready", boolean, number?]
  | ["joined" | "lost" | "skipped" | "resumed" | "prepare", number]
  | ["closing", "refused" | "complete" | "retry", unknown]
  | ["rooms", string | undefined, boolean]
  | ["finish" | "refuse", number, unknown]
  | [
      "commit",
      number[],
      "active" | "retry" | "loss" | "decode" | "refused" | "ended",
      unknown,
      number?,
    ]
  | ["beat" | "down" | "rebuild" | "buffered" | "listener"]
  | ["expect", number?]
  | ["retryAfter", number, "now" | "failure"];
type Item = Control | Sample;
type Terminal = ["fail", Failure, unknown];
/** The host may answer with a control, a terminal decision or an ordered batch.
 * @example
 * const refused: Reply = ["fail", "refused", undefined];
 */
export type Reply = Control | Terminal | ["batch", Item[]];

/** Numeric tickets distinguish samples from named controls.
 * @example
 * const data = isSample([1, "sample", 18, 5000, false]);
 */
export function isSample(item: Item): item is Sample {
  return typeof item[0] !== "string";
}

// Even a short view retains its entire backing buffer. A decoder may also expand text.
function retained(value: unknown, decoded: boolean | null) {
  if (ArrayBuffer.isView(value)) return value.buffer.byteLength;
  if (buffer(value) || (decoded && typeof value === "string")) return size(value);
  return 0;
}

// Allow setup and a pair of membership replies per route outside the data allowance.
function controlLimit(limits: Limits, routes: number) {
  return limits.count + 4 + 2 * routes;
}

function validControl(item: Control, issued: number) {
  const ticket = (id: number) => positive(id) && id <= issued;
  switch (item[0]) {
    case "ready":
      return (
        typeof item[1] === "boolean" &&
        (item.length === 2 || (item.length === 3 && item[2] !== undefined && ticket(item[2])))
      );
    case "beat":
    case "down":
    case "rebuild":
    case "listener":
    case "buffered":
      return item.length === 1;
    case "expect":
      return item.length === 1 || (item.length === 2 && timestamp(item[1]));
    case "retryAfter":
      return (
        item.length === 3 &&
        Number.isSafeInteger(item[1]) &&
        item[1] >= 0 &&
        (item[2] === "failure" || item[2] === "now")
      );
    case "closing":
      return item.length === 3 && ["refused", "complete", "retry"].includes(item[1]);
    case "rooms":
      return (
        item.length === 3 &&
        (item[1] === undefined || typeof item[1] === "string") &&
        typeof item[2] === "boolean"
      );
    case "finish":
    case "refuse":
      return item.length === 3 && ticket(item[1]);
    case "commit":
      if (
        !(item.length === 4 || (item.length === 5 && Number.isFinite(item[4]))) ||
        !["active", "retry", "loss", "decode", "refused", "ended"].includes(item[2]) ||
        !Array.isArray(item[1]) ||
        !item[1].length ||
        item[1].length > issued
      )
        return false;
      for (const id of item[1]) if (!ticket(id)) return false;
      return true;
    case "prepare":
    case "joined":
    case "lost":
    case "skipped":
    case "resumed":
      return item.length === 2 && ticket(item[1]);
    default:
      return false;
  }
}

/** Check the entire reply before delivery. Return the earliest deadline or a failure.
 * @example
 * const due = inspect(["beat"], { count: 1, bytes: 100, ageMs: 5000 }, 1);
 */
export function inspect(message: Reply, limits: Limits, issued: number, online?: boolean) {
  if (!Array.isArray(message)) return "decode";
  if (message[0] === "fail") {
    const reasons: Failure[] = [
      "retry",
      "refresh",
      "now",
      "refused",
      "complete",
      "decode",
      "overflow",
      "unsupported",
    ];
    return message.length === 3 && reasons.includes(message[1]) ? Infinity : "decode";
  }
  if (message[0] !== "batch")
    return !(online && message[0] === "ready") && validControl(message, issued)
      ? Infinity
      : "decode";
  const items = message[1];
  if (!Array.isArray(items) || !items.length || message.length !== 2) return "decode";
  let count = 0,
    bytes = 0,
    controls = 0,
    due = Infinity;
  // Preflight the complete envelope. A bad tail must not publish a good prefix.
  for (const item of items) {
    if (!Array.isArray(item)) return "decode";
    if (!isSample(item)) {
      if (!validControl(item, issued) || ++controls > controlLimit(limits, issued)) return "decode";
      if (item[0] === "ready") {
        if (online) return "decode";
        online = true;
      } else if (item[0] === "down") online = false;
      continue;
    }
    const [id, , charge, deadline, decoded, , terminal] = item;
    if (item.length === 7) {
      if (
        !Array.isArray(terminal) ||
        terminal[0] !== "commit" ||
        terminal[2] !== "refused" ||
        !validControl(terminal, issued) ||
        !terminal[1].includes(id)
      )
        return "decode";
    } else if (item.length !== 5 && item.length !== 6) return "decode";
    if (
      online === false ||
      !positive(id) ||
      id > issued ||
      !positive(charge) ||
      !Number.isFinite(deadline) ||
      (typeof decoded !== "boolean" &&
        !(decoded === null && item.length === 6 && item[1] == null)) ||
      retained(item[1], decoded) > charge
    )
      return "decode";
    if (++count > limits.count || (bytes += charge) > limits.bytes) return "overflow";
    due = Math.min(due, deadline);
  }
  return due;
}

// A successful post only moves the backlog into the platform. Release the charge
// when the consumer finishes the batch, not when the sender releases the payload.
/** Keep one bounded queue for unacknowledged replies on this port.
 * @example
 * const queue = (scope: Scope, limits: Limits) => batch(scope, limits, console.log, () => {}, new Map());
 */
export function batch(
  { clock }: Scope,
  limits: Limits,
  post: (reply: Reply) => void,
  overflow: Stop,
  routes: Map<number, Route>,
  decode?: (event: string, raw: unknown) => unknown,
) {
  type Receipt = { count: number; bytes: number; controls: number; due: number; beat: boolean };
  const sent: Receipt[] = [];
  let pending: Item[] = [];
  let reservations: number[] | undefined;
  let count = 0,
    bytes = 0,
    controls = 0,
    beating = false,
    decoding = false;
  let cancel: Stop | undefined,
    wake = Infinity;
  let finish: Stop | undefined;
  function receipt(): Receipt {
    return { count: 0, bytes: 0, controls: 0, due: Infinity, beat: false };
  }
  let current = receipt();
  function expire() {
    wake = Infinity;
    for (const item of sent) wake = Math.min(wake, item.due);
    if (wake <= clock.now()) overflow();
    else if (wake < Infinity) cancel = clock.after(wake - clock.now(), expire);
  }
  // An earlier acknowledgement may have retired the receipt that armed the timer.
  function expired(now: number) {
    return now >= current.due || (now >= wake && sent.some((item) => now >= item.due));
  }
  function flush() {
    if (!pending.length) return;
    const items = pending,
      charge = current;
    pending = [];
    reservations = undefined;
    current = receipt();
    if (clock.now() >= charge.due) {
      // A queued refusal or minimum still counts even when no sample is usable.
      for (const item of items) {
        if (!isSample(item)) post(item);
        else if (item[6]) post(item[6]);
      }
      return finish ? finish() : overflow();
    }
    sent.push(charge);
    if (charge.due < wake) {
      cancel?.();
      wake = charge.due;
      cancel = clock.after(wake - clock.now(), expire);
    }
    if (charge.count) post(["batch", items]);
    else post(items[0] as Control);
    finish?.();
  }
  function push(
    id: number,
    raw: unknown,
    charge: number,
    decoded: boolean,
    deadline = Infinity,
    result?: { problem?: unknown; terminal?: Sample[6] },
  ) {
    const terminal = result?.terminal;
    const now = clock.now();
    const until = Math.min(now + limits.ageMs, deadline);
    const input = decode && !decoded ? Math.max(charge, retained(raw, false)) : charge;
    if (
      !positive(charge) ||
      ++count > limits.count ||
      (bytes += input) > limits.bytes ||
      now >= until ||
      expired(now)
    ) {
      // Discard the diagnostic on overflow, never the permission decision.
      if (terminal) pending.push(terminal);
      return overflow();
    }
    current.due = Math.min(current.due, until);
    current.count++;
    current.bytes += input;
    // Reserve the position before calling user code. Only the outer receive drains
    // nested arrivals, so a decoder cannot overtake itself or grow the stack.
    let index = pending.length;
    if (!index) queueMicrotask(flush);
    // A short view needs its full buffer only until the decoder replaces it.
    if (input > charge) (reservations ??= [])[index] = input;
    // A final diagnostic is charged and decoded as input but belongs to the refusal.
    const item: Sample = [id, raw, charge, until, decoded];
    if (terminal) item[6] = terminal;
    else if (result) {
      item[5] = result.problem;
      if (raw == null) item[4] = null;
    }
    pending.push(item);
    if (decoding) return;
    decoding = true;
    try {
      for (; index < pending.length; index++) {
        const sample = pending[index]!;
        if (!isSample(sample)) continue;
        if (expired(clock.now())) return overflow();
        if (decode && sample[4] === false) {
          try {
            sample[1] = decode(routes.get(sample[0])!.event, sample[1]);
            sample[4] = true;
          } catch (cause) {
            sample[1] = cause;
          }
        }
        // The decoder's failure crosses the same port as a successful result.
        const kept = Math.max(sample[2], retained(sample[1], !!decode || sample[4]));
        const change = kept - (reservations?.[index] ?? sample[2]);
        if ((bytes += change) > limits.bytes) return overflow();
        current.bytes += change;
        sample[2] = kept;
      }
    } finally {
      decoding = false;
    }
  }
  return {
    push,
    flush,
    control(message: Control) {
      const now = clock.now();
      if (message[0] === "beat") {
        if (beating) return expired(now) ? overflow() : undefined;
        current.beat = beating = true;
      }
      current.controls++;
      current.due = Math.min(current.due, now + limits.ageMs);
      pending.push(message);
      if (++controls > controlLimit(limits, routes.size) || expired(now)) return overflow();
      if (!current.count) flush();
    },
    ack() {
      const head = sent.shift();
      if (!head) return;
      if (clock.now() >= head.due) return overflow();
      count -= head.count;
      bytes -= head.bytes;
      controls -= head.controls;
      if (head.beat) beating = false;
      if (!sent.length) {
        cancel?.();
        wake = Infinity;
      }
    },
    finish(discard: boolean, done: Stop) {
      if (!pending.length) return done();
      finish = done;
      if (discard || decoding) {
        current.due = -Infinity;
        flush();
      }
    },
    clear() {
      pending.length = sent.length = 0;
      reservations = undefined;
      cancel?.();
    },
  };
}
