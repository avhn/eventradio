import { asynchronous, noop, thenable } from "./list.js";
import type { Order, Position } from "./ordered.js";
import { positive } from "./time.js";

export function epoch(at: Position) {
  return typeof at === "number" ? 0 : at.epoch;
}

export function seq(at: Position) {
  return typeof at === "number" ? at : at.seq;
}

export function compare(a: Position, b: Position) {
  return epoch(a) - epoch(b) || seq(a) - seq(b);
}

export function invalidLink() {
  return new Error("Check the event positions and links.");
}

export function requireValid(condition: unknown): asserts condition {
  if (!condition) throw invalidLink();
}

export function check(at: Position): Position {
  sync(at);
  const e = epoch(at),
    n = seq(at);
  requireValid((e === 0 || positive(e)) && (n === 0 || positive(n)));
  // A structural position can be the whole event. Only the numbers survive release.
  return typeof at === "number" ? at : { epoch: e, seq: n };
}

export function sync<T>(value: T) {
  if (thenable(value)) {
    Promise.resolve(value).catch(noop);
    throw new TypeError(asynchronous);
  }
  requireValid(value !== undefined);
  return value;
}

export interface Change<T> {
  event: T;
  at: Position;
  before: number;
  bytes: number;
  until: number;
}

export function change<T, S>(
  order: Order<T, S>,
  event: T,
  bytes: number,
  until: number,
  live: () => boolean,
): Change<T> {
  const at = check(order.position(event));
  let before = seq(at) - 1;
  if (order.mode === "linked") {
    requireValid(live());
    const previous = check(order.previous(event));
    before = seq(previous);
    requireValid(epoch(previous) === epoch(at) && before < seq(at));
  }
  if (order.bytes) {
    requireValid(live());
    const measured = sync(order.bytes(event));
    bytes = positive(measured) ? Math.max(bytes, measured) : Infinity;
  }
  return { event, at, before, bytes, until };
}

function crosses(item: Change<unknown>, fact: Position | undefined) {
  return (
    fact !== undefined &&
    epoch(fact) === epoch(item.at) &&
    item.before < seq(fact) &&
    seq(fact) < seq(item.at)
  );
}

// Index by both ends so a sparse stream never has to walk a numeric interval.
export class Chain<T> {
  readonly changes = new Map<number, Change<T>>();
  private readonly next = new Map<number, Change<T>>();

  // A break can discard the live body. Expiry can discard a token. Neither erases a known position.
  constructor(private readonly known?: Position) {}
  private head?: Position;

  pin(head: Position) {
    for (const item of this.changes.values()) if (crosses(item, head)) return false;
    this.head = head;
    return true;
  }

  successor(at: Position) {
    return this.next.get(seq(at));
  }

  overlaps(item: Change<T>) {
    const n = seq(item.at);
    requireValid(!crosses(item, this.known) && !crosses(item, this.head));
    const same = this.changes.get(n);
    if (same) {
      requireValid(item.before === same.before);
      return true;
    }
    // Forks overlap too. Two distinct unit steps can never overlap.
    if (item.before !== n - 1 || this.sparse)
      for (const other of this.changes.values())
        requireValid(other.before >= n || item.before >= seq(other.at));
    return false;
  }

  private sparse = false;

  add(item: Change<T>) {
    const position = seq(item.at);
    this.sparse ||= item.before !== position - 1;
    this.changes.set(position, item);
    this.next.set(item.before, item);
  }

  remove(item: Change<T>) {
    this.changes.delete(seq(item.at));
    this.next.delete(item.before);
  }

  covers(start: Position, end: Position) {
    let cursor = start;
    while (compare(cursor, end) < 0) {
      const item = this.successor(cursor);
      if (!item) return false;
      cursor = item.at;
    }
    return true;
  }
}
