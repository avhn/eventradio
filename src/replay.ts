import type { Order, Position, Replay } from "./ordered.js";
import {
  Chain,
  change,
  check,
  compare,
  epoch,
  requireValid,
  seq,
  sync,
  type Change,
} from "./position.js";
import type { Writer } from "./rules.js";
import { size } from "./time.js";

export const overflow = new RangeError("Check the ordered channel limits.");

export function charge(writer: Writer, count: number, bytes: number) {
  const { limits } = writer;
  if (
    (count > 0 && writer.count + count > limits.count) ||
    (bytes > 0 && writer.bytes + bytes > limits.bytes)
  )
    throw overflow;
  writer.count += count;
  writer.bytes += bytes;
}

export interface Cut {
  head: Position;
  next: string;
  until: number;
}

// Verify the page on its own. A live copy must not conceal an omitted change.
export function page<T, S>(
  order: Order<T, S>,
  writer: Writer,
  reply: Exclude<Replay, string>,
  after: Position,
  head: Position,
  boundary: number | undefined,
  live: Chain<T>,
  valid: () => boolean,
) {
  const { items, next } = reply;
  const end = check(reply.end);
  const remaining = compare(head, end);
  const progress = compare(end, after);
  requireValid(epoch(end) === epoch(after) && remaining >= 0 && progress >= 0);
  requireValid(
    remaining > 0 ? typeof next === "string" && next.length && progress > 0 : next === undefined,
  );
  requireValid(Array.isArray(items));
  const length = items.length;
  if (length > writer.limits.count) throw overflow;
  if (order.mode === "dense") requireValid(seq(end) - seq(after) <= length);
  const until = writer.clock.now() + writer.limits.ageMs;
  const cut = next ? { head, next, until } : undefined;
  const chain = new Chain<T>();
  // The completion already owns one slot and one byte in the dispatch queue.
  let count = Math.max(0, length - 1);
  let bytes = -1;
  for (let i = 0; i < length; i++) bytes += size(items[i]);
  bytes = Math.max(0, bytes);
  charge(writer, count + Number(!!cut), bytes + (cut ? size(cut.next) : 0));
  try {
    for (let i = 0; i < length; i++) {
      requireValid(valid());
      const raw: unknown = items[i];
      const event = sync(order.decode(raw));
      requireValid(valid());
      const base = size(raw);
      const item = change(order, event, base, until, valid);
      requireValid(valid());
      charge(writer, 0, item.bytes - base);
      bytes += item.bytes - base;
      const fromBoundary = compare(item.at, after);
      requireValid(
        epoch(item.at) === epoch(after) && fromBoundary >= 0 && compare(item.at, end) <= 0,
      );
      if (!fromBoundary) {
        // A snapshot has no predecessor, so the first boundary copy supplies it.
        boundary ??= item.before;
        requireValid(item.before === boundary);
      } else if (!chain.overlaps(item)) {
        requireValid(item.before >= seq(after));
        live.overlaps(item);
        chain.add(item);
        continue;
      }
      writer.trace?.("duplicate");
    }
    requireValid(chain.covers(after, end));
  } catch (cause) {
    if (cut) charge(writer, -1, -size(cut.next));
    charge(writer, -count, -bytes);
    throw cause;
  }
  function consume(item: Change<T>) {
    chain.remove(item);
    if (!count) return;
    count--;
    bytes -= item.bytes;
    charge(writer, -1, -item.bytes);
  }
  return { chain, cut, consume, release: () => charge(writer, -count, -bytes) };
}
