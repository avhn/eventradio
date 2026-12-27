import type { Order, Position, Replay } from "./ordered.js";
import {
  type Chain,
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
  chain: Chain<T>,
  valid: () => boolean,
) {
  const items = reply.items;
  requireValid(valid());
  const next = reply.next;
  requireValid(valid());
  const rawEnd = reply.end;
  requireValid(valid());
  const end = check(rawEnd);
  requireValid(valid());
  const remaining = compare(head, end);
  const progress = compare(end, after);
  requireValid(epoch(end) === epoch(after) && remaining >= 0 && progress >= 0);
  requireValid(
    remaining > 0 ? typeof next === "string" && next.length && progress > 0 : next === undefined,
  );
  requireValid(Array.isArray(items));
  const length = items.length;
  requireValid(Number.isSafeInteger(length) && length >= 0);
  if (length > writer.limits.count) throw overflow;
  if (order.mode === "dense") requireValid(seq(end) - seq(after) <= length);
  const until = writer.clock.now() + writer.limits.ageMs;
  const cut = next ? { head, next, until } : undefined;
  // Reserve a slot and at least one byte per item. The completion owns the first.
  let count = Math.max(0, length - 1);
  let bytes = count;
  charge(writer, count + Number(!!cut), bytes + (cut ? size(cut.next) : 0));
  try {
    // Decode exactly the values we charged, even if an index is a getter.
    const inputs: { raw: unknown; base: number }[] = [];
    for (let i = 0; i < length; i++) {
      requireValid(valid());
      const raw: unknown = items[i];
      requireValid(valid());
      const base = size(raw);
      charge(writer, 0, base - 1);
      bytes += base - 1;
      inputs.push({ raw, base });
    }
    for (const { raw, base } of inputs) {
      requireValid(valid());
      const event = sync(order.decode(raw));
      requireValid(valid());
      const item = change(order, event, base, until, valid);
      requireValid(valid());
      const fromBoundary = compare(item.at, after);
      requireValid(
        epoch(item.at) === epoch(after) && fromBoundary >= 0 && compare(item.at, end) <= 0,
      );
      const duplicate = !fromBoundary || chain.overlaps(item);
      if (!fromBoundary) {
        // A snapshot has no predecessor, so the first boundary copy supplies it.
        boundary ??= item.before;
        requireValid(item.before === boundary);
      } else if (!duplicate) {
        requireValid(item.before >= seq(after));
        live.overlaps(item);
        chain.add(item);
      }
      // An expanded item can exceed the budget without invalidating its link.
      if (item.bytes > base) {
        charge(writer, 0, item.bytes - base);
        bytes += item.bytes - base;
      }
      if (duplicate) writer.trace?.("duplicate");
    }
    requireValid(valid() && chain.covers(after, end));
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
  return { cut, consume, release: () => charge(writer, -count, -bytes) };
}
