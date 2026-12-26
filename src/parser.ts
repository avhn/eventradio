import type { Delivery } from "./channel.js";
import type { Attempt, Sink, Stop } from "./types.js";

// CR and LF cannot occur inside a UTF-8 character. Decode complete lines in place and
// copy only the ones that cross a chunk boundary into a reusable buffer.
export function parser(
  attempt: Attempt,
  routes: Map<string, Sink>,
  maxLineBytes: number,
  save: (id: string) => void,
) {
  const { clock, limits, live, fail } = attempt;
  const utf8 = new TextDecoder("utf-8", { ignoreBOM: true });
  const data: string[] = [];
  let scratch: Uint8Array | undefined,
    length = 0,
    used = 0,
    fields = 0,
    due = Infinity,
    timer: Stop | undefined;
  let first = true,
    afterCR = false,
    name = "";
  // An ID stays until the server sends another one, also an empty one. A stream that opens with
  // a heartbeat or a retry line and drops must not lose the place the last stream reached.
  let id: string | undefined;

  function clear() {
    timer?.();
    timer = undefined;
    used = fields = length = data.length = 0;
    name = "";
    due = Infinity;
  }
  function check() {
    timer = undefined;
    if (!used || !live()) return;
    const left = due - clock.now();
    if (left <= 0) return fail("overflow");
    timer = clock.after(left, check);
  }
  function finish(line: string) {
    if (first && line.charCodeAt(0) === 0xfeff) line = line.slice(1);
    first = false;
    if (!line) {
      if (id !== undefined) {
        save(id);
        id = undefined;
        if (!live()) return;
      }
      const sink = data.length && routes.get(name || "message");
      if (sink) {
        const value = data.length === 1 ? data[0]! : data.join("\n");
        const bytes = Math.max(used, 2 * value.length);
        const deadline = due;
        clear();
        (sink as Delivery).deliver(value, bytes, false, deadline);
      } else clear();
      return;
    }
    if (fields >= limits.count) return fail("overflow");
    const colon = line.indexOf(":");
    const field = colon < 0 ? line : line.slice(0, colon);
    const value = colon < 0 ? "" : line.slice(colon + (line[colon + 1] === " " ? 2 : 1));
    if (field === "data") data.push(value);
    else if (field === "event") name = value;
    else if (field === "id" && !value.includes("\0")) id = value;
    else {
      if (field === "retry" && /^\d+$/.test(value))
        attempt.retryAfter(Math.min(300000, Number(value)));
      // Standalone comments and retry lines do not leave an event waiting for more bytes.
      if (!fields) return clear();
    }
    fields++;
  }
  function push(chunk: Uint8Array) {
    let start = 0;
    while (start < chunk.length) {
      if (afterCR) {
        afterCR = false;
        if (chunk[start] === 10) {
          start++;
          continue;
        }
      }
      if (!used) due = clock.now() + limits.ageMs;
      let end = start;
      const room = Math.min(maxLineBytes - length, limits.bytes - used);
      while (end < chunk.length && chunk[end] !== 10 && chunk[end] !== 13) {
        if (end - start >= room) return fail("overflow");
        end++;
      }
      const complete = end < chunk.length;
      afterCR = chunk[end] === 13;
      // Reserve both bytes before processing a CR, even if its LF has not arrived yet.
      used += end - start + (afterCR ? 2 : complete ? 1 : 0);
      if (used > limits.bytes || clock.now() >= due) return fail("overflow");
      let bytes = chunk.subarray(start, end);
      if (length || !complete) {
        const size = length + bytes.length;
        if (!scratch || size > scratch.length) {
          const capacity = Math.max(size, scratch ? scratch.length * 2 : 256);
          const next = new Uint8Array(Math.min(maxLineBytes, capacity));
          if (scratch) next.set(scratch.subarray(0, length));
          scratch = next;
        }
        scratch.set(bytes, length);
        length = size;
        if (!complete) break;
        bytes = scratch.subarray(0, length);
        length = 0;
      }
      if (!live()) return;
      finish(bytes.length ? utf8.decode(bytes) : "");
      if (!live()) return;
      start = end + 1;
    }
    if (used && !timer) check();
  }
  return { push, close: clear, expired: () => used > 0 && clock.now() >= due };
}
