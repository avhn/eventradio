import { noop, thenable } from "./list.js";
import type { StreamEntry } from "./stream-history.js";
import type { Clock, Limits, Stop } from "./types.js";

/** Share encoded bytes between queues but never hand the original buffer to a reader.
 * @example
 * const ping: StreamFrame = { bytes: new TextEncoder().encode(":\n\n") };
 */
export interface StreamFrame {
  /** Include the blank line that ends this block. */
  readonly bytes: Uint8Array;
  /** Only application events go through the audience filter. */
  readonly entry?: StreamEntry;
}

/** Queue one block or retire the connection if the reader falls behind.
 * @example
 * const count: StreamReader = (frame) => frame.bytes.length;
 */
export type StreamReader = (frame: StreamFrame) => void;

/** Keep a single bounded queue per response. Never let a slow consumer delay the publisher.
 * @example
 * declare const clock: Clock;
 * declare const limits: Limits;
 * const respond = streamReader(new Set<StreamReader>(), clock, limits, 15000);
 */
export function streamReader(
  readers: Set<StreamReader>,
  clock: Clock,
  limits: Limits,
  heartbeatMs: number,
) {
  const ping = { bytes: new TextEncoder().encode(": keep-alive\n\n") };
  return (
    request: Pick<Request, "signal">,
    opening: StreamFrame,
    replay: readonly StreamFrame[],
    filter?: (event: string, data: unknown) => boolean,
  ) => {
    // Reserve one fixed block for retry and the resume decision, even at a one-event limit.
    const pending = [{ frame: opening, due: clock.now() + limits.ageMs }];
    let bytes = 0,
      initial = true,
      held = false,
      heartbeat = 0,
      closed = false;
    let timer: Stop | undefined, wake: Stop | undefined;
    let controller: ReadableStreamDefaultController<Uint8Array>;

    function stop(cancelled = false) {
      if (closed) return;
      closed = true;
      readers.delete(send);
      request.signal.removeEventListener("abort", abort, { capture: true });
      timer?.();
      pending.length = 0;
      wake?.();
      if (cancelled) return;
      if (!held && controller.desiredSize === 0) controller.close();
      else controller.error(new Error("SSE closed with unread data. Reconnect to resume."));
    }
    function abort() {
      stop();
    }
    function schedule() {
      timer?.();
      const due = pending[0]?.due ?? heartbeat;
      timer = clock.after(Math.max(0, due - clock.now()), () => {
        if (!pending.length) send(ping);
        else if (clock.now() >= pending[0]!.due) stop();
        else schedule();
      });
    }
    function send(frame: StreamFrame) {
      if (closed) return;
      const now = clock.now();
      if (
        pending.length >= limits.count + Number(initial) ||
        // An empty queue can always carry one fixed heartbeat or expiry notice.
        ((bytes > 0 || frame.entry) && bytes + frame.bytes.length > limits.bytes) ||
        (pending.length && pending[0]!.due <= now)
      )
        return stop();
      bytes += frame.bytes.length;
      const due = now + limits.ageMs;
      // After a clock rollback the first block must still carry the earliest deadline.
      const earlier = pending.length && pending[0]!.due > due;
      for (let i = pending.length - 1; i >= 0 && pending[i]!.due > due; i--) pending[i]!.due = due;
      pending.push({ frame, due });
      if (pending.length === 1 || earlier) schedule();
      wake?.();
      wake = undefined;
    }

    // A pending pull sleeps outside the publisher's stack. A filter can publish or abort
    // without interleaving two publications to the rest of the audience.
    const body = new ReadableStream<Uint8Array>(
      {
        start(output) {
          controller = output;
          readers.add(send);
          request.signal.addEventListener("abort", abort, { capture: true, once: true });
          if (request.signal.aborted) return stop();
          schedule();
        },
        cancel: () => stop(true),
        async pull() {
          let checked = 0;
          while (!closed) {
            if (!pending.length) {
              await new Promise<void>((resolve) => {
                wake = resolve;
              });
              checked = 0;
              continue;
            }
            // A rejecting filter can keep filling its own queue without ever yielding.
            const next = pending[0]!;
            const { frame } = next;
            // Keep the request itself. Node drops the abort of a request that it has collected.
            if (request.signal.aborted || ++checked > limits.count || clock.now() >= next.due)
              return stop();
            let allowed = true;
            if (!held && frame.entry && filter !== undefined) {
              try {
                const result = filter(frame.entry.event, JSON.parse(frame.entry.json));
                if (thenable(result)) {
                  Promise.resolve(result).catch(noop);
                  return stop();
                }
                if (request.signal.aborted) return stop();
                allowed = result === true;
              } catch {
                return stop();
              }
            }
            if (closed) return;
            const now = clock.now();
            if (now >= next.due) return stop();
            // A released pull leaves its approved block here, still subject to abort and expiry.
            held = allowed && !body.locked;
            if (held) return;
            pending.shift();
            if (initial) initial = false;
            else bytes -= frame.bytes.length;
            const idle = now + heartbeatMs;
            heartbeat = allowed ? idle : Math.min(heartbeat, idle);
            schedule();
            if (allowed) {
              controller.enqueue(frame.bytes.slice());
              // A new lock need not have a waiting read. At high water mark zero a queued
              // block makes desiredSize negative. Only an error can discard it.
              if (controller.desiredSize !== 0) stop();
              return;
            }
          }
        },
      },
      { highWaterMark: 0 },
    );
    for (const frame of replay) send(frame);
    return new Response(body, {
      headers: {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "private, no-store, no-cache, no-transform",
        "X-Accel-Buffering": "no",
      },
    });
  };
}
