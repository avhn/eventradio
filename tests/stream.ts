import { expect } from "bun:test";
import { createClient, type Decoder } from "eventradio";
import { sse, type StreamFetch, type StreamOptions } from "eventradio/sse";
import { setup } from "./helper.js";

type Reply = Awaited<ReturnType<StreamFetch>>;
type Part = { done: boolean; value?: Uint8Array };
const encode = new TextEncoder();

/** Keep a cancelled request available for late responses and chunks.
 * @example
 * const load: StreamFetch = (url, init) => request(url, init).response.promise;
 */
export function request(url: string, init: Parameters<StreamFetch>[1]) {
  const response = Promise.withResolvers<Reply>();
  let next = Promise.withResolvers<Part>();
  const reader = {
    reads: 0,
    stops: 0,
    releases: 0,
    read() {
      reader.reads++;
      return next.promise;
    },
    cancel() {
      reader.stops++;
      return Promise.resolve();
    },
    releaseLock() {
      reader.releases++;
    },
  };
  const body = {
    stops: 0,
    cancel() {
      body.stops++;
      return Promise.resolve();
    },
    getReader: () => reader,
  };
  async function send(part: Part) {
    const pending = next;
    next = Promise.withResolvers<Part>();
    pending.resolve(part);
    await pending.promise;
  }
  return {
    url,
    ...init,
    reader,
    body,
    response,
    async reply(status = 200, wait?: string, type = "text/event-stream") {
      response.resolve({
        status,
        body,
        headers: {
          get: (key) =>
            key === "content-type" ? type : key === "retry-after" ? (wait ?? null) : null,
        },
      });
      await response.promise;
    },
    push: (chunk: string | Uint8Array) =>
      send({ done: false, value: typeof chunk === "string" ? encode.encode(chunk) : chunk }),
    eof: () => send({ done: true }),
    async error(cause: unknown) {
      next.reject(cause);
      await next.promise.catch(() => {});
    },
  };
}

export function stream(
  options: StreamOptions = {},
  endpoint: Parameters<typeof sse>[0] = "https://example.org/feed",
  decode: Decoder<string> = String,
) {
  const time = setup();
  const requests: ReturnType<typeof request>[] = [];
  const load: StreamFetch = (url, init) => {
    const pending = request(url, init);
    requests.push(pending);
    return pending.response.promise;
  };
  const feed = sse(
    endpoint,
    {
      message: decode,
      note: String,
      other(raw: unknown) {
        const n = Number(raw);
        if (!Number.isFinite(n)) throw new Error("Expected a number.");
        return n;
      },
    },
    { fetch: load, ...options },
  );
  const live = createClient({ feed }, time);
  const { message, note, other } = live.events.feed;
  const log: string[] = [];
  const stop = message.on((text) => log.push(text));
  const status = live.status.feed.getSnapshot;
  function retry() {
    const at = status().retryAt;
    if (at === null) throw new Error("Expected the stream to be waiting for a retry.");
    time.clock.advance(at - time.clock.now());
    return requests.at(-1)!;
  }
  function end() {
    live.end();
    expect(time.clock.pending()).toBe(0);
  }
  return {
    ...time,
    live,
    feed,
    message,
    note,
    other,
    log,
    stop,
    status,
    requests,
    first: requests[0]!,
    retry,
    end,
  };
}
