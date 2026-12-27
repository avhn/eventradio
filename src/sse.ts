import { address } from "./address.js";
import { noop } from "./list.js";
import { parser } from "./parser.js";
import { source, type InputRule } from "./rules.js";
import { positive } from "./time.js";
import { retryAfter } from "./retry-after.js";
import type {
  Attempt,
  Checked,
  CredentialRequest,
  Decision,
  Link,
  Policy,
  Sink,
  Source,
  Stop,
} from "./types.js";

/** Return the response as soon as the headers arrive. The body must stream bytes and stop on
 * abort. On React Native, pass the named `fetch` export of `expo/fetch` explicitly.
 * @example
 * const load: StreamFetch = fetch;
 */
export type StreamFetch = (
  url: string,
  init: {
    /** Stop the request even if the server has not sent headers yet. */
    readonly signal: AbortSignal;
    /** Send these headers with the GET request. */
    readonly headers: Record<string, string>;
    /** Choose when the request includes credentials. */
    readonly credentials: "same-origin" | "include" | "omit";
    /** Honor manual by returning the redirect without contacting its target. */
    readonly redirect?: "manual" | "follow";
    /** Never serve the stream from a cache. */
    readonly cache: "no-store";
  },
) => Promise<{
  /** Return the HTTP status, or zero for an opaque redirect. */
  readonly status: number;
  /** Tell the client if the request followed a redirect. */
  readonly redirected?: boolean;
  /** Look up a response header by name, ignoring case. */
  readonly headers: { get(name: string): string | null };
  /** Return a readable stream for a successful response. */
  readonly body: null | {
    /** Discard the response before a reader takes over. */
    cancel(): Promise<unknown>;
    /** Lock the stream to one reader. */
    getReader(): {
      /** Read the next chunk without waiting for the stream to end. */
      read(): Promise<{
        /** This is true at the end of the stream. */
        readonly done: boolean;
        /** Return bytes until the stream ends. */
        readonly value?: Uint8Array | undefined;
      }>;
      /** Stop reading and discard queued bytes. */
      cancel(): Promise<unknown>;
      /** Give up the lock when the connection ends. */
      releaseLock(): void;
    };
  };
}>;

/** Return the same feed with fresh credentials on each attempt.
 * @example
 * const plan: StreamPlan = { url: "https://example.org/news", credentials: "include" };
 */
export interface StreamPlan {
  /** Give an HTTP or HTTPS address without a username or password. A relative one belongs to
   * the page. */
  readonly url: string;
  /** Add request headers. The client sets Accept and Last-Event-ID itself. */
  readonly headers?: Readonly<Record<string, string>>;
  /** Send cookies only to the same origin by default. */
  readonly credentials?: "same-origin" | "include" | "omit";
  /** Default to error with custom headers and follow otherwise. */
  readonly redirect?: "error" | "follow";
}

/** The source limits bound the whole event in bytes, lines and milliseconds from its first byte.
 * Line endings count towards the event. A CR reserves two bytes in case an LF follows.
 * Delivery charges the larger of that byte count and twice the length of the decoded data
 * string. Exceeding the byte limit during delivery retries just that channel.
 * @example
 * const options: StreamOptions = {
 *   classify: status => status === 403 ? "refused" : status === 401 ? "refresh" : "retry",
 * };
 */
export interface StreamOptions extends Policy {
  /** Supply a streaming fetch on React Native or when the host has no standard fetch. */
  readonly fetch?: StreamFetch;
  /** Limit one line without its ending. The default is the event byte limit. */
  readonly maxLineBytes?: number;
  /** Limit the UTF-8 ID to 1024 bytes by default, or the event limit if smaller. */
  readonly maxIdBytes?: number;
  /** Set true if the host rejects non-ASCII headers. A non-ASCII ID reports a decode error
   * and the next attempt starts without an ID.
   * By default the client tries UTF-8 but drops a non-ASCII ID if fetch throws a TypeError
   * before returning headers. Set false to keep the ID on network errors instead. */
  readonly asciiIds?: boolean;
  /** Decide which HTTP failures to retry. Browsers report a blocked redirect as status 0.
   * A 204 stops the stream. A rejected ID is cleared on 431. */
  readonly classify?: (status: number) => Decision;
}

function platformFetch(): StreamFetch | undefined {
  const host: typeof globalThis & { process?: { versions?: { node?: string } } } = globalThis;
  // A buffering fetch may never return a response, so checking its body alone is too late.
  if (typeof navigator !== "undefined" && navigator.product === "ReactNative") return;
  if (
    (typeof document !== "undefined" ||
      "WorkerGlobalScope" in host ||
      host.process?.versions?.node ||
      "Bun" in host) &&
    typeof fetch === "function" &&
    typeof Response === "function" &&
    "body" in Response.prototype &&
    typeof ReadableStream === "function"
  )
    return fetch;
}

function header(id: string, cap: number, asciiOnly?: boolean) {
  // Fetch takes a byte string and trims edge whitespace. Do not send a different cursor.
  if (id.length > cap || /^[ \t]|[ \t]$/.test(id)) return;
  // Printable ASCII and interior tabs need no encoding.
  if (!/[^\t -~]/.test(id)) return id;
  // oxlint-disable-next-line no-control-regex -- Match the forbidden ASCII controls explicitly.
  if (asciiOnly || /[\x00-\x08\x0a-\x1f\x7f]/.test(id)) return;
  const bytes = new TextEncoder().encode(id);
  if (bytes.length > cap) return;
  let value = "";
  for (const byte of bytes) value += String.fromCharCode(byte);
  return value;
}

const streaming =
  "Use a fetch that streams response bytes. On React Native, pass fetch from expo/fetch.";

function connect(
  attempt: Attempt,
  endpoint: Parameters<typeof sse>[0],
  options: StreamOptions,
  resume: { id: string },
): Link {
  const { signal, refresh, limits, live, fail } = attempt;
  const maxLine = options.maxLineBytes ?? limits.bytes;
  const maxId = options.maxIdBytes ?? Math.min(1024, limits.bytes);
  const routes = new Map<string, Sink>();
  let close: Stop | undefined;

  function save(id: string) {
    const value = header(id, maxId, options.asciiIds);
    resume.id = value ?? "";
    if (value === undefined)
      fail(
        "decode",
        new TypeError("Use a short ASCII event ID without controls or edge whitespace."),
      );
  }
  function unsupported(message: string) {
    fail("unsupported", message);
  }
  async function run() {
    const load = options.fetch ?? platformFetch();
    if (!load) return unsupported(streaming);
    if (typeof TextEncoder !== "function" || typeof TextDecoder !== "function")
      return unsupported("Provide TextEncoder and TextDecoder for UTF-8 event streams.");
    if (!positive(maxLine) || !positive(maxId) || Math.max(maxLine, maxId) > limits.bytes)
      return unsupported(
        "Set maxLineBytes and maxIdBytes to positive integers within limits.bytes.",
      );
    const target = typeof endpoint === "string" ? { url: endpoint } : endpoint({ signal, refresh });
    const plan = typeof target !== "string" && "then" in target ? await target : target;
    if (!live()) return;
    if (plan === "refused") return fail("refused");
    const url = address(plan.url);
    if (!url || !/^https?:$/.test(url.protocol) || url.username || url.password)
      return unsupported("Use an absolute HTTP or HTTPS address without credentials.");
    const headers = { ...plan.headers };
    for (const name of Object.keys(headers))
      if (/^(accept|last-event-id)$/i.test(name)) delete headers[name];
    const { credentials = "same-origin", redirect } = plan;
    const follow =
      redirect === "follow" || (redirect === undefined && !Object.keys(headers).length);
    headers.Accept = "text/event-stream";
    const sent = resume.id;
    if (sent) headers["Last-Event-ID"] = sent;
    if (!live()) return;
    let response;
    try {
      response = await load(url.href, {
        signal,
        headers,
        credentials,
        // Fetch's error mode can look exactly like a temporary network failure.
        redirect: follow ? "follow" : "manual",
        cache: "no-store",
      });
    } catch (cause) {
      // A bridge can reject the header locally, without an HTTP status. Never loop on it.
      if (options.asciiIds === false || !(cause instanceof TypeError) || !/[\x80-\xff]/.test(sent))
        throw cause;
      if (live()) resume.id = "";
      return fail("decode", cause);
    }
    const { body, status } = response;
    let locked = false;
    try {
      if (!live()) return;
      const blocked =
        !follow && (response.redirected || [0, 301, 302, 303, 307, 308].includes(status));
      if (status === 204 && !blocked) return fail("complete");
      const wait = response.headers.get("retry-after");
      if (wait) attempt.retryAfter(retryAfter(wait.trim(), attempt.clock.now()), "now");
      if (!live()) return;
      if (status === 431 && sent && !blocked) {
        resume.id = "";
        return fail(
          "decode",
          new Error("The server rejected the headers. Send a shorter event ID."),
        );
      }
      if (blocked || status !== 200)
        return fail(
          options.classify?.(status) ?? "retry",
          new Error(
            blocked
              ? 'Stream redirect blocked. Use the final URL or set redirect: "follow" if you trust the target.'
              : `HTTP ${status}. Check the stream endpoint and credentials.`,
          ),
        );
      const type = response.headers.get("content-type")?.split(";", 1)[0]?.trim().toLowerCase();
      if (type !== "text/event-stream")
        return fail(
          "decode",
          new TypeError("Serve the stream with Content-Type: text/event-stream."),
        );
      if (!body || typeof body.getReader !== "function") return unsupported(streaming);
      const input = parser(attempt, routes, maxLine, save);
      let reader;
      try {
        reader = body.getReader();
      } catch (cause) {
        return fail("unsupported", cause);
      }
      locked = true;
      close = () => {
        close = undefined;
        input.close();
        try {
          void reader.cancel().catch(noop);
        } finally {
          reader.releaseLock();
        }
      };
      if (!live()) return;
      const link = attempt.ready((sink) => {
        routes.set(sink.event, sink);
        sink.joined();
        return () => {
          if (routes.get(sink.event) === sink) routes.delete(sink.event);
        };
      });
      while (live()) {
        const { done, value } = await reader.read();
        // Checking the link and reporting activity can both notify watchers.
        const deadline = attempt.clock.now() + limits.ageMs;
        if (!live()) return;
        if (input.expired()) return fail("overflow");
        if (done) return fail("retry");
        if (!ArrayBuffer.isView(value) || value.BYTES_PER_ELEMENT !== 1)
          return unsupported(streaming);
        if (!value.length) continue;
        link.beat();
        if (live()) input.push(value, deadline);
      }
    } finally {
      if (!locked) void body?.cancel?.().catch(noop);
      else close?.();
    }
  }
  return {
    start: () => void run().catch((cause) => fail("retry", cause)),
    stop() {
      routes.clear();
      close?.();
    },
  };
}

/** Share one server-sent event stream across names. Unnamed events go to `message`.
 * Decoders receive text, not parsed JSON. Return a new plan on each attempt to rotate a token.
 * Relative addresses use the page base. Without a page base, use an absolute HTTP(S) address.
 * The client retries network failures, unexpected responses and end of stream unless refused.
 * It caps Retry-After at 24 hours from the response and `retry:` at five minutes.
 * See the [stream redirect rules](recipes.md#server-sent-events) before adding headers.
 * A shared Last-Event-ID helps the server resume but does not prove that no events were missed.
 * @example
 * const news = sse("https://example.org/news", { message: String, notice: String });
 * @example
 * declare function token(signal: AbortSignal, refresh: boolean): Promise<string>;
 * const alerts = sse(
 *   async ({ signal, refresh }) => ({
 *     url: "https://example.org/alerts",
 *     headers: { Authorization: `Bearer ${await token(signal, refresh)}` },
 *   }),
 *   { alert: String },
 *   { classify: status => status === 401 ? "refresh" : "retry" },
 * );
 */
export function sse<const E extends Readonly<Record<string, InputRule>>>(
  endpoint:
    | string
    | ((
        request: CredentialRequest,
      ) => StreamPlan | "refused" | PromiseLike<StreamPlan | "refused">),
  events: Checked<E>,
  options: StreamOptions = {},
): Source<E> {
  return source(
    {
      owner: "owned",
      create() {
        const resume = { id: "" };
        return (attempt) => connect(attempt, endpoint, options, resume);
      },
    },
    events,
    options,
  );
}
