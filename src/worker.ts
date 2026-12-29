import { asynchronous, asyncResult, decodeError, decodeHint, noop } from "./list.js";
import { host, remote, type Port } from "./remote.js";
import type { Definition, Plan } from "./rules.js";
import { gateOf } from "./source.js";
import { buffer, defaults, policy } from "./time.js";
import type { Attempt, Checked, CredentialRequest, Events, Policy, Source, Stop } from "./types.js";

/** Set connection policy on the page. The page's limits cover all unacknowledged input
 * on the port, including data waiting for a decoder. A custom clock must use wall milliseconds.
 * @example
 * const options: WorkerOptions = { decode: "worker", connectTimeoutMs: 5000 };
 */
export interface WorkerOptions extends Policy {
  /** Decode in the page by default and send raw inputs that support structured cloning.
   * To decode in the worker, give both files the same event definitions and return values
   * that structured cloning preserves.
   * When sharing a connection across tabs, each page checks the raw input instead. */
  readonly decode?: "page" | "worker";
  /** Supply one token on request for this attempt. Use signal to cancel the lookup and get
   * a fresh credential when refresh is true. The worker never receives this function. */
  readonly token?: (request: CredentialRequest) => string | PromiseLike<string>;
}

const claimed = new WeakSet<Worker>();

// Structured cloning loses the identity of a recognized error. Keep the safe hint
// separate from the cause so an ordinary decoder cannot supply its own hint.
type Rejection = { readonly cause: unknown } | { readonly hint: string };

function rejected(value: unknown): never {
  const failure = value as Rejection;
  if ("cause" in failure) throw failure.cause;
  const { hint } = failure;
  if (typeof hint === "string" && hint.length <= 160) throw decodeError(hint);
  throw new TypeError("Check the input.");
}

/** Start a fresh dedicated worker on demand for each connection attempt. Match the source
 * key in createClient to the key in serveWorker. See the [worker recipe](recipes.md#running-a-source-in-a-worker)
 * for both files and how to serve them.
 *
 * The page owns subscriptions and listeners and retries owned attempts. A borrowed adapter
 * keeps its owner's connection policy and reconnects in the same worker. By default the worker
 * sends raw input that must support structured cloning. With worker decoding, cloning must
 * preserve the decoder's output instead. Whole ArrayBuffers and full views transfer ownership.
 * Do not reuse transferred buffers.
 *
 * The worker parses frames and sends samples and control replies in order. The page acknowledges
 * delivery. Even when the server is quiet, the worker must answer within answerTimeoutMs.
 * Keep any state needed across attempts in the page.
 * @example
 * const market = fromWorker(() => new Worker("/market.js", { type: "module" }), { trade: Number });
 */
export function fromWorker<const E extends Events>(
  open: () => Worker,
  events: Checked<E>,
  options: WorkerOptions = {},
): Source<E> {
  const { decode, token } = options;
  const spec = { "eventradio.v1.source": events, policy: policy(options) };
  function connect(attempt: Attempt, inWorker: boolean): Port {
    const worker = open();
    if (claimed.has(worker)) {
      attempt.fail("unsupported", "Return a new dedicated worker for each connection attempt.");
      return { close: noop, send: noop, listen: () => noop };
    }
    claimed.add(worker);
    return {
      close: () => worker.terminate(),
      send: (message) => worker.postMessage(message),
      listen: (receive) =>
        listen(worker, attempt, inWorker, token, spec.policy.answerTimeoutMs, receive),
    };
  }
  return remote<E>(spec, connect, decode === "worker" && rejected);
}

function listen(
  worker: Worker,
  attempt: Attempt,
  inWorker: boolean,
  token: WorkerOptions["token"],
  interval = 10000,
  receive: (message: unknown) => void,
): Stop {
  const { clock, live, fail, refresh, signal } = attempt;
  const gate = gateOf(attempt);
  let due = Infinity,
    requested = false;
  let cancel: Stop = noop;
  function expired() {
    if (!live()) return true;
    if (clock.now() < due) return false;
    fail(
      "retry",
      new Error(`${gate.name}: The worker stopped answering. Check the worker thread.`),
    );
    return true;
  }
  function check() {
    if (expired()) return;
    if (due === Infinity) {
      due = clock.now() + interval;
      try {
        worker.postMessage("ping");
      } catch (cause) {
        return fail("retry", cause);
      }
    }
    if (live()) cancel = clock.after(Math.max(0, due - clock.now()), check);
  }
  async function provide() {
    if (requested) return;
    requested = true;
    if (!token) return fail("unsupported", "Provide a token function in fromWorker.");
    try {
      const value = await token({ signal, refresh });
      if (!expired()) worker.postMessage(["token", value]);
    } catch (cause) {
      fail("retry", cause);
    }
  }
  function message(event: MessageEvent<unknown>) {
    if (expired()) return;
    if (event.data === "pong") due = Infinity;
    else if (event.data === "token") void provide();
    else if (event.data === "borrowed") gate.borrow();
    else receive(event.data);
  }
  function failed(event: Event) {
    const message = `${gate.name}: The worker reported ${event.type}. Check the worker script.`;
    fail("retry", new Error(message, { cause: "error" in event ? event.error : undefined }));
  }
  function listeners(method: "addEventListener" | "removeEventListener") {
    worker[method]("message", message as EventListener);
    worker[method]("error", failed);
    worker[method]("messageerror", failed);
    worker[method]("close", failed);
  }
  function stop() {
    cancel();
    listeners("removeEventListener");
  }
  try {
    listeners("addEventListener");
    cancel = clock.after(interval, check);
    worker.postMessage(["use", gate.name, inWorker]);
  } catch (cause) {
    stop();
    fail("retry", cause);
  }
  return stop;
}

function decoder(events: Events) {
  return (event: string, raw: unknown) => {
    const entry = events[event]!;
    const rule = typeof entry === "object" && "key" in entry ? entry.rule : entry;
    const decode = typeof rule === "function" ? rule : (rule as unknown as Plan).decode;
    const value = decode(raw);
    if (asyncResult(value, decode)) throw decodeError(asynchronous);
    return value;
  };
}

// A single frame can supply multiple samples sharing one buffer. Transfer it once.
function post(message: unknown, inWorker = false) {
  if (Array.isArray(message) && message[0] === "batch") {
    let buffers: Set<ArrayBuffer> | undefined;
    for (const sample of message[1] as unknown[][]) {
      if (typeof sample[0] !== "number") continue;
      const [, value, , , decoded] = sample;
      if (inWorker && decoded === false) {
        const hint = decodeHint(value);
        // Clone errors separately. A function in a cause must not prevent the
        // rest of the task (including other channels) from crossing the port.
        try {
          sample[1] = (hint ? { hint } : { cause: structuredClone(value) }) satisfies Rejection;
        } catch {
          sample[1] = { cause: new TypeError("Check the input.") } satisfies Rejection;
        }
        continue;
      }
      const data =
        ArrayBuffer.isView(value) && value.byteLength === value.buffer.byteLength
          ? value.buffer
          : value;
      if (buffer(data)) (buffers ??= new Set()).add(data);
    }
    if (buffers) return postMessage(message, [...buffers]);
  }
  postMessage(message);
}

/** Install this in a dedicated worker before the first top-level await. Match each key to
 * the corresponding key in createClient on the page. See the [worker recipe](recipes.md#running-a-source-in-a-worker).
 * A factory can ask for the page's token during login. It gets a new promise on the next attempt.
 * Keep projection and key functions in the page. Call the returned function to stop serving.
 * @example
 * serveWorker({ market: webSocket("wss://example.org/feed", { trade: Number }) });
 */
export function serveWorker(
  sources: Readonly<
    Record<string, Source<Events> | ((token: () => Promise<string>) => Source<Events>)>
  >,
): Stop {
  for (const entry of Object.values(Object.getOwnPropertyDescriptors(sources))) {
    const reason = (entry.value as Definition | undefined)?.localOnly;
    if (reason) throw new TypeError(reason);
  }
  const controller = new AbortController();
  const scope = { clock: defaults, signal: controller.signal };
  let receive: ((message: unknown) => void) | undefined;
  let credential: Promise<string> | undefined, resolve: ((value: string) => void) | undefined;
  function token() {
    return (credential ??= new Promise<string>((accept) => {
      resolve = accept;
      if (!scope.signal.aborted) post("token");
    }));
  }
  function stop() {
    removeEventListener("message", message);
    removeEventListener("messageerror", failed);
    controller.abort();
    resolve = credential = undefined;
  }
  const port: Port = {
    listen(handle) {
      receive = handle;
      return () => {
        receive = undefined;
      };
    },
    send: post,
    close: stop,
  };
  function failed() {
    post(["fail", "retry", "The worker could not read a message. Check the input."]);
    stop();
  }
  function message({ data }: MessageEvent<unknown>) {
    if (data === "ping") return post("pong");
    if (!Array.isArray(data)) return;
    if (data[0] === "token") return resolve?.(data[1] as string);
    if (receive) return receive(data);
    if (data[0] !== "use") return;
    const name = data[1] as string;
    if (!Object.hasOwn(sources, name)) {
      post(["fail", "unsupported", "Use the same source name in serveWorker and createClient."]);
      return stop();
    }
    try {
      const entry = sources[name]!;
      const source = typeof entry === "function" ? entry(token) : entry;
      const reason = (source as Definition).localOnly;
      if (reason) {
        post(["fail", "unsupported", reason]);
        return stop();
      }
      if ((source as Definition)["eventradio.v1.adapter"].owner === "borrowed") post("borrowed");
      const decode = data[2] ? decoder(source["eventradio.v1.source"]) : undefined;
      if (decode) port.send = (reply) => post(reply, true);
      host(source, port, scope, decode);
    } catch (cause) {
      post(["fail", "retry", cause]);
      stop();
    }
  }
  addEventListener("message", message);
  addEventListener("messageerror", failed);
  return stop;
}
