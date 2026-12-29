import type { InputRule, InputEvents } from "./rules.js";

/** Remove one registration. Calling it twice is safe.
 * @example
 * const stop: Stop = () => {};
 */
export type Stop = () => void;

/** The clock supplies all time and randomness for one session.
 * @example
 * const readTime = (clock: Clock) => clock.now();
 */
export interface Clock {
  /** Read wall time in milliseconds. */
  readonly now: () => number;
  /** Run after the delay in milliseconds, never inline. Return a way to cancel. */
  readonly after: (ms: number, run: Stop) => Stop;
  /** Draw a number from zero up to but not including one. */
  readonly random: () => number;
}

/** These bounds include the event being processed.
 * @example
 * const limits: Limits = { count: 16, bytes: 8192, ageMs: 1000 };
 */
export interface Limits {
  /** Keep at most this many items. */
  readonly count: number;
  /** Allow this many bytes in total. */
  readonly bytes: number;
  /** Discard pending work once the oldest item reaches this age in milliseconds. */
  readonly ageMs: number;
}

/** A helper can follow a session without controlling it.
 * @example
 * const alive = (scope: Scope) => !scope.signal.aborted;
 */
export interface Scope {
  /** This signal is aborted when the scope ends. */
  readonly signal: AbortSignal;
  /** Use the same clock as the client. */
  readonly clock: Clock;
}

/** Keep one session per login. End it before switching accounts.
 * @example
 * const logout = (session: Session) => session.end();
 */
export interface Session extends Scope {
  /** Disconnect without removing listeners. */
  readonly pause: Stop;
  /** Check deadlines and reconnect the sources that still have listeners. */
  readonly resume: Stop;
  /** Remove all listeners and forget all values. The session cannot restart. */
  readonly end: Stop;
}

/** Read the same snapshot until something changes. Reading starts no work.
 * @example
 * function watch(store: Store<number>) {
 *   const show = () => console.log(store.getSnapshot());
 *   const stop = store.subscribe(show);
 *   show();
 *   return stop;
 * }
 */
export interface Store<T> {
  /** Read the last published snapshot. */
  readonly getSnapshot: () => T;
  /** Subscribe, then read the snapshot. There is no automatic replay, but starting a source
   * can publish a new value and call notify before subscribe returns. */
  readonly subscribe: (notify: Stop) => Stop;
}

/** This describes the connection, not whether its data is current.
 * @example
 * const open = (link: Connection) => link.phase === "open";
 */
export interface Connection {
  /** A planned replacement shows as rebuilding, not as an outage. Waiting means that a retry is
   * planned. Offline means that a client the app controls is down and reconnects by itself. It
   * does not say whether the device has a network. A source shared with tabs shows where the
   * connection of the owning tab stands. It also reads offline after the user leaves the page
   * or the browser freezes it, until the page returns. */
  readonly phase:
    | "idle"
    | "connecting"
    | "open"
    | "waiting"
    | "offline"
    | "paused"
    | "rebuilding"
    | "refused"
    | "ended";
  /** Count usable connections since the session started. */
  readonly ready: number;
  /** Count failures since the last stable connection. */
  readonly failures: number;
  /** This is the earliest retry time on the clock, or null if none is scheduled. */
  readonly retryAt: number | null;
}

/** A channel can be active while its last value is still stale.
 * @example
 * const safeToShow = (status: Health) => status.freshness === "current";
 */
export interface Health {
  /** This tells you whether the source has accepted the subscription. */
  readonly phase: "idle" | "waiting" | "joining" | "active" | "recovering" | "refused" | "ended";
  /** Without evidence that the value is complete, freshness is at best unknown. */
  readonly freshness: "unknown" | "stale" | "current";
  /** This is the source's ready number at the last successful join. */
  readonly ready: number;
  /** Count breaks in coverage, not missing messages. A break means the channel may have
   * missed an update, even if the connection stayed open. */
  readonly losses: number;
  /** A checked room join failed. Release the last listener and subscribe again.
   * A new connection also retries a retryable failure, but not a denial.
   * A denial clears the value and sets freshness to unknown. */
  readonly joinFailure?: "retryable" | "denied";
}

/** Listen for changes or read the state they produce. Treat both as immutable.
 * @example
 * const listen = (price: Channel<number>) => price.on(n => console.log(n));
 */
export interface Channel<T, S = T> {
  /** Subscribe to future events. A local error handler replaces the client's for this listener. */
  readonly on: (handle: (event: T) => void, options?: Pick<Options, "onError">) => Stop;
  /** Subscribing here also acquires the channel. There is no value before the first sample. */
  readonly value: Store<S | undefined>;
  /** Watching status never acquires a channel. */
  readonly status: Store<Health>;
  /** Use this lifetime for work that belongs to this login. */
  readonly scope: Scope;
}

/** Check one input synchronously and return a value. Throw on invalid input.
 * A throw or an undefined result reports a decode error and breaks coverage. Plain
 * decoders and latest keep listening. Ordered rules restart from a known position.
 * @example
 * const text: Decoder<string> = raw => {
 *   if (typeof raw !== "string") throw new Error("Expected text.");
 *   return raw;
 * };
 */
export type Decoder<T> = (raw: unknown) => T;

/** Unchecked results such as the output of JSON.parse are unknown to listeners.
 * @example
 * type Parsed = Safe<ReturnType<typeof JSON.parse>>;
 */
export type Safe<T> = 0 extends 1 & T ? unknown : T;

/** A decoder must return a value synchronously. Undefined means there is no sample yet.
 * @example
 * type Check = Valid<number>;
 */
export type Valid<T> = [Safe<T>] extends [void | PromiseLike<unknown>] ? never : unknown;

declare const projectionTypes: unique symbol;

/** A projection receives changes of type T and publishes state of type S.
 * @example
 * const reading: Projection<number, number> = latest(Number);
 */
export interface Projection<T, S> {
  /** Only the factory supplies this type information. */
  readonly [projectionTypes]: readonly [T, S];
}

/** Describe one event with a decoder or a projection.
 * @example
 * const reading: Rule = Number;
 */
export type Rule = Decoder<unknown> | Projection<unknown, unknown>;

/** A key distinguishes channels of the same event.
 * @example
 * const quote: Keyed<[string], typeof Number> = keyed(Number);
 */
export interface Keyed<A extends readonly unknown[], D extends InputRule> {
  /** Map the arguments to the name the server uses. */
  readonly key: (...args: A) => string;
  /** Apply this rule to each key separately. */
  readonly rule: D;
}

/** Use a literal map so the client knows every event name.
 * @example
 * const events = { price: Number, label: String } satisfies Events;
 */
export type Events = Readonly<Record<string, Rule | Keyed<never[], Rule>>>;

/** Check the result of each decoder before creating a source.
 * @example
 * const events: Checked<{ price: typeof Number }> = { price: Number };
 */
export type Checked<E> = E & { readonly [K in keyof E]: Valid<Payload<E[K]>> };

// Another installation has its own unique symbol. Match its type pair, not the
// symbol identity. Binding still checks the versioned runtime factory.
type Witness<D> = Extract<D[keyof D & symbol], readonly [unknown, unknown]>;

/** Infer the change a listener receives, which can differ from the stored state.
 * @example
 * type Price = Payload<typeof Number>;
 */
export type Payload<D> =
  D extends Keyed<infer _A, infer R>
    ? Payload<R>
    : D extends Decoder<unknown>
      ? Exclude<Safe<ReturnType<D>>, void | PromiseLike<unknown>>
      : Safe<Witness<D>[0]>;

type Bind<D> =
  D extends Keyed<infer A, infer R>
    ? (...args: A) => Bind<R>
    : D extends Decoder<unknown>
      ? Channel<Payload<D>>
      : Channel<Payload<D>, Safe<Witness<D>[1]>>;

/** A source describes what to open. It holds no live connection.
 * @example
 * type Prices = Source<{ quote: typeof Number }>;
 */
export interface Source<E extends InputEvents> {
  /** This field preserves the names and rules across packages. */
  readonly "eventradio.v1.source": E;
}

/** Set timeouts in milliseconds. A quiet source stays connected by default.
 * @example
 * const policy: Policy = { keepMs: 200, silenceMs: 90000 };
 */
export interface Policy {
  /** Allow this long for credentials, connection and login together. The default is 10000. */
  readonly connectTimeoutMs?: number;
  /** Wait this long for a join answer. The default is 10000. */
  readonly joinTimeoutMs?: number;
  /** Probe or reconnect an owned connection after this much silence. */
  readonly silenceMs?: number;
  /** Wait this long for an answer to a probe. The default is 10000. */
  readonly answerTimeoutMs?: number;
  /** Keep a subscription this long after its last listener stops. The default is 100. */
  readonly keepMs?: number;
  /** Reset backoff after this much time with a working connection. The default is 30000. */
  readonly stableMs?: number;
  /** The first retry waits between half this delay and the full delay. The default is 250. */
  readonly retryMinMs?: number;
  /** Stop doubling the retry delay here. The default is 30000. */
  readonly retryMaxMs?: number;
  /** After a network return, use the first retry window once if the opening fails
   * before readiness. Only owned sources qualify. At most one return counts per
   * retryMaxMs. The ordinary retry or an eligible wake replaces a pending extra
   * opening. Server waits still apply. The default is false. */
  readonly retryOnReturn?: boolean;
  /** By default each queue allows 4096 items, 256 KiB and 5000 milliseconds. Set only the
   * limits you want to change. */
  readonly limits?: Partial<Limits>;
  /** Limit the event name and key pairs kept by this source. The default is 4096. */
  readonly maxKeys?: number;
}

/** Inspect the cause when you need the original error. It may contain private data.
 * @example
 * const warn = (problem: Problem) => console.warn(problem.code, problem.source);
 */
export interface Problem {
  /** Use this category instead of parsing the message. */
  readonly code:
    | "transport"
    | "adapter"
    | "timeout"
    | "decode"
    | "listener"
    | "loss"
    | "overflow"
    | "refused"
    | "unsupported"
    | "recovery"
    | "refresh";
  /** This is the source name in the client. */
  readonly source: string;
  /** This names the event when the problem belongs to one channel. */
  readonly event?: string;
  /** This explains what happened and what to check. */
  readonly message: string;
  /** This is the original error, if one was thrown. */
  readonly cause: unknown;
}

/** Attach host listeners before the client is returned. Report an initial pause here if
 * needed. Return a function that removes exactly those listeners when the session ends.
 * @example
 * const online: Lifecycle = ({ wake }) => {
 *   window.addEventListener("online", wake);
 *   return () => window.removeEventListener("online", wake);
 * };
 * const client = createClient({}, { lifecycle: online });
 * client.end();
 */
export type Lifecycle = (controls: {
  /** Schedule delayed pauses on the same clock as the client. */
  readonly clock: Clock;
  /** Block connections while the host is suspended. */
  readonly pause: Stop;
  /** Lift this block and try waiting sources now, unless the client is still paused. */
  readonly resume: Stop;
  /** Call only when the network returns, not on focus. Skip the local wait without
   * lifting a pause or a server limit. This can trigger retryOnReturn. */
  readonly wake: Stop;
}) => Stop;

/** A decision names only the source and event from your configuration, never the data or key.
 * @example
 * const opened: TraceEntry = { code: "open", source: "market" };
 */
export interface TraceEntry {
  /** This identifies the decision, not the underlying message or error. */
  readonly code:
    | "attempt"
    | "open"
    | "down"
    | "retry"
    | "refused"
    | "rebuild"
    | "join"
    | "joined"
    | "leave"
    | "loss"
    | "gap"
    | "buffer"
    | "duplicate"
    | "replay"
    | "expired"
    | "snapshot"
    | "restored"
    | "accept"
    | "current"
    | "hint"
    | "refresh"
    | "overflow"
    | "pause"
    | "resume"
    | "wake"
    | "error"
    | "end";
  /** This is the source name in the client. Keep private information out of names. */
  readonly source: string;
  /** This is the configured event name for a channel decision. */
  readonly event?: string;
  /** A session assigns each channel a number instead of exposing its key. */
  readonly channel?: number;
  /** This is the difference between dense positions, not the number of missing changes.
   * A jump from 41 to 43 has distance 2 and one missing change. */
  readonly distance?: number;
}

/** Observe decisions synchronously. Throwing disables this hook for the session.
 * @example
 * const trace: Trace = entry => console.log(entry.code);
 */
export type Trace = (entry: TraceEntry) => void;

/** Configure time, lifecycle and error reporting for a session.
 * @example
 * const options: Options = { onError: problem => console.warn(problem.code) };
 */
export interface Options {
  /** Observe decisions without adding listeners or reading event data. To keep channel numbers
   * stable across subscriptions, the client remembers keys only for recorded decisions.
   * Tracing stops after 4096 channels or 524288 key characters, without affecting subscriptions. */
  readonly trace?: Trace;
  /** Replace the wall clock, timers and random draws together. */
  readonly clock?: Clock;
  /** Follow the host's lifecycle independently of calls to pause and resume on the client. */
  readonly lifecycle?: Lifecycle;
  /** Handle problems instead of logging the message and cause to the console. */
  readonly onError?: (problem: Problem) => void;
}

/** A client keeps the names and payload types of the sources you give it.
 * @example
 * type Desk = Client<{ market: Source<{ trade: typeof Number }> }>;
 */
export type Client<M extends Readonly<Record<string, Source<InputEvents>>>> = Session & {
  /** Choose a source, then an event and its key if it has one. */
  readonly events: {
    readonly [K in keyof M]: {
      readonly [N in keyof M[K]["eventradio.v1.source"]]: Bind<M[K]["eventradio.v1.source"][N]>;
    };
  };
  /** Watch each connection without opening it. */
  readonly status: { readonly [K in keyof M]: Store<Connection> };
};

/** Identify one subscription, even when the same name is joined again.
 * @example
 * const route: Route = { event: "quote", key: "NOVA", id: 1 };
 */
export interface Route {
  /** Use the event's configured name. */
  readonly event: string;
  /** An empty string and a missing key are different routes. */
  readonly key?: string;
  /** Echo this number in the server's reply to this join. */
  readonly id: number;
}

/** Keep this sink with the callback for this join. A late callback then does nothing.
 * @example
 * const accept = (sink: Sink) => sink.joined();
 */
export interface Sink extends Route {
  /** This signal is aborted when the subscription ends. */
  readonly signal: AbortSignal;
  /** Confirm that the subscription now covers new events. */
  readonly joined: Stop;
  /** Deliver one input to its decoder. Supply the size in bytes if you know it. */
  readonly receive: (raw: unknown, bytes?: number) => void;
  /** Report a break in coverage and ask for a new subscription. */
  readonly lost: Stop;
  /** Permanently deny just this channel. */
  readonly refuse: Stop;
}

/** Use this handle until the connection goes down.
 * @example
 * const activity = (link: Online) => link.beat();
 */
export interface Online {
  /** This signal is aborted when the connection goes down. */
  readonly signal: AbortSignal;
  /** Record incoming traffic even when it carries no data. */
  readonly beat: Stop;
  /** Report a disconnect. Only an owned source will reconnect itself. */
  readonly down: Stop;
  /** Replace the silence check with an absolute deadline. Borrowed links ignore this call. */
  readonly expect: (deadline: number) => void;
}

/** Retry with backoff, try a changed credential now, refresh it first or stop on a proven refusal.
 * @example
 * const rotated: Decision = "now";
 */
export type Decision = "now" | "refresh" | "retry" | "refused";

/** Complete a stream cleanly or report why this attempt cannot continue.
 * @example
 * const badFrame: Failure = "decode";
 */
export type Failure = Decision | "complete" | "decode" | "overflow" | "unsupported";

/** Name this type in a function that reads credentials for several sources. Each connection
 * attempt calls it again.
 * @example
 * declare function readToken(options: { fresh: boolean; signal: AbortSignal }): Promise<string>;
 * export const token = ({ signal, refresh }: CredentialRequest) =>
 *   readToken({ fresh: refresh, signal });
 */
export interface CredentialRequest {
  /** Stop looking up credentials when this attempt ends. */
  readonly signal: AbortSignal;
  /** Get new credentials when this is true. The last attempt ended because the
   * previous ones no longer worked. */
  readonly refresh: boolean;
}

/** One attempt includes getting credentials and waiting for the server to be ready.
 * @example
 * const retry = (attempt: Attempt) => attempt.fail("retry");
 */
export interface Attempt extends Scope {
  /** Apply these bounds to input waiting for the connection to be ready. */
  readonly limits: Limits;
  /** Refresh credentials before opening this connection. */
  readonly refresh: boolean;
  /** Plan one replacement if the server cannot unsubscribe. Borrowed links ignore this call. */
  readonly rebuild: Stop;
  /** Check after each await and before work that could outlive the connection. */
  readonly live: () => boolean;
  /** Install the join function before delivering any events. Each join returns its cleanup. */
  readonly ready: (join: (sink: Sink) => Stop) => Online;
  /** Set the minimum wait in milliseconds after each failure. Zero clears the interval.
   * Use "now" for a separate one-time wait starting now. */
  readonly retryAfter: (ms: number, from?: "failure" | "now") => void;
  /** End this attempt once. For "unsupported", a string cause tells the user what to install. */
  readonly fail: (reason: Failure, cause?: unknown) => void;
}

/** Return an unopened link so the client can arrange cleanup before starting it.
 * @example
 * const link: Link = { start() {}, stop() {} };
 */
export interface Link {
  /** Start the connection or attach to a borrowed client. */
  readonly start: Stop;
  /** Ask an idle server to answer if the protocol allows it. */
  readonly probe?: Stop;
  /** Undo even a partial start. Never close a borrowed client. */
  readonly stop: Stop;
}

/** Make fresh private state for each source in each session.
 * @example
 * const ownsConnection = (adapter: Adapter) => adapter.owner === "owned";
 */
export interface Adapter {
  /** An owned connection uses the client's retry policy. A borrowed one keeps its own. */
  readonly owner: "owned" | "borrowed";
  /** Return a link factory that can keep resume information across attempts. */
  readonly create: (scope: Scope) => (attempt: Attempt) => Link;
}
