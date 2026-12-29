# API reference

These are the exports of each entry point. The descriptions come from the comments your editor shows. Each example includes its imports and is checked separately.

- `eventradio`: [`createClient`](#createclient), [`source`](#source), [`keyed`](#keyed), [`latest`](#latest), [`sampled`](#sampled), [`Stop`](#stop), [`Clock`](#clock), [`Limits`](#limits), [`Scope`](#scope), [`Session`](#session), [`Store`](#store), [`Connection`](#connection), [`Health`](#health), [`Channel`](#channel), [`Decoder`](#decoder), [`Safe`](#safe), [`Valid`](#valid), [`Projection`](#projection), [`Rule`](#rule), [`Keyed`](#keyed-type), [`Events`](#events), [`Checked`](#checked), [`Payload`](#payload), [`Source`](#source-type), [`Policy`](#policy), [`Problem`](#problem), [`Lifecycle`](#lifecycle), [`TraceEntry`](#traceentry), [`Trace`](#trace), [`Options`](#options), [`Client`](#client), [`Route`](#route), [`Sink`](#sink), [`Online`](#online), [`Decision`](#decision), [`Failure`](#failure), [`CredentialRequest`](#credentialrequest), [`Attempt`](#attempt), [`Link`](#link), [`Adapter`](#adapter)
- `eventradio/devtools`: [`mountPanel`](#mountpanel), [`panelPlugin`](#panelplugin), [`PanelOptions`](#paneloptions)
- `eventradio/angular`: [`injectEvent`](#injectevent), [`injectStatus`](#injectstatus), [`injectValue`](#injectvalue)
- `eventradio/graphql`: [`subscription`](#subscription), [`graphql`](#graphql), [`GraphQLOptions`](#graphqloptions)
- `eventradio/local`: [`local`](#local)
- `eventradio/mcp`: [`serveTrace`](#servetrace)
- `eventradio/ordered`: [`ordered`](#ordered), [`Position`](#position), [`Snapshot`](#snapshot), [`Recovery`](#recovery), [`Replay`](#replay-type), [`Order`](#order)
- `eventradio/phoenix`: [`phoenix`](#phoenix), [`PhoenixOptions`](#phoenixoptions)
- `eventradio/poll`: [`poll`](#poll), [`PollRequest`](#pollrequest), [`Answer`](#answer), [`PollOptions`](#polloptions)
- `eventradio/push`: [`serviceWorker`](#serviceworker), [`push`](#push), [`Hint`](#hint)
- `eventradio/push/worker`: [`handlePush`](#handlepush), [`forwardPush`](#forwardpush), [`PushInput`](#pushinput), [`PushClients`](#pushclients)
- `eventradio/pusher`: [`pusher`](#pusher), [`PusherOptions`](#pusheroptions)
- `eventradio/query`: [`refetch`](#refetch), [`QueryKey`](#querykey), [`QueryClient`](#queryclient)
- `eventradio/react`: [`useEvent`](#useevent), [`useStatus`](#usestatus), [`useValue`](#usevalue)
- `eventradio/resume`: [`page`](#page), [`native`](#native), [`NativeState`](#nativestate)
- `eventradio/schema`: [`schema`](#schema)
- `eventradio/server`: [`createHub`](#createhub), [`HubMemory`](#hubmemory), [`HubReply`](#hubreply), [`HubStore`](#hubstore), [`HistoryOptions`](#historyoptions), [`ServerData`](#serverdata), [`ServerPosition`](#serverposition), [`HubSocket`](#hubsocket), [`HubConnection`](#hubconnection), [`HubOptions`](#huboptions), [`Hub`](#hub)
- `eventradio/server/sse`: [`createStream`](#createstream), [`HistoryOptions`](#historyoptions-serversse), [`ServerPosition`](#serverposition-serversse), [`StreamEntry`](#streamentry), [`StreamStore`](#streamstore), [`StreamServerOptions`](#streamserveroptions), [`Stream`](#stream)
- `eventradio/signalr`: [`signalR`](#signalr), [`HubCall`](#hubcall), [`SignalROptions`](#signalroptions)
- `eventradio/socket-io`: [`socketIO`](#socketio), [`SocketFrame`](#socketframe), [`SocketProtocol`](#socketprotocol), [`Socket`](#socket), [`SocketAcks`](#socketacks), [`SocketIOOptions`](#socketiooptions)
- `eventradio/solid`: [`createEvent`](#createevent), [`createStatus`](#createstatus), [`createValue`](#createvalue)
- `eventradio/sse`: [`sse`](#sse), [`StreamFetch`](#streamfetch), [`StreamPlan`](#streamplan), [`StreamOptions`](#streamoptions)
- `eventradio/store`: [`fromStore`](#fromstore)
- `eventradio/tabs`: [`tabs`](#tabs)
- `eventradio/svelte`: [`useEvent`](#useevent-svelte), [`useStatus`](#usestatus-svelte), [`useValue`](#usevalue-svelte), [`Reading`](#reading)
- `eventradio/testing`: [`fakeClock`](#fakeclock), [`record`](#record), [`replay`](#replay), [`faults`](#faults), [`testSource`](#testsource), [`FakeClock`](#fakeclock-type), [`RecordedInput`](#recordedinput), [`Recording`](#recording), [`Fault`](#fault), [`FaultPlan`](#faultplan), [`Peer`](#peer), [`TestSource`](#testsource-type)
- `eventradio/testing/contract`: [`checkAdapter`](#checkadapter), [`Harness`](#harness)
- `eventradio/trace`: [`createRecorder`](#createrecorder), [`Row`](#row), [`Report`](#report), [`Recorder`](#recorder)
- `eventradio/vue`: [`useEvent`](#useevent-vue), [`useStatus`](#usestatus-vue), [`useValue`](#usevalue-vue)
- `eventradio/websocket`: [`channels`](#channels), [`webSocket`](#websocket), [`Packet`](#packet), [`Protocol`](#protocol), [`Frame`](#frame), [`Wire`](#wire), [`SocketPlan`](#socketplan), [`SocketOptions`](#socketoptions)
- `eventradio/worker`: [`fromWorker`](#fromworker), [`serveWorker`](#serveworker), [`WorkerOptions`](#workeroptions)

## `eventradio`

### `createClient`

Create a session. Reading events and watching status do not start any connections.

```ts
declare function createClient<const M extends Readonly<Record<string, Source<InputEvents>>>>(
  sources: M,
  options?: Options,
): Client<M>;
```

Example:

```ts
import { createClient } from "eventradio";

const desk = createClient({});
desk.pause();
desk.resume();
desk.end();
```

### `source`

Describe a source for a protocol of your own. No connection opens until someone listens.

```ts
type InputEvents = Readonly<Record<string, InputRule | Keyed<never[], InputRule>>>;

declare function source<const E extends InputEvents>(
  adapter: Adapter,
  events: Checked<E>,
  policy?: Policy,
): Source<E>;
```

Example:

```ts
import { source, type Adapter } from "eventradio";

const meter = (adapter: Adapter) => source(adapter, { level: Number });
```

### `keyed`

Give each key its own subscription. Without a key function, pass one string. Lookups return the same channel while its subscription or keepMs hold lasts.

```ts
type InputRule =
  | Rule
  | (object & {
      /** A projection from another installation cannot contain a nested rule. */
      readonly rule?: never;
      /** A decoder must accept unknown input instead. */
      readonly call?: never;
    });

declare function keyed<D extends InputRule>(rule: D & Valid<Payload<D>>): Keyed<[string], D>;
declare function keyed<D extends InputRule, A extends readonly unknown[]>(
  rule: D & Valid<Payload<D>>,
  key: (...args: A) => string,
): NoInfer<Keyed<A, D>>;
```

Example:

```ts
import { keyed } from "eventradio";

const quotes = keyed(Number);
const levels = keyed(Number, (symbol: string, depth: number) => `${symbol}:${depth}`);
```

### `latest`

Use this when each event replaces the entire value. The decoder rejects invalid input. The optional predicate decides whether a decoded value is complete. A false result still reaches listeners but marks the value stale.

```ts
declare function latest<T>(
  decode: Decoder<T> & Valid<T>,
  current?: (value: Payload<Decoder<T>>) => boolean,
): Projection<Payload<Decoder<T>>, Payload<Decoder<T>>>;
```

Example:

```ts
import { latest } from "eventradio";

const temperature = latest((raw: unknown) => {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new TypeError("weather.temperature: Send a finite number.");
  return raw;
});
```

### `sampled`

Show the first change at once, then the newest value at most once per interval in milliseconds while sampling continues. Pausing cancels the timer. Resuming can show a pending value immediately. Event listeners still see every change.

```ts
declare function sampled<T, S>(channel: Channel<T, S>, everyMs: number): Store<S | undefined>;
```

Example:

```ts
import { sampled, type Channel } from "eventradio";

const forDisplay = (price: Channel<number>) => sampled(price, 100);
```

### `Stop`

Remove one registration. Calling it twice is safe.

```ts
type Stop = () => void;
```

Example:

```ts
import { type Stop } from "eventradio";

const stop: Stop = () => {};
```

### `Clock`

The clock supplies all time and randomness for one session.

```ts
interface Clock {
  /** Read wall time in milliseconds. */
  readonly now: () => number;
  /** Run after the delay in milliseconds, never inline. Return a way to cancel. */
  readonly after: (ms: number, run: Stop) => Stop;
  /** Draw a number from zero up to but not including one. */
  readonly random: () => number;
}
```

Example:

```ts
import { type Clock } from "eventradio";

const readTime = (clock: Clock) => clock.now();
```

### `Limits`

These bounds include the event being processed.

```ts
interface Limits {
  /** Keep at most this many items. */
  readonly count: number;
  /** Allow this many bytes in total. */
  readonly bytes: number;
  /** Discard pending work once the oldest item reaches this age in milliseconds. */
  readonly ageMs: number;
}
```

Example:

```ts
import { type Limits } from "eventradio";

const limits: Limits = { count: 16, bytes: 8192, ageMs: 1000 };
```

### `Scope`

A helper can follow a session without controlling it.

```ts
interface Scope {
  /** This signal is aborted when the scope ends. */
  readonly signal: AbortSignal;
  /** Use the same clock as the client. */
  readonly clock: Clock;
}
```

Example:

```ts
import { type Scope } from "eventradio";

const alive = (scope: Scope) => !scope.signal.aborted;
```

### `Session`

Keep one session per login. End it before switching accounts.

```ts
interface Session extends Scope {
  /** Disconnect without removing listeners. */
  readonly pause: Stop;
  /** Check deadlines and reconnect the sources that still have listeners. */
  readonly resume: Stop;
  /** Remove all listeners and forget all values. The session cannot restart. */
  readonly end: Stop;
}
```

Example:

```ts
import { type Session } from "eventradio";

const logout = (session: Session) => session.end();
```

### `Store`

Read the same snapshot until something changes. Reading starts no work.

```ts
interface Store<T> {
  /** Read the last published snapshot. */
  readonly getSnapshot: () => T;
  /** Subscribe, then read the snapshot. There is no automatic replay, but starting a source
   * can publish a new value and call notify before subscribe returns. */
  readonly subscribe: (notify: Stop) => Stop;
}
```

Example:

```ts
import { type Store } from "eventradio";

function watch(store: Store<number>) {
  const show = () => console.log(store.getSnapshot());
  const stop = store.subscribe(show);
  show();
  return stop;
}
```

### `Connection`

This describes the connection, not whether its data is current.

```ts
interface Connection {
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
```

Example:

```ts
import { type Connection } from "eventradio";

const open = (link: Connection) => link.phase === "open";
```

### `Health`

A channel can be active while its last value is still stale.

```ts
interface Health {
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
```

Example:

```ts
import { type Health } from "eventradio";

const safeToShow = (status: Health) => status.freshness === "current";
```

### `Channel`

Listen for changes or read the state they produce. Treat both as immutable.

```ts
interface Channel<T, S = T> {
  /** Subscribe to future events. A local error handler replaces the client's for this listener. */
  readonly on: (handle: (event: T) => void, options?: Pick<Options, "onError">) => Stop;
  /** Subscribing here also acquires the channel. There is no value before the first sample. */
  readonly value: Store<S | undefined>;
  /** Watching status never acquires a channel. */
  readonly status: Store<Health>;
  /** Use this lifetime for work that belongs to this login. */
  readonly scope: Scope;
}
```

Example:

```ts
import { type Channel } from "eventradio";

const listen = (price: Channel<number>) => price.on((n) => console.log(n));
```

### `Decoder`

Check one input synchronously and return a value. Throw on invalid input. A throw or an undefined result reports a decode error and breaks coverage. Plain decoders and latest keep listening. Ordered rules restart from a known position.

```ts
type Decoder<T> = (raw: unknown) => T;
```

Example:

```ts
import { type Decoder } from "eventradio";

const text: Decoder<string> = (raw) => {
  if (typeof raw !== "string") throw new Error("Expected text.");
  return raw;
};
```

### `Safe`

Unchecked results such as the output of JSON.parse are unknown to listeners.

```ts
type Safe<T> = 0 extends 1 & T ? unknown : T;
```

Example:

```ts
import { type Safe } from "eventradio";

type Parsed = Safe<ReturnType<typeof JSON.parse>>;
```

### `Valid`

A decoder must return a value synchronously. Undefined means there is no sample yet.

```ts
type Valid<T> = [Safe<T>] extends [void | PromiseLike<unknown>] ? never : unknown;
```

Example:

```ts
import { type Valid } from "eventradio";

type Check = Valid<number>;
```

### `Projection`

A projection receives changes of type T and publishes state of type S.

```ts
declare const projectionTypes: unique symbol;

interface Projection<T, S> {
  /** Only the factory supplies this type information. */
  readonly [projectionTypes]: readonly [T, S];
}
```

Example:

```ts
import { latest, type Projection } from "eventradio";

const reading: Projection<number, number> = latest(Number);
```

### `Rule`

Describe one event with a decoder or a projection.

```ts
type Rule = Decoder<unknown> | Projection<unknown, unknown>;
```

Example:

```ts
import { type Rule } from "eventradio";

const reading: Rule = Number;
```

### `Keyed` type

A key distinguishes channels of the same event.

```ts
interface Keyed<A extends readonly unknown[], D extends InputRule> {
  /** Map the arguments to the name the server uses. */
  readonly key: (...args: A) => string;
  /** Apply this rule to each key separately. */
  readonly rule: D;
}
```

Example:

```ts
import { keyed, type Keyed } from "eventradio";

const quote: Keyed<[string], typeof Number> = keyed(Number);
```

### `Events`

Use a literal map so the client knows every event name.

```ts
type Events = Readonly<Record<string, Rule | Keyed<never[], Rule>>>;
```

Example:

```ts
import { type Events } from "eventradio";

const events = { price: Number, label: String } satisfies Events;
```

### `Checked`

Check the result of each decoder before creating a source.

```ts
type Checked<E> = E & {
  readonly [K in keyof E]: Valid<Payload<E[K]>>;
};
```

Example:

```ts
import { type Checked } from "eventradio";

const events: Checked<{ price: typeof Number }> = { price: Number };
```

### `Payload`

Infer the change a listener receives, which can differ from the stored state.

```ts
type Witness<D> = Extract<D[keyof D & symbol], readonly [unknown, unknown]>;

type Payload<D> =
  D extends Keyed<infer _A, infer R>
    ? Payload<R>
    : D extends Decoder<unknown>
      ? Exclude<Safe<ReturnType<D>>, void | PromiseLike<unknown>>
      : Safe<Witness<D>[0]>;
```

Example:

```ts
import { type Payload } from "eventradio";

type Price = Payload<typeof Number>;
```

### `Source` type

A source describes what to open. It holds no live connection.

```ts
interface Source<E extends InputEvents> {
  /** This field preserves the names and rules across packages. */
  readonly "eventradio.v1.source": E;
}
```

Example:

```ts
import { type Source } from "eventradio";

type Prices = Source<{ quote: typeof Number }>;
```

### `Policy`

Set timeouts in milliseconds. A quiet source stays connected by default.

```ts
interface Policy {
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
```

Example:

```ts
import { type Policy } from "eventradio";

const policy: Policy = { keepMs: 200, silenceMs: 90000 };
```

### `Problem`

Inspect the cause when you need the original error. It may contain private data.

```ts
interface Problem {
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
```

Example:

```ts
import { type Problem } from "eventradio";

const warn = (problem: Problem) => console.warn(problem.code, problem.source);
```

### `Lifecycle`

Attach host listeners before the client is returned. Report an initial pause here if needed. Return a function that removes exactly those listeners when the session ends.

```ts
type Lifecycle = (controls: {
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
```

Example:

```ts
import { createClient, type Lifecycle } from "eventradio";

const online: Lifecycle = ({ wake }) => {
  window.addEventListener("online", wake);
  return () => window.removeEventListener("online", wake);
};
const client = createClient({}, { lifecycle: online });
client.end();
```

### `TraceEntry`

A decision names only the source and event from your configuration, never the data or key.

```ts
interface TraceEntry {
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
```

Example:

```ts
import { type TraceEntry } from "eventradio";

const opened: TraceEntry = { code: "open", source: "market" };
```

### `Trace`

Observe decisions synchronously. Throwing disables this hook for the session.

```ts
type Trace = (entry: TraceEntry) => void;
```

Example:

```ts
import { type Trace } from "eventradio";

const trace: Trace = (entry) => console.log(entry.code);
```

### `Options`

Configure time, lifecycle and error reporting for a session.

```ts
interface Options {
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
```

Example:

```ts
import { type Options } from "eventradio";

const options: Options = { onError: (problem) => console.warn(problem.code) };
```

### `Client`

A client keeps the names and payload types of the sources you give it.

```ts
type Bind<D> =
  D extends Keyed<infer A, infer R>
    ? (...args: A) => Bind<R>
    : D extends Decoder<unknown>
      ? Channel<Payload<D>>
      : Channel<Payload<D>, Safe<Witness<D>[1]>>;

type Client<M extends Readonly<Record<string, Source<InputEvents>>>> = Session & {
  /** Choose a source, then an event and its key if it has one. */
  readonly events: {
    readonly [K in keyof M]: {
      readonly [N in keyof M[K]["eventradio.v1.source"]]: Bind<M[K]["eventradio.v1.source"][N]>;
    };
  };
  /** Watch each connection without opening it. */
  readonly status: {
    readonly [K in keyof M]: Store<Connection>;
  };
};
```

Example:

```ts
import { type Source, type Client } from "eventradio";

type Desk = Client<{ market: Source<{ trade: typeof Number }> }>;
```

### `Route`

Identify one subscription, even when the same name is joined again.

```ts
interface Route {
  /** Use the event's configured name. */
  readonly event: string;
  /** An empty string and a missing key are different routes. */
  readonly key?: string;
  /** Echo this number in the server's reply to this join. */
  readonly id: number;
}
```

Example:

```ts
import { type Route } from "eventradio";

const route: Route = { event: "quote", key: "NOVA", id: 1 };
```

### `Sink`

Keep this sink with the callback for this join. A late callback then does nothing.

```ts
interface Sink extends Route {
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
```

Example:

```ts
import { type Sink } from "eventradio";

const accept = (sink: Sink) => sink.joined();
```

### `Online`

Use this handle until the connection goes down.

```ts
interface Online {
  /** This signal is aborted when the connection goes down. */
  readonly signal: AbortSignal;
  /** Record incoming traffic even when it carries no data. */
  readonly beat: Stop;
  /** Report a disconnect. Only an owned source will reconnect itself. */
  readonly down: Stop;
  /** Replace the silence check with an absolute deadline. Borrowed links ignore this call. */
  readonly expect: (deadline: number) => void;
}
```

Example:

```ts
import { type Online } from "eventradio";

const activity = (link: Online) => link.beat();
```

### `Decision`

Retry with backoff, try a changed credential now, refresh it first or stop on a proven refusal.

```ts
type Decision = "now" | "refresh" | "retry" | "refused";
```

Example:

```ts
import { type Decision } from "eventradio";

const rotated: Decision = "now";
```

### `Failure`

Complete a stream cleanly or report why this attempt cannot continue.

```ts
type Failure = Decision | "complete" | "decode" | "overflow" | "unsupported";
```

Example:

```ts
import { type Failure } from "eventradio";

const badFrame: Failure = "decode";
```

### `CredentialRequest`

Name this type in a function that reads credentials for several sources. Each connection attempt calls it again.

```ts
interface CredentialRequest {
  /** Stop looking up credentials when this attempt ends. */
  readonly signal: AbortSignal;
  /** Get new credentials when this is true. The last attempt ended because the
   * previous ones no longer worked. */
  readonly refresh: boolean;
}
```

Example:

```ts
import { type CredentialRequest } from "eventradio";

declare function readToken(options: { fresh: boolean; signal: AbortSignal }): Promise<string>;
export const token = ({ signal, refresh }: CredentialRequest) =>
  readToken({ fresh: refresh, signal });
```

### `Attempt`

One attempt includes getting credentials and waiting for the server to be ready.

```ts
interface Attempt extends Scope {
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
```

Example:

```ts
import { type Attempt } from "eventradio";

const retry = (attempt: Attempt) => attempt.fail("retry");
```

### `Link`

Return an unopened link so the client can arrange cleanup before starting it.

```ts
interface Link {
  /** Start the connection or attach to a borrowed client. */
  readonly start: Stop;
  /** Ask an idle server to answer if the protocol allows it. */
  readonly probe?: Stop;
  /** Undo even a partial start. Never close a borrowed client. */
  readonly stop: Stop;
}
```

Example:

```ts
import { type Link } from "eventradio";

const link: Link = { start() {}, stop() {} };
```

### `Adapter`

Make fresh private state for each source in each session.

```ts
interface Adapter {
  /** An owned connection uses the client's retry policy. A borrowed one keeps its own. */
  readonly owner: "owned" | "borrowed";
  /** Return a link factory that can keep resume information across attempts. */
  readonly create: (scope: Scope) => (attempt: Attempt) => Link;
}
```

Example:

```ts
import { type Adapter } from "eventradio";

const ownsConnection = (adapter: Adapter) => adapter.owner === "owned";
```

## `eventradio/devtools`

### `mountPanel`

Show retained decisions, not live status. Stop the display before changing sessions. Copy and save include the entire displayed report, even when filters hide some rows.

```ts
declare function mountPanel(
  host: HTMLElement,
  recorder: Pick<Recorder, "read">,
  options?: PanelOptions,
): Stop;
```

Example:

```ts
import { mountPanel } from "eventradio/devtools";
import { createRecorder } from "eventradio/trace";

const recorder = createRecorder();
const close = mountPanel(document.body, recorder);
window.addEventListener("pagehide", close, { once: true });
```

### `panelPlugin`

Register a read-only panel with the core from `@tanstack/devtools`, not a framework wrapper. Pass the same recorder to the plugin and its trace hook to the client. See [host setup](debugging.md#open-the-panel) to mount the core.

```ts
declare function panelPlugin(
  recorder: Pick<Recorder, "read">,
  options?: PanelOptions,
): {
  /** The core uses this stable name to remember the tab. */
  readonly id: "eventradio";
  /** This is the title of the tab. */
  readonly name: "eventradio";
  /** Mount the display or update its theme and visibility. */
  readonly render: (host: HTMLDivElement, props: unknown) => void;
  /** Stop the display when the core removes the tab. */
  readonly destroy: (id: string) => void;
};
```

Example:

```ts
import { panelPlugin } from "eventradio/devtools";
import { createRecorder } from "eventradio/trace";

const recorder = createRecorder();
const config = { plugins: [panelPlugin(recorder)] };
```

### `PanelOptions`

Control how the display keeps time without changing how the client runs.

```ts
interface PanelOptions {
  /** Supply a separate clock for the display. By default the panel uses real time. */
  readonly clock?: Clock;
}
```

Example:

```ts
import { type PanelOptions } from "eventradio/devtools";
import { fakeClock } from "eventradio/testing";

const options: PanelOptions = { clock: fakeClock() };
```

## `eventradio/angular`

### `injectEvent`

Listen to future events after Angular's next browser render callback. The handler runs synchronously in the same zone that delivers the event. Changing or clearing the channel stops delivery from the previous one. Call this in a component field initializer or constructor, or pass an injector. Angular removes the listener on destruction.

```ts
type Lifetime = {
  /** Use this injector's lifetime instead of the current injection context. */
  readonly injector?: Injector;
};

type Input<H> = H | null | undefined | Signal<H | null | undefined>;

declare function injectEvent<T, S>(
  channel: Input<Channel<T, S>>,
  handle: (event: T) => void,
  options?: Lifetime,
): void;
```

Example:

```ts
import { type Channel } from "eventradio";
import { injectEvent } from "eventradio/angular";

function logPrices(price: Channel<number>) {
  injectEvent(price, (n) => console.log(n.toFixed(2)));
}
```

### `injectStatus`

Watch a connection or a channel without opening it. The server shows an idle status. The browser shows idle until Angular's next browser render callback. An absent store gives undefined until the input signal supplies one. Ending the session updates the signal to its terminal status.

```ts
declare function injectStatus<T extends Connection | Health>(
  status: Store<T> | Signal<Store<T>>,
  options?: Lifetime,
): Signal<T>;
declare function injectStatus<T extends Connection | Health>(
  status: Input<Store<T>>,
  options?: Lifetime,
): Signal<T | undefined>;
```

Example:

```ts
import { type Channel } from "eventradio";
import { injectStatus } from "eventradio/angular";

function watchPrice(price: Channel<number>) {
  return injectStatus(price.status);
}
```

### `injectValue`

Read the latest value as a signal. It starts as undefined and listens after Angular's next browser render callback. Pass a signal to change channels or set it to null or undefined to stop listening. A selector receives undefined when there is no value and can return a fallback. It can read other signals. Angular compares its results with `Object.is`. Sampling slows only this reader. Freshness describes the channel, not an older sample.

```ts
type ValueOptions = Lifetime & {
  /** Show the newest value at most once per interval, in milliseconds. */
  readonly everyMs?: number;
};

declare function injectValue<T, S>(
  channel: Input<Channel<T, S>>,
  options?: ValueOptions,
): Signal<S | undefined>;
declare function injectValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
  options?: ValueOptions,
): Signal<R>;
```

Example:

```ts
import { type Channel } from "eventradio";
import { injectValue } from "eventradio/angular";

function watchCount(unread: Channel<number>) {
  return injectValue(unread);
}
```

Example:

```ts
import { type Channel } from "eventradio";
import { injectValue } from "eventradio/angular";

function watchLast(quote: Channel<{ last: number }>) {
  return injectValue(quote, (value) => value?.last, { everyMs: 200 });
}
```

## `eventradio/graphql`

### `subscription`

Use one subscription operation per document. A variables function gives it a string key. For a generated TypedDocumentNode, pass `print` from `graphql`. This works even when the node has no source location. The document gives the types, not a runtime check. Pass a decoder to validate or transform the data, or `latest` for a complete replacement.

```ts
type Subscription<R> = {
  /** Send this subscription text on each join. */
  readonly query: string;
  /** Apply this event rule to the result data. */
  readonly rule: R;
} & (R extends Rule
  ? {
      /** A fixed subscription has no key or variables. */
      readonly variables?: never;
    }
  : {
      /** Derive the variables from the channel key. */
      readonly variables: (key: string) => object;
    });

type Inputs<V, Mode extends "keyed" | "fixed"> = Mode extends "keyed"
  ? {
      /** Turn each channel key into the variables for that operation. */
      readonly variables: (key: string) => V;
    }
  : Record<string, never> extends V
    ? {
        /** Omit variables to share one unkeyed subscription. */
        readonly variables?: never;
      }
    : never;

type Settings<Q, R extends Rule | undefined = undefined> = (Q extends string
  ? unknown
  : {
      /** Pass the document printer from your GraphQL client. */
      readonly print: (document: Q) => string;
    }) &
  ([R] extends [undefined]
    ? {
        /** Omit the decoder only when you trust the server's declared types. */
        readonly decode?: never;
      }
    : {
        /** Check the data of each result and return the event. */
        readonly decode: R & Valid<Payload<R>>;
      });

type Fields = Readonly<Record<string, unknown>>;

type Variables<Q> = Q extends {
  readonly __apiType?: (variables: infer V) => unknown;
}
  ? V & object
  : Fields;

type Data<Q> = Q extends {
  readonly __apiType?: (variables: never) => infer T;
}
  ? Safe<T>
  : unknown;

type Document = {
  /** This is a GraphQL document node. */
  readonly kind: "Document";
};

declare function subscription<Q extends Document>(
  document: Q,
  options: Settings<NoInfer<Q>> & Inputs<Variables<NoInfer<Q>>, "keyed">,
): Subscription<Keyed<[string], Decoder<Data<Q>>>>;
declare function subscription<Q extends Document>(
  document: Q,
  options: Settings<NoInfer<Q>> & Inputs<Variables<NoInfer<Q>>, "fixed">,
): Subscription<Decoder<Data<Q>>>;
declare function subscription<Q extends string | Document, R extends Rule>(
  document: Q,
  options: Settings<NoInfer<Q>, R> & Inputs<Variables<NoInfer<Q>>, "keyed">,
): Subscription<Keyed<[string], R>>;
declare function subscription<Q extends string | Document, R extends Rule>(
  document: Q,
  options: Settings<NoInfer<Q>, R> & Inputs<Variables<NoInfer<Q>>, "fixed">,
): Subscription<R>;
```

Example:

```ts
import { subscription } from "eventradio/graphql";

const ticks = subscription("subscription { ticks }", { decode: (raw) => raw });
```

Example:

```ts
import { subscription } from "eventradio/graphql";

const room = subscription("subscription ($id: ID!) { room(id: $id) }", {
  variables: (id) => ({ id }),
  decode: (raw) => raw,
});
```

### `graphql`

Share one graphql-transport-ws socket across subscriptions. Keep queries and mutations in your query client. Use a listener to update its cache or invalidate a query when data arrives. Subscriptions start after connection_ack. There is no separate acknowledgement for a join. A next result with errors marks coverage stale and reports the errors to the client's onError. The decoder still receives any non-null data. Use `latest` only if the decoder can verify a complete value even from a partial result. An error message refuses just its channel. A complete message ends that channel without retry.

```ts
type Rules<E extends Operations> = {
  readonly [K in keyof E]: E[K]["rule"];
};

type Operations = Readonly<
  Record<string, Subscription<Rule> | Subscription<Keyed<[string], Rule>>>
>;

declare function graphql<const E extends Operations>(
  url: string,
  events: E & {
    readonly [K in keyof E]: Valid<Payload<E[K]["rule"]>>;
  },
  options?: GraphQLOptions,
): Source<Rules<E>>;
```

Example:

```ts
import { createClient } from "eventradio";
import { subscription, graphql } from "eventradio/graphql";

const feed = graphql("wss://example.org/graphql", {
  ticks: subscription("subscription { ticks }", { decode: (raw) => raw }),
});
const live = createClient({ feed });
const stop = live.events.feed.ticks.on(console.log);
```

### `GraphQLOptions`

Authenticate each socket and choose how to handle a server close. The default follows graphql-ws fatal codes and also stops on 4403 (forbidden). Override 4403 only if your server uses it for token expiry. Return `refused` when access cannot be renewed.

```ts
interface GraphQLOptions extends Omit<SocketOptions, "protocol" | "ping" | "close"> {
  /** Provide the connection_init payload on each attempt. Return "refused" to stop. */
  readonly connectionParams?: (
    request: CredentialRequest,
  ) => Fields | "refused" | PromiseLike<Fields | "refused">;
  /** Return nothing to keep the default for this code. A missing code or 1006 always retries. */
  readonly close?: (code: number) => Decision | undefined;
  /** Send a ping this often and require a pong within answerTimeoutMs. */
  readonly heartbeatMs?: number;
}
```

Example:

```ts
import { type GraphQLOptions } from "eventradio/graphql";

declare function token(refresh: boolean): Promise<string>;
const options: GraphQLOptions = {
  connectionParams: async ({ refresh }) => ({ token: await token(refresh) }),
  close: (code) => (code === 4403 ? "refresh" : undefined),
  heartbeatMs: 15000,
};
```

## `eventradio/local`

### `local`

Make a local input for one session. Attach its source to the client before sending events.

```ts
declare function local<const E extends Readonly<Record<string, InputRule>>>(
  events: Checked<E>,
  limits?: Partial<Limits>,
): {
  /** Add this source to one client. Create a new input for the next login. */
  readonly source: Source<E>;
  /** Supply a trusted value that has already passed the decoder. */
  readonly emit: (
    ...args: {
      [K in keyof E & (string | number)]: [event: `${K}`, value: Payload<E[K]>, bytes?: number];
    }[keyof E & (string | number)]
  ) => void;
  /** Pass external input through the decoder. The optional size is in bytes. */
  readonly raw: (event: `${keyof E & (string | number)}`, input: unknown, bytes?: number) => void;
};
```

Example:

```ts
import { createClient } from "eventradio";
import { local } from "eventradio/local";

const bus = local({ count: Number });
const client = createClient({ desk: bus.source });
client.events.desk.count.on(console.log);
bus.emit("count", 3);
client.end();
```

## `eventradio/mcp`

### `serveTrace`

Serve a read-only trace over MCP 2026-07-28 until standard input closes. Each resource read or tool call checks a fresh version 1 report of at most 128 KiB and 2048 rows. Return the report itself or a promise for it. The server starts at most four reads at a time and 32 per second. A read has five seconds to finish. A failed write stops the server and rejects the returned promise. Use public names of 1 to 128 letters, digits, dots, underscores, colons, @ or hyphens. See [the summary request](debugging.md#share-a-report-over-mcp) for the required metadata.

```ts
declare function serveTrace(
  read: () => unknown,
  io?: {
    /** Supply newline-delimited UTF-8 messages instead of standard input. */
    readonly input: AsyncIterable<Uint8Array>;
    /** Write one JSON-RPC reply including its newline. Resolve when ready for more. */
    readonly write: (line: string) => void | Promise<void>;
    /** Use this clock for incomplete messages and read deadlines. */
    readonly clock?: Clock;
  },
): Promise<void>;
```

Example:

```ts
import { serveTrace } from "eventradio/mcp";

const report = { version: 1, evicted: 0, rows: [] };
await serveTrace(() => report);
```

## `eventradio/ordered`

### `ordered`

Share one ordered stream across listeners. Dense and linked streams publish changes to handlers and a position with state to the value store. For inline inference, put decode before previous and position, and readSnapshot before apply. Increasing streams only drop old or repeated events.

```ts
declare function ordered<T, S>(options: Order<T, S>): Projection<Safe<T>, Snapshot<Safe<S>>>;
declare function ordered<T>(options: {
  /** Numbers only grow. They cannot prove a complete history. */
  readonly mode: "increasing";
  /** Check one event synchronously. */
  readonly decode: Decoder<T> & Valid<T>;
  /** Return the position of this event. */
  readonly position: (event: Safe<T>) => Position;
}): Projection<Safe<T>, Safe<T>>;
```

Example:

```ts
import { ordered } from "eventradio/ordered";

const changes = ordered({
  mode: "dense",
  decode: Number,
  position: (n) => n,
  snapshot: () => Promise.resolve(0),
  readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
  apply: (total) => total + 1,
});
```

Example:

```ts
import { ordered } from "eventradio/ordered";

const samples = ordered({ mode: "increasing", decode: Number, position: (n) => n });
```

### `Position`

Use nonnegative safe integers. A number is a sequence in epoch zero. Increase the epoch when the server starts numbering from scratch. In linked mode a reset can start with a snapshot at sequence zero, but the first change must name an earlier position in the new epoch.

```ts
type Position =
  | number
  | {
      /** This number increases on each reset. */
      readonly epoch: number;
      /** This number identifies one change in that epoch. */
      readonly seq: number;
    };
```

Example:

```ts
import { type Position } from "eventradio/ordered";

const start: Position = { epoch: 3, seq: 41 };
```

### `Snapshot`

Save and restore the position and the state together.

```ts
interface Snapshot<S> {
  /** The state includes every change up to this position. */
  readonly at: Position;
  /** Treat this value as immutable. */
  readonly state: S;
}
```

Example:

```ts
import { type Snapshot } from "eventradio/ordered";

const saved: Snapshot<number> = { at: 41, state: 100 };
```

### `Recovery`

Each request has its own abort signal. Read credentials again for each one.

```ts
interface Recovery extends Scope {
  /** This is the channel key, or undefined for an event without keys. */
  readonly key: string | undefined;
  /** Start after the last accepted position, if there is one. */
  readonly after: Position | undefined;
  /** This is the highest position known when the request starts. */
  readonly through: Position | undefined;
  /** Keep the response within these bounds while reading it. */
  readonly limits: Limits;
  /** Continue to the head of the first page, not a newer one. */
  readonly head: Position | undefined;
  /** Pass this token back to the server for the next page. */
  readonly next: string | undefined;
}
```

Example:

```ts
import { type Recovery } from "eventradio/ordered";

const cancelled = (request: Recovery) => request.signal.aborted;
```

### `Replay` type

Return expired when history no longer reaches back far enough. Return refused only for a permanent denial. Throw to try the same page again.

```ts
type Replay =
  | "expired"
  | "refused"
  | {
      /** Every page of this reply must name the same head. */
      readonly head: Position;
      /** Include every change after the requested position up to and including this one. */
      readonly end: Position;
      /** Supply a nonempty token only when more pages follow. */
      readonly next?: string;
      /** These are raw changes. The live decoder checks each of them. */
      readonly items: readonly unknown[];
    };
```

Example:

```ts
import { type Replay } from "eventradio/ordered";

const reply: Replay = { head: 43, end: 42, next: "second", items: [42] };
```

### `Order`

Describe one sequence per channel. The subscription must cover new changes before the server reads the snapshot or the first page of history. Put an inline decoder before previous and position so TypeScript can infer the change type, or type its input as unknown. Put readSnapshot before apply to infer the state type.

```ts
type Order<T, S> = (
  | {
      /** Each number follows the previous one by exactly one. */
      readonly mode: "dense";
    }
  | {
      /** Numbers may skip ahead, but each event names its predecessor. */
      readonly mode: "linked";
      /** Return the actual predecessor. It must be strictly earlier and in the same epoch. */
      readonly previous: (event: Safe<T>) => Position;
    }
) & {
  /** Check a live or replayed change synchronously. */
  readonly decode: Decoder<T> & Valid<T>;
  /** Return the number the server assigned to this event. */
  readonly position: (event: Safe<T>) => Position;
  /** Estimate the size of a decoded change in bytes if it expands during decoding. */
  readonly bytes?: (event: Safe<T>) => number;
  /** Fetch a complete value. Return refused only for permanent denial. */
  readonly snapshot: (request: Recovery) => Promise<unknown>;
  /** Validate the raw response and return the position with its state. */
  readonly readSnapshot: Decoder<Snapshot<S>> & Valid<S>;
  /** Return a new state synchronously without changing either argument. */
  readonly apply: (state: NoInfer<Safe<S>>, event: Safe<T>) => NoInfer<S>;
  /** Fetch one page of changes. Without history, a gap requests a snapshot.
   * If 256 pages do not close all known gaps, the channel backs off and requests a snapshot. */
  readonly replay?: (request: Recovery) => Promise<Replay>;
  /** Restore a validated pair for this login and key. It stays stale until checked. */
  readonly seed?: (key: string | undefined) => Snapshot<NoInfer<S>> | undefined;
  /** Override some or all of the source limits for this channel, including pending recovery
   * work. */
  readonly limits?: Partial<Limits>;
};
```

Example:

```ts
import { ordered } from "eventradio/ordered";

const visits = ordered({
  mode: "linked",
  decode: (raw) => {
    if (typeof raw !== "number") throw new Error("gate.visit: Send a visit number.");
    return { seq: raw, after: raw - 1 };
  },
  previous: (change) => ({ epoch: 1, seq: change.after }),
  position: (change) => ({ epoch: 1, seq: change.seq }),
  snapshot: () => Promise.resolve(0),
  readSnapshot: (raw) => ({ at: { epoch: 1, seq: Number(raw) }, state: Number(raw) }),
  apply: (total) => total + 1,
});
```

## `eventradio/phoenix`

### `phoenix`

Receive Phoenix Channels messages. Give the full WebSocket URL with vsn=2.0.0. Use wire event names and the topic as the key. For presence, listen for presence_state and presence_diff. The decoder receives the payload of each message, not a merged list.

Topics starting with `realtime:` use Supabase Realtime. The decoder receives the full broadcast or postgres_changes payload. Put all requested filters in config.postgres_changes. Identical filters share a binding. A change must match a confirmed binding's operation and any schema and table named in the change. Listen for system messages to see database subscription errors. The server can retry those while broadcasts continue.

A heartbeat needs a matching answer within answerTimeoutMs. Set heartbeatMs to change the default interval of 25000 ms. A crash retries the whole topic together. An unmatched topic or permission denial erases its values and stops all its events for this login. A final system message still reaches listeners but is not cached. Other join errors back off unless joinError says otherwise. A clean channel close ends that topic. A socket close retries unless close says otherwise. An expired Realtime token asks the endpoint for fresh credentials before rejoining.

```ts
declare function phoenix<const E extends Events>(
  endpoint: Parameters<typeof webSocket>[0],
  events: Checked<E>,
  options?: PhoenixOptions,
): Source<E>;
```

Example:

```ts
import { createClient, keyed } from "eventradio";
import { phoenix } from "eventradio/phoenix";

const chat = phoenix("wss://example.org/socket/websocket?vsn=2.0.0", { line: keyed(String) });
const live = createClient({ chat });
live.events.chat.line("room:lobby").on(console.log);
```

Example:

```ts
import { createClient } from "eventradio";
import { phoenix } from "eventradio/phoenix";

declare function readChange(raw: unknown): { text: string };
const db = phoenix(
  "wss://db.example/realtime/v1/websocket?apikey=public&vsn=2.0.0",
  { postgres_changes: readChange },
  {
    topic: "realtime:notes",
    params: () => ({
      config: { postgres_changes: [{ event: "INSERT", schema: "public", table: "notes" }] },
    }),
  },
);
const live = createClient({ db });
live.events.db.postgres_changes.on((change) => console.log(change.text));
```

### `PhoenixOptions`

Use the key as the Phoenix topic. Events on one topic share a join and its parameters.

```ts
interface PhoenixOptions extends Omit<SocketOptions, "protocol" | "ping" | "silenceMs"> {
  /** Join this topic for unkeyed events. The default is the event name. */
  readonly topic?: string;
  /** Send a heartbeat this often in milliseconds. Use a positive integer. The default is 25000. */
  readonly heartbeatMs?: number;
  /** This is the earlier name of heartbeatMs, which wins if you set both.
   * @deprecated Use heartbeatMs, the name in every source that has this option. */
  readonly heartbeatIntervalMs?: number;
  /** Return the join payload for each new subscription, including after reconnecting.
   * For Supabase Realtime, include config and the current access_token here. Throw to retry
   * just this topic. */
  readonly params?: (topic: string) => Readonly<Record<string, unknown>>;
  /** Classify a rejected join instead of using the default rules. Return "refused" or "retry"
   * for this topic only. Return "refresh" or "now" to reconnect with new credentials. */
  readonly joinError?: (response: unknown, topic: string) => Decision;
}
```

Example:

```ts
import { type PhoenixOptions } from "eventradio/phoenix";

const options: PhoenixOptions = { topic: "room:lobby", params: () => ({ limit: 20 }) };
```

## `eventradio/poll`

### `poll`

Poll one endpoint while anyone listens. Read a bounded response before returning the answer. Each request has its own connectTimeoutMs. A new request waits for the previous one to settle, even after abort. A client lifecycle can pause polling without losing the next due time. Return a failure to override HTTP handling. Use "refused" only for a permanent denial.

```ts
type Poller<N extends string> = (input: PollRequest) => Answer<N> | PromiseLike<Answer<N>>;

declare function poll<const E extends Readonly<Record<string, InputRule>>>(
  request: Poller<`${keyof E & (string | number)}`>,
  events: Checked<E>,
  options?: PollOptions<`${keyof E & (string | number)}`>,
): Source<E>;
```

Example:

```ts
import { latest } from "eventradio";
import { poll } from "eventradio/poll";

declare function count(signal: AbortSignal): Promise<number>;
const inbox = poll(
  async ({ signal }) => {
    const raw = await count(signal);
    return { nextMs: raw ? 5000 : 30000, change: { event: "unread", raw } };
  },
  { unread: latest(Number) },
  { equal: Object.is },
);
```

### `PollRequest`

Read credentials again for each request. Pass the signal to the request and its body reader.

```ts
interface PollRequest extends Scope {
  /** Refresh credentials first if the previous attempt asked for it. */
  readonly refresh: boolean;
  /** This is the last cursor or ETag for this source in this session, if any. */
  readonly cursor: string | undefined;
}
```

Example:

```ts
import { type PollRequest } from "eventradio/poll";

const headers = ({ cursor }: PollRequest) => (cursor ? { "If-None-Match": cursor } : {});
```

### `Answer`

Return one answer after reading the response. Omit the change when nothing changed. One cursor covers the whole source. Changes for unsubscribed names can be skipped. The cursor advances after the subscribed channels accept their inputs, without waiting for listeners to finish. An ordinary decoder can reject an item without stopping the list. If an `ordered` decoder rejects an item, delivery stops and the retry uses the old stream cursor. A pause or lost subscription during delivery also keeps the old stream cursor. A rejection or interrupted snapshot clears the ETag so the server can send a full response. Accept valid repeats on retry. Check operation ids in the listener before applying side effects. See [Polling](architecture.md#polling).

```ts
type Change<N extends string> = {
  /** Name one event from the source. */
  readonly event: N;
  /** Give the decoder this input without changing it afterwards. */
  readonly raw: unknown;
  /** Supply the size in bytes if you know it. */
  readonly bytes?: number;
};

type Answer<N extends string> = {
  /** Pass the Retry-After header on success or failure. Its minimum wait is capped at 24 hours. */
  readonly retryAfter?: string | null;
} & (
  | {
      /** Choose how to retry, refuse permanently or stop cleanly with "complete". */
      readonly failure: Decision | "complete";
    }
  | {
      /** Wait this many milliseconds from the end of this request. Use a positive safe integer. */
      readonly nextMs: number;
      /** A 304 skips the change. Other responses outside the 2xx range trigger a retry. */
      readonly status?: number;
      /** Omit this field to keep the cursor or send null to clear it. In conditional mode,
       * a 304 or an answer without change keeps the ETag. A replacement ETag must cover
       * at least one subscribed event. */
      readonly cursor?: string | null;
      /** Send one change or a list in order to channels with listeners. Limit the list to limits.count items. */
      readonly change?: Change<N> | readonly Change<N>[];
    }
);
```

Example:

```ts
import { type Answer } from "eventradio/poll";

const unchanged: Answer<"count"> = { nextMs: 30000, status: 304 };
const updated: Answer<"count"> = { nextMs: 5000, cursor: "7", change: { event: "count", raw: 3 } };
const batch: Answer<"count" | "note"> = {
  nextMs: 5000,
  cursor: "9",
  change: [
    { event: "note", raw: "New mail" },
    { event: "count", raw: 4 },
  ],
};
```

### `PollOptions`

Compare raw inputs before decoding. Without a comparison every change is an event.

```ts
interface PollOptions<N extends string = string> extends Policy {
  /** Set this for conditional snapshots such as ETags. A new subscription after release
   * needs a full response. Leave it off for a stream cursor that must survive release. */
  readonly conditional?: boolean;
  /** Compare only with the last raw input delivered for this event in this subscription.
   * Return true to skip the new input before decoding it. */
  readonly equal?: (previous: unknown, next: unknown, event: N) => boolean;
}
```

Example:

```ts
import { type PollOptions } from "eventradio/poll";

const options: PollOptions = { equal: Object.is, connectTimeoutMs: 5000 };
```

## `eventradio/push`

### `serviceWorker`

Listen for hints from the service worker that currently controls this page. On a first visit without a controller, accept only the active worker registered for this page. This never registers a worker, subscribes to push or asks for permission.

```ts
declare function serviceWorker(receive: (raw: unknown) => void): Stop;
```

Example:

```ts
import { serviceWorker, push } from "eventradio/push";

const alerts = push(serviceWorker, { audience: "login_7" });
```

### `push`

Pass a function that subscribes to a producer and returns its cleanup. Pass the notification's data. Only audience and id reach listeners. Other audiences are ignored. A hint never proves freshness. Refresh independently after any loss, even if no hint arrives. Duplicate suppression is local to this session. For one alert across tabs and restarts, claim the operation in shared storage before showing it.

```ts
declare function push(
  listen: (receive: (raw: unknown) => void) => Stop,
  options: {
    /** Accept only hints for this login. End the client before switching accounts. */
    readonly audience: string;
    /** Limit recent hints and pending deliveries. Defaults are 256 hints, 64 KiB and ten minutes. */
    readonly limits?: Partial<Limits>;
  },
): Source<{
  /** Listen for operations to check with the server. */
  readonly hint: Projection<Hint, Hint>;
}>;
```

Example:

```ts
import { createClient } from "eventradio";
import { serviceWorker, push } from "eventradio/push";

const alerts = push(serviceWorker, { audience: "login_7" });
const desk = createClient({ alerts });
desk.events.alerts.hint.on(({ id }) => console.log("Check operation", id));
desk.end();
```

Example:

```ts
import { type Stop } from "eventradio";
import { push } from "eventradio/push";

declare function listen(read: (notice: { data?: unknown }) => void): Stop;
const alerts = push((receive) => listen((notice) => receive(notice.data)), { audience: "login_8" });
```

### `Hint`

A push can ask the app to refresh. It contains no event data or position. Use 1 to 128 ASCII letters, digits, underscores or hyphens for each identifier.

```ts
interface Hint {
  /** This opaque identifier changes on every login, even for the same account. */
  readonly audience: string;
  /** Use the same identifier for repeated notices of one operation. */
  readonly id: string;
}
```

Example:

```ts
import { type Hint } from "eventradio/push";

const notice: Hint = { audience: "login_7", id: "D7" };
```

## `eventradio/push/worker`

### `handlePush`

Call this synchronously in the push handler. The app must show a visible notification when needsNotification is true, even if a page is open. Only a browser-provided declarative notification covers that obligation. Use a generic message for missing, malformed or oversized data (over 4096 bytes) and for a login that has ended. Only audience and id reach the policy. A failed policy rejects waitUntil.

```ts
declare function handlePush(
  event: PushInput,
  publish: (hint: Hint | undefined, needsNotification: boolean) => Promise<void>,
): void;
```

Example:

```ts
import { handlePush, forwardPush, type PushInput, type PushClients } from "eventradio/push/worker";

declare const registration: ServiceWorkerRegistration;
declare const clients: PushClients;
function receive(event: PushInput) {
  handlePush(event, async (hint, needsNotification) => {
    if (needsNotification) await registration.showNotification("New activity");
    if (hint) await forwardPush(clients, hint);
  });
}
```

### `forwardPush`

Send only the two opaque identifiers to every same-origin window, even on its first visit. Use identifiers that are safe to share across this origin. Each page checks the audience for its own login, so the worker needs no saved state. The return value counts messages sent, not notifications shown or events received.

```ts
declare function forwardPush(clients: PushClients, hint: Hint): Promise<number>;
```

Example:

```ts
import { type Hint } from "eventradio/push";
import { forwardPush, type PushClients } from "eventradio/push/worker";

declare const clients: PushClients;
const sendToPages = (hint: Hint) => forwardPush(clients, hint);
```

### `PushInput`

Pass the push event from the app's own service worker.

```ts
interface PushInput {
  /** The browser may deliver a push without a payload. */
  readonly data: null | {
    /** Read the payload bytes synchronously. */
    readonly arrayBuffer: () => ArrayBuffer;
  };
  /** Some browsers provide a fallback notification for a declarative push. */
  readonly notification?: object | null;
  /** Keep the worker alive until the app has finished handling this push. */
  readonly waitUntil: (task: Promise<void>) => void;
}
```

Example:

```ts
import { type Hint } from "eventradio/push";
import { handlePush, type PushInput } from "eventradio/push/worker";

declare function notify(hint: Hint | undefined): Promise<void>;
const receive = (event: PushInput) => handlePush(event, notify);
```

### `PushClients`

The worker needs only the ability to find windows and send them messages.

```ts
interface PushClients {
  /** Return same-origin windows. */
  readonly matchAll: (options: {
    /** Do not include other workers. */
    readonly type: "window";
    /** Include pages that this worker does not yet control. */
    readonly includeUncontrolled: true;
  }) => Promise<
    readonly {
      /** Send a copy of the hint to the page. */
      readonly postMessage: (hint: Hint) => void;
    }[]
  >;
}
```

Example:

```ts
import { type PushClients } from "eventradio/push/worker";

const windows = (clients: PushClients) =>
  clients.matchAll({ type: "window", includeUncontrolled: true });
```

## `eventradio/pusher`

### `pusher`

Receive Pusher Channels protocol 7 events. Laravel Reverb and Soketi serve this protocol too. Give the socket URL through `/app/KEY`. Use wire event names and the channel name as the key. Events on the same channel share one subscription. For a presence roster and its changes, listen for pusher_internal:subscription_succeeded, pusher_internal:member_added and pusher_internal:member_removed. Encrypted channels are not supported.

A close from 4000 to 4099 stops retries, except that 4000 upgrades ws to wss once. Codes from 4100 to 4199 wait at least a second. Codes from 4200 to 4299 request an immediate retry. Repeated failures still back off until the connection is stable. The shorter of silenceMs (120000 by default) and the server's activity timeout determines when to ping. Any message within answerTimeoutMs (30000 by default) answers the ping.

```ts
declare function pusher<const E extends Events>(
  endpoint: string,
  events: Checked<E>,
  options?: PusherOptions,
): Source<E>;
```

Example:

```ts
import { createClient, keyed } from "eventradio";
import { pusher } from "eventradio/pusher";

const feed = pusher("wss://example.org/app/key", { price: keyed(Number) });
const live = createClient({ feed });
live.events.feed.price("stocks").on(console.log);
```

### `PusherOptions`

Ask your server for signatures. Never put an app secret in the client. Return "refresh" for an expired login and "refused" for a permanent denial. Throw for a temporary failure.

```ts
type Result<T> = T | "refused" | "refresh" | PromiseLike<T | "refused" | "refresh">;

type Credentials = {
  /** Sign the request for this connection, not the previous one. */
  readonly socketId: string;
  /** Cancel the request when it is no longer needed. */
  readonly signal: AbortSignal;
  /** Refresh the login before signing this request. Other signers wait for this one. */
  readonly refresh: boolean;
};

interface PusherOptions extends Omit<SocketOptions, "protocol" | "ping" | "close"> {
  /** Use this channel for unkeyed events. The default is the event's name. */
  readonly channel?: string;
  /** Sign in the user on each connection before joining any channels. */
  readonly signIn?: (request: Credentials) => Result<{
    /** Return the signature from the user authentication endpoint. */
    readonly auth: string;
    /** Keep the signed JSON string, including the user's string id, unchanged. */
    readonly user_data: string;
  }>;
  /** Authorize each private or presence channel once per subscription, including after reconnects.
   * Return "refused" to stop just this channel. Throw to retry it. Return "refresh" to reconnect
   * with fresh credentials for all channels. */
  readonly authorize?: (
    request: Credentials & {
      /** Send this full channel name, including the prefix, to your server. */
      readonly channel: string;
    },
  ) => Result<{
    /** Return the signature for the channel and socket id. */
    readonly auth: string;
    /** For presence, return the signed JSON string containing user_id or use signIn. */
    readonly channel_data?: string;
  }>;
}
```

Example:

```ts
import { type PusherOptions } from "eventradio/pusher";

const options: PusherOptions = { channel: "news", silenceMs: 30000 };
```

## `eventradio/query`

### `refetch`

Invalidate matches on changes, loss of coverage and each new ready number, including the first. Query refetches eligible active queries. Static and disabled queries do not fetch on invalidation. A paused request can wait. An observer can still report isStale as false. The key is copied when you call refetch. Calls for the same session, cache and key share one schedule. Use the same delays for all of them. At most four calls run per cache, one per key. After 30 seconds a stuck call is reported but still occupies its slot until it settles.

Stop this binding with the returned function or end the session. Neither cancels a request inside Query. Use a separate private cache per login, or login-specific keys and cancel the old requests yourself. For a complete value you can instead call setQueryData from channel.on.

```ts
declare function refetch<T, S, const K extends QueryKey = QueryKey>(
  channel: Channel<T, S>,
  cache: QueryClient<K>,
  key: K,
  options?: {
    /** Set this to true to match just this key. By default, Query matches a prefix. */
    readonly exact?: boolean;
    /** Wait this long after the first change. The default is 25 milliseconds. */
    readonly batchMs?: number;
    /** Add a random delay below this many milliseconds. The default is 250. */
    readonly spreadMs?: number;
    /** Filter changes, for example by comparing a revision with the cache. This never filters a ready or a loss. */
    readonly when?: (event: T) => boolean;
  },
): Stop;
```

Example:

```ts
import { type Channel } from "eventradio";
import { refetch, type QueryClient } from "eventradio/query";

const watch = (count: Channel<number>, cache: QueryClient) =>
  refetch(count, cache, ["mail", "lee"], { batchMs: 50 });
```

### `QueryKey`

Use an array of plain JSON values with Query's default hash. Omit unused properties. Before matching a prefix, eventradio drops properties whose value is undefined. This can match more keys than passing the same filter directly to Query. If a TypeScript interface lacks a string index signature, spread the filter into a new object as shown below. Numbers must be finite. Use at most 32 array items and object properties in total, up to 8 levels deep and 2048 bytes of JSON.

```ts
type Part =
  | string
  | number
  | boolean
  | null
  | readonly Part[]
  | {
      /** Object properties with undefined values do not affect the hash. */
      readonly [name: string]: Part | undefined;
    };

type QueryKey = readonly Part[];
```

Example:

```ts
import { type QueryKey } from "eventradio/query";

interface Filter {
  status: "open" | "closed";
}
export const orders = (filter: Filter): QueryKey => ["orders", { ...filter, page: 2 }];
```

### `QueryClient`

Pass the QueryClient your app already uses. Only these two methods are needed.

```ts
type Match<K> = {
  /** Use the key given to refetch. */
  readonly queryKey: K;
  /** Match only the full key when true. */
  readonly exact: boolean;
};

interface QueryClient<K extends QueryKey = QueryKey> {
  /** Inspect matching requests that began before the change. */
  readonly getQueryCache: () => {
    /** Find active queries that the invalidation could join. */
    readonly findAll: (
      filters: Match<K> & {
        /** Look for active queries only. */
        readonly type: "active";
        /** Ignore idle and paused requests. */
        readonly fetchStatus: "fetching";
      },
    ) => readonly {
      /** This request can outlive a rejection from another matching query. */
      readonly promise: Promise<unknown> | undefined;
      /** Check whether the first result has arrived. */
      readonly state: {
        /** This is undefined until the first result arrives. */
        readonly data: unknown;
      };
    }[];
  };
  /** Invalidate matches and ask Query to refetch eligible active queries. */
  readonly invalidateQueries: (
    filters: Match<K> & {
      /** Invalidate inactive queries without requesting a fetch for them. */
      readonly refetchType: "active";
      /** A follow-up must not retry failed queries. */
      readonly predicate?: (query: {
        /** Inspect the result of the previous request. */
        readonly state: {
          /** Query sets this to error after a failed request. */
          readonly status: string;
        };
      }) => boolean;
    },
    options: {
      /** Replace an older request when the cache already has data. */
      readonly cancelRefetch: true;
      /** Let the session report a rejected refresh. */
      readonly throwOnError: true;
    },
  ) => Promise<unknown>;
}
```

Example:

```ts
import { type Channel } from "eventradio";
import { refetch, type QueryClient } from "eventradio/query";

const watch = (cache: QueryClient, change: Channel<number>) => refetch(change, cache, ["orders"]);
```

## `eventradio/react`

### `useEvent`

Listen for each new event without rendering the component again. You can write the handler inline. It sees the latest committed props and state, without subscribing again. An absent channel stops delivery.

```ts
type Input<H> = H | null | undefined;

declare function useEvent<T, S>(channel: Input<Channel<T, S>>, handle: (event: T) => void): void;
```

Example:

```ts
import { type Channel } from "eventradio";
import { useEvent } from "eventradio/react";

function Log({ price }: { price: Channel<number> }) {
  useEvent(price, (n) => console.log(n.toFixed(2)));
  return null;
}
```

### `useStatus`

Watch a connection or a channel without opening it. The server and the first render during hydration show an idle connection or an idle channel with unknown freshness. An absent store gives undefined.

```ts
declare function useStatus<T extends Connection | Health>(status: Store<T>): T;
declare function useStatus<T extends Connection | Health>(status: Input<Store<T>>): T | undefined;
declare function useStatus<T extends Connection | Health>(status: Store<T>): T;
```

Example:

```ts
import { type Channel } from "eventradio";
import { useStatus } from "eventradio/react";

function useFreshness(price: Channel<number>) {
  return useStatus(price.status).freshness;
}
```

### `useValue`

Subscribe to the latest value. The value is undefined while the channel is absent and until its first publication. An ordered channel can publish from a seed or snapshot without delivering an event. On the server and during the first render of hydration, the hook reads undefined instead. If you pass a selector, it receives undefined on those renders and can return a fallback.

Pass a selector to read just the part you need. React compares results with `Object.is`, so return a primitive or an object that keeps its identity. Sampling slows only this reader, not event handlers. Freshness describes the newest value of the channel, and a sampled value can be older even when freshness is current.

```ts
type ValueOptions = {
  /** Space display updates by this many milliseconds while sampling continues.
   * Resuming can show a pending value immediately. */
  readonly everyMs?: number;
};

declare function useValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
): R;
declare function useValue<T, S>(
  channel: Input<Channel<T, S>>,
  options: ValueOptions & {
    readonly call?: never;
  },
): S | undefined;
declare function useValue<T, S>(channel: Input<Channel<T, S>>): S | undefined;
declare function useValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
  options?: ValueOptions,
): R;
```

Example:

```ts
import { type Channel } from "eventradio";
import { useValue } from "eventradio/react";

function usePrice(price: Channel<number>) {
  return useValue(price);
}
```

Example:

```ts
import { type Channel } from "eventradio";
import { useValue } from "eventradio/react";

function useLast(quote: Channel<{ last: number }>) {
  return useValue(quote, (value) => value?.last, { everyMs: 200 });
}
```

Example:

```ts
import { type Channel } from "eventradio";
import { useValue } from "eventradio/react";

const useSample = (channel: Channel<number>) => useValue(channel, { everyMs: 200 });
```

## `eventradio/resume`

### `page`

Keep connections open in a hidden tab by default. On return, check the connection deadlines immediately. Set pauseAfterMs to disconnect after a delay, or zero to pause as soon as the page is hidden. A freeze or pagehide always pauses the client. Set silenceMs or a heartbeat on a source to detect a dead connection after sleep. Going offline does not close a link. Going online lets waiting sources retry sooner. On a server there is nothing to attach. A discarded page starts a new session.

```ts
declare function page(options?: {
  /** Pause after this many milliseconds in the background. */
  readonly pauseAfterMs?: number;
}): Lifecycle;
declare function page(controls: Parameters<Lifecycle>[0]): Stop;
```

Example:

```ts
import { createClient } from "eventradio";
import { page } from "eventradio/resume";

const desk = createClient({}, { lifecycle: page });
desk.end();
```

Example:

```ts
import { createClient } from "eventradio";
import { page } from "eventradio/resume";

const feed = createClient({}, { lifecycle: page({ pauseAfterMs: 30000 }) });
feed.end();
```

### `native`

Follow React Native AppState. Wait for the first active state. A brief inactive state keeps the connection. Going into the background pauses it immediately by default. Set pauseAfterMs to disconnect after a delay. On return, check the deadline even if the system suspended the timer.

```ts
declare function native(
  state: NativeState,
  options?: {
    /** Call wake when the network returns. Return a function that stops listening. */
    readonly onOnline?: (wake: Stop) => Stop;
    /** Pause after this many milliseconds in the background. */
    readonly pauseAfterMs?: number;
  },
): Lifecycle;
```

Example:

```ts
import { createClient } from "eventradio";
import { native, type NativeState } from "eventradio/resume";

declare const AppState: NativeState;
const phone = createClient({}, { lifecycle: native(AppState) });
phone.end();
```

Example:

```ts
import { type Stop } from "eventradio";
import { native, type NativeState } from "eventradio/resume";

declare const AppState: NativeState;
// Pass the default export of @react-native-community/netinfo.
declare const NetInfo: {
  addEventListener(read: (state: { isConnected: boolean | null }) => void): Stop;
};
const lifecycle = native(AppState, {
  pauseAfterMs: 15000,
  onOnline(wake) {
    let offline = false;
    return NetInfo.addEventListener(({ isConnected }) => {
      if (isConnected === null) return;
      if (offline && isConnected) wake();
      offline = !isConnected;
    });
  },
});
```

### `NativeState`

Pass the app state object itself so its methods keep their receiver.

```ts
interface NativeState {
  /** The initial state can be missing while the native side starts. */
  readonly currentState: string | null | undefined;
  /** Subscribe to state changes and return a removable subscription. */
  readonly addEventListener: (
    name: "change",
    receive: (state: string) => void,
  ) => {
    /** Remove only this listener. */
    readonly remove: Stop;
  };
}
```

Example:

```ts
import { native, type NativeState } from "eventradio/resume";

const lifecycle = (state: NativeState) => native(state);
```

## `eventradio/schema`

### `schema`

Turn a synchronous Standard Schema v1 validator into a decoder. Listeners receive its output. A problem omits raw field values and the validator's message. It shows a path when available and may shorten it. Dictionary keys may appear when their values fail validation. Do not put account IDs or other private data in custom issue paths. Asynchronous validation is not supported.

```ts
type SchemaOutput<S extends StandardSchema<unknown>> =
  | Extract<
      S["~standard"]["types"],
      {
        readonly output: unknown;
      }
    >["output"]
  | Extract<Awaited<ReturnType<S["~standard"]["validate"]>>, Success>["value"];

type StandardSchema<Result> = {
  /** The validator exposes its Standard Schema interface here. */
  readonly "~standard": {
    /** Only version 1 is supported. */
    readonly version: 1;
    /** This is the name of the validation library. */
    readonly vendor: string;
    /** Libraries can declare these types without providing them at runtime. */
    readonly types?:
      | {
          /** This is the input before validation. */
          readonly input: unknown;
          /** This is the value listeners receive. */
          readonly output: unknown;
        }
      | undefined;
    /** Check one input and return either the output or the issues. */
    readonly validate: (raw: unknown) => Result | Promise<Result>;
  };
};

type Segment = {
  /** Only the key identifies the field. */
  readonly key: PropertyKey;
};

type Issue = {
  /** The validator's own message can contain private data. */
  readonly message: string;
  /** The path starts at the root of the input. */
  readonly path?: readonly (PropertyKey | Segment)[] | undefined;
};

type Success = {
  /** This is the output after validation and any transforms. */
  readonly value: unknown;
  /** A successful check has no issues. */
  readonly issues?: undefined;
};

type Validation =
  | Success
  | {
      /** Each issue describes a failed check. */
      readonly issues: readonly Issue[];
    };

declare function schema<S extends StandardSchema<Validation>>(
  definition: S,
): Decoder<Safe<SchemaOutput<S>>>;
```

Example:

```ts
import { latest } from "eventradio";
import { schema } from "eventradio/schema";

const count = schema({
  "~standard": {
    version: 1,
    vendor: "counter",
    validate: (raw) =>
      typeof raw === "number" ? { value: raw } : { issues: [{ message: "Expected a number." }] },
  },
});
const events = { count: latest(count) };
```

## `eventradio/server`

### `createHub`

Serve the channels protocol. Use the client's event map or a map of payload types. With history, publish the payload and the hub wraps it in a numbered envelope. A new join replaces the old membership. Give every join on a socket a distinct positive id. Close codes are 4000 for timeout, 4002 for invalid input, 4008 for overload or backpressure and 4011 for a failed check or write.

```ts
declare function createHub<E extends object, User = unknown>(
  options: HubOptions<User, true>,
): Hub<E, User, true>;
declare function createHub<E extends object, User = unknown>(
  options: HubOptions<User, false>,
): Hub<E, User>;
```

Example:

```ts
import { keyed } from "eventradio";
import { createHub } from "eventradio/server";

const events = { quote: keyed(Number) };
const hub = createHub<typeof events>({
  authorize: (_, event, key) => event === "quote" && key === "NOVA",
});
await hub.publish("quote", "NOVA", 42);
```

### `HubMemory`

Keep a bounded log per channel in this process. Readers never create channels.

```ts
interface HubMemory extends HistoryOptions {
  /** Keep this many distinct channels, by default 1024. Further publications to new channels fail. */
  readonly channels?: number;
  /** Read at most this many changes per page, by default 64. */
  readonly pageSize?: number;
  /** Start each channel with this JSON value, by default null. Snapshots do not expire.
   * Each snapshot has the same byte limit as its log. */
  readonly initial?: unknown;
  /** Compute a complete snapshot synchronously. Without a reducer each event replaces the state. */
  readonly reduce?: (
    state: unknown,
    data: unknown,
    event: string,
    key: string | undefined,
  ) => unknown;
}
```

Example:

```ts
import { type HubMemory } from "eventradio/server";

const history: HubMemory = { epoch: 3, count: 128, pageSize: 32 };
```

### `HubReply`

Give the reader a snapshot, a page of changes or an explicit loss of history.

```ts
type HubReply =
  | "expired"
  | "refused"
  | {
      /** This is the position of the whole state. */
      readonly at: ServerPosition;
      /** This value includes every event up to and including that position. */
      readonly state: unknown;
    }
  | {
      /** Keep the head from the first page even if new events arrive. */
      readonly head: ServerPosition;
      /** This is the last position covered by this page. */
      readonly end: ServerPosition;
      /** Supply a continuation only when the end is below the head. */
      readonly next?: string;
      /** Send the same changes as the live channel, in order. */
      readonly items: readonly {
        /** This is the position assigned at publication. */
        readonly at: ServerPosition;
        /** This is the original JSON value. */
        readonly data: unknown;
      }[];
    };
```

Example:

```ts
import { type HubReply } from "eventradio/server";

const empty: HubReply = { at: { epoch: 3, seq: 0 }, state: null };
```

### `HubStore`

Share one authority across processes. Partition by audience, event and canonical key. Atomically assign the next dense position, save immutable JSON and update the snapshot. Never reuse a position. A read must cover commits up to its start. Pin the first head and return a bounded, contiguous page after the cursor through that head, or "expired" if any part is missing. Limit storage and work, honor cancellation and reject transient errors.

```ts
interface HubStore {
  /** Commit before returning the position. The value is already serialized. */
  readonly append: (
    event: string,
    key: string | undefined,
    json: string,
  ) => ServerPosition | Promise<ServerPosition>;
  /** Return a snapshot without a cursor. Otherwise read a page, respecting the pinned head. */
  readonly read: (
    event: string,
    key: string | undefined,
    signal: AbortSignal,
    after?: ServerPosition,
    head?: ServerPosition,
    next?: string,
  ) => HubReply | Promise<HubReply>;
}
```

Example:

```ts
import { type HubStore } from "eventradio/server";

const latestPrice = (store: HubStore, signal: AbortSignal) => store.read("quote", "NOVA", signal);
```

### `HistoryOptions`

Keep one bounded log per WebSocket channel or one for the entire SSE stream.

```ts
interface HistoryOptions {
  /** Choose a greater epoch after losing the log, including on a restart. */
  readonly epoch: number;
  /** Keep up to this many changes per log, by default 256. */
  readonly count?: number;
  /** Keep up to this many UTF-8 bytes per log, by default 262144. Count the JSON and any
   * stored event names. A single change larger than this limit cannot be published. */
  readonly bytes?: number;
  /** Replay changes younger than this many milliseconds, by default 300000. */
  readonly ageMs?: number;
}
```

Example:

```ts
import { type HistoryOptions } from "eventradio/server";

const history: HistoryOptions = { epoch: 3, count: 64 };
```

### `ServerData`

Infer what to publish from a client rule. With history the server supplies the position. A plain payload type needs no conversion.

```ts
type ServerData<D, Numbered extends boolean = false> = D extends Events[string]
  ? Numbered extends true
    ? Payload<D> extends {
        readonly at: ServerPosition | number;
        readonly data: infer T;
      }
      ? T
      : Payload<D>
    : Payload<D>
  : D;
```

Example:

```ts
import { type ServerData, type ServerPosition } from "eventradio/server";

type Amount = ServerData<() => { at: ServerPosition; data: number }, true>;
```

### `ServerPosition`

Identify one change in a channel or stream. Both numbers are nonnegative safe integers.

```ts
interface ServerPosition {
  /** Increase the epoch whenever the numbering is reset. */
  readonly epoch: number;
  /** Start at zero and add one for each publication. */
  readonly seq: number;
}
```

Example:

```ts
import { type ServerPosition } from "eventradio/server";

const start: ServerPosition = { epoch: 3, seq: 0 };
```

### `HubSocket`

Pass an open server socket. The hub never keeps its own send queue.

```ts
interface HubSocket {
  /** Report queued bytes when the transport exposes them. Otherwise only each write is bounded. */
  readonly bufferedAmount?: number;
  /** Supply a method instead when the transport uses one to count queued bytes. */
  readonly getBufferedAmount?: () => number;
  /** Take the text synchronously. Return nothing, true or a positive byte count for success,
   * or -1 if the transport queued it. Anything else closes the connection. */
  readonly send: (text: string) => void | number | boolean;
  /** Close the underlying connection with this application code. */
  readonly close: (code: number) => void;
}
```

Example:

```ts
import { type HubSocket } from "eventradio/server";

const socket: HubSocket = { send: () => true, close() {} };
```

### `HubConnection`

Route one socket's callbacks to this handle, never to a lookup by user.

```ts
interface HubConnection {
  /** Pass each incoming frame as received. Only text commands are accepted. */
  readonly message: (frame: unknown) => void;
  /** Release the socket on close or error. Repeating this has no effect. */
  readonly close: Stop;
}
```

Example:

```ts
import { type HubConnection } from "eventradio/server";

const disconnected = (client: HubConnection) => client.close();
```

### `HubOptions`

Give each hub a policy for live joins and history reads.

```ts
type HubOptions<User = unknown, Numbered extends boolean = boolean> = {
  /** Check the event and key against the authenticated user. Return false only for permanent denial.
   * Treat both strings as untrusted. Stop pending work when the signal aborts. */
  readonly authorize: (
    user: User,
    event: string,
    key: string | undefined,
    signal: AbortSignal,
  ) => boolean | Promise<boolean>;
  /** Limit one user's share of limits.pending across sockets and HTTP requests.
   * Without this option only the socket and hub limits apply. */
  readonly pendingPerUser?: {
    /** Return the same nonempty string for every request and socket of one authenticated user. */
    readonly id: (user: User) => string;
    /** Allow this many outstanding joins and history reads. Use a positive integer below limits.pending. */
    readonly limit: number;
  };
  /** Forward each serialized publication to the other processes, never back to this one.
   * Preserve order, use a shared store for history and reconnect clients if the link loses events. */
  readonly broadcast?: (frame: string) => void | Promise<void>;
  /** Require input within this many milliseconds. Clients can send the text ping and expect pong.
   * Leave this unset for quiet channels or when the transport sends its own heartbeats. */
  readonly heartbeatMs?: number;
  /** Use this clock for deadlines and heartbeats. */
  readonly clock?: Clock;
  /** Bound resource use. Every limit must be a positive safe integer. */
  readonly limits?: {
    /** Accept at most this many open sockets, by default 65536. */
    readonly maxClients?: number;
    /** Limit memberships and outstanding checks per socket, each to 64 by default. */
    readonly channels?: number;
    /** Accept this many commands per socket in each one-second window, including pings. The default is 256. */
    readonly commandsPerSecond?: number;
    /** Limit a command or history URL to this many UTF-8 bytes, by default 4096. */
    readonly frameBytes?: number;
    /** Limit queued UTF-8 bytes including the outgoing frame, by default 262144.
     * The WebSocket client charges three bytes per UTF-16 code unit. Give it three times
     * this limit to accept even an all-ASCII frame that fills the queue. */
    readonly bytes?: number;
    /** Limit outstanding permission checks and reads across the hub, by default 4096. */
    readonly pending?: number;
    /** Give a join or HTTP read this long to complete, by default 10000 milliseconds. */
    readonly ageMs?: number;
  };
} & (Numbered extends true
  ? {
      /** Number changes as { at, data } and serve them over HTTP. Use well-formed Unicode
       * for names and keys so the same channel can be addressed in a URL. */
      readonly history: HubMemory | HubStore;
    }
  : {
      /** Omit history to send each value directly to the decoder. */
      readonly history?: never;
    });
```

Example:

```ts
import { type HubOptions } from "eventradio/server";

const policy: HubOptions<string> = {
  authorize: (user, event, key) => event === "inbox" && user === key,
};
```

### `Hub`

One hub serves one set of channels and their history.

```ts
type Publication<E extends object, Numbered extends boolean> = {
  [K in keyof E & (string | number)]: E[K] extends Events[string]
    ? [
        event: `${K}`,
        ...key: E[K] extends Keyed<never[], Rule> ? [key: string] : [],
        data: ServerData<E[K], Numbered>,
      ]
    : [event: `${K}`, data: E[K]] | [event: `${K}`, key: string, data: E[K]];
}[keyof E & (string | number)];

interface Hub<E extends object, User = unknown, Numbered extends boolean = false> {
  /** Call this after authentication. A new socket gets a separate set of joins. */
  readonly open: (socket: HubSocket, user: User) => HubConnection;
  /** Pass a canonical string key for keyed channels. If a client decodes { at, data } and you
   * enable history, publish just data. Await the write before publishing the next change to
   * the same channel. A failed broadcast does not undo a committed write. */
  readonly publish: (...args: Publication<E, Numbered>) => Promise<void>;
  /** Accept a frame from a trusted peer's broadcast. Never use this for client input. */
  readonly receive: (frame: string) => void;
  /** Serve a GET with event and optional key. Add after for replay, then head and next for
   * subsequent pages. Encode positions as JSON. A number stands for a sequence in epoch zero. */
  readonly respond: (request: Request, user: User) => Promise<Response>;
}
```

Example:

```ts
import { type Hub } from "eventradio/server";

const post = (hub: Hub<{ note: typeof String }, string>) => hub.publish("note", "Hello");
```

## `eventradio/server/sse`

### `createStream`

Serve named events as JSON text. With history each value becomes `{ at, event, data }`. A single id covers all names. For dense ordering, use one event name without filtering. Publish JSON values. A filter sees a fresh copy decoded from that same JSON. Authenticate every request before calling respond. A resume id is not proof of access. The reserved event `expired` asks the reader to fetch a snapshot and resumes at the new head.

```ts
declare function createStream<E extends object>(
  options: StreamServerOptions<true>,
): Stream<E, true>;
declare function createStream<E extends object>(options?: StreamServerOptions<false>): Stream<E>;
```

Example:

```ts
import { createStream } from "eventradio/server/sse";

const notices = createStream<{ note: string }>({ history: { epoch: 3, count: 100 } });
const serve = (request: Request) => notices.respond(request);
notices.publish("note", "Ready");
```

### `HistoryOptions` (server/sse)

Keep one bounded log per WebSocket channel or one for the entire SSE stream.

```ts
interface HistoryOptions {
  /** Choose a greater epoch after losing the log, including on a restart. */
  readonly epoch: number;
  /** Keep up to this many changes per log, by default 256. */
  readonly count?: number;
  /** Keep up to this many UTF-8 bytes per log, by default 262144. Count the JSON and any
   * stored event names. A single change larger than this limit cannot be published. */
  readonly bytes?: number;
  /** Replay changes younger than this many milliseconds, by default 300000. */
  readonly ageMs?: number;
}
```

Example:

```ts
import { type HistoryOptions } from "eventradio/server/sse";

const history: HistoryOptions = { epoch: 3, count: 64 };
```

### `ServerPosition` (server/sse)

Identify one change in a channel or stream. Both numbers are nonnegative safe integers.

```ts
interface ServerPosition {
  /** Increase the epoch whenever the numbering is reset. */
  readonly epoch: number;
  /** Start at zero and add one for each publication. */
  readonly seq: number;
}
```

Example:

```ts
import { type ServerPosition } from "eventradio/server/sse";

const start: ServerPosition = { epoch: 3, seq: 0 };
```

### `StreamEntry`

Keep the exact JSON text that was committed, not a reference to a mutable object.

```ts
interface StreamEntry {
  /** Use the event name supplied by the publisher. */
  readonly event: string;
  /** Store the encoded payload without the SSE fields or position. */
  readonly json: string;
}
```

Example:

```ts
import { type StreamEntry } from "eventradio/server/sse";

const entry: StreamEntry = { event: "count", json: "12" };
```

### `StreamStore`

Share one log across processes serving the same audience. Operations must be synchronous, atomic and non-reentrant. Each append adds one to the sequence and commits immutable JSON. Reset only by increasing the epoch. A head includes all commits before the call started. Bound retained data and reads by count, bytes and age. If a cut has been trimmed or exceeds the read budget, return `expired`, never a partial interval. Notify peers after committing.

```ts
interface StreamStore {
  /** Read the current committed position, even when no entries remain. */
  readonly head: () => ServerPosition;
  /** Assign the next position and make the entry visible before returning it. Throw only if nothing was committed. */
  readonly append: (entry: StreamEntry) => ServerPosition;
  /** Return a stable copy in order, excluding after and including through. */
  readonly read: (
    after: ServerPosition,
    through: ServerPosition,
  ) => readonly StreamEntry[] | "expired";
}
```

Example:

```ts
import { createStream, type StreamStore } from "eventradio/server/sse";

declare const store: StreamStore;
const feed = createStream<{ count: number }>({ history: store });
```

### `StreamServerOptions`

Set the retention and delivery limits separately. Use one stream per audience.

```ts
type StreamServerOptions<Numbered extends boolean = boolean> = {
  /** Allow 256 pending blocks, 262144 wire bytes and 30 seconds per reader by default.
   * As in the sse source, each event must also fit at twice the length of its data string,
   * including the JSON envelope when history is enabled.
   * Shared publishers reserve room for the longest possible position before committing.
   * The opening block has its own slot. An empty queue always admits one control block.
   * Disconnect a slow reader rather than retaining more data. */
  readonly limits?: Partial<Limits> & {
    /** Allow at most this many open responses. The default is 1024. */
    readonly maxClients?: number;
  };
  /** Send this reconnect delay in milliseconds. The default is 3000. */
  readonly retryMs?: number;
  /** Send a comment after this many idle milliseconds. The default is 15000.
   * Set the HTTP server's idle timeout above this delay or disable it for the route. */
  readonly heartbeatMs?: number;
  /** Use this clock for deadlines and retention. Without history the initial id uses the clock time. */
  readonly clock?: Clock;
} & (Numbered extends true
  ? {
      /** Keep a bounded log or supply a shared store. Use a greater epoch after losing the log. */
      readonly history: HistoryOptions | StreamStore;
      /** After a local commit, tell peers to call refresh on the same shared store.
       * Send the notification synchronously. Call refresh after reconnecting to recover missed notices. */
      readonly notify?: Stop;
    }
  : {
      /** Omit history to send JSON values directly without a numbered envelope. */
      readonly history?: never;
      /** Notifications require a shared store. */
      readonly notify?: never;
    });
```

Example:

```ts
import { type StreamServerOptions } from "eventradio/server/sse";

const settings: StreamServerOptions = { history: { epoch: 3, count: 64 }, retryMs: 1000 };
```

### `Stream`

Serve one audience. All event names on this stream share one sequence.

```ts
type StreamPublication<E, Numbered extends boolean> = {
  [K in keyof E & (string | number)]: E[K] extends Keyed<never[], Rule>
    ? never
    : [event: Exclude<`${K}`, "expired" | "">, data: ServerData<E[K], Numbered>];
}[keyof E & (string | number)];

interface Stream<E extends object, Numbered extends boolean = false> {
  /** Return a streaming GET response. Only a synchronous true admits a filtered event, including replay. */
  readonly respond: {
    (request: Request, filter?: (...args: StreamPublication<E, Numbered>) => boolean): Response;
    (request: Request, filter: (event: StreamPublication<E, Numbered>[0]) => boolean): Response;
  };
  /** Commit a JSON value and queue it for every connected reader. With history, publish only
   * the data field of a numbered client event. If delivery or notification fails after the
   * commit, follow the error's retry instructions instead of publishing again. */
  readonly publish: (...args: StreamPublication<E, Numbered>) => ServerPosition;
  /** Deliver commits from other processes without republishing them. */
  readonly refresh: Stop;
  /** Read one complete cut of raw SSE data strings. Only expose it to the full authorized audience. */
  readonly replay: (after: number | ServerPosition) =>
    | "expired"
    | {
        /** This is the latest committed position at the start of the read. */
        readonly head: ServerPosition;
        /** A complete reply ends at its head. */
        readonly end: ServerPosition;
        /** Decode each string exactly as for a live event. */
        readonly items: readonly string[];
      };
  /** Read a complete state synchronously at this exact position, without publishing changes. */
  readonly snapshot: <S>(read: (at: ServerPosition) => S & Valid<S>) => {
    /** The state includes every commit through this position. */
    readonly at: ServerPosition;
    /** This is the state returned by the application. */
    readonly state: S;
  };
}
```

Example:

```ts
import { type Stream } from "eventradio/server/sse";

const send = (stream: Stream<{ note: string }>) => stream.publish("note", "Ready");
```

## `eventradio/signalr`

### `signalR`

Connect directly to an ASP.NET Core SignalR hub over WebSockets with JSON protocol version 1. This skips negotiation. It does not support Azure SignalR redirects or stateful reconnect. Each new connection asks for the channels again. By default, 30000 milliseconds of silence triggers a retry. A hub close stops retries unless the server sets allowReconnect to true. Use close to classify WebSocket codes, not hub messages.

Match the target name exactly. Send notifications without an invocation id. For keyed events, send the key as the first argument. A single remaining argument goes to the decoder as is. Otherwise it receives the argument list. A stream takes only items with its invocation id.

```ts
declare function signalR<const E extends Events>(
  url: string,
  events: Checked<E>,
  options?: SignalROptions,
): Source<E>;
```

Example:

```ts
import { keyed } from "eventradio";
import { signalR } from "eventradio/signalr";

const prices = signalR(
  "https://example.org/prices",
  { Quote: keyed(Number) },
  {
    join: ({ key }) => ({ target: "Prices", arguments: [key], stream: true }),
  },
);
```

### `HubCall`

Call a hub method with positional arguments.

```ts
interface HubCall {
  /** Name a method on the hub. */
  readonly target: string;
  /** Send these values in order. The default is an empty list. */
  readonly arguments?: readonly unknown[];
}
```

Example:

```ts
import { type HubCall } from "eventradio/signalr";

const call: HubCall = { target: "Join", arguments: ["red"] };
```

### `SignalROptions`

Choose how to sign in, join groups and start server streams.

```ts
interface SignalROptions
  extends Omit<Policy, "answerTimeoutMs">, Pick<SocketOptions, "make" | "close"> {
  /** Supply a short-lived token for the access_token query parameter on every attempt.
   * Use a secure URL and keep query strings out of logs. Return null to refuse the connection.
   * Any string is sent as a token. */
  readonly accessToken?: (request: CredentialRequest) => string | null | PromiseLike<string | null>;
  /** Call a method and wait for its completion. Values that the hub sends before that are
   * kept in order and delivered after it. A completion with an error refuses only this
   * channel. Return nothing for unsolicited broadcasts. */
  readonly join?: (route: Route) =>
    | (HubCall & {
        /** Start a server stream instead. It becomes active on send and ends on completion. */
        readonly stream?: boolean;
      })
    | undefined;
  /** Call this method to leave a group. A new join for the same channel waits for its
   * completion. Without it, leaving a group reconnects. Streams always send a cancellation. */
  readonly leave?: (route: Route) => HubCall | undefined;
  /** Send a ping this often in milliseconds. Use a positive integer. The default is 15000. */
  readonly heartbeatMs?: number;
  /** This is the earlier name of heartbeatMs, which wins if you set both.
   * @deprecated Use heartbeatMs, the name in every source that has this option. */
  readonly keepAliveMs?: number;
}
```

Example:

```ts
import { type SignalROptions } from "eventradio/signalr";

const options: SignalROptions = {
  join: ({ key }) => ({ target: "Join", arguments: [key] }),
  leave: ({ key }) => ({ target: "Leave", arguments: [key] }),
};
```

## `eventradio/socket-io`

### `socketIO`

Listen on one Socket.IO namespace. A socket stays under its owner's control. Keep using it to send messages with acknowledgements. If the server asks for an acknowledgement, answer it with your own listener on the socket. eventradio reads the event and never calls the callback. Use a separate socket for each login. Leave Socket.IO packet retries off unless the server acknowledges every control frame, including joins. An unanswered frame can block later app messages in the same queue. Packet retries are separate from Manager reconnection.

A factory gives eventradio ownership. Return a fresh socket with a dedicated Manager on each attempt. Set forceNew to true and autoConnect to false so listeners are installed before login. The adapter disables Manager reconnection and retries even after an io server disconnect.

```ts
declare function socketIO<const E extends InputEvents>(
  endpoint:
    Socket | ((request: CredentialRequest) => Socket | "refused" | PromiseLike<Socket | "refused">),
  events: Checked<E>,
  options?: SocketIOOptions,
): Source<E>;
```

Example:

```ts
import { socketIO, type Socket } from "eventradio/socket-io";

declare const socket: Socket;
const chat = socketIO(socket, { message: String });
```

Example:

```ts
import { socketIO, type Socket } from "eventradio/socket-io";

declare function freshSocket(signal: AbortSignal, refresh: boolean): Promise<Socket>;
const inbox = socketIO(({ signal, refresh }) => freshSocket(signal, refresh), { unread: Number });
```

### `SocketFrame`

Keep the event name and all its arguments in one frame.

```ts
type SocketFrame = readonly [name: string, ...args: unknown[]];
```

Example:

```ts
import { type SocketFrame } from "eventradio/socket-io";

const join: SocketFrame = ["join", "NOVA"];
```

### `SocketProtocol`

Use the same protocol as a WebSocket, with tuples instead of text or binary frames.

```ts
type SocketProtocol = Protocol<SocketFrame>;
```

Example:

```ts
import { type SocketProtocol } from "eventradio/socket-io";

const rooms: SocketProtocol = {
  join: ({ key }) => ["join", key],
  leave: ({ key }) => ["leave", key],
  read: ([key, data]) => ({ event: "quote", key, data }),
};
```

### `Socket`

Pass a Socket.IO 4 namespace socket, not the Manager that connects it.

```ts
type SocketListener = {
  (name: "connect", listener: Stop): void;
  (name: "disconnect", listener: (reason: string) => void): void;
  (name: "connect_error", listener: (error: Error) => void): void;
};

interface Socket {
  /** This is true once the namespace is connected. */
  readonly connected: boolean;
  /** This is true while the socket follows its Manager. */
  readonly active: boolean;
  /** Only an owned socket gives eventradio control of its Manager. */
  readonly io: {
    /** Turn off automatic retries for an owned socket. */
    readonly reconnection: (enabled: boolean) => unknown;
    /** Listen for transport activity. */
    readonly on: (event: "ping", listener: Stop) => unknown;
    /** Remove that activity listener. */
    readonly off: (event: "ping", listener: Stop) => unknown;
  };
  /** Listen for connection changes. */
  readonly on: SocketListener;
  /** Remove one connection listener. */
  readonly off: SocketListener;
  /** Receive incoming events, including buffered events before connect. */
  readonly onAny: (listener: (...frame: SocketFrame) => void) => unknown;
  /** Remove just the listener that was installed. */
  readonly offAny: (listener: (...frame: SocketFrame) => void) => unknown;
  /** Start an owned connection. */
  readonly connect: Stop;
  /** Release an owned connection. */
  readonly disconnect: Stop;
  /** Send a protocol frame with the event names the server accepts. */
  emit(...frame: SocketFrame): unknown;
  /** Limit how long the socket keeps a heartbeat callback. */
  readonly timeout: (ms: number) => Pick<Socket, "emit">;
}
```

Example:

```ts
import { type Socket } from "eventradio/socket-io";

const online = (socket: Socket) => socket.connected;
```

### `SocketAcks`

Check replies to outgoing Socket.IO messages on the connection owner.

```ts
interface SocketAcks {
  /** Select a room synchronously on an owned socket. Return undefined for ordinary routes.
   * The room stays joined for keepMs. Waiting for cleanup counts against joinTimeoutMs.
   * Do not share this source across tabs or run it in a worker. */
  readonly room?: (route: Route) =>
    | undefined
    | {
        /** Send this frame to join. The library appends the callback. */
        readonly join: SocketFrame;
        /** Confirm cleanup before another opening of this event and key. */
        readonly leave: SocketFrame;
        /** Check the server arguments synchronously. Only joined releases held input.
         * Return denied only when the server confirms there is no membership to leave. */
        readonly classifyJoin: (args: readonly unknown[]) => "joined" | "retryable" | "denied";
        /** Only a timely true permits reuse. A new opening can retry cleanup once
         * if time remains in joinTimeoutMs after the previous leave fails. */
        readonly acceptLeave: (args: readonly unknown[]) => boolean;
        /** Tighten the source limits for messages held before confirmation. */
        readonly limits?: Partial<Limits>;
      };
  /** Require a timely callback instead of a pong. Set protocol.heartbeat.confirms
   * to true. An error, a rejected answer or a throw leaves the timeout in place. */
  readonly heartbeat?: {
    /** Check the server arguments without the transport error. Return true synchronously. */
    readonly accept: (args: readonly unknown[]) => boolean;
    /** Receive elapsed milliseconds from emit to callback entry after acceptance.
     * A clock correction can make the measurement unavailable. */
    readonly onRoundTrip?: (ms: number) => void;
  };
}
```

Example:

```ts
import { type SocketAcks } from "eventradio/socket-io";

const checks: SocketAcks = { heartbeat: { accept: (args) => args[0] === "ok" } };
```

### `SocketIOOptions`

Describe one namespace and how it signals a refusal.

```ts
interface SocketIOOptions extends Policy {
  /** Read the first argument as data by default. Supply a protocol to use other arguments,
   * route by key or send control frames. Set heartbeat.confirms to require an acknowledgement or pong. */
  readonly protocol?: SocketProtocol;
  /** Check server callbacks on the socket owner. With this option joinTimeoutMs and
   * answerTimeoutMs must not exceed 2147483647. Without it a pong can also confirm a heartbeat. */
  readonly acks?: SocketAcks;
  /** Charge each incoming frame in bytes. By default the name and arguments count separately. */
  readonly bytes?: (frame: SocketFrame) => number;
  /** Classify a disconnect reason or the original connect_error. Only a refusal stops a borrowed source. */
  readonly classify?: (
    reason:
      | string
      | (Error & {
          /** The server may include extra information about a rejected connection. */
          readonly data?: unknown;
        }),
  ) => Decision;
  /** Tell the owner once when a borrowed socket needs attention. The reason is "inactive"
   * if the socket was already stopped. Only a successful connection resets this notification. */
  readonly needsOwner?: (reason: string | Error) => void;
}
```

Example:

```ts
import { type SocketIOOptions } from "eventradio/socket-io";

const options: SocketIOOptions = {
  classify: (reason) =>
    typeof reason !== "string" && reason.data === "blocked" ? "refused" : "retry",
};
```

## `eventradio/solid`

### `createEvent`

Run a handler for each new event. Pass a channel or an accessor that can return null or undefined to stop listening. Solid stops the listener when the owner is disposed.

Events arrive before Solid updates the view. If the handler needs the state for this event, read `channel.value.getSnapshot()` rather than the displayed value.

```ts
type Input<H> = H | null | undefined | (() => H | null | undefined);

declare function createEvent<T, S>(channel: Input<Channel<T, S>>, handle: (event: T) => void): void;
```

Example:

```ts
import { type Channel } from "eventradio";
import { createEvent } from "eventradio/solid";

function logPrices(price: Channel<number>) {
  createEvent(price, (n) => console.log(n.toFixed(2)));
}
```

### `createStatus`

Watch a connection or a channel without opening it. The accessor reads idle on the server and before hydration. It returns undefined while the status store is absent.

```ts
declare function createStatus<T extends Connection | Health>(
  status: Store<T> | (() => Store<T>),
): () => T;
declare function createStatus<T extends Connection | Health>(
  status: Input<Store<T>>,
): () => T | undefined;
```

Example:

```ts
import { type Channel } from "eventradio";
import { createStatus } from "eventradio/solid";

function createFreshness(price: Channel<number>) {
  const health = createStatus(() => price.status);
  return () => health().freshness;
}
```

### `createValue`

Read the latest value in a Solid component or inside createRoot(). The accessor starts with undefined on the server and during hydration. Pass an accessor to switch channels or return null or undefined to clear the value and stop listening.

A selector tracks Solid signals and notifies readers only when its result changes by `Object.is`. Sampling slows only this reader. The channel's freshness can describe a newer value than the sample. A freshness of current does not mean the sample is the latest value.

```ts
type ValueOptions = {
  /** Show the newest value at most once per interval, in milliseconds. */
  readonly everyMs?: number;
};

declare function createValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
): () => R;
declare function createValue<T, S>(
  channel: Input<Channel<T, S>>,
  options: ValueOptions & {
    readonly call?: never;
  },
): () => S | undefined;
declare function createValue<T, S>(channel: Input<Channel<T, S>>): () => S | undefined;
declare function createValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
  options?: ValueOptions,
): () => R;
```

Example:

```ts
import { type Channel } from "eventradio";
import { createValue } from "eventradio/solid";

function createPrice(price: Channel<number>) {
  return createValue(price);
}
```

Example:

```ts
import { type Channel } from "eventradio";
import { createValue } from "eventradio/solid";

function createLast(quote: () => Channel<{ last: number }> | undefined) {
  return createValue(quote, (value) => value?.last, { everyMs: 200 });
}
```

Example:

```ts
import { type Channel } from "eventradio";
import { createValue } from "eventradio/solid";

const createSample = (channel: Channel<number>) => createValue(channel, { everyMs: 200 });
```

## `eventradio/sse`

### `sse`

Share one server-sent event stream across names. Unnamed events go to `message`. Decoders receive text, not parsed JSON. Return a new plan on each attempt to rotate a token. Relative addresses use the page base. Without a page base, use an absolute HTTP(S) address. The client retries network failures, unexpected responses and end of stream unless refused. It caps Retry-After at 24 hours from the response and `retry:` at five minutes. See the [stream redirect rules](recipes.md#server-sent-events) before adding headers. A shared Last-Event-ID helps the server resume but does not prove that no events were missed.

```ts
declare function sse<const E extends Readonly<Record<string, InputRule>>>(
  endpoint:
    | string
    | ((
        request: CredentialRequest,
      ) => StreamPlan | "refused" | PromiseLike<StreamPlan | "refused">),
  events: Checked<E>,
  options?: StreamOptions,
): Source<E>;
```

Example:

```ts
import { sse } from "eventradio/sse";

const news = sse("https://example.org/news", { message: String, notice: String });
```

Example:

```ts
import { sse } from "eventradio/sse";

declare function token(signal: AbortSignal, refresh: boolean): Promise<string>;
const alerts = sse(
  async ({ signal, refresh }) => ({
    url: "https://example.org/alerts",
    headers: { Authorization: `Bearer ${await token(signal, refresh)}` },
  }),
  { alert: String },
  { classify: (status) => (status === 401 ? "refresh" : "retry") },
);
```

### `StreamFetch`

Return the response as soon as the headers arrive. The body must stream bytes and stop on abort. On React Native, pass the named `fetch` export of `expo/fetch` explicitly.

```ts
type StreamFetch = (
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
  readonly headers: {
    get(name: string): string | null;
  };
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
```

Example:

```ts
import { type StreamFetch } from "eventradio/sse";

const load: StreamFetch = fetch;
```

### `StreamPlan`

Return the same feed with fresh credentials on each attempt.

```ts
interface StreamPlan {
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
```

Example:

```ts
import { type StreamPlan } from "eventradio/sse";

const plan: StreamPlan = { url: "https://example.org/news", credentials: "include" };
```

### `StreamOptions`

The source limits bound the whole event in bytes, lines and milliseconds from its first byte. Line endings count towards the event. A CR reserves two bytes in case an LF follows. Delivery charges the larger of that byte count and twice the length of the decoded data string. Exceeding the byte limit during delivery retries just that channel.

```ts
interface StreamOptions extends Policy {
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
```

Example:

```ts
import { type StreamOptions } from "eventradio/sse";

const options: StreamOptions = {
  classify: (status) => (status === 403 ? "refused" : status === 401 ? "refresh" : "retry"),
};
```

## `eventradio/store`

### `fromStore`

Borrow a store without starting or stopping it. The first subscription can publish a snapshot before it returns. Subscribe, then read update.value.getSnapshot() for the latest value. For a store with named events, include every signal that can change the value or its health. Each subscription must return a function that removes that listener. Put an inline decode before current. If current comes first, type the input of decode or pass a separately typed decoder.

```ts
type StoreSource<T> = Source<{
  /** Listen for new values. A later listener does not receive the first snapshot again. */
  readonly update: Projection<Payload<Decoder<T>>, Payload<Decoder<T>>>;
}>;

type Signals<N extends string> = {
  /** Listen for all these events, including changes to health alone. */
  readonly events: readonly [N, ...N[]];
};

type NamedStore<R, N extends string> = {
  /** Read the latest immutable snapshot. */
  readonly getSnapshot: () => R;
  /** Attach to one named event and return its cleanup. */
  readonly on: (name: N, notify: Stop) => Stop;
};

type Transform<R, T> = StoreOptions<R, T> & {
  /** Supply a decoder when the published value differs from the snapshot. */
  readonly decode: ((snapshot: R) => T) & Valid<T>;
};

type StoreOptions<R, T> = Pick<Policy, "keepMs" | "limits" | "retryMinMs" | "retryMaxMs"> & {
  /** Check or transform each snapshot synchronously. By default the snapshot is the value. */
  readonly decode?: (snapshot: R) => T;
  /** Return true for a complete, healthy value. False means stale. Omit for unknown freshness. */
  readonly current?: (value: Payload<Decoder<NoInfer<T>>>) => boolean;
  /** Estimate the size of a snapshot in bytes before decoding it. */
  readonly bytes?: (snapshot: R) => number;
};

declare function fromStore<R, T>(
  store: Store<R> & Valid<R>,
  options: Transform<R, T>,
): StoreSource<T>;
declare function fromStore<R>(
  store: Store<R> & Valid<R>,
  options?: StoreOptions<R, R> & {
    readonly decode?: never;
  },
): StoreSource<R>;
declare function fromStore<R, N extends string, T>(
  store: NamedStore<R, N> & Valid<R>,
  options: Transform<R, T> & Signals<N>,
): StoreSource<T>;
declare function fromStore<R, N extends string>(
  store: NamedStore<R, N> & Valid<R>,
  options: StoreOptions<R, R> &
    Signals<N> & {
      readonly decode?: never;
    },
): StoreSource<R>;
```

Example:

```ts
import { type Store } from "eventradio";
import { fromStore } from "eventradio/store";

const battery = (device: Store<number>) => fromStore(device);
```

Example:

```ts
import { type Stop } from "eventradio";
import { fromStore } from "eventradio/store";

const feed = fromStore(
  { getSnapshot: () => 12, on: (name: string, notify: Stop) => () => {} },
  { events: ["change", "status"], current: (n) => n >= 0 },
);
```

## `eventradio/tabs`

### `tabs`

Elect one owner for listening tabs on the same site and in the same browser storage partition. Include the source and account in the name. End the client before switching accounts and use a new name. Use a different name if the events or their meanings change. Try the [tabs recipe](recipes.md#sharing-a-connection-between-tabs) on HTTPS or localhost.

Any script on the same origin in that partition can discover the name, read subscriptions and raw events, and send messages. This is not an access control boundary. Never put credentials in the name. Inputs must support structured cloning. Use raw inputs only. Keep local and test emitters in one tab. With fromWorker, each tab checks the raw input itself, even if you selected worker decoding for a dedicated connection.

If either Web Locks or BroadcastChannel is missing, each tab connects directly. When the owner closes, freezes or stops answering, a listening tab can take over and rejoin. The old connection can overlap the new one until it closes. A retained value stays stale until a complete value arrives or ordered recovery proves it current. Repeated relay messages are ignored. The server must number events to recognize repeats across connections.

Each tab shows where the shared connection stands. After a failure all of them read waiting with the same retryAt. While a tab opens the connection or looks for an owner, it reads connecting. Offline means that a client the app controls is down, or that the user left this page or the browser froze it. The tab then gives up its connection until the page returns. Each tab counts ready for itself, and failures stays at zero because the owner does the retrying.

```ts
declare function tabs<E extends Events>(
  feed: Source<E>,
  options: {
    /** Use one nonsecret name per source and login. */
    readonly name: string;
  },
): Source<E>;
```

Example:

```ts
import { createClient, keyed, latest } from "eventradio";
import { tabs } from "eventradio/tabs";
import { webSocket } from "eventradio/websocket";

function price(raw: unknown) {
  if (typeof raw !== "number" || !Number.isFinite(raw))
    throw new TypeError("market.quote: Send a finite number as data.");
  return raw;
}
const prices = webSocket("wss://example.org/prices", { quote: keyed(latest(price)) });
const market = tabs(prices, { name: "prices:account-42" });
const desk = createClient({ market });
desk.events.market.quote("NOVA").on(console.log);
window.addEventListener("pagehide", () => desk.end(), { once: true });
```

## `eventradio/svelte`

### `useEvent` (svelte)

Listen for every event from mount until the component is destroyed. Pass a getter for a changing channel in Svelte 5, or a store in Svelte 4. An absent channel pauses listening.

```ts
type Input<T> =
  | T
  | (() => T)
  | {
      /** Send the current input immediately and each new one until stopped. */
      readonly subscribe: (run: (input: T) => void) => Stop;
    };

declare function useEvent<T, S>(
  channel: Input<Channel<T, S> | null | undefined>,
  handle: (event: T) => void,
): void;
```

Example:

```ts
import { type Channel } from "eventradio";
import { useEvent } from "eventradio/svelte";

function log(price: () => Channel<number> | undefined) {
  useEvent(price, (n) => console.log(n.toFixed(2)));
}
```

### `useStatus` (svelte)

Watch a connection or a channel without opening it. A supplied eventradio status store starts idle on the server and on the first hydration render. A Svelte readable containing an eventradio status store starts with undefined and first reads the store on mount. An absent input has no status. Ending the session shows its terminal status.

```ts
declare function useStatus<T extends Connection | Health>(
  status: Store<T> | (() => Store<T>),
): Reading<T>;
declare function useStatus<T extends Connection | Health>(
  status: Input<Store<T> | null | undefined>,
): Reading<T | undefined>;
```

Example:

```ts
import { type Channel } from "eventradio";
import { useStatus } from "eventradio/svelte";

const badge = (price: Channel<number>) => useStatus(price.status);
```

### `useValue` (svelte)

Read the latest value in a component. For a changing channel, pass a getter in Svelte 5 or a readable store in Svelte 4 or 5. An absent channel, the server and the first hydration render all give the selector undefined. Call this during component initialization, including from a function in a `.svelte.ts` module.

A selector can read reactive state. Svelte receives a new result only if it changes by `Object.is`. Sampling slows only this reader, not handlers. Channel freshness can describe a newer value than the sample.

```ts
type ValueOptions = {
  /** Show the newest value at most once per interval, in milliseconds. */
  readonly everyMs?: number;
};

declare function useValue<T, S, R>(
  channel: Input<Channel<T, S> | null | undefined>,
  select: (state: S | undefined) => R,
): Reading<R>;
declare function useValue<T, S>(
  channel: Input<Channel<T, S> | null | undefined>,
  options: ValueOptions & {
    readonly call?: never;
  },
): Reading<S | undefined>;
declare function useValue<T, S>(
  channel: Input<Channel<T, S> | null | undefined>,
): Reading<S | undefined>;
declare function useValue<T, S, R>(
  channel: Input<Channel<T, S> | null | undefined>,
  select: (state: S | undefined) => R,
  options?: ValueOptions,
): Reading<R>;
```

Example:

```ts
import { type Channel } from "eventradio";
import { useValue } from "eventradio/svelte";

const price = (quote: Channel<number>) => useValue(quote);
```

Example:

```ts
import { type Channel } from "eventradio";
import { useValue } from "eventradio/svelte";

const label = (quote: () => Channel<number> | null) =>
  useValue(quote, (n) => n?.toFixed(2) ?? "?", { everyMs: 200 });
```

Example:

```ts
import { type Channel } from "eventradio";
import { useValue } from "eventradio/svelte";

const useSample = (channel: Channel<number>) => useValue(channel, { everyMs: 200 });
```

### `Reading`

Read `current` in a Svelte 5 expression or use the store as `$value` in a component.

```ts
interface Reading<T> {
  /** This is the latest selection, reactive in Svelte 5. */
  readonly current: T;
  /** Send the current selection immediately and then only when it changes. */
  readonly subscribe: (run: (value: T) => void, invalidate?: Stop) => Stop;
}
```

Example:

```ts
import { type Reading } from "eventradio/svelte";

const read = (value: Reading<number>) => value.current;
```

## `eventradio/testing`

### `fakeClock`

Start at zero unless given a time in milliseconds. Repeat the last sample when the list runs out.

```ts
declare function fakeClock(samples?: readonly number[], startMs?: number): FakeClock;
```

Example:

```ts
import { fakeClock } from "eventradio/testing";

const clock = fakeClock([0, 0.5]);
clock.jump(60000);
clock.advance(0);
```

### `record`

Wrap one source for one test session. Only the returned event, optional key and data are kept. The wrapper sees only inputs routed to existing joins, including during keepMs. Subscribe to every channel you need. Zero evictions does not mean every source input was captured. Give a synchronous redactor. Returning undefined skips the input. Use synthetic data and plain JSON with at most 64 levels of nesting. A throw, invalid data or an oversized result adds one eviction without changing the original delivery.

```ts
declare function record<E extends Events>(
  source: Source<E>,
  options: {
    /** Return the entire safe input. Never mutate the original value. */
    readonly redact: (input: RecordedInput) => RecordedInput | undefined;
    /** Keep 512 inputs, 256 KiB and 60 seconds by default. Allow at most 8192 rows and 4 MiB.
     * Each row costs three bytes per JSON code unit. Expiry runs on arrival and read. */
    readonly limits?: Partial<Limits>;
  },
): {
  /** Give this source to the client instead of the original. */
  readonly source: Source<E>;
  /** Read a detached copy, including after the client ends. */
  readonly read: () => Recording;
};
```

Example:

```ts
import { createClient } from "eventradio";
import { fakeClock, record, testSource } from "eventradio/testing";

const wire = testSource({ price: Number });
const tape = record(wire.source, { redact: ({ event }) => ({ event, data: 20 }) });
const live = createClient({ feed: tape.source }, { clock: fakeClock() });
live.events.feed.price.on(console.log);
wire.at(0).open();
wire.raw("price", 23);
live.end();
const saved = tape.read();
```

### `replay`

Play a saved recording once per client, starting when the playback source first opens. With no event map, listen to input for every row. Supply rules to route by name and key and decode each stored value as raw input instead. For decoded fixtures, use a decoder that accepts the saved shape. Time keeps running while paused. Overdue rows are skipped on reattachment. Advance the client's fake clock to deliver rows. Ordinary timers at the same time run first.

```ts
declare function replay(recording: unknown): Source<{
  /** Listen to every stored input in order. */
  readonly input: Decoder<Recording["rows"][number]>;
}>;
declare function replay<const E extends Events>(recording: unknown, events: Checked<E>): Source<E>;
```

Example:

```ts
import { createClient } from "eventradio";
import { fakeClock, replay } from "eventradio/testing";

const clock = fakeClock();
const saved = { version: 1, evicted: 0, rows: [{ ms: 10, event: "n", data: 4 }] };
const live = createClient({ feed: replay(saved, { n: Number }) }, { clock });
live.events.feed.n.on(console.log);
clock.advance(10);
live.end();
```

### `faults`

Apply a repeatable plan to the inputs of one source in one test session. The client's clock controls delays. Pending inputs use the source limits per join. Read the log to find a failure, then run the same script with the same seed. A swap consumes two inputs on that join.

```ts
declare function faults<E extends Events>(
  source: Source<E>,
  plan: FaultPlan,
): {
  /** Give this source to the test client. */
  readonly source: Source<E>;
  /** Read the retained decisions in order without clearing them. */
  readonly read: () => readonly Fault[];
};
```

Example:

```ts
import { createClient } from "eventradio";
import { fakeClock, faults, testSource } from "eventradio/testing";

const wire = testSource({ count: Number });
const noisy = faults(wire.source, { seed: 7, delay: 0.2, repeat: 0.1 });
const clock = fakeClock();
const live = createClient({ feed: noisy.source }, { clock });
live.events.feed.count.on(console.log);
wire.at(0).open();
wire.raw("count", 2);
clock.advance(25); // Prints 2.
const log = noisy.read(); // [{ n: 1, event: "count", action: "delay" }]
live.end();
```

### `testSource`

Open each connection explicitly. Joins succeed at once unless you hold the answer.

```ts
declare function testSource<const E extends InputEvents>(
  events: Checked<E>,
  options?: {
    /** Choose who reconnects. By default the client does. */
    readonly owner?: Adapter["owner"];
    /** Wait for the test to call joined on each sink. */
    readonly holdAck?: boolean;
    /** Override this source's limits and timeouts. */
    readonly policy?: Policy;
  },
): TestSource<E>;
```

Example:

```ts
import { testSource } from "eventradio/testing";

const wire = testSource({ quote: Number }, { holdAck: true });
```

### `FakeClock` type

Move time in a test without waiting for real timers.

```ts
interface FakeClock extends Clock {
  /** Run tasks through this many more milliseconds, including new tasks in that interval. */
  readonly advance: (ms: number) => void;
  /** Change the wall time without running tasks. A negative change sets it back. */
  readonly jump: (ms: number) => void;
  /** Count tasks that have not run or been cancelled. */
  readonly pending: () => number;
  /** Count the random samples used so far. */
  readonly draws: () => number;
}
```

Example:

```ts
import { fakeClock, type FakeClock } from "eventradio/testing";

const time: FakeClock = fakeClock();
time.advance(100);
```

### `RecordedInput`

Choose what can leave a test, including the event name and key. Return only plain JSON data.

```ts
interface RecordedInput {
  /** This is the event name to play back. */
  readonly event: string;
  /** Include the wire key for a keyed event. An empty key is still a key. */
  readonly key?: string;
  /** This is the input to the decoder, or the value for an already decoded fixture or store. */
  readonly data: unknown;
}
```

Example:

```ts
import { type RecordedInput } from "eventradio/testing";

const hideKey = ({ event }: RecordedInput): RecordedInput => ({ event, data: 0 });
```

### `Recording`

Save this detached result as JSON. A recording contains inputs, not connection state.

```ts
interface Recording {
  /** This identifies the format of the saved data. */
  readonly version: 1;
  /** Count inputs that could not be stored or no longer fit. Intentional omissions do not count. */
  readonly evicted: number;
  /** Read the remaining inputs in arrival order, including ties. */
  readonly rows: readonly (RecordedInput & {
    /** This many milliseconds elapsed since the first connection attempt. */
    readonly ms: number;
  })[];
}
```

Example:

```ts
import { type Recording } from "eventradio/testing";

const empty: Recording = { version: 1, evicted: 0, rows: [] };
```

### `Fault`

One fault identifies the affected input without retaining its key or contents.

```ts
interface Fault {
  /** Count all inputs from one, even when a decision falls out of the history. */
  readonly n: number;
  /** This is the event name from the source. */
  readonly event: string;
  /** This is the fault selected for that input. */
  readonly action: "drop" | "repeat" | "delay" | "reorder" | "corrupt" | "cut";
}
```

Example:

```ts
import { type Fault } from "eventradio/testing";

const first: Fault = { n: 1, event: "count", action: "drop" };
```

### `FaultPlan`

Choose at most one fault per input. Probabilities add up to at most one. Unused probability passes the input unchanged. Omit all probabilities to try each fault with a chance of 5 percent.

```ts
interface FaultPlan {
  /** Use the same unsigned 32-bit integer and input sequence to repeat a run. */
  readonly seed: number;
  /** Discard this input without announcing a loss. */
  readonly drop?: number;
  /** Deliver this input twice in succession. */
  readonly repeat?: number;
  /** Hold this input for delayMs milliseconds. */
  readonly delay?: number;
  /** Deliver the next input on this join first, or release this one after delayMs milliseconds. */
  readonly reorder?: number;
  /** Give the decoder null instead. A store without a raw input reports a decode failure. */
  readonly corrupt?: number;
  /** Break the connection or borrowed attachment and let the client retry. */
  readonly cut?: number;
  /** Wait this long in milliseconds for a delay or a swap. The default is 25. */
  readonly delayMs?: number;
  /** Keep the latest 512 fault decisions by default. */
  readonly history?: number;
}
```

Example:

```ts
import { type FaultPlan } from "eventradio/testing";

const plan: FaultPlan = { seed: 42, repeat: 0.1, cut: 0.05 };
```

### `Peer`

Keep a peer after it stops to send late answers in a test.

```ts
interface Peer {
  /** Make this connection ready for subscriptions. */
  readonly open: Stop;
  /** Drop this connection. A borrowed peer can open again. */
  readonly down: Stop;
  /** End this attempt for the given reason. */
  readonly fail: (reason: Failure) => void;
  /** Inspect all join attempts in order, including retired subscriptions. */
  readonly joins: readonly Sink[];
  /** Count released subscriptions. */
  readonly leaves: number;
  /** Count calls to stop this link. */
  readonly stops: number;
}
```

Example:

```ts
import { type Peer } from "eventradio/testing";

const drop = (peer: Peer) => peer.down();
```

### `TestSource` type

Drive a single source without starting a server.

```ts
type Args<D, V> = D extends Keyed<infer A, infer _R> ? [keys: Readonly<A>, value: V] : [value: V];

interface TestSource<E extends InputEvents> {
  /** Pass this source to one client. */
  readonly source: Source<E>;
  /** Count attempts that have started. */
  readonly starts: number;
  /** Choose an attempt by its index, starting at zero. */
  readonly at: (index: number) => Peer;
  /** Send a decoded fixture, with its key arguments if needed. */
  readonly emit: (
    ...args: {
      [K in keyof E & (string | number)]: [`${K}`, ...Args<E[K], Payload<E[K]>>];
    }[keyof E & (string | number)]
  ) => void;
  /** Send input through the decoder. For a keyed event, put the arguments you would
   * pass to the channel, such as quote("NOVA"), in an array before the value. */
  readonly raw: (
    ...args: {
      [K in keyof E & (string | number)]: [`${K}`, ...Args<E[K], unknown>];
    }[keyof E & (string | number)]
  ) => void;
}
```

Example:

```ts
import { testSource, type TestSource } from "eventradio/testing";

const wire: TestSource<{ line: typeof String }> = testSource({ line: String });
```

Example:

```ts
import { createClient, keyed } from "eventradio";
import { testSource } from "eventradio/testing";

const prices = testSource({ quote: keyed(Number) });
const live = createClient({ prices: prices.source });
live.events.prices.quote("NOVA").on(console.log);
prices.at(0).open();
prices.raw("quote", ["NOVA"], 13);
live.end();
```

## `eventradio/testing/contract`

### `checkAdapter`

Get independent cases for any test runner. Each run creates a clock and calls the factory once. Await the run to catch a failed check. Use a peer for a network adapter. The checks require one credential read per owned attempt, even for a public feed. Count calls to a test provider. An owned adapter with no such lookup cannot pass all the checks. A borrowed adapter must not read credentials or close the connection.

```ts
declare function checkAdapter(make: (clock: FakeClock, limits: Limits) => Harness): readonly {
  /** Register this name with the test runner. */
  readonly name: string;
  /** Run the case and reject with the rule that failed. */
  readonly run: () => Promise<void>;
}[];
```

Example:

```ts
import { local } from "eventradio/local";
import { checkAdapter } from "eventradio/testing/contract";

const cases = checkAdapter((_clock, limits) => {
  const bus = local({ sample: Number }, limits);
  return {
    source: bus.source,
    open() {},
    send: (n) => bus.emit("sample", n),
    overflow: () => bus.emit("sample", 1, limits.bytes + 1),
  };
});
for (const item of cases) await item.run();
```

Example:

```ts
import { source, type Sink, type Attempt, type Adapter } from "eventradio";
import { checkAdapter } from "eventradio/testing/contract";

const cases = checkAdapter((_clock, limits) => {
  let attempt: Attempt, receive: Sink["receive"];
  const peer = {
    starts: 0,
    active: 0,
    credentials: 0,
    closes: 0,
    down: () => attempt.fail("retry"),
    refuse: () => attempt.fail("refused"),
    capture() {
      const saved = receive;
      return () => saved(99);
    },
  };
  function readCredentials() {
    peer.credentials++;
    return "test";
  }
  const adapter: Adapter = {
    owner: "owned",
    create: () => (next) => ({
      start() {
        attempt = next;
        peer.starts++;
        if (readCredentials()) peer.active++;
      },
      stop() {
        peer.active--;
        peer.closes++;
      },
    }),
  };
  return {
    source: source(adapter, { sample: Number }, { limits }),
    peer,
    open() {
      attempt.ready((sink) => {
        receive = sink.receive;
        sink.joined();
        return () => {};
      });
    },
    send: (n) => receive(n),
    overflow: () => receive(1, limits.bytes + 1),
  };
});
for (const item of cases) await item.run();
```

### `Harness`

Drive a numeric sample through the real adapter. Each action should finish only after the source has processed it. Omit the peer only for a local producer with no connection.

```ts
type Action = () => void | Promise<void>;

interface Harness {
  /** Return a fresh source with the supplied limits and a positive keepMs. */
  readonly source: Source<{
    readonly sample: Decoder<number>;
  }>;
  /** Complete the current opening, or do nothing for an always ready input. */
  readonly open: Action;
  /** Deliver one sample through the current connection. */
  readonly send: (value: number) => void | Promise<void>;
  /** Send one input larger than the supplied byte limit. */
  readonly overflow: Action;
  /** Expose the other end of the connection, not the client's status. */
  readonly peer?: {
    /** Drop the current connection. A borrowed owner must wait for open to reconnect. */
    readonly down: Action;
    /** Reject an opening before it becomes ready. */
    readonly refuse: Action;
    /** Save a callback that sends a sample on this connection even after detachment. */
    readonly capture: () => Action;
    /** Count connection attempts or attachments since the fixture was made. */
    readonly starts: number;
    /** Count connections or attachments that have not been fully cleaned up. */
    readonly active: number;
    /** Count exactly one credential read per owned attempt and none for a borrowed link. */
    readonly credentials: number;
    /** Count connections closed by the adapter, not by the server. */
    readonly closes: number;
  };
}
```

Example:

```ts
import { type Harness } from "eventradio/testing/contract";

const sendOne = async (fixture: Harness) => {
  await fixture.open();
  await fixture.send(1);
};
```

## `eventradio/trace`

### `createRecorder`

Keep a bounded history of decisions, without payloads, keys or error messages. The recorder retains source and event names. Use public names for both.

```ts
declare function createRecorder(options?: {
  /** Use the client's clock to follow simulated time. */
  readonly clock?: Clock;
  /** Keep up to 512 rows, 32768 bytes at 40 bytes per slot and 60000 milliseconds by default. */
  readonly limits?: Partial<Limits>;
}): Recorder;
```

Example:

```ts
import { createClient } from "eventradio";
import { createRecorder } from "eventradio/trace";

const recorder = createRecorder();
const client = createClient({}, { trace: recorder.trace });
client.end();
const report = recorder.read();
```

### `Row`

One decision with its place and time in the recording.

```ts
interface Row extends TraceEntry {
  /** Decisions are numbered from one, even when older rows are gone. */
  readonly n: number;
  /** This is elapsed time in milliseconds since the recorder started. */
  readonly ms: number;
}
```

Example:

```ts
import { type Row } from "eventradio/trace";

const time = (row: Row) => row.ms;
```

### `Report`

A read returns an immutable copy of the history still available.

```ts
interface Report {
  /** This identifies the report format. */
  readonly version: 1;
  /** This counts all rows removed by the size and age limits. */
  readonly evicted: number;
  /** The oldest retained decision comes first. */
  readonly rows: readonly Row[];
}
```

Example:

```ts
import { type Report } from "eventradio/trace";

const retained = (report: Report) => report.rows.length;
```

### `Recorder`

Keep one recorder per session. Reading it never subscribes to an event.

```ts
interface Recorder {
  /** Pass this hook to the client when you create it. */
  readonly trace: Trace;
  /** Read the retained decisions without clearing them. */
  readonly read: () => Report;
}
```

Example:

```ts
import { createRecorder, type Recorder } from "eventradio/trace";

const recorder: Recorder = createRecorder();
```

## `eventradio/vue`

### `useEvent` (vue)

Listen for each new event after the component mounts. Call this in setup(), or call it in scope.run() to listen until that scope stops. A cached component stops listening when KeepAlive deactivates it and listens again on activation. Pass a channel, a ref or a getter. An absent channel stops the listener.

```ts
type Input<H> = vue.MaybeRefOrGetter<H | null | undefined>;

declare function useEvent<T, S>(channel: Input<Channel<T, S>>, handle: (event: T) => void): void;
```

Example:

```ts
import { type Channel } from "eventradio";
import { useEvent } from "eventradio/vue";

function useLog(price: Channel<number>) {
  useEvent(price, (n) => console.log(n.toFixed(2)));
}
```

### `useStatus` (vue)

Watch a connection or a channel without opening it. The readonly ref starts idle during server rendering and hydration. If the store is absent, the ref holds undefined.

```ts
declare function useStatus<T extends Connection | Health>(
  status: vue.MaybeRefOrGetter<Store<T>>,
): Readonly<vue.ShallowRef<T>>;
declare function useStatus<T extends Connection | Health>(
  status: Input<Store<T>>,
): Readonly<vue.ShallowRef<T | undefined>>;
```

Example:

```ts
import { type Channel } from "eventradio";
import { useStatus } from "eventradio/vue";

function useHealth(price: Channel<number>) {
  return useStatus(price.status);
}
```

### `useValue` (vue)

Read the latest value in a readonly shallow ref. Pass a channel, a ref or a getter. The value is undefined until the channel publishes a value, while the channel is absent and during server rendering and hydration. A selector receives undefined in those cases and can return a fallback. It can also read reactive state. Sampling slows only this reader. A sampled value can be older than the channel status.

```ts
type ValueOptions = {
  /** Show the newest value at most once per interval, in milliseconds. */
  readonly everyMs?: number;
};

declare function useValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
): Readonly<vue.ShallowRef<R>>;
declare function useValue<T, S>(
  channel: Input<Channel<T, S>>,
  options: ValueOptions & {
    readonly call?: never;
  },
): Readonly<vue.ShallowRef<S | undefined>>;
declare function useValue<T, S>(
  channel: Input<Channel<T, S>>,
): Readonly<vue.ShallowRef<S | undefined>>;
declare function useValue<T, S, R>(
  channel: Input<Channel<T, S>>,
  select: (state: S | undefined) => R,
  options?: ValueOptions,
): Readonly<vue.ShallowRef<R>>;
```

Example:

```ts
import { type Channel } from "eventradio";
import { useValue } from "eventradio/vue";

function useLast(price: Channel<number>) {
  return useValue(price);
}
```

Example:

```ts
import { type Channel } from "eventradio";
import { useValue } from "eventradio/vue";

function useLabel(price: Channel<number>) {
  return useValue(price, (n) => n?.toFixed(2) ?? "?", { everyMs: 100 });
}
```

Example:

```ts
import { type Channel } from "eventradio";
import { useValue } from "eventradio/vue";

const useSample = (channel: Channel<number>) => useValue(channel, { everyMs: 200 });
```

## `eventradio/websocket`

### `channels`

Join and leave by name. For example, answer `{"join":"quote","key":"NOVA","id":7}` with `{"type":"joined","id":7}` or `{"type":"denied","id":7}`. Control frames have no data. On frames with data, `type` can name the event when `event` is absent, except for `ready`, `joined` and `denied`.

```ts
declare const channels: Protocol<Frame>;
```

Example:

```ts
import { keyed } from "eventradio";
import { channels, webSocket } from "eventradio/websocket";

const market = webSocket(
  "wss://example.org/feed",
  { quote: keyed(Number) },
  { protocol: channels },
);
```

### `webSocket`

Open one socket when the first listener subscribes. By default each JSON message has an `event`, an optional `key` and `data` for the decoder. On frames with data, `type` can name the event if `event` is absent, except for `ready`. Supply a protocol for other formats. Relative addresses use the page base and its matching WebSocket scheme. Without a page base, use an absolute address.

```ts
declare function webSocket<const E extends InputEvents>(
  endpoint:
    | string
    | ((
        request: CredentialRequest,
      ) => SocketPlan | "refused" | PromiseLike<SocketPlan | "refused">),
  events: Checked<E>,
  options?: SocketOptions,
): Source<E>;
```

Example:

```ts
import { webSocket } from "eventradio/websocket";

const market = webSocket("wss://example.org/market", { trade: Number });
```

### `Packet`

Return data for one channel or an answer from the server. An answer by name applies to the newest join for that name and key. For ordered channels, always use the join id.

```ts
type Packet =
  | {
      /** Only control packets have a type. */
      readonly type?: never;
      /** Use the event name from the source. */
      readonly event: string;
      /** Include the key only for a keyed event. */
      readonly key?: string;
      /** The channel's decoder checks this value. */
      readonly data: unknown;
    }
  | ({
      /** Send data in a separate event packet. */
      readonly data?: never;
    } & (
      | {
          /** Confirm or refuse just this subscription. */
          readonly type: "joined" | "denied";
          /** Echo the id that came with the join. */
          readonly id: number;
        }
      | {
          /** Answer the most recent join by name when the server cannot echo an id. */
          readonly type: "joined" | "denied";
          /** Name the event that was requested. */
          readonly event: string;
          /** Match the key from the request. */
          readonly key?: string;
        }
      | {
          /** Allow subscriptions to start or answer a heartbeat. */
          readonly type: "ready" | "pong";
        }
      | {
          /** End this connection. */
          readonly type: "fail";
          /** Choose how the client should reconnect. */
          readonly how: Decision;
        }
    ));
```

Example:

```ts
import { type Packet } from "eventradio/websocket";

const answer: Packet = { type: "joined", id: 7 };
const price: Packet = { event: "quote", key: "NOVA", data: 24 };
```

### `Protocol`

Describe the messages a server sends and understands. A frame may carry several packets.

```ts
interface Protocol<F = string | ArrayBuffer> {
  /** Check a frame once. Return packets in order or nothing to ignore it. Limit any expansion
   * yourself. Early input counts once per frame in bytes and once per packet in items. */
  readonly read: (frame: F) => Packet | readonly Packet[] | undefined;
  /** Send these frames on opening, before asking for channels. */
  readonly hello?: () => readonly F[];
  /** Hold early events until ready. A route without confirmations can receive a snapshot
   * before its join is sent. Other routes require the join answer first. */
  readonly waitForReady?: boolean;
  /** Ask for one channel. Return nothing if the server sends it without being asked. */
  readonly join?: (route: Route) => F | undefined;
  /** Give a joined channel back. Without a leave message, only an owned link reconnects.
   * On a borrowed link, the owner must manage any remaining server subscriptions. */
  readonly leave?: (route: Route) => F | undefined;
  /** Wait for a joined or denied packet instead of accepting a join when it is sent. */
  readonly confirms?: boolean;
  /** Check the connection at regular intervals. Set answerTimeoutMs on the source. */
  readonly heartbeat?: {
    /** Send a heartbeat this often in milliseconds. */
    readonly everyMs: number;
    /** Send the first heartbeat after early input and join requests, without waiting
     * for join answers. By default the first send waits one period. */
    readonly immediate?: boolean;
    /** Make a fresh message for each heartbeat. */
    readonly frame: () => F;
    /** Require a pong or a transport acknowledgement. Otherwise any incoming message counts. */
    readonly confirms?: boolean;
  };
}
```

Example:

```ts
import { type Protocol } from "eventradio/websocket";

const lines: Protocol = {
  waitForReady: true,
  read: (frame) => (frame === "start" ? { type: "ready" } : { event: "line", data: frame }),
};
```

### `Frame`

Read text and binary messages in the order the server sends them.

```ts
type Frame = string | ArrayBuffer;
```

Example:

```ts
import { type Frame } from "eventradio/websocket";

const heartbeat: Frame = "ping";
```

### `Wire`

Supply a socket of your own if the platform has no WebSocket.

```ts
type Listen = {
  (name: "open", listener: Stop): void;
  (name: "error", listener: Stop): void;
  (name: "message", listener: (event: { readonly data?: unknown }) => void): void;
  (name: "close", listener: (event: { readonly code?: number | undefined }) => void): void;
};

interface Wire {
  /** Use the WebSocket states from 0 for connecting to 3 for closed. */
  readonly readyState: number;
  /** Report queued bytes if available. Without this count only individual writes are bounded. */
  readonly bufferedAmount?: number | undefined;
  /** The client asks for array buffers so a binary message cannot fall behind a text message. */
  binaryType?: string | undefined;
  /** Listen for open, message, error and close. */
  readonly addEventListener: Listen;
  /** Remove the exact listener that was added. */
  readonly removeEventListener: Listen;
  /** Send a frame on the open socket. */
  readonly send: (frame: Frame) => void;
  /** Stop the connection, even if it is still opening. */
  readonly close: Stop;
}
```

Example:

```ts
import { type Wire } from "eventradio/websocket";

const make = (url: string): Wire => new WebSocket(url);
```

### `SocketPlan`

Return a fresh address and credentials for each connection.

```ts
interface SocketPlan {
  /** Open this address. Do not put long-lived credentials in the URL. */
  readonly url: string;
  /** Offer these subprotocols to the server. */
  readonly protocols?: readonly string[];
  /** Send this before hello. By default the client waits for a ready packet. With either
   * built-in protocol, answer with `{"type":"ready"}`. */
  readonly login?: Frame;
}
```

Example:

```ts
import { type SocketPlan } from "eventradio/websocket";

const plan: SocketPlan = { url: "wss://example.org/feed", protocols: ["prices"] };
```

### `SocketOptions`

Match the server's messages and decide what to do on close.

```ts
interface SocketOptions extends Policy {
  /** By default the server sends JSON events and the client sends nothing. */
  readonly protocol?: Protocol<Frame>;
  /** Replace the built-in WebSocket constructor. Return a new socket on every call. */
  readonly make?: (url: string, protocols?: string[]) => Wire;
  /** Send a probe after silenceMs. Any incoming message answers it. */
  readonly ping?: () => Frame;
  /** Classify a close code. A missing code or 1006 always leads to a retry. */
  readonly close?: (code: number) => Decision;
}
```

Example:

```ts
import { type SocketOptions } from "eventradio/websocket";

const options: SocketOptions = { close: (code) => (code === 4403 ? "refused" : "retry") };
```

## `eventradio/worker`

### `fromWorker`

Start a fresh dedicated worker on demand for each connection attempt. Match the source key in createClient to the key in serveWorker. See the [worker recipe](recipes.md#running-a-source-in-a-worker) for both files and how to serve them.

The page owns subscriptions and listeners and retries owned attempts. A borrowed adapter keeps its owner's connection policy and reconnects in the same worker. By default the worker sends raw input that must support structured cloning. With worker decoding, cloning must preserve the decoder's output instead. Whole ArrayBuffers and full views transfer ownership. Do not reuse transferred buffers.

The worker parses frames and sends samples and control replies in order. The page acknowledges delivery. Even when the server is quiet, the worker must answer within answerTimeoutMs. Keep any state needed across attempts in the page.

```ts
declare function fromWorker<const E extends Events>(
  open: () => Worker,
  events: Checked<E>,
  options?: WorkerOptions,
): Source<E>;
```

Example:

```ts
import { fromWorker } from "eventradio/worker";

const market = fromWorker(() => new Worker("/market.js", { type: "module" }), { trade: Number });
```

### `serveWorker`

Install this in a dedicated worker before the first top-level await. Match each key to the corresponding key in createClient on the page. See the [worker recipe](recipes.md#running-a-source-in-a-worker). A factory can ask for the page's token during login. It gets a new promise on the next attempt. Keep projection and key functions in the page. Call the returned function to stop serving.

```ts
declare function serveWorker(
  sources: Readonly<
    Record<string, Source<Events> | ((token: () => Promise<string>) => Source<Events>)>
  >,
): Stop;
```

Example:

```ts
import { webSocket } from "eventradio/websocket";
import { serveWorker } from "eventradio/worker";

serveWorker({ market: webSocket("wss://example.org/feed", { trade: Number }) });
```

### `WorkerOptions`

Set connection policy on the page. The page's limits cover all unacknowledged input on the port, including data waiting for a decoder. A custom clock must use wall milliseconds.

```ts
interface WorkerOptions extends Policy {
  /** Decode in the page by default and send raw inputs that support structured cloning.
   * To decode in the worker, give both files the same event definitions and return values
   * that structured cloning preserves.
   * When sharing a connection across tabs, each page checks the raw input instead. */
  readonly decode?: "page" | "worker";
  /** Supply one token on request for this attempt. Use signal to cancel the lookup and get
   * a fresh credential when refresh is true. The worker never receives this function. */
  readonly token?: (request: CredentialRequest) => string | PromiseLike<string>;
}
```

Example:

```ts
import { type WorkerOptions } from "eventradio/worker";

const options: WorkerOptions = { decode: "worker", connectTimeoutMs: 5000 };
```
