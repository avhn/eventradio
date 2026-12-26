# API reference

These are the exports of each entry point. The descriptions come from the comments your editor shows. Each example includes its imports and is checked separately.

- `eventradio`: [`createClient`](#createclient), [`source`](#source), [`keyed`](#keyed), [`latest`](#latest), [`sampled`](#sampled), [`Stop`](#stop), [`Clock`](#clock), [`Limits`](#limits), [`Scope`](#scope), [`Session`](#session), [`Store`](#store), [`Connection`](#connection), [`Health`](#health), [`Channel`](#channel), [`Decoder`](#decoder), [`Safe`](#safe), [`Valid`](#valid), [`Projection`](#projection), [`Rule`](#rule), [`Keyed`](#keyed-type), [`Events`](#events), [`Checked`](#checked), [`Payload`](#payload), [`Source`](#source-type), [`Policy`](#policy), [`Problem`](#problem), [`Lifecycle`](#lifecycle), [`Options`](#options), [`Client`](#client), [`Route`](#route), [`Sink`](#sink), [`Online`](#online), [`Decision`](#decision), [`Failure`](#failure), [`Attempt`](#attempt), [`Link`](#link), [`Adapter`](#adapter)
- `eventradio/local`: [`local`](#local)
- `eventradio/poll`: [`poll`](#poll), [`PollRequest`](#pollrequest), [`Answer`](#answer), [`PollOptions`](#polloptions)
- `eventradio/push`: [`serviceWorker`](#serviceworker), [`push`](#push), [`Hint`](#hint)
- `eventradio/push/worker`: [`handlePush`](#handlepush), [`forwardPush`](#forwardpush), [`PushInput`](#pushinput), [`PushClients`](#pushclients)
- `eventradio/query`: [`refetch`](#refetch), [`QueryKey`](#querykey), [`QueryClient`](#queryclient)
- `eventradio/react`: [`useEvent`](#useevent), [`useStatus`](#usestatus), [`useValue`](#usevalue)
- `eventradio/resume`: [`page`](#page), [`native`](#native), [`NativeState`](#nativestate)
- `eventradio/socket-io`: [`socketIO`](#socketio), [`SocketFrame`](#socketframe), [`SocketProtocol`](#socketprotocol), [`Socket`](#socket), [`SocketIOOptions`](#socketiooptions)
- `eventradio/sse`: [`sse`](#sse), [`StreamFetch`](#streamfetch), [`StreamPlan`](#streamplan), [`StreamOptions`](#streamoptions)
- `eventradio/store`: [`fromStore`](#fromstore)
- `eventradio/testing`: [`fakeClock`](#fakeclock), [`testSource`](#testsource), [`FakeClock`](#fakeclock-type), [`Peer`](#peer), [`TestSource`](#testsource-type)
- `eventradio/testing/contract`: [`checkAdapter`](#checkadapter), [`Harness`](#harness)
- `eventradio/websocket`: [`channels`](#channels), [`webSocket`](#websocket), [`Packet`](#packet), [`Protocol`](#protocol), [`Frame`](#frame), [`Wire`](#wire), [`SocketPlan`](#socketplan), [`SocketOptions`](#socketoptions)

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

Give each key its own subscription. Without a key function, pass one string.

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

Use this when each event replaces the entire value. A failed check marks it stale.

```ts
declare function latest<T>(
  decode: Decoder<T> & Valid<T>,
  current?: (value: Payload<Decoder<T>>) => boolean,
): Projection<Payload<Decoder<T>>, Payload<Decoder<T>>>;
```

Example:

```ts
import { latest } from "eventradio";

const temperature = latest(Number, (n) => Number.isFinite(n));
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
  /** A planned replacement shows as rebuilding, not as an outage. */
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

Check one input synchronously and return a value. Throw on invalid input.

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
  /** By default each queue allows 256 items, 256 KiB and 5000 milliseconds. */
  readonly limits?: Limits;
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
  /** On a network return, skip the current local wait without lifting a pause or a server limit. */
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

### `Options`

Configure time, lifecycle and error reporting for a session.

```ts
interface Options {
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

## `eventradio/local`

### `local`

Make a local input for one session. Attach its source to the client before sending events.

```ts
declare function local<const E extends Readonly<Record<string, InputRule>>>(
  events: Checked<E>,
  limits?: Limits,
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

Return one answer after reading the response. Omit the change when nothing changed. One cursor covers the whole source. Changes for unsubscribed names can be skipped. The cursor advances after the subscribed channels accept their inputs, without waiting for listeners to finish. A decoder failure or a pause midway keeps the old cursor. Accept valid repeats on retry. Check operation ids in the listener before applying side effects. See [Polling](architecture.md#polling).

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
  /** Pass the Retry-After header on success or failure. It sets a minimum wait. */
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
       * only an accepted response with change can set or clear the ETag. A 304 ignores change. */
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
    readonly limits?: Limits;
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

Listen for each new event without rendering the component again. You can write the handler inline. It sees the latest committed props and state, without subscribing again.

```ts
declare function useEvent<T, S>(channel: Channel<T, S>, handle: (event: T) => void): void;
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

Watch a connection or a channel without opening it. The server and the first render during hydration show an idle connection or an idle channel with unknown freshness.

```ts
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

Subscribe to the latest value. The value is undefined before the first event, on the server and during the first render of hydration.

Pass a selector to read just the part you need. React compares results with `Object.is`, so return a primitive or an object that keeps its identity. Sampling slows only this reader, not event handlers. Freshness describes the newest value of the channel, and a sampled value can be older. Do not call it current.

```ts
declare function useValue<T, S>(channel: Channel<T, S>): S | undefined;
declare function useValue<T, S, R>(
  channel: Channel<T, S>,
  select: (state: S | undefined) => R,
  options?: {
    /** Space display updates by this many milliseconds while sampling continues.
     * Resuming can show a pending value immediately. */
    readonly everyMs?: number;
  },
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

## `eventradio/socket-io`

### `socketIO`

Listen on one Socket.IO namespace. A socket stays under its owner's control. Keep using it to send messages with acknowledgements. If the server asks for an acknowledgement, answer it with your own listener on the socket. eventradio reads the event and never calls the callback. Use a separate socket for each login. Leave Socket.IO packet retries off unless the server acknowledges every control frame, including joins. An unanswered frame can block later app messages in the same queue. Packet retries are separate from Manager reconnection.

A factory gives eventradio ownership. Return a fresh socket with a dedicated Manager on each attempt. Set forceNew to true and autoConnect to false so listeners are installed before login. The adapter disables Manager reconnection and retries even after an io server disconnect.

```ts
declare function socketIO<const E extends InputEvents>(
  endpoint:
    | Socket
    | ((request: {
        /** Stop looking up credentials when the attempt ends. */
        readonly signal: AbortSignal;
        /** Refresh the credentials before making this socket. */
        readonly refresh: boolean;
      }) => Socket | "refused" | PromiseLike<Socket | "refused">),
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

### `SocketIOOptions`

Describe one namespace and how it signals a refusal.

```ts
interface SocketIOOptions extends Policy {
  /** Read the first argument as data by default. Supply a protocol to use other arguments,
   * route by key or send control frames. Set heartbeat.confirms to require an acknowledgement or pong. */
  readonly protocol?: SocketProtocol;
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

## `eventradio/sse`

### `sse`

Share one server-sent event stream across names. Unnamed events go to `message`. Decoders receive text, not parsed JSON. Return a new plan on each attempt to rotate a token. The client retries network failures, unexpected responses and end of stream unless refused. It respects Retry-After and treats `retry:` as a minimum delay capped at five minutes. A shared Last-Event-ID helps the server resume but does not prove that no events were missed.

```ts
declare function sse<const E extends Readonly<Record<string, InputRule>>>(
  endpoint:
    | string
    | ((
        request: Pick<Attempt, "signal" | "refresh">,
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
    /** Never serve the stream from a cache. */
    readonly cache: "no-store";
  },
) => Promise<{
  /** Return the HTTP status after redirects. */
  readonly status: number;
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
  /** Use an absolute HTTP or HTTPS address without a username or password. */
  readonly url: string;
  /** Add request headers. The client sets Accept and Last-Event-ID itself. */
  readonly headers?: Readonly<Record<string, string>>;
  /** Send cookies only to the same origin by default. */
  readonly credentials?: "same-origin" | "include" | "omit";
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
  /** Decide which HTTP failures to retry. A 204 always stops. A rejected ID is cleared on 431. */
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

## `eventradio/websocket`

### `channels`

Join and leave by name. For example, answer `{"join":"quote","key":"NOVA","id":7}` with `{"type":"joined","id":7}` or `{"type":"denied","id":7}`. Send data as usual.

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

Open one socket when the first listener subscribes. By default each JSON message has an event name, an optional key and data for the decoder. Supply a protocol for other formats.

```ts
declare function webSocket<const E extends InputEvents>(
  endpoint:
    | string
    | ((request: {
        /** Stop looking up credentials when this attempt ends. */
        readonly signal: AbortSignal;
        /** Refresh the credential before opening this connection. */
        readonly refresh: boolean;
      }) => SocketPlan | "refused" | PromiseLike<SocketPlan | "refused">),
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
