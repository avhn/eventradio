import { thenable } from "./list.js";
import { protocol, type Packet } from "./protocol.js";
import { keyed, source } from "./rules.js";
import { badInterval, object, socketLink } from "./socket-link.js";
import { entries } from "./source.js";
import { positive, size } from "./time.js";
import type {
  Attempt,
  CredentialRequest,
  Checked,
  Decision,
  Decoder,
  Keyed,
  Payload,
  Rule,
  Safe,
  Source,
  Valid,
} from "./types.js";
import type { Frame, SocketOptions } from "./websocket.js";

type Fields = Readonly<Record<string, unknown>>;
type Document = {
  /** This is a GraphQL document node. */
  readonly kind: "Document";
};
// Generated documents carry this type witness even when the AST has no source location.
type Data<Q> = Q extends { readonly __apiType?: (variables: never) => infer T } ? Safe<T> : unknown;
type Variables<Q> = Q extends { readonly __apiType?: (variables: infer V) => unknown }
  ? V & object
  : Fields;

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

/** Use one subscription operation per document. A variables function gives it a string key.
 * For a generated TypedDocumentNode, pass `print` from `graphql`. This works even when the
 * node has no source location. The document gives the types, not a runtime check.
 * Pass a decoder to validate or transform the data, or `latest` for a complete replacement.
 * @example
 * const ticks = subscription("subscription { ticks }", { decode: raw => raw });
 * @example
 * const room = subscription("subscription ($id: ID!) { room(id: $id) }", {
 *   variables: id => ({ id }), decode: raw => raw,
 * });
 */
export function subscription<Q extends Document>(
  document: Q,
  options: Settings<NoInfer<Q>> & Inputs<Variables<NoInfer<Q>>, "keyed">,
): Subscription<Keyed<[string], Decoder<Data<Q>>>>;
export function subscription<Q extends Document>(
  document: Q,
  options: Settings<NoInfer<Q>> & Inputs<Variables<NoInfer<Q>>, "fixed">,
): Subscription<Decoder<Data<Q>>>;
export function subscription<Q extends string | Document, R extends Rule>(
  document: Q,
  options: Settings<NoInfer<Q>, R> & Inputs<Variables<NoInfer<Q>>, "keyed">,
): Subscription<Keyed<[string], R>>;
export function subscription<Q extends string | Document, R extends Rule>(
  document: Q,
  options: Settings<NoInfer<Q>, R> & Inputs<Variables<NoInfer<Q>>, "fixed">,
): Subscription<R>;
export function subscription<Q extends string | Document>(
  document: Q,
  {
    print,
    decode = (raw) => raw,
    variables,
  }: {
    readonly print?: (doc: Q) => string;
    readonly decode?: Rule;
    readonly variables?: (key: string) => object;
  },
) {
  const query = typeof document === "string" ? document : print!(document);
  return variables ? { query, variables, rule: keyed(decode) } : { query, rule: decode };
}

/** Authenticate each socket and choose how to handle a server close. The default follows
 * graphql-ws fatal codes and also stops on 4403 (forbidden). Override 4403 only if your
 * server uses it for token expiry. Return `refused` when access cannot be renewed.
 * @example
 * declare function token(refresh: boolean): Promise<string>;
 * const options: GraphQLOptions = {
 *   connectionParams: async ({ refresh }) => ({ token: await token(refresh) }),
 *   close: code => code === 4403 ? "refresh" : undefined,
 *   heartbeatMs: 15000,
 * };
 */
export interface GraphQLOptions extends Omit<SocketOptions, "protocol" | "ping" | "close"> {
  /** Provide the connection_init payload on each attempt. Return "refused" to stop. */
  readonly connectionParams?: (
    request: CredentialRequest,
  ) => Fields | "refused" | PromiseLike<Fields | "refused">;
  /** Return nothing to keep the default for this code. A missing code or 1006 always retries. */
  readonly close?: (code: number) => Decision | undefined;
  /** Send a ping this often and require a pong within answerTimeoutMs. */
  readonly heartbeatMs?: number;
}

function close(code: number) {
  return [4004, 4005, 4400, 4401, 4403, 4406, 4409, 4429, 4500].includes(code) ||
    (code >= 1000 && code < 2000 && ![1000, 1001, 1005, 1006, 1012, 1013, 1014].includes(code))
    ? "refused"
    : "retry";
}

function location(value: unknown) {
  return (
    object(value) &&
    typeof value.line === "number" &&
    positive(value.line) &&
    typeof value.column === "number" &&
    positive(value.column)
  );
}
function segment(value: unknown) {
  return typeof value === "string" || value === 0 || (typeof value === "number" && positive(value));
}
function formattedError(value: unknown) {
  if (!object(value)) return false;
  const { message, path, locations, extensions } = value;
  return (
    typeof message === "string" &&
    (path === undefined || (Array.isArray(path) && path.every(segment))) &&
    (locations === undefined || (Array.isArray(locations) && locations.every(location))) &&
    (extensions === undefined || object(extensions))
  );
}
function errors(value: unknown) {
  return Array.isArray(value) && value.length > 0 && value.every(formattedError);
}
function invalid(): never {
  throw new TypeError("Check the graphql-transport-ws message format.");
}

type Operations = Readonly<
  Record<string, Subscription<Rule> | Subscription<Keyed<[string], Rule>>>
>;
type Rules<E extends Operations> = { readonly [K in keyof E]: E[K]["rule"] };

function subscriptions(
  attempt: Attempt,
  events: Operations,
  options: GraphQLOptions,
  write: (frame: Frame) => void,
) {
  let initialized = false,
    acknowledged = false;
  function read(frame: Frame): Packet | undefined {
    if (!initialized) return;
    const message: unknown = typeof frame === "string" && JSON.parse(frame);
    if (!object(message)) invalid();
    const { type, payload, id } = message;
    if (type === "ping" || type === "pong" || type === "connection_ack") {
      if (payload != null && !object(payload)) invalid();
      if (type === "ping") {
        session.send(JSON.stringify({ type: "pong", payload }));
        return;
      }
      if (type === "pong") return acknowledged ? { type } : undefined;
      acknowledged = true;
      return { type: "ready" };
    }
    if (!acknowledged || typeof id !== "string" || !id) invalid();
    // IDs are opaque. A spelling like "01" must not address operation "1".
    const ticket = Number(id);
    const sink = id === String(ticket) ? session.tickets.get(ticket) : undefined;
    if (type === "next") {
      if (!object(payload)) invalid();
      const { data, errors: issues, extensions } = payload;
      if (extensions !== undefined && !object(extensions)) invalid();
      if (issues !== undefined && !errors(issues)) invalid();
      if (!object(data) && !(issues && data == null)) invalid();
      if (issues) sink?.problem(issues, data, size(frame));
      else sink?.receive(data, size(frame));
      return;
    }
    if (type !== "complete" && !(type === "error" && errors(payload))) invalid();
    if (sink) {
      session.tickets.delete(ticket);
      sink.finish(type === "error" ? payload : undefined);
    }
  }
  const { heartbeatMs } = options;
  const session = protocol<Frame>(
    attempt,
    {
      read,
      ...(heartbeatMs !== undefined && {
        heartbeat: { everyMs: heartbeatMs, frame: () => '{"type":"ping"}', confirms: true },
      }),
      join({ id, event, key }) {
        const op = events[event]!;
        const variables = op.variables?.(key!);
        if (!attempt.live()) return;
        return JSON.stringify({
          type: "subscribe",
          id: String(id),
          payload: { query: op.query, variables },
        });
      },
      leave: ({ id }) => JSON.stringify({ type: "complete", id: String(id) }),
    },
    (frame) => {
      // The first write is connection_init. A custom socket can answer inside send.
      initialized = true;
      write(frame);
    },
    options.answerTimeoutMs,
  );
  return session;
}

function connect(attempt: Attempt, url: string, events: Operations, options: GraphQLOptions) {
  if (options.heartbeatMs !== undefined && !positive(options.heartbeatMs))
    return badInterval(attempt, "heartbeatMs");
  let closeCode = 1000;
  const connection: Attempt = {
    ...attempt,
    fail(reason, cause) {
      if (reason === "decode") closeCode = 4400;
      attempt.fail(reason, cause);
    },
  };
  function plan(payload: unknown) {
    if (payload === "refused" || !attempt.live()) return "refused";
    return {
      url,
      protocols: ["graphql-transport-ws"],
      login: JSON.stringify({ type: "connection_init", payload }),
    };
  }
  // A GraphQL close handler can defer to the protocol's decision.
  const wire: Pick<SocketOptions, "make"> = options;
  return socketLink(
    connection,
    (request) => {
      const params = options.connectionParams?.(request);
      return thenable(params) ? Promise.resolve(params).then(plan) : plan(params);
    },
    wire,
    (write) => subscriptions(connection, events, options, write),
    (socket) => socket.close(closeCode),
    (code) => options.close?.(code) ?? close(code),
  );
}

/** Share one graphql-transport-ws socket across subscriptions. Keep queries and mutations in
 * your query client. Use a listener to update its cache or invalidate a query when data arrives.
 * Subscriptions start after connection_ack. There is no separate acknowledgement for a join.
 * A next result with errors marks coverage stale and reports the errors to the client's
 * onError. The decoder still receives any non-null data. Use `latest` only if the decoder
 * can verify a complete value even from a partial result. An error message refuses just its
 * channel. A complete message ends that channel without retry.
 * @example
 * const feed = graphql("wss://example.org/graphql", {
 *   ticks: subscription("subscription { ticks }", { decode: raw => raw }),
 * });
 * const live = createClient({ feed });
 * const stop = live.events.feed.ticks.on(console.log);
 */
export function graphql<const E extends Operations>(
  url: string,
  events: E & { readonly [K in keyof E]: Valid<Payload<E[K]["rule"]>> },
  options: GraphQLOptions = {},
): Source<Rules<E>> {
  const rules = Object.fromEntries(entries(events).map(([name, op]) => [name, op.rule]));
  return source<Rules<E>>(
    { owner: "owned", create: () => (attempt) => connect(attempt, url, events, options) },
    rules as Checked<Rules<E>>,
    options,
  );
}
