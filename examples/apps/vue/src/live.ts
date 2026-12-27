import { createClient, keyed, type Options } from "eventradio";
import { ordered, type Recovery, type Replay } from "eventradio/ordered";
import { channels, webSocket } from "eventradio/websocket";
import {
  historyLength,
  loginExpired,
  readMessage,
  readMessages,
  readNames,
  readNumbered,
  readUnread,
  type Message,
  type Numbered,
  type Unread,
} from "../shared/chat.ts";
import type { Auth } from "./auth.ts";

/** The server answers a snapshot as { at, state }. */
function snapshotOf<S>(read: (state: unknown) => S) {
  return (raw: unknown) => {
    const reply = raw as { readonly at?: unknown; readonly state?: unknown };
    const { at, data } = readNumbered({ at: reply.at, data: reply.state }, read);
    return { at, state: data };
  };
}

const messagesSnapshot = snapshotOf(readMessages);
const namesSnapshot = snapshotOf(readNames);
const unreadSnapshot = snapshotOf(readUnread);

/** One client per login. It opens nothing until something on screen listens. */
export function createLive(base: string, auth: Auth, options: Options = {}) {
  async function history(request: Recovery, event: string, replay: boolean) {
    const query = new URLSearchParams({ event, key: request.key! });
    if (replay) {
      query.set("after", JSON.stringify(request.after));
      if (request.next) {
        query.set("head", JSON.stringify(request.head));
        query.set("next", request.next);
      }
    }
    const response = await auth.request(`/api/history?${query}`, undefined, request.signal);
    if (response.status === 403) return "refused";
    if (!response.ok) throw new Error(`chat.${event}: The history request failed.`);
    return (await response.json()) as unknown;
  }

  // Every channel is numbered. What was missed while disconnected is read from the server.
  const recovery = (event: string) => ({
    mode: "dense" as const,
    snapshot: (request: Recovery) => history(request, event, false),
    replay: (request: Recovery) => history(request, event, true) as Promise<Replay>,
    position: (change: { readonly at: Numbered<unknown>["at"] }) => change.at,
  });

  const events = {
    message: keyed(
      ordered({
        ...recovery("message"),
        decode: (raw: unknown) => readNumbered(raw, readMessage),
        readSnapshot: messagesSnapshot,
        apply: (list, change) => [...list, change.data].slice(-historyLength),
      }),
    ),
    presence: keyed(
      ordered({
        ...recovery("presence"),
        decode: (raw: unknown) => readNumbered(raw, readNames),
        readSnapshot: namesSnapshot,
        apply: (_, change) => change.data,
      }),
    ),
    inbox: keyed(
      ordered({
        ...recovery("inbox"),
        decode: (raw: unknown) => readNumbered(raw, readUnread),
        readSnapshot: unreadSnapshot,
        apply: (_, change) => change.data,
      }),
    ),
  };

  const chat = webSocket(
    async ({ refresh }) => ({
      url: `${base.replace(/^http/, "ws")}/api/live`,
      protocols: ["plot-talk", await auth.token(refresh)],
    }),
    events,
    {
      protocol: {
        ...channels,
        heartbeat: { everyMs: 10_000, frame: () => "ping", confirms: true },
        read: (frame) => (frame === "pong" ? { type: "pong" } : channels.read(frame)),
      },
      // The next attempt may be how we learn that a login ended. Keep that wait short.
      retryMaxMs: 2000,
      close: (code) => (code === loginExpired ? "refresh" : "retry"),
    },
  );
  return createClient({ chat }, options);
}

export type Live = ReturnType<typeof createLive>;
