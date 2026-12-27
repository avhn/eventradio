// An app can wrap a source or share a login lookup with the public names alone.
import type { Channel, Checked, CredentialRequest, Events, Rule, Source } from "eventradio";
import { createClient, keyed, latest } from "eventradio";
import { graphql } from "eventradio/graphql";
import { signalR } from "eventradio/signalr";
import { socketIO, type Socket } from "eventradio/socket-io";
import { sse } from "eventradio/sse";
import { tabs } from "eventradio/tabs";
import { webSocket } from "eventradio/websocket";
import { fromWorker } from "eventradio/worker";

declare function readToken(request: CredentialRequest): Promise<string>;
declare const socket: Socket;
const url = "wss://example.org/feed";
const count = { count: Number };

webSocket(url, count);
webSocket(async (request) => ({ url, login: await readToken(request) }), count);
sse(async (request) => ({ url, headers: { authorization: await readToken(request) } }), count);
socketIO(async (request) => ((await readToken(request)) ? socket : "refused"), count);
graphql(url, {}, { connectionParams: async (request) => ({ token: await readToken(request) }) });
signalR(url, count, { accessToken: readToken });
fromWorker(() => new Worker("feed.js"), count, { token: readToken });

export function company<const E extends Events>(name: string, events: Checked<E>): Source<E> {
  return tabs(webSocket<E>(url, events), { name });
}
export function news<const E extends Readonly<Record<string, Rule>>>(events: Checked<E>) {
  return sse<E>(url, events);
}
const live = createClient({
  desk: company("desk", { quote: keyed(latest(Number)) }),
  news: news({ line: String }),
});
live.events.desk.quote("NOVA") satisfies Channel<number>;
live.events.news.line satisfies Channel<string>;
// @ts-expect-error A wrapper keeps the check for asynchronous decoders.
company("desk", { quote: () => Promise.resolve(1) });
