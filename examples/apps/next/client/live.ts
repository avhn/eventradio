import { createClient, type Options, type Policy, type Problem } from "eventradio";
import { ordered, type Recovery, type Replay } from "eventradio/ordered";
import { sse } from "eventradio/sse";
import { apply, readChange, readSnapshot, type UserId } from "../lib/model";

export interface Login {
  readonly user: UserId;
  readonly token: string;
}

export type Fetch = (url: string, init: RequestInit) => Promise<Response>;

export interface InboxOptions extends Options {
  readonly origin: string;
  readonly fetch?: Fetch;
  /** The server no longer accepts this login. */
  readonly onExpired: () => void;
  readonly retry?: Pick<Policy, "retryMinMs" | "retryMaxMs">;
}

class Unavailable extends Error {}

function report({ code, message, cause }: Problem) {
  // The status explains network retries. Invalid messages and broken listeners are bugs.
  if (code === "transport" || code === "timeout" || cause instanceof Unavailable) return;
  console.error(message);
}

/** One client for one login. End it before anybody else signs in. */
export function openInbox(login: Login, options: InboxOptions) {
  const { origin, onExpired, retry, fetch: load, ...client } = options;
  const headers = { Authorization: `Bearer ${login.token}` };

  async function get(path: string, { signal }: Recovery) {
    const response = await (load ?? fetch)(origin + path, {
      headers,
      signal,
      cache: "no-store",
    }).catch((cause) => {
      throw new Unavailable("Could not reach the inbox.", { cause });
    });
    if (response.ok) return response;
    void response.body?.cancel().catch(() => {});
    // After a deploy the history is gone, and the whole inbox is read again.
    if (response.status === 410) return response;
    if (response.status === 401) onExpired();
    if (response.status >= 500 || response.status === 429)
      throw new Unavailable(`HTTP ${response.status}`);
    throw new Error(`desk.inbox: HTTP ${response.status}. Check the server and the sign-in.`);
  }

  const inbox = ordered({
    mode: "dense",
    decode: readChange,
    position: (change) => change.at,
    async snapshot(request): Promise<unknown> {
      return (await get("/api/inbox", request)).json();
    },
    readSnapshot,
    apply: (state, change) => apply(state, change.data, login.user),
    async replay(request): Promise<Replay> {
      const { after } = request;
      if (typeof after !== "object") return "expired";
      const response = await get(`/api/changes?after=${after.epoch}:${after.seq}`, request);
      if (response.status === 410) return "expired";
      return (await response.json()) as Exclude<Replay, string>;
    },
  });

  return createClient(
    {
      desk: sse(
        () => ({ url: `${origin}/api/stream`, headers }),
        { inbox },
        {
          ...retry,
          ...(load && { fetch: load }),
          // The server sends a comment every 15 seconds.
          silenceMs: 35000,
          // A refusal would erase the inbox. An expired login pauses the client instead,
          // which keeps the last messages on screen.
          classify(status) {
            if (status === 401) onExpired();
            return "retry";
          },
        },
      ),
    },
    { onError: report, ...client },
  );
}

export type Live = ReturnType<typeof openInbox>;
