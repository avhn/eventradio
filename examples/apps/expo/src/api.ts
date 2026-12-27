import { object } from "./wire";

export interface Account {
  readonly id: string;
  readonly name: string;
}

/** What a sign-in leaves on the device. The access token is not part of it. */
export interface Credentials {
  readonly account: Account;
  /** Opaque and new for every sign-in. Push hints for another sign-in are ignored. */
  readonly audience: string;
  readonly refresh: string;
}

/** A failure whose message can be shown to the user. */
export class Rejected extends Error {}

export async function signIn(server: string, name: string, password: string) {
  const response = await fetch(`${server}/login`, {
    method: "POST",
    body: JSON.stringify({ name, password }),
  });
  if (response.status === 401) throw new Rejected("The name or password is not right.");
  if (!response.ok) throw new Error("Sign-in failed.");
  const body: unknown = await response.json();
  if (
    !object(body) ||
    !object(body.account) ||
    typeof body.account.id !== "string" ||
    typeof body.account.name !== "string" ||
    typeof body.audience !== "string" ||
    typeof body.refresh !== "string" ||
    typeof body.access !== "string"
  )
    throw new Error("Sign-in returned an unexpected answer.");
  const credentials: Credentials = {
    account: { id: body.account.id, name: body.account.name },
    audience: body.audience,
    refresh: body.refresh,
  };
  return { credentials, access: body.access };
}

/** Requests for one sign-in. When it ends, its pending requests end with it. */
export function createApi(options: {
  readonly server: string;
  readonly refresh: string;
  readonly access?: string | undefined;
  readonly signal: AbortSignal;
  /** The server no longer accepts this sign-in. */
  readonly expired: () => void;
}) {
  const { server, refresh, signal, expired } = options;
  let current = options.access;
  let pending: Promise<string | null> | undefined;

  async function renew() {
    const response = await fetch(`${server}/refresh`, {
      method: "POST",
      body: JSON.stringify({ refresh }),
      signal,
    });
    if (response.status === 401) {
      expired();
      return null;
    }
    const body: unknown = response.ok ? await response.json() : undefined;
    if (!object(body) || typeof body.access !== "string") throw new Error("Refresh failed.");
    return (current = body.access);
  }

  /** Give the current token. Pass the one the server rejected to get a new one. Everybody who
   * asks at the same time shares one request. Null means that the user has to sign in again. */
  function access(stale?: string): Promise<string | null> {
    if (current && current !== stale) return Promise.resolve(current);
    pending ??= renew().finally(() => (pending = undefined));
    return pending;
  }

  async function request(path: string, init: RequestInit = {}): Promise<Response> {
    const send = async (stale?: string) => {
      const bearer = await access(stale);
      if (bearer === null) throw new Rejected("Sign in again.");
      const response = await fetch(server + path, {
        signal,
        ...init,
        headers: { authorization: `Bearer ${bearer}` },
      });
      return { response, bearer };
    };
    const first = await send();
    return first.response.status === 401 ? (await send(first.bearer)).response : first.response;
  }

  async function json(path: string, init?: RequestInit): Promise<unknown> {
    const response = await request(path, init);
    if (!response.ok) throw new Error(`The server answered ${response.status}.`);
    return response.status === 204 ? undefined : response.json();
  }

  return {
    server,
    access,
    request,
    json,
    /** End the sign-in on the server as well. */
    async signOut() {
      current = undefined;
      await fetch(`${server}/logout`, { method: "POST", body: JSON.stringify({ refresh }) });
    },
  };
}

export type Api = ReturnType<typeof createApi>;
