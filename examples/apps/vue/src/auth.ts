import type { Login } from "../shared/chat.ts";

export class SignInError extends Error {}

function post(url: string, body: unknown, headers?: Record<string, string>, signal?: AbortSignal) {
  return fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...headers },
    body: JSON.stringify(body),
    signal: signal ?? null,
  });
}

export async function requestLogin(base: string, name: string, password: string): Promise<Login> {
  const response = await post(`${base}/api/login`, { name, password });
  if (response.status === 401) throw new SignInError("That name and passphrase do not match.");
  if (!response.ok) throw new SignInError("The server could not sign you in. Try again.");
  return (await response.json()) as Login;
}

export function requestLogout(base: string, login: Login) {
  return post(`${base}/api/logout`, { refresh: login.refresh });
}

/**
 * The tokens of one login. Every request uses the newest access token and only one
 * renewal runs at a time. `lost` is called once the login cannot be renewed any more.
 */
export function createAuth(
  base: string,
  login: Login,
  hooks: { readonly lost: () => void; readonly renewing: (busy: boolean) => void },
) {
  let access = login.access,
    stale = false;
  let renewal: Promise<void> | undefined;

  async function exchange() {
    hooks.renewing(true);
    try {
      const response = await post(`${base}/api/refresh`, { refresh: login.refresh });
      if (response.status === 401) {
        hooks.lost();
        throw new SignInError("Your login ended.");
      }
      if (!response.ok) throw new Error("chat.login: The renewal failed. It will be retried.");
      access = ((await response.json()) as { access: string }).access;
      stale = false;
    } finally {
      hooks.renewing(false);
    }
  }
  function renew() {
    return (renewal ??= exchange().finally(() => {
      renewal = undefined;
    }));
  }

  return {
    /** Send a request. An expired token is renewed and the request sent once more. */
    async request(path: string, body?: unknown, signal?: AbortSignal) {
      const send = () => {
        const headers = { Authorization: `Bearer ${access}` };
        return body === undefined
          ? fetch(base + path, { headers, signal: signal ?? null, cache: "no-store" })
          : post(base + path, body, headers, signal);
      };
      const response = await send();
      if (response.status !== 401) return response;
      await renew();
      return send();
    },
    /** The token for a new connection. `refused` says that the last one was not accepted. */
    async token(refused: boolean) {
      stale ||= refused;
      if (stale) await renew();
      return access;
    },
    signOut: () => requestLogout(base, login),
  };
}

export type Auth = ReturnType<typeof createAuth>;
