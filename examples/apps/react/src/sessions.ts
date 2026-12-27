import type { Login } from "../shared/model.js";

// Who is signed in, and why nobody is.
export interface SignedState {
  readonly login: Login | null;
  readonly ended: "expired" | null;
}

// What one sign-in may do. All of it stops working once that sign-in is over.
export interface Grant {
  // The current access token, or null after this sign-in ended.
  readonly access: () => string | null;
  // A new access token, or null if the server has ended the session. Throws when offline.
  readonly refresh: (signal?: AbortSignal) => Promise<string | null>;
  // Call the server as this account, renewing an expired token once.
  readonly api: (path: string, init?: RequestInit) => Promise<Response>;
}

export type Sessions = ReturnType<typeof createSessions>;

const stored = "depot-board.login";

// Keeps the sign-in of this browser. Other tabs follow through the storage event.
export function createSessions({
  base,
  storage,
  load = fetch,
}: {
  base: string;
  storage: Pick<Storage, "getItem" | "setItem" | "removeItem">;
  load?: (url: string, init?: RequestInit) => Promise<Response>;
}) {
  const listeners = new Set<() => void>();
  const read = (): SignedState => {
    const text = storage.getItem(stored);
    return text ? (JSON.parse(text) as SignedState) : { login: null, ended: null };
  };
  let state = read();

  function show(next: SignedState) {
    state = next;
    for (const notify of listeners) notify();
  }
  function save(next: SignedState) {
    if (next.login || next.ended) storage.setItem(stored, JSON.stringify(next));
    else storage.removeItem(stored);
    show(next);
  }
  const post = (path: string, body: object, signal?: AbortSignal) =>
    load(base + path, { method: "POST", body: JSON.stringify(body), ...(signal && { signal }) });
  const leave = (login: Login) =>
    void post("/api/logout", { refresh: login.refresh }).catch(() => {});

  function grant(login: Login): Grant {
    let renewing: Promise<string | null> | undefined;
    // Read from storage: another tab can have written before its storage event arrives here.
    const current = () => {
      const latest = read().login;
      return latest?.id === login.id ? latest : null;
    };

    async function renew(signal?: AbortSignal) {
      const before = current();
      if (!before) return null;
      const { refresh, access: old } = before;
      const response = await post("/api/refresh", { refresh, access: old }, signal);
      // Another tab can have signed out, switched the account or renewed the token meanwhile.
      const unchanged = current();
      if (unchanged?.access !== old) return unchanged?.access ?? null;
      if (response.status === 401) {
        save({ login: null, ended: "expired" });
        return null;
      }
      if (!response.ok) throw new Error("The session could not be renewed. Try again.");
      const { access } = (await response.json()) as { access: string };
      const latest = current();
      if (!latest) return null;
      save({ login: { ...latest, access }, ended: null });
      return access;
    }
    function refresh(signal?: AbortSignal) {
      // The socket and several requests can notice an expired token at the same time.
      renewing ??= renew(signal).finally(() => {
        renewing = undefined;
      });
      return renewing;
    }
    return {
      access: () => current()?.access ?? null,
      refresh,
      async api(path, init = {}) {
        const send = (access: string) =>
          load(base + path, { ...init, headers: { Authorization: `Bearer ${access}` } });
        const access = current()?.access;
        if (!access) throw new Error("This sign-in is over.");
        const response = await send(access);
        if (response.status !== 401) return response;
        const next = await refresh(init.signal ?? undefined);
        return next ? send(next) : response;
      },
    };
  }

  return {
    getSnapshot: () => state,
    subscribe(this: void, notify: () => void) {
      listeners.add(notify);
      return () => void listeners.delete(notify);
    },
    // Read what another tab wrote.
    sync(this: void) {
      const next = read();
      if (next.login?.id !== state.login?.id || next.login?.access !== state.login?.access)
        show(next);
    },
    grant,
    async signIn(name: string, word: string, signal?: AbortSignal) {
      const response = await post("/api/login", { name, word });
      if (!response.ok) {
        const { error } = (await response.json()) as { error?: string };
        throw new Error(error ?? "Signing in did not work. Try again.");
      }
      const login = (await response.json()) as Login;
      // Given up while on its way. The request itself runs on, so that its session can be ended.
      if (signal?.aborted) return leave(login);
      const previous = read().login;
      save({ login, ended: null });
      if (previous) leave(previous);
    },
    signOut(this: void) {
      const previous = read().login;
      save({ login: null, ended: null });
      // Signing out does not wait for the network.
      if (previous) leave(previous);
    },
  };
}
