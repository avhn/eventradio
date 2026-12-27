import type { UserId } from "../lib/model";
import { openInbox, type Fetch, type InboxOptions, type Live, type Login } from "./live";

export type Session =
  | { readonly phase: "out"; readonly note: string }
  | { readonly phase: "signing-in"; readonly note: string }
  | {
      /** An expired login keeps its last messages on screen until somebody signs in or out. */
      readonly phase: "in" | "expired";
      readonly login: Login;
      readonly live: Live;
      readonly renewing?: boolean;
      readonly note?: string;
    };

export const signedOut: Session = { phase: "out", note: "" };

export type SessionOptions = Omit<InboxOptions, "origin" | "onExpired"> & {
  /** The address of the server. The default is the page's own. */
  readonly origin?: string;
};

/** Who is signed in, and the client that belongs to that login. */
export function createSessions({ origin, ...options }: SessionOptions = {}) {
  let state = signedOut;
  // Every sign-in and sign-out takes a new turn. Answers for an older turn are dropped.
  let turn = 0;
  const listeners = new Set<() => void>();
  const load: Fetch = options.fetch ?? ((url, init) => fetch(url, init));
  const base = () => origin ?? window.location.origin;

  function set(next: Session) {
    state = next;
    for (const listener of listeners) listener();
  }

  function expire(of: number) {
    if (of !== turn || state.phase !== "in") return;
    const { live } = state;
    set({ ...state, phase: "expired" });
    live.pause();
  }

  function send(path: string, token: string | undefined, value: object = {}, signal?: AbortSignal) {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (token) headers["Authorization"] = `Bearer ${token}`;
    return load(base() + path, { method: "POST", headers, body: JSON.stringify(value), signal });
  }

  /** End a login that this page replaced or never used. */
  function revoke(token: string) {
    // If the server is not reached, it ends the login when its time is up.
    void send("/api/logout", token).catch(() => {});
  }

  async function signIn(user: UserId) {
    const mine = ++turn;
    const previous = state.phase === "expired" && state.login.user === user ? state : undefined;
    if (previous) {
      // Keep this person's paused workspace mounted through a slow or failed renewal.
      set({ ...previous, renewing: true, note: "Signing in." });
    } else {
      if (state.phase === "in") revoke(state.login.token);
      if (state.phase === "in" || state.phase === "expired") state.live.end();
      set({ phase: "signing-in", note: "Signing in." });
    }
    try {
      const response = await send("/api/login", undefined, { user });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const login = (await response.json()) as Login;
      if (typeof login.token !== "string" || !login.token) throw new Error("Missing login.");
      if (mine !== turn) return revoke(login.token);
      if (login.user !== user) {
        revoke(login.token);
        throw new Error("Wrong account.");
      }
      const live = openInbox(login, { ...options, origin: base(), onExpired: () => expire(mine) });
      previous?.live.end();
      set({ phase: "in", login, live });
    } catch {
      if (mine !== turn) return;
      const note = "Sign-in failed. Try again in a moment.";
      set(previous ? { ...previous, renewing: false, note } : { phase: "out", note });
    }
  }

  async function signOut() {
    if (state.phase === "out") return;
    const mine = ++turn;
    const token = state.phase === "in" ? state.login.token : undefined;
    if (state.phase !== "signing-in") state.live.end();
    set({ phase: "out", note: "You are signed out." });
    if (!token) return;
    try {
      const response = await send("/api/logout", token);
      if (!response.ok && response.status !== 401) throw new Error(`HTTP ${response.status}`);
    } catch {
      if (mine !== turn) return;
      const note = "You are signed out here. The server will end the login when it expires.";
      set({ phase: "out", note });
    }
  }

  /** Send something for the current login. Returns whether the server took it. */
  async function act(path: "/api/reply" | "/api/read" | "/api/demo", value: object) {
    if (state.phase !== "in") return false;
    const mine = turn;
    try {
      const response = await send(path, state.login.token, value, state.live.signal);
      const ending = path === "/api/demo" && "action" in value && value.action === "expire";
      if (response.status === 401 || (ending && response.ok)) expire(mine);
      return response.ok && mine === turn;
    } catch {
      return false;
    }
  }

  return {
    getSnapshot: () => state,
    subscribe: (listener: () => void) => {
      listeners.add(listener);
      return () => void listeners.delete(listener);
    },
    signIn,
    signOut,
    act,
  };
}

export type Sessions = ReturnType<typeof createSessions>;
