import { Rejected, signIn, type Credentials } from "./api";
import { createSession, type Platform, type Session } from "./session";
import { value } from "./value";

/** Where a sign-in is kept between starts of the app. */
export interface Vault {
  readonly load: () => Promise<Credentials | null>;
  readonly save: (credentials: Credentials) => Promise<void>;
  readonly clear: () => Promise<void>;
}

export interface State {
  readonly starting: boolean;
  readonly session: Session | null;
  /** The sign-in form is shown over a session that is still running. */
  readonly switching: boolean;
  readonly busy: boolean;
  /** Why the sign-in form is shown, or why the last try failed. */
  readonly message: string;
}

/** Sign in, switch, sign out and expiry. Only one session exists at a time. */
export function createController(
  options: Platform & { readonly server: string; readonly vault: Vault },
) {
  const { vault } = options;
  const state = value<State>({
    starting: true,
    session: null,
    switching: false,
    busy: false,
    message: "",
  });
  const change = (part: Partial<State>) => state.set({ ...state.get(), ...part });
  // Only the newest request to sign in or out may change what is shown.
  let turn = 0;
  // Writes run in the order of the calls, so that a late save cannot undo a sign-out.
  let writes = Promise.resolve();
  const write = (task: () => Promise<void>) =>
    (writes = writes.then(task).catch(() => console.warn("The sign-in could not be stored.")));

  function open(credentials: Credentials, access?: string): Session {
    const session: Session = createSession({
      ...options,
      credentials,
      ...(access !== undefined && { access }),
      expired: () => expire(session),
    });
    return session;
  }

  function expire(session: Session) {
    if (state.get().session !== session) return;
    session.end();
    void write(vault.clear);
    change({
      session: null,
      switching: false,
      message: "Your sign-in has expired. Sign in again to continue.",
    });
  }

  return {
    state,
    async start() {
      const mine = ++turn;
      let saved: Credentials | null = null;
      try {
        saved = await vault.load();
      } catch {
        // Unreadable storage is the same as none.
      }
      if (mine !== turn) return;
      change({ starting: false, session: saved && open(saved) });
    },
    async signIn(name: string, password: string) {
      const mine = ++turn;
      change({ busy: true, message: "" });
      try {
        const { credentials, access } = await signIn(options.server, name, password);
        if (mine !== turn) return;
        const previous = state.get().session;
        // End the previous user before anything of the next one can be shown.
        previous?.end();
        void previous?.api.signOut().catch(() => {});
        // Queue the save and show the new user in one step, so that nothing can cancel between
        // the two. A later sign-out or expiry clears the storage after this save.
        const saved = write(() => vault.save(credentials));
        change({ session: open(credentials, access), switching: false, busy: false });
        await saved;
      } catch (error) {
        if (mine !== turn) return;
        const message =
          error instanceof Rejected
            ? error.message
            : "The server cannot be reached. Check the connection and try again.";
        change({ busy: false, message });
      }
    },
    askSwitch: () => change({ switching: true, message: "" }),
    cancelSwitch() {
      turn++;
      change({ switching: false, busy: false, message: "" });
    },
    async signOut() {
      turn++;
      const { session } = state.get();
      session?.end();
      change({ session: null, switching: false, busy: false, message: "You signed out." });
      await write(vault.clear);
      // The device is already signed out. The server learns of it when it can be reached.
      await session?.api.signOut().catch(() => {});
    },
  };
}

export type Controller = ReturnType<typeof createController>;
