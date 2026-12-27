import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { useEffect, useState, useSyncExternalStore } from "react";
import type { Login } from "../shared/model.js";
import { Board } from "./Board.js";
import { createLive, type Live, type LiveOptions } from "./live.js";
import type { Sessions } from "./sessions.js";
import { SignIn } from "./SignIn.js";

export function App({ sessions, live }: { sessions: Sessions; live: LiveOptions }) {
  const { login, ended } = useSyncExternalStore(sessions.subscribe, sessions.getSnapshot);
  const [switching, setSwitching] = useState(false);

  useEffect(() => {
    // Another tab signed in, out or over to someone else.
    window.addEventListener("storage", sessions.sync);
    return () => window.removeEventListener("storage", sessions.sync);
  }, [sessions]);

  if (!login || switching) {
    return (
      <SignIn
        sessions={sessions}
        expired={ended === "expired"}
        current={login?.account.name}
        onDone={() => setSwitching(false)}
      />
    );
  }
  // The key gives every sign-in fresh state: nothing of the previous one can show up.
  return (
    <SignedIn
      key={login.id}
      login={login}
      sessions={sessions}
      options={live}
      onSwitch={() => setSwitching(true)}
    />
  );
}

function SignedIn({
  login,
  sessions,
  options,
  onSwitch,
}: {
  login: Login;
  sessions: Sessions;
  options: LiveOptions;
  onSwitch: () => void;
}) {
  const [session, setSession] = useState<{ live: Live; cache: QueryClient }>();
  const [grant] = useState(() => sessions.grant(login));

  useEffect(() => {
    const live = createLive(login, grant, options);
    const cache = new QueryClient({ defaultOptions: { queries: { retry: 1 } } });
    setSession({ live, cache });
    return () => {
      live.end();
      void cache.cancelQueries();
      cache.clear();
    };
    // A renewed access token is read through the grant and does not restart the connection.
    // oxlint-disable-next-line react-hooks/exhaustive-deps
  }, [login.id]);

  if (!session) return null;
  return (
    <QueryClientProvider client={session.cache}>
      <Board
        account={login.account}
        live={session.live}
        grant={grant}
        onSwitch={onSwitch}
        onSignOut={sessions.signOut}
      />
    </QueryClientProvider>
  );
}
