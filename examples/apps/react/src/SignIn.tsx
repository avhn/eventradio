import { useRef, useState, type FormEvent } from "react";
import type { Sessions } from "./sessions.js";

export function SignIn({
  sessions,
  expired,
  current,
  onDone,
}: {
  sessions: Sessions;
  expired: boolean;
  current: string | undefined;
  onDone: () => void;
}) {
  const [problem, setProblem] = useState("");
  const [busy, setBusy] = useState(false);
  const password = useRef<HTMLInputElement>(null);
  const attempt = useRef<AbortController>(null);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    setBusy(true);
    setProblem("");
    const { signal } = (attempt.current = new AbortController());
    try {
      await sessions.signIn(form.get("name") as string, form.get("word") as string, signal);
      if (!signal.aborted) onDone();
    } catch (error) {
      password.current?.focus();
      // A failed request has no useful message of its own.
      setProblem(
        error instanceof TypeError
          ? "The server cannot be reached. Try again."
          : (error as Error).message,
      );
    } finally {
      setBusy(false);
    }
  }

  return (
    <main className="signin">
      <h1>{current ? "Switch user" : "Depot board"}</h1>
      {expired && <p role="status">Your session ended. Sign in again to continue.</p>}
      <form onSubmit={submit}>
        <label>
          Name
          <select name="name" autoFocus>
            <option value="noor">Noor Halvorsen (north depot)</option>
            <option value="tomas">Tomas Iribe (south depot)</option>
          </select>
        </label>
        <label>
          Password
          <input
            ref={password}
            name="word"
            type="password"
            required
            autoComplete="current-password"
          />
        </label>
        <p className="hint">The demo password is depot-demo.</p>
        {problem && <p role="alert">{problem}</p>}
        <div className="actions">
          <button type="submit" className="primary" disabled={busy}>
            {busy ? "Signing in" : "Sign in"}
          </button>
          {current && (
            <button
              type="button"
              onClick={() => {
                attempt.current?.abort();
                onDone();
              }}
            >
              Stay as {current}
            </button>
          )}
        </div>
      </form>
    </main>
  );
}
