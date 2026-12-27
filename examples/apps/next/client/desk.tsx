"use client";

import { page } from "eventradio/resume";
import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { people, type UserId } from "../lib/model";
import { createSessions, signedOut } from "./session";
import { Workspace } from "./workspace";

/** The only client component the page imports. Before sign-in it opens nothing. */
export function Desk() {
  const [sessions] = useState(() => createSessions({ lifecycle: page({ pauseAfterMs: 30000 }) }));
  const session = useSyncExternalStore(sessions.subscribe, sessions.getSnapshot, () => signedOut);
  const signIn = (user: UserId) => void sessions.signIn(user);
  const heading = useRef<HTMLHeadingElement>(null);
  const account = useRef<HTMLSpanElement>(null);
  const renew = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    if (session.phase === "expired") renew.current?.focus();
    if (session.phase === "in") account.current?.focus();
    if (session.phase === "out" && session.note) heading.current?.focus();
    if (session.phase === "signing-in" && document.activeElement === document.body)
      heading.current?.focus();
  }, [session.phase, session.note]);

  useEffect(() => () => void sessions.signOut(), [sessions]);

  if (session.phase === "out" || session.phase === "signing-in")
    return (
      <section className="card" aria-labelledby="sign-in">
        <h2 id="sign-in" ref={heading} tabIndex={-1}>
          Sign in
        </h2>
        <p>Two invented accounts share one team inbox.</p>
        <div className="row">
          {Object.entries(people).map(([id, name]) => (
            <button
              key={id}
              type="button"
              aria-disabled={session.phase === "signing-in"}
              onClick={() => {
                if (session.phase === "out") signIn(id as UserId);
              }}
            >
              Sign in as {name}
            </button>
          ))}
        </div>
        <p role="status">{session.note}</p>
      </section>
    );

  const other: UserId = session.login.user === "ada" ? "bo" : "ada";
  return (
    <>
      <div className="row">
        <span ref={account} tabIndex={-1}>
          {session.phase === "expired" ? "Account:" : "Signed in as"}{" "}
          <strong>{people[session.login.user]}</strong>
        </span>
        <button type="button" onClick={() => signIn(other)}>
          Switch to {people[other]}
        </button>
        <button type="button" onClick={() => void sessions.signOut()}>
          Sign out
        </button>
        {session.phase === "expired" && (
          <button
            ref={renew}
            type="button"
            className="primary"
            aria-disabled={session.renewing}
            onClick={() => {
              if (!session.renewing) signIn(session.login.user);
            }}
          >
            Sign in again
          </button>
        )}
      </div>
      {/* Renewing keeps this person's drafts. A switch never renders the old workspace. */}
      <Workspace key={session.login.user} session={session} sessions={sessions} />
    </>
  );
}
