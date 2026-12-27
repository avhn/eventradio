import { useEvent, useStatus, useValue } from "eventradio/react";
import { useEffect, useLayoutEffect, useReducer, useRef, useState } from "react";
import { people } from "../lib/model";
import type { Session, Sessions } from "./session";
import { describe } from "./status";
import { Thread } from "./thread";
import { blank, initial, update } from "./view";

type Props = {
  session: Extract<Session, { phase: "in" | "expired" }>;
  sessions: Sessions;
};

export function Workspace({ session, sessions }: Props) {
  const { live, login } = session;
  const channel = live.events.desk.inbox;
  const value = useValue(channel);
  const connection = useStatus(live.status.desk);
  const health = useStatus(channel.status);
  const expired = session.phase === "expired";
  const notice = describe(connection, health, { expired, loaded: !!value });
  const [{ selected, replies, alerts }, dispatch] = useReducer(update, initial);
  const threads = value?.state.threads ?? [];
  const thread = threads.find((item) => item.id === selected);
  const unread = threads.reduce((sum, item) => sum + item.unread, 0);
  const heading = useRef<HTMLHeadingElement>(null);
  const inbox = useRef<HTMLHeadingElement>(null);

  // Replayed changes arrive here too, so messages missed during an outage are announced.
  useEvent(channel, ({ data }) => {
    if (data.kind === "message" && data.message.from !== people[login.user])
      dispatch({ type: "notify", threadId: data.threadId });
  });

  useLayoutEffect(() => {
    document.title = unread ? `(${unread}) Harbor Desk` : "Harbor Desk";
    return () => {
      document.title = "Harbor Desk";
    };
  }, [unread]);

  const unreadHere = thread?.unread ?? 0;
  useEffect(() => {
    if (selected && unreadHere && !expired) void sessions.act("/api/read", { threadId: selected });
  }, [selected, unreadHere, expired, sessions]);

  useEffect(() => heading.current?.focus(), [thread?.id]);

  function open(threadId: string) {
    if (threadId === selected) heading.current?.focus();
    dispatch({ type: "open", threadId });
  }

  async function send(threadId: string) {
    const { text } = replies[threadId] ?? blank;
    dispatch({ type: "sending", threadId, text });
    const sent = await sessions.act("/api/reply", { threadId, text });
    dispatch({ type: sent ? "sent" : "failed", threadId, text });
  }

  return (
    <>
      <p className={`status ${notice.tone}`} role="status">
        {notice.text} {session.note}
      </p>
      <ul className="alerts" aria-label="New messages" aria-live="polite">
        {threads.map(({ id, subject, messages, unread }) => {
          const message = messages.at(-1);
          if (!unread || !message || !alerts.includes(id)) return null;
          return (
            <li key={id} className="card row">
              <span>
                {message.from}: {message.text}
              </span>
              <button type="button" aria-label={`Open ${subject}`} onClick={() => open(id)}>
                Open
              </button>
              <button
                type="button"
                aria-label={`Dismiss notification for ${subject}`}
                onClick={() => {
                  dispatch({ type: "dismiss", threadId: id });
                  inbox.current?.focus();
                }}
              >
                Dismiss
              </button>
            </li>
          );
        })}
      </ul>
      {!value ? (
        <p className="card">{expired ? "No messages loaded." : "Threads will appear here."}</p>
      ) : (
        <div className="columns">
          <nav className="card" aria-label="Threads">
            <h2 ref={inbox} tabIndex={-1}>
              Inbox{unread ? `, ${unread} unread` : ""}
            </h2>
            <ul>
              {threads.map((item) => (
                <li key={item.id}>
                  <button
                    type="button"
                    className="thread"
                    aria-current={item.id === selected ? "true" : undefined}
                    onClick={() => open(item.id)}
                  >
                    <span>{item.subject}</span>
                    {item.unread > 0 && <span className="count">{item.unread} new</span>}
                  </button>
                </li>
              ))}
            </ul>
          </nav>
          {thread ? (
            <Thread
              key={thread.id}
              thread={thread}
              heading={heading}
              disabled={expired}
              reply={replies[thread.id] ?? blank}
              edit={(text) => dispatch({ type: "edit", threadId: thread.id, text })}
              send={() => void send(thread.id)}
            />
          ) : (
            <p className="card">Choose a thread.</p>
          )}
        </div>
      )}
      <Demo key={session.phase} sessions={sessions} disabled={expired} />
    </>
  );
}

function Demo({ sessions, disabled }: { sessions: Sessions; disabled: boolean }) {
  const [state, setState] = useState<"idle" | "pending" | "failed">("idle");

  async function run(action: string) {
    if (state === "pending") return;
    setState("pending");
    const ok = await sessions.act("/api/demo", { action });
    setState(ok ? "idle" : "failed");
  }

  return (
    <details className="card">
      <summary>Try it</summary>
      <div className="row">
        {[
          ["message", "A teammate writes"],
          ["drop", "Lose the connection"],
          ["deploy", "Deploy the server"],
          ["expire", "Expire my sign-in"],
        ].map(([action, label]) => (
          <button
            key={action}
            type="button"
            disabled={disabled}
            aria-disabled={state === "pending"}
            onClick={() => void run(action)}
          >
            {label}
          </button>
        ))}
      </div>
      <span role="status">
        {state === "pending" && "Waiting for the server."}
        {state === "failed" && "The action failed. Try again."}
      </span>
    </details>
  );
}
