import { useRef, type RefObject } from "react";
import { maxText, type Thread as Data } from "../lib/model";
import type { Reply } from "./view";

type Props = {
  thread: Data;
  heading: RefObject<HTMLHeadingElement | null>;
  disabled: boolean;
  reply: Reply;
  edit: (text: string) => void;
  send: () => void;
};

const time = new Intl.DateTimeFormat("en-GB", {
  day: "numeric",
  month: "short",
  hour: "2-digit",
  minute: "2-digit",
});

export function Thread({ thread, heading, disabled, reply, edit, send }: Props) {
  const input = useRef<HTMLTextAreaElement>(null);
  const sending = reply.status === "sending";
  const canSend = !disabled && !sending && !!reply.text.trim();

  return (
    <article className="card">
      <h2 ref={heading} tabIndex={-1}>
        {thread.subject}
      </h2>
      <ol className="messages" aria-label="Messages" aria-live="polite">
        {thread.messages.map((message) => (
          <li key={message.id}>
            <strong>{message.from}</strong>{" "}
            <time dateTime={new Date(message.sentAt).toISOString()}>
              {time.format(message.sentAt)}
            </time>
            <p>{message.text}</p>
          </li>
        ))}
      </ol>
      <form
        aria-label={`Reply to ${thread.subject}`}
        onSubmit={(event) => {
          event.preventDefault();
          if (!canSend) return;
          input.current?.focus();
          send();
        }}
      >
        <label htmlFor="reply">Reply</label>
        <textarea
          ref={input}
          id="reply"
          rows={3}
          maxLength={maxText}
          value={reply.text}
          disabled={disabled}
          onChange={(event) => edit(event.target.value)}
        />
        <div className="row">
          <button type="submit" className="primary" disabled={!canSend}>
            Send
          </button>
          <span role="status">
            {sending && "Sending."}
            {reply.status === "failed" && "Not sent. Check your reply and try again."}
          </span>
        </div>
      </form>
    </article>
  );
}
