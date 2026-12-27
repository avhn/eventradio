// The part of the app that does not change: its payload checks and its screen.
import type { Problem } from "eventradio";

export interface Mail {
  readonly id: number;
  readonly from: string;
  readonly subject: string;
}

/** The screen. Every program writes one line here for each thing the user would see. */
export type Show = (line: string) => void;

export function count(raw: unknown): number {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("unread: Send a nonnegative integer.");
  return raw;
}

export function mail(raw: unknown): Mail {
  const item = raw as Partial<Mail> | null;
  if (
    typeof item?.id !== "number" ||
    typeof item.from !== "string" ||
    typeof item.subject !== "string"
  )
    throw new Error("mail: Send an id, a sender and a subject.");
  return { id: item.id, from: item.from, subject: item.subject };
}

export const unreadLine = (n: number) => `unread ${n}`;
export const mailLine = (item: Mail) => `mail ${item.from}: ${item.subject}`;

/** Text streams carry JSON as a string. */
export const json =
  <T>(decode: (raw: unknown) => T) =>
  (raw: unknown): T =>
    decode(JSON.parse(String(raw)));

export const showUnread = (show: Show) => (n: number) => show(unreadLine(n));
export const showMail = (show: Show) => (item: Mail) => show(mailLine(item));

/** A decoder that throws skips its message. eventradio reports it here, with the event name. */
export const showProblem = (show: Show) => (problem: Problem) => {
  if (problem.code === "decode" && problem.event) show(`rejected ${problem.event}`);
  else console.error(problem.message, problem.cause);
};
