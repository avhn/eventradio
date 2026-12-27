/** What the server and the browser agree on: the inbox, its changes and how to check them. */

export const people = {
  ada: "Ada Quill",
  bo: "Bo Marsh",
} as const;

export type UserId = keyof typeof people;

export interface Message {
  readonly id: string;
  readonly from: string;
  readonly text: string;
  readonly sentAt: number;
}

export interface Thread {
  readonly id: string;
  readonly subject: string;
  readonly unread: number;
  readonly messages: readonly Message[];
}

export interface Inbox {
  readonly threads: readonly Thread[];
}

export type Change =
  | { readonly kind: "message"; readonly threadId: string; readonly message: Message }
  | { readonly kind: "read"; readonly threadId: string };

export interface Position {
  readonly epoch: number;
  readonly seq: number;
}

export const maxText = 500;
const maxMessages = 20;

export function isUser(value: unknown): value is UserId {
  return typeof value === "string" && Object.hasOwn(people, value);
}

/** Apply one change for the person who reads this inbox. */
export function apply(inbox: Inbox, change: Change, reader: UserId): Inbox {
  return {
    threads: inbox.threads.map((thread) => {
      if (thread.id !== change.threadId) return thread;
      if (change.kind === "read") return { ...thread, unread: 0 };
      const own = change.message.from === people[reader];
      return {
        ...thread,
        unread: own ? 0 : thread.unread + 1,
        messages: [...thread.messages, change.message].slice(-maxMessages),
      };
    }),
  };
}

function fail(what: string): never {
  throw new TypeError(`desk.inbox: The server sent ${what}. Check the server and reload.`);
}

function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object") fail("a value that is not an object");
  return value as Record<string, unknown>;
}

function string(value: unknown) {
  if (typeof value !== "string") fail("a field that is not text");
  return value;
}

function count(value: unknown) {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0)
    fail("a field that is not a count");
  return value;
}

function list(value: unknown) {
  if (!Array.isArray(value)) fail("a field that is not a list");
  return value as unknown[];
}

function position(value: unknown): Position {
  const { epoch, seq } = object(value);
  return { epoch: count(epoch), seq: count(seq) };
}

function message(value: unknown): Message {
  const { id, from, text, sentAt } = object(value);
  return { id: string(id), from: string(from), text: string(text), sentAt: count(sentAt) };
}

function change(value: unknown): Change {
  const data = object(value);
  const threadId = string(data["threadId"]);
  if (data["kind"] === "read") return { kind: "read", threadId };
  if (data["kind"] !== "message") fail("an unknown kind of change");
  return { kind: "message", threadId, message: message(data["message"]) };
}

/** Check one numbered change. The stream and the history both carry it as JSON text. */
export function readChange(raw: unknown) {
  const { at, data } = object(JSON.parse(string(raw)));
  return { at: position(at), data: change(data) };
}

/** Check a complete inbox together with the position it includes. */
export function readSnapshot(raw: unknown): { at: Position; state: Inbox } {
  const { at, state } = object(raw);
  const threads = list(object(state)["threads"]).map((value): Thread => {
    const { id, subject, unread, messages } = object(value);
    return {
      id: string(id),
      subject: string(subject),
      unread: count(unread),
      messages: list(messages).map(message),
    };
  });
  return { at: position(at), state: { threads } };
}

export function readPosition(value: string | null) {
  const match = /^(\d{1,16}):(\d{1,16})$/.exec(value ?? "");
  if (match) return { epoch: Number(match[1]), seq: Number(match[2]) };
}
