/** What the server publishes and the app accepts. Both sides import this file. */

export interface Message {
  readonly id: string;
  readonly author: string;
  readonly text: string;
  readonly sentAt: number;
}

/** Unread messages per room for one person. */
export type Unread = Readonly<Record<string, number>>;

export interface Room {
  readonly id: string;
  readonly title: string;
}

export interface Login {
  readonly name: string;
  readonly rooms: readonly Room[];
  readonly access: string;
  readonly refresh: string;
}

/** Each channel is numbered, so that a client can tell that it missed something. */
export interface Numbered<T> {
  readonly at: { readonly epoch: number; readonly seq: number };
  readonly data: T;
}

export const historyLength = 50;
export const textLength = 400;
/** The close code that asks the app to renew its login. */
export const loginExpired = 4001;

function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

export function readMessage(value: unknown): Message {
  if (object(value)) {
    const { id, author, text, sentAt } = value;
    if (
      typeof id === "string" &&
      typeof author === "string" &&
      typeof text === "string" &&
      typeof sentAt === "number"
    )
      return { id, author, text, sentAt };
  }
  throw new TypeError("chat.message: Send an id, author, text and time.");
}

export function readMessages(value: unknown): readonly Message[] {
  if (value === null) return [];
  if (Array.isArray(value)) return value.map(readMessage);
  throw new TypeError("chat.message: Send the recent messages as a list.");
}

export function readNames(value: unknown): readonly string[] {
  if (value === null) return [];
  if (Array.isArray(value) && value.every((name) => typeof name === "string")) return value;
  throw new TypeError("chat.presence: Send the names as a list.");
}

export function readUnread(value: unknown): Unread {
  if (value === null) return {};
  if (object(value) && Object.values(value).every((count) => Number.isSafeInteger(count)))
    return value as Unread;
  throw new TypeError("chat.inbox: Send a whole number for each room.");
}

export function readNumbered<T>(value: unknown, read: (data: unknown) => T): Numbered<T> {
  if (object(value) && object(value.at)) {
    const { epoch, seq } = value.at;
    if (typeof epoch === "number" && typeof seq === "number")
      return { at: { epoch, seq }, data: read(value.data) };
  }
  throw new TypeError("chat: Send a position with every change.");
}
