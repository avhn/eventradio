// One recorded session of an inbox server. It drops the connection after the first part.
// The third message is broken on purpose: an app has to survive it.

export interface Recorded {
  readonly event: "unread" | "mail";
  readonly data: unknown;
}

export const parts: readonly (readonly Recorded[])[] = [
  [
    { event: "unread", data: 3 },
    { event: "mail", data: { id: 1, from: "Ada", subject: "Lunch" } },
    { event: "unread", data: "many" },
    { event: "mail", data: { id: 2, from: "Bo", subject: "Invoice" } },
  ],
  [
    { event: "unread", data: 5 },
    { event: "mail", data: { id: 3, from: "Cy", subject: "Ticket" } },
  ],
];

/** What the user sees when the whole session is played. */
export const screen: readonly string[] = [
  "unread 3",
  "mail Ada: Lunch",
  "rejected unread",
  "mail Bo: Invoice",
  "unread 5",
  "mail Cy: Ticket",
];

/** The words of one streamed answer. */
export const answer: readonly string[] = ["Two ", "new ", "mails."];
