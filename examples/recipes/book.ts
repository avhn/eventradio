import type { Stop } from "eventradio";
import { fromStore } from "eventradio/store";

interface Book {
  /** Read the latest health and update count together. */
  getSnapshot(): { readonly status: { readonly state: string }; readonly updates: number };
  /** Listen for status even if no price has changed. */
  on(name: "update" | "status", notify: Stop): Stop;
}

/** Borrow an open order book. Its owner still starts, recovers and closes it.
 * @example
 * const watch = (book: Book) => bookFeed(book);
 */
export function bookFeed(book: Book) {
  return fromStore(book, {
    events: ["update", "status"],
    current: (snapshot) => snapshot.status.state === "live",
  });
}
