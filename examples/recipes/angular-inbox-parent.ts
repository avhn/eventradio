import { Component } from "@angular/core";
import { createInbox, Inbox } from "./angular.js";

/** Render the inbox in a parent for the current login.
 * @example
 * const screen = { imports: [InboxPage], template: "<inbox-page />" };
 */
@Component({
  selector: "inbox-page",
  standalone: true,
  imports: [Inbox],
  template: `<mail-inbox [live]="live" />`,
})
export class InboxPage {
  /** Use the local feed from the quick start. */
  readonly live = createInbox("ws://127.0.0.1:3000");
}
