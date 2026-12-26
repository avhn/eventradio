import { ChangeDetectionStrategy, Component, computed, signal } from "@angular/core";
import { createClient, latest, type Channel } from "eventradio";
import { injectStatus, injectValue } from "eventradio/angular";
import { webSocket } from "eventradio/websocket";
import { Observable } from "rxjs";

function count(raw: unknown) {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0)
    throw new Error("mail.unread: Send a nonnegative integer.");
  return raw;
}

/** Check the same messages in the app and in tests.
 * @example
 * const mail = webSocket("wss://inbox.example/live", inboxEvents);
 */
export const inboxEvents = { unread: latest(count) };

/** Make one client for each login. End it when the user signs out.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 */
export function createInbox(url: string) {
  return createClient({ mail: webSocket(url, inboxEvents) });
}

/** Use this stream for every event, including repeated counts. Unsubscribing stops the listener.
 * @example
 * const live = createInbox("wss://inbox.example/live");
 * const log = eventsOf(live.events.mail.unread).subscribe(console.log);
 * log.unsubscribe();
 * live.end();
 */
export function eventsOf<T, S>(channel: Channel<T, S>) {
  return new Observable<T>((subscriber) => channel.on((event) => subscriber.next(event)));
}

@Component({
  selector: "mail-badge",
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  inputs: [{ name: "unread", required: true }],
  template: `<span>{{
    health()?.freshness === "current" ? value() + " unread" : health()?.freshness
  }}</span>`,
})
class Badge {
  private readonly channel = signal<Channel<number> | undefined>(undefined);
  readonly value = injectValue(this.channel);
  readonly health = injectStatus(computed(() => this.channel()?.status));

  set unread(channel: Channel<number>) {
    this.channel.set(channel);
  }
}

/** The header and the menu share one subscription.
 * @example
 * const screen = { imports: [Inbox], template: '<mail-inbox [live]="live" />' };
 */
@Component({
  selector: "mail-inbox",
  standalone: true,
  imports: [Badge],
  changeDetection: ChangeDetectionStrategy.OnPush,
  inputs: [{ name: "live", required: true }],
  template: `
    <header>Inbox: <mail-badge [unread]="live.events.mail.unread" /></header>
    <nav>Mail: <mail-badge [unread]="live.events.mail.unread" /></nav>
  `,
})
export class Inbox {
  /** Supply the client for the current login. */
  live!: ReturnType<typeof createInbox>;
}
