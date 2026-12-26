import "@angular/compiler";
import { ChangeDetectionStrategy, Component, NgZone, signal } from "@angular/core";
import { createClient, latest } from "eventradio";
import { injectEvent, injectStatus, injectValue } from "eventradio/angular";
import { testSource } from "eventradio/testing";
import { Inbox, inboxEvents } from "../examples/recipes/angular.js";
import { setup } from "./helper.js";

/** Compile the same root component on the server and in the browser.
 * @example
 * const { Screen, live } = inbox();
 */
export function inbox() {
  const options = setup();
  const mail = testSource({ ...inboxEvents, opened: latest(Number) });
  const live = createClient({ mail: mail.source }, options);
  const unread = live.events.mail.unread;
  const events: [number, boolean][] = [];
  const views: string[] = [];

  @Component({
    selector: "test-inbox",
    standalone: true,
    imports: [Inbox],
    changeDetection: ChangeDetectionStrategy.OnPush,
    template: `<p>{{ summary() }}</p>
      <output>{{ opened() }}</output> <mail-inbox [live]="live" />`,
  })
  class Screen {
    readonly live = live;
    readonly link = injectStatus(live.status.mail);
    readonly health = injectStatus(unread.status);
    readonly count = injectValue(unread);
    readonly label = injectValue(unread, (n) => n?.toFixed(2) ?? "none", { everyMs: 100 });

    readonly opened = signal(0);

    constructor() {
      injectEvent(unread, (n) => events.push([n, NgZone.isInAngularZone()]));
      injectEvent(live.events.mail.opened, (n) => this.opened.set(n));
    }

    summary() {
      const view = `${this.link().phase} ${this.health().freshness} ${this.count() ?? "?"} ${this.label()}`;
      views.push(view);
      return view;
    }
  }
  return { ...options, Screen, live, mail, events, views };
}
