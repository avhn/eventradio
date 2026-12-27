import "@angular/compiler";

import { NgZone, provideZoneChangeDetection } from "@angular/core";
import { bootstrapApplication, provideClientHydration } from "@angular/platform-browser";
import { filter, firstValueFrom } from "rxjs";
import { eventsOf } from "../examples/recipes/angular.js";
import { inbox } from "./angular-app.js";

const assert = {
  equal(actual: unknown, expected: unknown) {
    if (!Object.is(actual, expected))
      throw new Error(`Expected ${String(expected)} but received ${String(actual)}.`);
  },
  deepEqual(actual: unknown, expected: unknown) {
    assert.equal(JSON.stringify(actual), JSON.stringify(expected));
  },
};

/** Verify the server inbox hydrates without replacing its initial render.
 * @example
 * await hydrate("<html><body><test-inbox></test-inbox></body></html>", false);
 */
export async function hydrate(html: string, zoned: boolean) {
  const { Screen, mail, live, views, events, clock, errors } = inbox();
  const server = new DOMParser().parseFromString(html, "text/html");
  document.body.replaceChildren(...server.body.childNodes);
  const first = document.querySelector("header span");
  assert.equal(first?.textContent, "unknown");
  const unread = live.events.mail.unread;
  const log: number[] = [];
  const subscription = eventsOf(unread).subscribe((n) => log.push(n));
  const peer = mail.at(0);
  peer.open();
  mail.emit("unread", 3);
  const app = await bootstrapApplication(Screen, {
    providers: [provideClientHydration(), ...(zoned ? [provideZoneChangeDetection()] : [])],
  });
  const stable = () => firstValueFrom(app.isStable.pipe(filter(Boolean)));
  const badges = () => [...document.querySelectorAll("span")].map((span) => span.textContent);
  try {
    await stable();
    assert.equal(views[0], "idle unknown ? none");
    assert.equal(document.querySelector("header span"), first);
    assert.deepEqual(badges(), ["3 unread", "3 unread"]);
    assert.equal(document.querySelector("p")?.textContent, "open current 3 3.00");
    assert.deepEqual(events, []);
    assert.equal(peer.joins.filter(({ event }) => event === "unread").length, 1);
    const zone = app.injector.get(NgZone);
    zone.run(() => mail.emit("unread", 3));
    subscription.unsubscribe();
    zone.runOutsideAngular(() => mail.emit("unread", 4));
    await stable();
    assert.deepEqual(events, [
      [3, zoned],
      [4, false],
    ]);
    assert.deepEqual(log, [3, 3]);
    assert.deepEqual(badges(), ["4 unread", "4 unread"]);
    zone.runOutsideAngular(() => mail.emit("opened", 5));
    await stable();
    assert.equal(document.querySelector("output")?.textContent, "5");
    zone.runOutsideAngular(peer.down);
    await stable();
    assert.deepEqual(badges(), ["stale", "stale"]);
    clock.advance(125);
    mail.at(1).open();
    await stable();
    assert.deepEqual(badges(), ["stale", "stale"]);
    mail.raw("unread", 0);
    await stable();
    assert.deepEqual(badges(), ["0 unread", "0 unread"]);
    assert.deepEqual(
      errors.map((p) => p.code),
      ["transport"],
    );
  } finally {
    app.destroy();
    subscription.unsubscribe();
    live.end();
  }
  assert.equal(clock.pending(), 0);
}
