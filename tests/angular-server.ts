import "@angular/compiler";
import { strict as assert } from "node:assert";
import { enableProdMode } from "@angular/core";
import { bootstrapApplication, provideClientHydration } from "@angular/platform-browser";
import { provideServerRendering, renderApplication } from "@angular/platform-server";
import { inbox } from "./angular-app.js";

enableProdMode();
const { Screen, live, mail, events, views, clock } = inbox();
async function render() {
  return renderApplication(
    (...context) =>
      bootstrapApplication(
        Screen,
        {
          providers: [provideServerRendering(), provideClientHydration()],
        },
        ...context,
      ),
    { document: "<html><head></head><body><test-inbox></test-inbox></body></html>" },
  );
}
try {
  const html = await render();
  assert.equal(mail.starts, 0);
  assert.equal(clock.pending(), 0);
  live.events.mail.unread.on(() => {});
  mail.at(0).open();
  mail.emit("unread", 7);
  assert.equal(await render(), html);
  assert.deepEqual([...new Set(views)], ["idle unknown ? none"]);
  assert.deepEqual(events, []);
  process.stdout.write(html);
} finally {
  live.end();
}
