import { TanStackDevtoolsCore } from "@tanstack/devtools";
import { createClient } from "eventradio";
import { mountPanel, panelPlugin } from "eventradio/devtools";
import { ordered } from "eventradio/ordered";
import { fakeClock, testSource } from "eventradio/testing";
import { createRecorder } from "eventradio/trace";

const clock = fakeClock();
const recorder = createRecorder({ clock });
const market = testSource({ trade: Number }, { owner: "borrowed" });
let position = 0;
const balance = ordered({
  mode: "dense",
  decode: Number,
  position: (n) => n,
  snapshot: () => Promise.resolve(position),
  readSnapshot: (raw) => ({ at: Number(raw), state: Number(raw) }),
  apply: (total) => total + 1,
  replay({ after }) {
    const start = Number(after);
    const items = Array.from({ length: position - start }, (_, i) => start + i + 1);
    return Promise.resolve({ head: position, end: position, items });
  },
});
const account = testSource({ balance }, { owner: "borrowed" });
const inbox = testSource({ notice: String }, { owner: "borrowed" });
const live = createClient(
  { market: market.source, account: account.source, inbox: inbox.source },
  { clock, trace: recorder.trace },
);
live.events.account.balance.on(() => {});
live.events.market.trade.on(() => {});
live.events.inbox.notice.on(() => {});
for (const source of [market, account, inbox]) source.at(0).open();
await Promise.resolve();
for (let n = 0; n < 235; n++) {
  clock.advance(100);
  if (n === 35 || n === 160) account.at(0).down();
  if (n === 65 || n === 175) {
    account.at(0).open();
    await Promise.resolve();
  }
  if (n % 2 === 0) account.raw("balance", ++position);
  if (n % 5 === 0) inbox.emit("notice", "Private fixture");
  market.emit("trade", n);
}
market.at(0).down();
clock.advance(120);
position += 3;
account.raw("balance", position);
await Promise.resolve();
const host = document.querySelector("main")!;
if (location.search === "?core") {
  const core = new TanStackDevtoolsCore({
    plugins: [panelPlugin(recorder)],
    config: { defaultOpen: true, theme: "dark" },
    eventBusConfig: { connectToServerBus: false },
  });
  core.mount(host);
  window.addEventListener("unmount", () => core.unmount(), { once: true });
} else {
  const close = mountPanel(host, recorder);
  window.addEventListener("unmount", close, { once: true });
}
window.addEventListener("unmount", live.end, { once: true });
