import { createClient, latest, type CredentialRequest } from "eventradio";
import { local } from "eventradio/local";
import { signalR } from "eventradio/signalr";
import { fakeClock } from "eventradio/testing";
import { same } from "./check.js";
import { Peer } from "./socket.js";

let asked = 0;
const token = ({ signal }: CredentialRequest) => {
  asked += signal.aborted ? 0 : 1;
  return "invented";
};
const peer = new Peer();
const clock = fakeClock();
const desk = local({ saved: latest(Number) }, { bytes: 1024 });
const hub = signalR(
  "wss://example.org/hub",
  { total: latest(Number) },
  { make: () => peer, accessToken: token, heartbeatMs: 400, limits: { bytes: 65_536 } },
);
const live = createClient({ desk: desk.source, hub }, { clock });
let saved = "";
live.events.desk.saved.on((n) => (saved = n.toFixed()));
let total = 0;
live.events.hub.total.on((n) => (total = n));
try {
  desk.emit("saved", 3);
  same(saved, "3");
  // The address waits for the token.
  for (let i = 0; i < 10; i++) await Promise.resolve();
  same(asked, 1);
  peer.open();
  peer.message("{}\x1e");
  peer.message('{"type":1,"target":"total","arguments":[9]}\x1e');
  same(total, 9);
  const before = peer.sent.length;
  clock.advance(400);
  same(peer.sent.length, before + 1);
} finally {
  live.end();
}
same(clock.pending(), 0);
