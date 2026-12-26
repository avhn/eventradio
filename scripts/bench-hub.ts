// Run with Bun on a quiet machine. Count the hub's JS objects, not native network buffers.
import { fullGC, heapSize } from "bun:jsc";
import { createHub } from "eventradio/server";

const hub = createHub<{ quote: number | { toJSON(): number } }>({ authorize: () => true });
const count = Number(process.argv[2] ?? 100);
if (!Number.isSafeInteger(count) || count < 1 || count > 65536)
  throw new RangeError("server.quote: Choose a socket count between 1 and 65536.");
let writes = 0;
function send(frame: string) {
  writes += frame.length;
}
function open() {
  return hub.open({ send, close() {} }, null);
}
function retained() {
  fullGC();
  return heapSize();
}
for (let i = 0; i < 1000; i++) open().close();
const before = retained();
const clients = Array.from({ length: count }, open);
const idle = retained();
for (const client of clients) client.message('{"join":"quote","id":1}');
const joined = retained();
console.log(
  `Bun ${Bun.version}, ${count} sockets, bytes per idle socket: ${Math.round((idle - before) / count)}, joined: ${Math.round((joined - before) / count)}`,
);

async function measure(sockets: number, events: number) {
  const rates = [];
  for (let round = -2; round < 7; round++) {
    writes = 0;
    const start = performance.now();
    for (let i = 0; i < events; i++) await hub.publish("quote", 42);
    const ms = performance.now() - start;
    if (writes !== events * sockets * '{"event":"quote","data":42}'.length)
      throw new Error("server.quote: Check the number of deliveries.");
    if (round >= 0) rates.push(Math.round((events * 1000) / ms));
  }
  rates.sort((a, b) => a - b);
  console.log(
    `${sockets} sockets, ${events} events: ${rates[3]} events/s median (${rates[0]} to ${rates[6]}), checksum ${writes}`,
  );
}
let serializations = 0;
writes = 0;
await hub.publish("quote", { toJSON: () => ++serializations });
if (serializations !== 1 || writes !== count * '{"event":"quote","data":1}'.length)
  throw new Error("server.quote: Serialize once and deliver the same event to every socket.");
console.log(`${count} sockets, ${serializations} serialization`);
await measure(count, 100);
while (clients.length > 1) clients.pop()!.close();
await measure(1, 100000);
clients.pop()!.close();
await measure(0, 100000);
