// Run `bun run bench` on an idle machine. Time delivery, not the network or the sender.
import { arch, cpus, platform, release } from "node:os";
import { createClient, keyed, type Stop } from "eventradio";
import { local } from "eventradio/local";
import { sse } from "eventradio/sse";
import { webSocket } from "eventradio/websocket";
import { network } from "../tests/wire.js";

const warmups = 2,
  rounds = 9,
  sends = 100_000;
const frame = { data: JSON.stringify({ event: "trade", data: 42 }) };
const quote = { data: JSON.stringify({ event: "quote", key: "NOVA", data: 42 }) };
const binary = { data: new Uint8Array([42]).buffer };
let checksum = 0;

function price(input: unknown) {
  if (typeof input !== "number" || !Number.isFinite(input)) throw new Error("Expected a price.");
  return input;
}

// Use a different function for each subscription. A Set only keeps one copy of each function.
function listeners(count: number) {
  return Array.from({ length: count }, () => (value: number) => {
    checksum += value;
  });
}

function report(name: string, samples: number[], count: number, bytes = 0) {
  samples.sort((a, b) => a - b);
  const median = samples[Math.floor(rounds / 2)]!;
  const ns = (ms: number) => ((ms * 1e6) / count).toFixed(1);
  const rate = bytes
    ? `${(bytes / median / 1000).toFixed(1)} MB/s`
    : `${(count / median / 1000).toFixed(2)} M/s`;
  console.log(
    `| ${name} | ${ns(median)} | ${ns(samples[0]!)} to ${ns(samples.at(-1)!)} | ${rate} | ${checksum} |`,
  );
}

function measure(name: string, count: number, step: Stop) {
  const samples = [];
  for (let round = -warmups; round < rounds; round++) {
    checksum = 0;
    const start = performance.now();
    for (let i = 0; i < sends; i++) step();
    const ms = performance.now() - start;
    if (checksum !== 42 * count * sends) throw new Error(`${name}: Wrong checksum ${checksum}.`);
    if (round >= 0) samples.push(ms);
  }
  report(name, samples, sends);
}

function fanout(count: number) {
  const handlers = listeners(count);
  const plain = new Map([["trade", new Set(handlers)]]);
  function send(name: string, data: number) {
    for (const listener of plain.get(name)!) listener(data);
  }
  const input = local({ trade: price });
  const { make, sockets } = network();
  const feed = webSocket("wss://example.org", { trade: price }, { make });
  const client = createClient({ bus: input.source, feed });
  const trade = client.events.bus.trade;
  for (const handle of handlers) {
    trade.on(handle);
    client.events.feed.trade.on(handle);
  }
  const socket = sockets[0]!;
  socket.open();
  // Start where a browser calls the message listener, without measuring the fake socket.
  const receive = socket.listeners.get("message")!;
  try {
    if (count === 1) measure("Direct call", count, () => handlers[0]!(42));
    measure(`Map of Sets, ${count}`, count, () => send("trade", price(42)));
    measure(`Local raw, ${count}`, count, () => input.raw("trade", 42));
    measure(`Local emit, ${count}`, count, () => input.emit("trade", 42));
    measure(`JSON + Map of Sets, ${count}`, count, () => {
      const packet: unknown = JSON.parse(frame.data);
      if (
        packet &&
        typeof packet === "object" &&
        "event" in packet &&
        typeof packet.event === "string" &&
        "data" in packet
      )
        send(packet.event, price(packet.data));
    });
    measure(`WebSocket JSON, ${count}`, count, () => receive(frame));
    if (count !== 8) return;
    measure("Copy on send, 8", 8, () => {
      for (const handle of handlers.slice()) handle(42);
    });
    const extra = listeners(1)[0]!;
    measure("Map of Sets, add and remove at 8", 0, () => {
      const set = plain.get("trade")!;
      set.add(extra);
      set.delete(extra);
    });
    measure("Local, add and remove at 8", 0, () => trade.on(extra)());
    input.emit("trade", 42);
    if (checksum !== 8 * 42 || plain.get("trade")!.size !== 8)
      throw new Error("Listener count changed.");
  } finally {
    client.end();
  }
}

function routes() {
  const { make, sockets } = network();
  const feed = webSocket("wss://example.org", { quote: keyed(price) }, { make });
  const bytes = webSocket(
    "wss://example.org",
    { trade: price },
    {
      make,
      protocol: {
        read: (data) => {
          if (data instanceof ArrayBuffer) return { event: "trade", data: new Uint8Array(data)[0] };
        },
      },
    },
  );
  const client = createClient({ feed, bytes });
  const [handle] = listeners(1);
  client.events.feed.quote("NOVA").on(handle!);
  client.events.bytes.trade.on(handle!);
  for (const socket of sockets) socket.open();
  const text = sockets[0]!.listeners.get("message")!;
  const byte = sockets[1]!.listeners.get("message")!;
  try {
    measure("WebSocket binary, 1", 1, () => byte(binary));
    measure("WebSocket JSON keyed, 1", 1, () => text(quote));
    for (let i = 0; i < 128; i++) client.events.feed.quote(String(i)).on(handle!);
    measure("Same with 128 quiet channels", 1, () => text(quote));
  } finally {
    client.end();
  }
}

async function stream() {
  const data = "A temperature of 19 °C";
  const block = new TextEncoder().encode(`event: reading\r\ndata: ${data}\r\n\r\n`.repeat(256));
  const chunks = [block.subarray(0, 127), block.subarray(127)];
  const samples = [],
    count = 256 * 256;
  for (let round = -warmups; round < rounds; round++) {
    let sent = 0,
      received = 0;
    const done = Promise.withResolvers<void>();
    const body = new ReadableStream({
      pull(controller) {
        if (sent === 256 * chunks.length) controller.close();
        else controller.enqueue(chunks[sent++ % chunks.length]);
      },
    });
    const feed = sse(
      "https://example.org",
      { reading: String },
      {
        fetch: () =>
          Promise.resolve(new Response(body, { headers: { "Content-Type": "text/event-stream" } })),
      },
    );
    const client = createClient({ feed }, { onError: done.reject });
    try {
      checksum = 0;
      const start = performance.now();
      client.events.feed.reading.on((text) => {
        checksum += text.length;
        if (++received === count) done.resolve();
      });
      await done.promise;
      const ms = performance.now() - start;
      if (checksum !== count * data.length) throw new Error(`Wrong SSE checksum ${checksum}.`);
      if (round >= 0) samples.push(ms);
    } finally {
      client.end();
    }
  }
  report("SSE parse and deliver, 1", samples, count, 256 * block.length);
}

console.log(`${cpus()[0]?.model}, ${platform()} ${release()}, ${arch()}, Bun ${Bun.version}`);
console.log(`${warmups} warmups, ${rounds} rounds, ${sends} sends or add/remove pairs per round.`);
console.log(
  `JSON: ${frame.data.length} bytes, ${quote.data.length} keyed. Binary: 1 byte. SSE: 65536 events in 512 chunks.`,
);
console.log("| Path, listeners | Median ns/op | Range ns/op | Throughput | Checksum |");
console.log("| --- | ---: | ---: | ---: | ---: |");
for (const count of [1, 2, 8, 32]) fanout(count);
routes();
await stream();
