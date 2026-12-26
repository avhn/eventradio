import { expect, test } from "bun:test";
import { createClient } from "eventradio";
import { fakeClock } from "eventradio/testing";
import { pricesAt, servePrices } from "../examples/recipes/server-bun.js";
import { NoteRoom } from "../examples/recipes/server-worker.js";

test("a Bun server confirms a live client subscription and answers its heartbeat", async () => {
  const { hub, options } = servePrices();
  const server = Bun.serve(options);
  const clock = fakeClock();
  const received = Promise.withResolvers<number>();
  const live = createClient(
    { market: pricesAt(`ws://127.0.0.1:${server.port}`) },
    {
      clock,
      onError(problem) {
        // A reply to the next command proves that the pong has already arrived.
        if (problem.code === "refused") void hub.publish("quote", "NOVA", 42);
        else received.reject(problem.message);
      },
    },
  );
  const quote = live.events.market.quote("NOVA");
  const unwatch = quote.status.subscribe(() => {
    if (quote.status.getSnapshot().phase !== "active") return;
    clock.advance(10000);
    live.events.market.quote("LIME").on(() => received.reject(new Error("Expected denial.")));
  });
  try {
    quote.on(received.resolve);
    expect(await received.promise).toBe(42);
    clock.advance(10000);
    expect(live.status.market.getSnapshot().phase).toBe("open");
  } finally {
    unwatch();
    live.end();
    await server.stop(true);
  }
  expect(clock.pending()).toBe(0);
});

// Run the actual recipe under its host runtime. Do not resolve ws to Bun's built-in shim.
async function checkHost(command: string[], start: string, stop: string) {
  const entry = `${import.meta.dir}/hub-host.js`;
  const result = await Bun.build({
    entrypoints: [entry],
    target: "node",
    external: ["ws"],
    files: {
      [entry]: `
      ${start}
      const socket = new WebSocket("ws://127.0.0.1:" + port);
      try {
        const message = await new Promise((resolve, reject) => {
          socket.onopen = () => socket.send('{"join":"note","id":1}');
          socket.onerror = reject;
          socket.onmessage = ({ data }) => {
            if (data === '{"type":"joined","id":1}') hub.publish("note", "hello").catch(reject);
            else resolve(data);
          };
        });
        console.log(message);
      } finally {
        socket.close();
        ${stop}
      }
    `,
    },
  });
  if (!result.success) throw new AggregateError(result.logs);
  const run = Bun.spawnSync(command, {
    cwd: import.meta.dir,
    stdin: new Uint8Array(await result.outputs[0]!.arrayBuffer()),
    timeout: 4000,
  });
  expect(run.exitCode, run.stderr.toString()).toBe(0);
  expect(run.stdout.toString().trim()).toBe('{"event":"note","data":"hello"}');
}

test("Node.js ws delivers text frames through its real message events", () =>
  checkHost(
    ["node", "--input-type=module"],
    `import { WebSocketServer } from "ws";
   import { serveNotes } from "../examples/recipes/server-ws.ts";
   const server = new WebSocketServer({ host: "127.0.0.1", port: 0, maxPayload: 4096 });
   const { hub, connection } = serveNotes();
   server.on("connection", connection);
   await new Promise(resolve => server.once("listening", resolve));
   const { port } = server.address();`,
    "server.close();",
  ));

test.skipIf(!Bun.which("deno"))("Deno upgrades a request and delivers the joined channel", () =>
  checkHost(
    ["deno", "run", "--no-config", "--no-remote", "--no-npm", "--allow-net=127.0.0.1", "-"],
    `import { denoNotes } from "../examples/recipes/server-deno.ts";
   const { hub, fetch } = denoNotes(Deno.upgradeWebSocket);
   const server = Deno.serve({ hostname: "127.0.0.1", port: 0, onListen() {} }, fetch);
   const { port } = server.addr;`,
    "await server.shutdown();",
  ),
);

test("a hibernating room reconnects old sockets instead of trusting stale permissions", async () => {
  const closed: number[] = [];
  const sent: string[] = [];
  const socket = {
    send(text: string) {
      sent.push(text);
    },
    close(code: number) {
      closed.push(code);
    },
  };
  const active: (typeof socket)[] = [];
  const state = {
    getWebSockets: () => active,
    acceptWebSocket(client: typeof socket) {
      active.push(client);
    },
  };
  const room = new NoteRoom(state);
  room.accept(socket);
  room.webSocketMessage(socket, '{"join":"note","id":1}');
  await room.hub.publish("note", "one");
  expect(sent).toEqual(['{"type":"joined","id":1}', '{"event":"note","data":"one"}']);
  active.unshift({
    ...socket,
    close() {
      throw new Error("Already closed.");
    },
  });
  const restored = new NoteRoom(state);
  expect(closed).toEqual([4001]);
  restored.webSocketMessage(socket, '{"join":"note","id":2}');
  await restored.hub.publish("note", "two");
  expect(sent).toHaveLength(2);
  const fresh = { ...socket };
  restored.accept(fresh);
  restored.webSocketMessage(fresh, '{"join":"note","id":1}');
  restored.webSocketError(fresh);
  restored.webSocketClose(fresh);
  await restored.hub.publish("note", "three");
  expect(sent).toHaveLength(3);
});

function native(script: string): unknown {
  const run = Bun.spawnSync([process.execPath, `${import.meta.dir}/${script}`], {
    cwd: import.meta.dir,
    timeout: 4000,
  });
  expect(run.exitCode, run.stderr.toString()).toBe(0);
  return JSON.parse(run.stdout.toString());
}

test("one client resumes both transports after a restart and detects a lost history on both", () => {
  expect(native("server-restart.ts")).toEqual({ live: [10, 30, 40], resumed: [10, 20, 30, 40] });
});

test("native HTTP replay bridges a gap while the same server sends the next change live", () => {
  expect(native("hub-recovery.ts")).toEqual({
    accepted: [2, 3],
    balance: 125,
    live: { at: { epoch: 3, seq: 4 }, data: 8 },
    expired: "expired",
    latest: { at: { epoch: 3, seq: 4 }, state: 133 },
  });
});
