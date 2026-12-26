import { HubConnectionBuilder, HttpTransportType, LogLevel } from "@microsoft/signalr";
import { expect, test } from "bun:test";
import { createClient, keyed } from "eventradio";
import { signalR } from "eventradio/signalr";
import { setup } from "./helper.js";

// The direct WebSockets path in TransportProtocols.md and the JSON examples in HubProtocol.md.
function listen() {
  const calls: string[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, server) {
      const url = new URL(request.url);
      if (url.pathname !== "/prices" || url.searchParams.has("id"))
        return new Response(null, { status: 404 });
      if (
        url.searchParams.get("access_token") !== "ticket" &&
        request.headers.get("Authorization") !== "Bearer ticket"
      )
        return new Response(null, { status: 401 });
      if (!server.upgrade(request, { data: { ready: false } }))
        return new Response(null, { status: 400 });
    },
    websocket: {
      data: {} as { ready: boolean; stream?: string },
      message(socket, frame) {
        if (typeof frame !== "string" || !frame.endsWith("\x1e")) return socket.close(1007);
        for (const record of frame.slice(0, -1).split("\x1e")) {
          const message = JSON.parse(record) as Record<string, unknown>;
          if (!socket.data.ready) {
            if (message.protocol !== "json" || message.version !== 1) {
              socket.send('{"error":"Use version 1 of the JSON hub protocol."}\x1e');
              return socket.close(1000);
            }
            calls.push("handshake");
            socket.data.ready = true;
            socket.send(
              '{}\x1e{"type":6}\x1e{"type":51}\x1e{"type":1,"target":"Line","arguments":["welcome"]}\x1e',
            );
            continue;
          }
          const { type, invocationId, target, arguments: args } = message;
          if (type === 6) {
            calls.push("ping");
            continue;
          }
          if (type === 7) continue;
          if (type === 5 && socket.data.stream && invocationId === socket.data.stream) {
            calls.push("cancel");
            socket.send(
              `{"type":3,"invocationId":${JSON.stringify(invocationId)}}\x1e{"type":7,"allowReconnect":false}\x1e`,
            );
            return socket.close(1000);
          }
          if (!Array.isArray(args)) return socket.close(1007);
          const id = JSON.stringify(invocationId);
          if (type === 1 && target === "Leave" && args[0] === "red") {
            calls.push("leave");
            // The Microsoft client sends this without an id and gets no answer.
            if (id) socket.send(`{"type":3,"invocationId":${id},"result":null}\x1e`);
            continue;
          }
          if (typeof invocationId !== "string") return socket.close(1007);
          if (type === 1 && target === "Join") {
            if (args[0] === "blue") {
              calls.push("denied");
              socket.send(`{"type":3,"invocationId":${id},"error":"Not a member."}\x1e`);
            } else if (args[0] === "red") {
              calls.push("joined");
              socket.send(
                `{"type":1,"target":"Quote","arguments":["red",17]}\x1e{"type":3,"invocationId":${id},"result":null}\x1e`,
              );
            } else return socket.close(1007);
          } else if (type === 4 && target === "Count" && args[0] === "walks") {
            calls.push("watch");
            socket.data.stream = invocationId;
            socket.send(`{"type":2,"invocationId":${id},"item":3}\x1e`);
          } else if (type === 4 && target === "Count" && args[0] === "runs") {
            calls.push("stream");
            socket.send(
              `{"type":2,"invocationId":${id},"item":1}\x1e{"type":2,"invocationId":${id},"item":2}\x1e{"type":3,"invocationId":${id}}\x1e`,
            );
          } else return socket.close(1007);
        }
      },
    },
  });
  return { server, url: `http://127.0.0.1:${server.port}/prices`, calls };
}

test("the same hub accepts the Microsoft client and eventradio without negotiation", async () => {
  const { server, url, calls } = listen();
  const client = new HubConnectionBuilder()
    .withUrl(url, {
      skipNegotiation: true,
      transport: HttpTransportType.WebSockets,
      accessTokenFactory: () => "ticket",
    })
    .configureLogging(LogLevel.None)
    .build();
  const reference: unknown[] = [];
  client.on("Line", (text: string) => {
    reference.push(text);
  });
  client.on("Quote", (key: string, value: number) => {
    reference.push(key, value);
  });
  const time = setup();
  const prices = signalR(
    url,
    { Line: String, Quote: keyed(Number), Count: keyed(Number) },
    {
      accessToken: () => "ticket",
      keepMs: 0,
      leave: ({ key }) => ({ target: "Leave", arguments: [key] }),
      join({ event, key }) {
        if (event === "Quote") return { target: "Join", arguments: [key] };
        if (event === "Count") return { target: "Count", arguments: [key], stream: true };
      },
    },
  );
  const live = createClient({ prices }, time);
  try {
    await client.start();
    await client.invoke("Join", "red");
    const denial = await client.invoke<void>("Join", "blue").catch((cause: unknown) => cause);
    expect(denial).toMatchObject({ message: "Not a member." });
    await new Promise<void>((complete, error) => {
      client
        .stream<number>("Count", "runs")
        .subscribe({ next: (n) => reference.push(n), error, complete });
    });
    await client.send("Leave", "red");
    await new Promise<void>((resolve, reject) => {
      client.onclose((error) => (error ? reject(error) : resolve()));
      const watch = client.stream<number>("Count", "walks").subscribe({
        next(n) {
          reference.push(n);
          watch.dispose();
        },
        error: reject,
        complete: () => reject(new Error("The hub completed the stream before cancellation.")),
      });
    });
    expect(reference).toEqual(["welcome", "red", 17, 1, 2, 3]);
    // The Microsoft client pings on startup. Our first ping comes after keepAliveMs.
    expect(calls).toContain("ping");
    const expected = calls.filter((call) => call !== "ping");
    expect(expected).toEqual([
      "handshake",
      "joined",
      "denied",
      "stream",
      "leave",
      "watch",
      "cancel",
    ]);
    calls.length = 0;

    const seen: unknown[] = [];
    const { Line, Quote, Count } = live.events.prices;
    const finished = Promise.withResolvers<void>();
    const count = Count("runs");
    Line.on((text) => seen.push(text));
    const leave = Quote("red").on((price) => seen.push("red", price));
    Quote("blue").on(() => {});
    count.status.subscribe(() => {
      if (count.status.getSnapshot().phase === "ended") finished.resolve();
    });
    count.on((n) => seen.push(n));
    await finished.promise;
    expect(Quote("blue").status.getSnapshot().phase).toBe("refused");
    time.clock.advance(15000);
    leave();
    const closed = Promise.withResolvers<void>();
    live.status.prices.subscribe(() => {
      const { phase } = live.status.prices.getSnapshot();
      if (phase !== "open") closed.resolve();
    });
    const cancel = Count("walks").on((n) => {
      seen.push(n);
      cancel();
    });
    await closed.promise;
    expect(live.status.prices.getSnapshot().phase).toBe("ended");
    expect(seen).toEqual(reference);
    expect(time.errors).toMatchObject([{ code: "refused", event: "Quote" }]);
    expect(calls).toContain("ping");
    expect(calls.filter((call) => call !== "ping")).toEqual(expected);
  } finally {
    live.end();
    await client.stop();
    await server.stop(true);
  }
  expect(time.clock.pending()).toBe(0);
});
