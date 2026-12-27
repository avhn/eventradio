import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type RequestListener } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { text } from "node:stream/consumers";

async function events(handler: RequestListener) {
  const server = createServer(handler);
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Check the local server port.");
  return {
    server,
    url: `http://127.0.0.1:${address.port}/`,
    stop() {
      server.closeAllConnections();
      server.close();
    },
  };
}

function run(...args: string[]) {
  const child = Bun.spawn([process.execPath, join(import.meta.dir, "../src/cli.ts"), ...args], {
    stdout: "pipe",
    stderr: "pipe",
    stdin: "ignore",
  });
  const result = Promise.all([child.exited, text(child.stdout), text(child.stderr)]).then(
    ([code, out, error]) => ({ code, out, error }),
  );
  return { child, result };
}

test("help explains both commands and invalid arguments never print credentials", async () => {
  const help = await run("--help").result;
  expect(help.code).toBe(0);
  for (const word of ["listen", "mcp", "--join", "--header", "--json", "--count", "--timeout"])
    expect(help.out).toContain(word);
  expect(await run("listen", "http://127.0.0.1:1/", "--json", "--help").result).toEqual(help);
  for (const args of [
    ["mcp"],
    ["listen", "file:///private"],
    ["listen", "https://private@example.org"],
    ...[
      ["--count", "0"],
      ["--timeout", "-1"],
      ["--header", "private"],
      ["--join", "--private"],
      ["--private"],
    ].map((flags) => ["listen", "http://127.0.0.1/?token=private", ...flags]),
  ]) {
    const { code, out, error } = await run(...args).result;
    expect(code).toBe(2);
    expect(out).toBe("");
    expect(error).toContain("--help");
    expect(error).not.toContain("private");
  }
});

test("mcp rejects a missing or invalid file at startup without quoting it on either stream", async () => {
  for (const path of ["missing-private-report.json", "cli.test.ts"]) {
    const { code, out, error } = await run("mcp", join(import.meta.dir, path)).result;
    expect(code).toBe(1);
    expect(out).toBe("");
    expect(error).toContain("Choose a version 1 JSON report");
    expect(error).not.toContain(path);
  }
});

test("listen reads named SSE events with request headers, counts events and redacts echoes", async () => {
  const headers: unknown[] = [];
  const server = await events((request, response) => {
    headers.push(request.headers.authorization);
    response.writeHead(200, { "Content-Type": "text/event-stream" });
    response.end(
      "data: skipped\n\nevent: news\ndata: first\ndata: line\n\nevent: news\ndata: private\n\nevent: news\ndata: queryValue\n\nevent: news\ndata: x-custom-name\n\nevent: news\ndata: extra\n\n",
    );
  });
  const { child, result } = run(
    "listen",
    `${server.url}?token=queryValue`,
    "--join",
    "news",
    "--header",
    "Authorization: Bearer private",
    "--header",
    "X-Custom-Name: other",
    "--json",
    "--count",
    "4",
    "--timeout",
    "3000",
  );
  try {
    const { code, out, error } = await result;
    expect(headers).toEqual(["Bearer private"]);
    expect(error).toBe("");
    expect(code).toBe(0);
    const lines = out.trim().split("\n");
    expect(lines).toHaveLength(4);
    expect(JSON.parse(lines[0]!)).toEqual({ event: "news", data: "first\nline" });
    expect(out).not.toMatch(/private|queryValue|authorization|x-custom-name/i);
  } finally {
    child.kill();
    server.stop();
  }
});

test("JSON output keeps public route names but hides credentials echoed by the stream", async () => {
  const server = await events((_, response) => {
    response.writeHead(200, { "Content-Type": "text/event-stream" });
    response.end('data: hello\n\ndata: queryPart\n\ndata: {"client_secret":"private"}\n\n');
  });
  const { child, result } = run(
    "listen",
    `${server.url}?access_token=Bearer%20queryPart`,
    "--header",
    "X-Flag: d",
    "--json",
    "--count",
    "3",
    "--timeout",
    "3000",
  );
  try {
    const { code, out, error } = await result;
    expect(code).toBe(0);
    expect(error).toBe("");
    expect(
      out
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line) as unknown),
    ).toEqual([
      { event: "message", data: "hello" },
      { event: "message", data: "[redacted]" },
      { event: "message", data: "[redacted]" },
    ]);
  } finally {
    child.kill();
    server.stop();
  }
});

test("listen escapes terminal controls after redaction in text and JSON", async () => {
  const codes = [
    ...Array.from({ length: 33 }, (_, i) => 0x7f + i),
    0x61c,
    0x200e,
    0x200f,
    0x2028,
    0x2029,
    0x202a,
    0x202b,
    0x202c,
    0x202d,
    0x202e,
    0x2066,
    0x2067,
    0x2068,
    0x2069,
  ];
  const controls = String.fromCharCode(...codes);
  const escaped = codes.map((n) => `\\u${n.toString(16).padStart(4, "0")}`).join("");
  const prefix = 'é "\\u009b" \\';
  const data = `${prefix}${controls}2J\x1b[31m`;
  const host = await events((_, response) => {
    response.writeHead(200, { "Content-Type": "text/event-stream" });
    response.end(`data: ${data}\n\ndata: echoed\u009b\n\n`);
  });
  try {
    for (const json of [false, true]) {
      const { code, out, error } = await run(
        "listen",
        host.url + "?q=echoed%C2%9B",
        ...(json ? ["--json"] : []),
        "--count",
        "2",
        "--timeout",
        "3000",
      ).result;
      expect({ code, error }).toEqual({ code: 0, error: "" });
      expect([...controls, "\x1b"].some((c) => out.includes(c))).toBe(false);
      expect(out).toContain(escaped);
      if (json) {
        const [first, second] = out.split("\n");
        expect(JSON.parse(first!)).toEqual({ event: "message", data });
        expect(JSON.parse(second!)).toEqual({ event: "message", data: "[redacted]" });
      } else expect(out).toBe(`${prefix}${escaped}2J\\u001b[31m\n[redacted]\n`);
    }
  } finally {
    host.stop();
  }
});

test("listen escapes the joined event, key and nested JSON strings without changing values", async () => {
  const event = "quote\u202e";
  const key = "NOVA\u2069";
  const data = { "price\u2028": ["\u009dtitle\u009c", "\\u2028"] };
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, host) {
      if (!host.upgrade(request)) return new Response(null, { status: 400 });
    },
    websocket: {
      message(socket, message) {
        const { id } = JSON.parse(String(message)) as { id: number };
        socket.send(JSON.stringify({ type: "joined", id }));
        socket.send(JSON.stringify({ event, key, data }));
      },
    },
  });
  try {
    for (const json of [true, false]) {
      const { code, out, error } = await run(
        "listen",
        `ws://127.0.0.1:${server.port}`,
        "--join",
        `${event}:${key}`,
        ...(json ? ["--json"] : []),
        "--count",
        "1",
        "--timeout",
        "3000",
      ).result;
      expect({ code, error }).toEqual({ code: 0, error: "" });
      expect(/[\u202e\u2069\u2028\u009d\u009c]/.test(out)).toBe(false);
      expect(JSON.parse(out)).toEqual(json ? { event, key, data } : data);
    }
  } finally {
    await server.stop(true);
  }
});

test("listen makes the keyed WebSocket join, waits for the answer and filters other channels", async () => {
  const headers: unknown[] = [];
  let joinFrame: unknown;
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, host) {
      headers.push(request.headers.get("x-client"));
      if (!host.upgrade(request)) return new Response(null, { status: 400 });
    },
    websocket: {
      message(socket, message) {
        const value = JSON.parse(String(message)) as { id: number };
        joinFrame = value;
        socket.send(JSON.stringify({ type: "joined", id: value.id }));
        for (const key of ["skip", "NOVA"])
          socket.send(JSON.stringify({ event: "quote", key, data: 42 }));
      },
    },
  });
  const { child, result } = run(
    "listen",
    `ws://127.0.0.1:${server.port}`,
    "--header",
    "X-Client: private",
    "--join",
    "quote:NOVA",
    "--json",
    "--count",
    "1",
    "--timeout",
    "3000",
  );
  try {
    const { code, out, error } = await result;
    expect(error).toBe("");
    expect(code).toBe(0);
    expect(headers).toEqual(["private"]);
    expect(joinFrame).toMatchObject({ join: "quote", key: "NOVA" });
    expect(joinFrame).toHaveProperty("id");
    expect(JSON.parse(out)).toEqual({ event: "quote", key: "NOVA", data: 42 });
  } finally {
    child.kill();
    await server.stop(true);
  }
});

test("a WebSocket cannot supply data before it acknowledges the requested join", async () => {
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, host) {
      if (!host.upgrade(request)) return new Response(null, { status: 400 });
    },
    websocket: {
      message(socket) {
        socket.send(JSON.stringify({ event: "news", data: "early" }));
      },
    },
  });
  const { child, result } = run(
    "listen",
    `ws://127.0.0.1:${server.port}`,
    "--join",
    "news",
    "--count",
    "1",
    "--timeout",
    "3000",
  );
  try {
    const { code, out, error } = await result;
    expect(code).toBe(1);
    expect(out).toBe("");
    expect(error).toContain("join");
    expect(error).not.toContain("early");
  } finally {
    child.kill();
    await server.stop(true);
  }
});

test("a passive socket needs no named channel and Ctrl+C closes it", async () => {
  const closed = Promise.withResolvers<void>();
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, host) {
      if (!host.upgrade(request)) return new Response(null, { status: 400 });
    },
    websocket: {
      open(socket) {
        socket.send("hello");
      },
      message() {},
      close() {
        closed.resolve();
      },
    },
  });
  const child = Bun.spawn(
    [
      process.execPath,
      join(import.meta.dir, "../src/cli.ts"),
      "listen",
      `ws://127.0.0.1:${server.port}`,
    ],
    { stdout: "pipe", stderr: "pipe" },
  );
  try {
    const first = await child.stdout.getReader().read();
    if (first.done) throw new Error("The socket closed before delivering the message.");
    expect(first.value).toEqual(new TextEncoder().encode("hello\n"));
    child.kill("SIGINT");
    expect(await child.exited).toBe(130);
    expect(await text(child.stderr)).toBe("");
    await closed.promise;
  } finally {
    child.kill();
    await server.stop(true);
  }
});

for (const [path, expected] of [
  ["quiet", 124],
  ["first", 0],
] as const) {
  test(`listen exits after ${path === "quiet" ? "timeout" : "count"} even if the peer never answers close`, async () => {
    const host = await events((_, response) => response.end());
    let disconnect: (() => void) | undefined;
    host.server.on("upgrade", ({ headers }, socket) => {
      disconnect = () => socket.destroy();
      const key = headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
      const accept = createHash("sha1").update(key).digest("base64");
      socket.write(
        `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`,
      );
      if (path === "first") socket.write(Buffer.from([0x81, 2, 104, 105]));
      socket.on("error", () => {});
    });
    const { child, result } = run(
      "listen",
      host.url.replace("http:", "ws:"),
      "--count",
      "1",
      "--timeout",
      "250",
    );
    const guard = setTimeout(() => child.kill("SIGKILL"), 2000);
    try {
      const { code, out } = await result;
      expect(disconnect).toBeDefined();
      expect(code).toBe(expected);
      expect(out).toBe(path === "first" ? "hi\n" : "");
    } finally {
      clearTimeout(guard);
      child.kill();
      disconnect?.();
      host.stop();
    }
  });
}

async function closedReader(input: string, ...args: string[]) {
  const child = Bun.spawn([process.execPath, join(import.meta.dir, "../src/cli.ts"), ...args], {
    stdin: Buffer.from(input),
    stdout: "pipe",
    stderr: "pipe",
  });
  try {
    await child.stdout.cancel();
    const code = await child.exited;
    expect(code).toBe(1);
    expect(await text(child.stderr)).not.toMatch(/EPIPE|private|\bat .*:\d+/);
  } finally {
    child.kill();
  }
}

test("listen reports a broken pipe even when the last event satisfied the count", async () => {
  const host = await events((_, response) => {
    response.writeHead(200, { "Content-Type": "text/event-stream" });
    response.write("data: hi\n\n");
  });
  try {
    await closedReader("", "listen", host.url, "--count", "1", "--timeout", "1500");
  } finally {
    host.stop();
  }
});

test("mcp reports a broken pipe instead of treating it as a clean end of input", async () => {
  const dir = await mkdtemp(join(tmpdir(), "trace-"));
  try {
    const file = join(dir, "private.json");
    await Bun.write(file, JSON.stringify({ version: 1, evicted: 0, rows: [] }));
    await closedReader("{\n", "mcp", file);
  } finally {
    await rm(dir, { recursive: true });
  }
});

test("listen identifies a denied join without printing the key or a private event label", async () => {
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, host) {
      if (!host.upgrade(request)) return new Response(null, { status: 400 });
    },
    websocket: {
      message(socket, message) {
        const { id } = JSON.parse(String(message)) as { id: number };
        socket.send(JSON.stringify({ type: "denied", id, reason: "sensitive" }));
      },
    },
  });
  try {
    for (const event of ["quote", "private", "\x1b[31munsafe", "unsafe\u009b\u2028\u202e"]) {
      const { code, out, error } = await run(
        "listen",
        `ws://127.0.0.1:${server.port}?token=private`,
        "--join",
        `${event}:secretKey`,
        "--timeout",
        "1500",
      ).result;
      expect({ code, out }).toEqual({ code: 1, out: "" });
      expect(error).toContain(event === "quote" ? "quote" : "[redacted]");
      expect(error).toMatch(/denied.*permission/i);
      expect(error).not.toMatch(/private|sensitive|secretKey|unsafe/i);
    }
  } finally {
    await server.stop(true);
  }
});

test("listen distinguishes an HTTP refusal from a response that is not SSE", async () => {
  const host = await events((req, response) => {
    response.writeHead(req.url === "/denied" ? 403 : 200, { "Content-Type": "text/plain" });
    response.end("sensitive");
  });
  try {
    for (const [path, reason] of [
      ["denied", /HTTP 403.*permission/i],
      ["wrong", /text\/event-stream/],
    ] as const) {
      const { code, out, error } = await run(
        "listen",
        host.url + path,
        "--join",
        "news",
        "--header",
        "X-Private: hidden",
        "--timeout",
        "1500",
      ).result;
      expect({ code, out }).toEqual({ code: 1, out: "" });
      expect(error).toContain("news");
      expect(error).toMatch(reason);
      expect(error).not.toMatch(/sensitive|private|hidden|127\.0\.0\.1/i);
    }
  } finally {
    host.stop();
  }
});

test("a refusal and a deadline have different exit codes and neither logs the address or headers", async () => {
  const server = await events((request, response) => {
    if (request.url?.startsWith("/refused")) {
      response.writeHead(403);
      response.end("private");
    } else {
      response.writeHead(200, { "Content-Type": "text/event-stream" });
      response.write(": ready\n\n");
    }
  });
  try {
    for (const [path, expected] of [
      ["refused", 1],
      ["quiet", 124],
    ] as const) {
      const { code, out, error } = await run(
        "listen",
        `${server.url}${path}?token=private`,
        "--header",
        "X-Test: private",
        "--timeout",
        path === "quiet" ? "30" : "3000",
      ).result;
      expect(code).toBe(expected);
      expect(out).toBe("");
      expect(error).not.toMatch(/private|x-test|token/i);
    }
  } finally {
    server.stop();
  }
});

test("an unjoined WebSocket wraps the quick-start frame as raw JSON text", async () => {
  const frame = '{"event":"unread","data":3}';
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch(request, host) {
      if (!host.upgrade(request)) return new Response(null, { status: 400 });
    },
    websocket: {
      open(socket) {
        socket.send(frame);
      },
      message() {},
    },
  });
  const { child, result } = run(
    "listen",
    `ws://127.0.0.1:${server.port}`,
    "--json",
    "--count",
    "1",
  );
  try {
    expect(await result).toEqual({
      code: 0,
      out: JSON.stringify({ event: "message", data: frame }) + "\n",
      error: "",
    });
  } finally {
    child.kill();
    await server.stop(true);
  }
});

test("HTTP 204 completes a listener but cannot satisfy a requested count", async () => {
  const host = await events((_, response) => response.writeHead(204).end());
  try {
    for (const counted of [true, false]) {
      const { code, out, error } = await run(
        "listen",
        host.url,
        ...(counted ? ["--count", "1"] : []),
        "--timeout",
        "3000",
      ).result;
      expect(out).toBe("");
      expect(code).toBe(counted ? 1 : 0);
      if (counted) expect(error).toContain("--count");
      else expect(error).toBe("");
    }
  } finally {
    host.stop();
  }
});

test("a finite SSE stream succeeds only if it reaches the requested count", async () => {
  const server = await events((_, response) => {
    response.writeHead(200, { "Content-Type": "text/event-stream" });
    response.end("event: notice\ndata: text\n\n");
  });
  try {
    for (const count of ["1", "2"]) {
      const { code, out, error } = await run(
        "listen",
        server.url,
        "--join",
        "notice",
        "--count",
        count,
        "--timeout",
        "5000",
      ).result;
      expect(out).toBe("text\n");
      expect(code).toBe(count === "1" ? 0 : 1);
      if (count === "1") expect(error).toBe("");
      else expect(error).toContain("The stream for listen.notice failed");
    }
  } finally {
    server.stop();
  }
});
