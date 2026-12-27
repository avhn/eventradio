import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import manifest from "../package.json";
import { examples, reference } from "../scripts/api.js";
import { compile, patience } from "./compile.js";

const root = join(import.meta.dir, "..");
const files = (pattern: string) => [...new Bun.Glob(pattern).scanSync(root)];
const read = (path: string) => Bun.file(join(root, path)).text();
const documents = [...files("*.md"), ...files("docs/*.md"), "llms.txt"];
const markdown = await read("docs/api.md");
const readme = await read("README.md");
const github = "https://github.com/avhn/eventradio/blob/main/";
const raw = "https://raw.githubusercontent.com/avhn/eventradio/main/";

function run(args: string[], cwd = root) {
  const result = Bun.spawnSync([process.execPath, ...args], { cwd });
  const output = result.stdout.toString() + result.stderr.toString();
  expect(result.exitCode, output).toBe(0);
  return output.trim();
}

// Require a check for each new language or fence style instead of skipping it.
function blocks(text: string, path: string) {
  const matches = [...text.matchAll(/^```tsx?\n([^]*?)^```$/gm)];
  expect(text.match(/^ *(?:```|~~~)/gm) ?? [], path).toHaveLength(matches.length * 2);
  return matches.map((match) => match[1]!);
}

test("the API reference matches the doc comments (run `bun run docs`)", async () => {
  expect(markdown).toBe(await reference());
});

test(
  "the reference declarations fit together and each example compiles on its own",
  async () => {
    const sources = examples(markdown);
    const declarations = blocks(markdown, "docs/api.md").filter((code) => !sources.includes(code));
    expect(declarations).toHaveLength(markdown.match(/^### /gm)!.length);
    expect(sources.length).toBeGreaterThanOrEqual(declarations.length);
    // Names such as Input and useValue belong to their own framework module.
    const shared: string[] = [];
    const separate: string[] = [];
    for (const section of markdown.split(/^## `/m).slice(1)) {
      const body = blocks(section, "docs/api.md")
        .filter((code) => !sources.includes(code))
        .join("\n");
      if (!/^eventradio\/(angular|react|solid|svelte|vue)`/.test(section)) {
        shared.push(body);
        continue;
      }
      const imports = [
        'import type { Channel, Connection, Health, Stop, Store } from "eventradio";',
      ];
      if (section.startsWith("eventradio/angular`"))
        imports.push('import type { Injector, Signal } from "@angular/core";');
      if (section.startsWith("eventradio/vue`")) imports.push('import type * as vue from "vue";');
      separate.push([...imports, body].join("\n"));
    }
    expect(await compile([`export {};\n${shared.join("\n")}`, ...separate, ...sources])).toContain(
      "No type errors",
    );
  },
  patience,
);

test("the adapter examples run every check and import only the helpers they use", () => {
  const samples = examples(markdown);
  const checks = samples.filter((code) => code.includes("checkAdapter("));
  expect(checks).toHaveLength(2);
  for (const code of checks) expect(run(["-e", code])).toBe("");
  const orders = samples.find((code) => code.includes(": QueryKey ="));
  expect(orders).toBeDefined();
  expect(orders).not.toContain('from "eventradio/resume"');
  expect(checks.find((code) => code.includes("local("))).not.toContain('from "eventradio"');
});

test("the local example delivers the event it sends", () => {
  const code = examples(markdown).find((example) => example.includes('from "eventradio/local"'));
  if (!code) throw new Error("Include an example for local.");
  expect(run(["-e", code])).toBe("3");
});

test(
  "each block in the README, llms.txt and the other guides compiles separately",
  async () => {
    const sources: string[] = [];
    for (const path of documents) {
      if (path === "docs/api.md" || path === "docs/recipes.md") continue;
      const snippets = blocks(await read(path), path).filter(
        (code) => path !== "docs/moving.md" || /^(?:import|export) /m.test(code),
      );
      if (path === "README.md" || path === "llms.txt")
        expect(snippets.length, path).toBeGreaterThan(3);
      sources.push(...snippets);
    }
    expect(await compile(sources)).toContain("No type errors");
  },
  patience,
);

test("the excerpts in the moving guide are lines of programs that the example runs", async () => {
  const lines = (code: string) =>
    code
      .split("\n")
      .map((line) => line.trim().replace(/^export (?=const)/, ""))
      .filter((line) => line && !line.startsWith("//"));
  const programs = new Set<string>();
  for (const path of new Bun.Glob("examples/moving/*/*.ts").scanSync(root))
    if (!path.includes("node_modules"))
      for (const line of lines(await read(path))) programs.add(line);
  const excerpts = blocks(await read("docs/moving.md"), "docs/moving.md").filter(
    (code) => !/^(?:import|export) /m.test(code),
  );
  expect(excerpts.length).toBeGreaterThan(10);
  // The programs spread these over several lines, for a local server or with a handle for commands.
  expect(excerpts.flatMap(lines).filter((line) => !programs.has(line))).toEqual([
    "const inbox = webSocket(url, { unread: latest(count), mail });",
    "const inbox = webSocket(url, { unread: latest(count) }, { protocol: notices });",
    "return { url: `wss://${host}/parties/main/inbox?${query}` };",
    'const inbox = sse("/events", {',
    "{ protocol },",
  ]);
});

test(
  "the quick start receives the count from its own server",
  () => {
    const [server, client] = blocks(readme, "README.md");
    // Let the OS choose a free port. Keep the server and client in separate scopes.
    const code = `
      const port = (() => {
        ${server!.replace("port: 3000", "port: 0")}
        return server.port;
      })();
      ${client!.replace('"ws://127.0.0.1:3000"', "`ws://127.0.0.1:${port}`")}
      setTimeout(() => process.exit(1), 5000);
      unread.on(() => { stop(); live.end(); process.exit(0); });`;
    expect(run(["-e", code])).toMatch(/^\d+ unread$/);
  },
  patience,
);

function section(text: string, heading: string) {
  const body = text.split(/^## /m).find((part) => part.startsWith(`${heading}\n`));
  if (!body) throw new Error(`Missing section: ${heading}`);
  return body;
}

test("the silence and hub guides point to a reader that accepts the hub's text pong", async () => {
  const start = section(readme, "Quick start");
  expect(start).toContain("silenceMs");
  expect(start).toContain("ping");
  for (const guide of [
    start,
    section(readme, "Send from your server"),
    section(await read("docs/server.md"), "A server and a client in one file"),
    section(await read("llms.txt"), "Session rules and common mistakes"),
  ]) {
    expect(guide).toContain("`pong`");
    expect(guide).toContain("recipes.md#a-hub-on-bun)");
  }
});

test("both HTTP recipes point to the example that stops after one answer", async () => {
  const recipes = await read("docs/recipes.md");
  for (const heading of ["From polling to server-sent events", "Server-sent events"]) {
    expect(section(recipes, heading)).toContain("(moving.md#one-request-with-one-answer)");
  }
});

test("the one-answer POST rejects a redirect without following it", async () => {
  const sample = blocks(await read("docs/moving.md"), "docs/moving.md").find((code) =>
    code.includes("live.events.reply.done.on("),
  );
  const code = `
    async function fetch(url, init) {
      console.log(init.method, init.body, init.redirect);
      return new Response(null, { status: 307, headers: { Location: "/reply" } });
    }
    ${sample}
    await ask("http://localhost/ask", "Hello").catch(() => console.log("rejected"));`;
  expect(run(["-e", code])).toBe("POST Hello manual\nrejected");
});

test("the polling guides distinguish a rejected ordered change from an ordinary rejection", async () => {
  for (const guide of [
    markdown.split("### `Answer`")[1]!.split("### ")[0]!,
    section(await read("docs/architecture.md"), "Polling"),
    section(await read("docs/recipes.md"), "From polling to server-sent events"),
    section(await read("llms.txt"), "Poll until the server can stream"),
  ]) {
    expect(guide).toContain("`ordered`");
    expect(guide).toContain("old stream cursor");
  }
});

test("the compatibility guide lists the package peers and deprecated options", async () => {
  const guide = await read("docs/compatibility.md");
  const rows = guide.split("\n").filter((line) => line.startsWith("|"));
  for (const [name, versions] of Object.entries(manifest.peerDependencies)) {
    const row = rows.find((line) => line.includes(`\`${name}\``));
    expect(row, name).toContain(versions.replaceAll("|", "\\|"));
    expect(row, name).toContain(
      manifest.devDependencies[name as keyof typeof manifest.peerDependencies],
    );
  }
  for (const [, replacement, name] of markdown.matchAll(
    /@deprecated Use (\w+).*\n\s*readonly (\w+)\?/g,
  )) {
    const row = rows.find((line) => line.includes(`\`${name}\``));
    expect(row, name).toContain(`\`${replacement}\``);
  }
  expect(readme).toContain("(docs/compatibility.md)");
  expect(await read("llms.txt")).toContain("(docs/compatibility.md)");
});

test("the protocol example drops a pending reload and queued work on logout", async () => {
  const sample = blocks(await read("docs/protocols.md"), "docs/protocols.md").find((code) =>
    code.includes("function follow<"),
  );
  const code = `${sample}
    import { createClient } from "eventradio";
    import { local } from "eventradio/local";
    const bus = local({ changed: Number });
    const live = createClient({ inbox: bus.source });
    const answer = Promise.withResolvers<number>();
    let reads = 0;
    follow(live.events.inbox.changed, () => { reads++; return answer.promise; }, console.log);
    bus.emit("changed", 1);
    live.end();
    answer.resolve(3);
    await answer.promise;
    console.log(reads, "read");`;
  expect(run(["-e", code])).toBe("1 read");
});

test("the history examples use the assigned epoch even on two starts in the same millisecond", async () => {
  const samples = blocks(await read("docs/server.md"), "docs/server.md");
  const balance = samples.find((code) => code.includes('mode: "dense"'))!;
  const staff = samples.find((code) => code.includes("const staff = createStream"))!;
  // Exercise the hub without starting the HTTP server or the client.
  const code = `
    import { fakeClock } from "eventradio/testing";
    const Date = { now: fakeClock([0], 1000).now };
    const reserveEpoch = async () => Number(Bun.argv[2]);
    ${balance.split("Bun.serve")[0]}
    ${staff}
    const request = new Request("http://localhost/history?event=delta&key=NOVA");
    const snapshot = await (await hub.respond(request, "NOVA")).json();
    console.log(snapshot.at.epoch, staff.publish("note", "Ready").epoch);`;
  for (const epoch of ["1000", "1001"]) {
    expect(run(["-e", code, "balance.ts", epoch])).toBe(`${epoch} ${epoch}`);
  }
});

test("the login-bound stream still requires GET and closes on logout", async () => {
  const sample = blocks(await read("docs/server.md"), "docs/server.md").find((code) =>
    code.includes("function serve(request: Request, ended: AbortSignal)"),
  );
  const code = `${sample}
    const login = new AbortController();
    const url = "http://localhost/inbox";
    const post = serve(new Request(url, { method: "POST" }), login.signal);
    const consumed = new Request(url, { method: "POST", body: "already read" });
    await consumed.text();
    const rejected = serve(consumed, login.signal);
    const get = serve(new Request(url), login.signal);
    login.abort();
    console.log(post.status, rejected.status, get.status, (await get.body.getReader().read()).done);`;
  expect(run(["-e", code])).toBe("405 405 200 true");
});

test("the offline examples run without a server", async () => {
  const usage = blocks(await read("llms.txt"), "llms.txt");
  const guide = blocks(readme, "README.md");
  function execute(sources: string[], entry: string) {
    const code = sources.find((source) => source.includes(`from "eventradio/${entry}"`));
    if (!code) throw new Error(`Include an example for ${entry}.`);
    return run(["-e", code]);
  }
  expect(execute(usage, "local")).toBe("false\ntrue");
  expect(execute(usage, "testing")).toBe("");
  expect(execute(guide, "local")).toBe("Inbox\nSent");
  expect(execute(guide, "testing")).toBe("3\ntransport\nstale\n0");
});

test(
  "every recipe is an exact copy and compiles with its real imports",
  async () => {
    const text = await read("docs/recipes.md");
    const links = [
      ...text.matchAll(/^\[([\w./-]+)\]\(([^)]+)\)\n\n```(tsx?|svelte|vue)\n([^]*?)^```$/gm),
    ];
    expect(text.match(/^ *(?:```|~~~)/gm)).toHaveLength(links.length * 2);
    const html = Bun.markdown.html(text, { headings: true });
    const rendered = [...html.matchAll(/<pre><code class="language-([^"]+)">/g)];
    expect(rendered.map((block) => block[1])).toEqual(links.map((link) => link[3]));
    const paths = links.map((link) => link[1]!);
    expect(paths.sort()).toEqual(
      [...files("examples/recipes/*.{ts,tsx,svelte,vue}"), "tests/inbox.test.tsx"].sort(),
    );
    for (const [, path, url, language, code] of links) {
      expect(url).toBe(github + path);
      expect(path!.endsWith(`.${language}`)).toBe(true);
      expect(code, path).toBe(await read(path!));
    }
    // The Vue and Svelte suites compile and mount the single-file components.
    const typescript = paths.filter((path) => /\.tsx?$/.test(path));
    expect(run(["check", "--no-script", ...typescript])).toContain("No type errors");
  },
  patience,
);

function anchors(text: string) {
  // GitHub drops punctuation before turning spaces into hyphens.
  const headings = text.replace(/^```[^]*?^```$/gm, "").matchAll(/^#+ (.+)$/gm);
  return [...headings].map(([, title]) =>
    title!
      .toLowerCase()
      .replace(/[^\p{L}\p{N}\s_-]/gu, "")
      .replaceAll(" ", "-"),
  );
}

test("links, images and heading anchors resolve in the repository and the package", async () => {
  const packed = ["README.md", "LICENSE", ...manifest.files];
  const ships = (file: string) =>
    packed.some((item) => file === item || file.startsWith(`${item}/`));
  const pages = new Map<string, { html: string; ids: string[] }>();
  for (const path of documents) {
    const text = await read(path);
    pages.set(path, { html: Bun.markdown.html(text, { headings: true }), ids: anchors(text) });
  }
  for (const [path, { html }] of pages) {
    for (const [, link] of html.matchAll(/\b(?:href|src|srcset)="([^"]+)"/g)) {
      const [address = "", anchor] = link!.split("#");
      const prefix = [github, raw].find((start) => address.startsWith(start));
      if (!prefix && /^https?:/.test(address)) continue;
      const target = prefix
        ? address.slice(prefix.length)
        : address
          ? join(dirname(path), address)
          : path;
      const where = `${path} links to ${link}`;
      expect(target.startsWith("../"), where).toBe(false);
      expect(await Bun.file(join(root, target)).exists(), where).toBe(true);
      if (ships(path) && !prefix) expect(ships(target), where).toBe(true);
      if (anchor) {
        expect(pages.get(target)?.ids, where).toContain(anchor);
        expect(pages.get(target)?.html, where).toContain(`id="${anchor}"`);
      }
    }
  }
});

test(
  "the size table and the core badge match a clean build",
  async () => {
    // verify runs tests alongside a build that replaces dist. Measure a private copy instead.
    const directory = await mkdtemp(join(tmpdir(), "eventradio-size-"));
    try {
      for (const name of ["scripts/size.ts", "README.md", "package.json"])
        await Bun.write(join(directory, name), Bun.file(join(root, name)));
      run([
        "build",
        "--root",
        "src",
        ...files("src/*.ts"),
        "--no-bundle",
        "--outdir",
        join(directory, "dist"),
      ]);
      const output = run(["scripts/size.ts"], directory);
      const bytes = /eventradio: \d+ bytes minified, (\d+) of/.exec(output)![1];
      const kb = (Number(bytes) / 1000).toFixed(1);
      expect(readme).toContain(`badge/core-${kb}%20kB%20gzip`);
      expect(readme).toContain(`alt="Core: ${kb} kB gzip"`);
    } finally {
      await rm(directory, { recursive: true });
    }
  },
  patience,
);

test("every API index link opens its export under the named entry point", () => {
  const html = Bun.markdown.html(markdown, { headings: true });
  const targets = new Map<string, { entry: string; name: string }>();
  let entry = "";
  for (const [, level, id, name] of html.matchAll(
    /<h([23]) id="([^"]+)"><a href="#[^"]+"><code>([^<]+)<\/code>[^<]*<\/a><\/h[23]>/g,
  )) {
    if (level === "2") entry = name!;
    else targets.set(id!, { entry, name: name! });
  }
  for (const [, path, links] of markdown.matchAll(/^- `([^`]+)`: (.+)$/gm)) {
    for (const [, name, anchor] of links!.matchAll(/\[`([^`]+)`\]\(#([^)]+)\)/g)) {
      expect(targets.get(anchor!), `${path}: ${name}`).toEqual({ entry: path!, name: name! });
    }
  }
});

test("the documented MCP request returns a summary from the in-memory recipe", async () => {
  const guide = await read("docs/debugging.md");
  const request = guide.match(/^ {4}(\{"jsonrpc":"2\.0".+\})$/m)?.[1];
  expect(request).toBeDefined();
  const result = Bun.spawnSync([process.execPath, "examples/recipes/mcp.ts"], {
    cwd: root,
    stdin: Buffer.from(`${request}\n`),
  });
  expect(result.exitCode, result.stderr.toString()).toBe(0);
  expect(JSON.parse(result.stdout.toString())).toMatchObject({
    id: 1,
    result: { resultType: "complete", structuredContent: { retained: 7, evicted: 0 } },
  });
});

test("the fault example delivers the delayed input and records its decision", () => {
  const code = examples(markdown).find((example) => example.includes("const noisy = faults("));
  if (!code) throw new Error("Include an example for faults.");
  expect(run(["-e", `${code}\nconsole.log(JSON.stringify(log));`])).toBe(
    '2\n[{"n":1,"event":"count","action":"delay"}]',
  );
});
