// Use only the tarball, not the checkout's path aliases. Run `bun run consumer` after a build.
import { $ } from "bun";
import { cp, mkdir, mkdtemp, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { devDependencies, peerDependencies } from "../package.json";
import { examples } from "./api.js";

const root = join(import.meta.dir, "..");
const app = await mkdtemp(join(tmpdir(), "eventradio-consumer-"));
const tools = [
  "@graphql-typed-document-node/core",
  "@happy-dom/global-registrator",
  "@tanstack/query-core",
  "@testing-library/dom",
  "@testing-library/react",
  "@types/ws",
  "graphql",
  "happy-dom",
  "socket.io-client",
  "ws",
  "zod",
] as const;
const integrations = [
  "@angular/core",
  "@solidjs/web",
  "rxjs",
  "solid-js",
  "svelte",
  "vue",
] as const;
const typeTests = [
  "tests/types.ts",
  "tests/react.types.ts",
  "tests/socket-io.types.ts",
  "tests/hub.types.ts",
  "tests/server-sse.types.ts",
  ...["angular", "solid", "svelte", "vue"].map((name) => `tests/${name}.types.ts`),
];

// Bun checks the same project first. This second pass asks the oldest supported reader to
// check the declarations itself, including the cases that must remain type errors.
const compatibility = `
import ts from "typescript";
import { version } from "react";
import config from "./tsconfig.json";
// Keep the React 18 compatibility check independent of newer framework declarations.
config.exclude = [
  "examples/bindings", "examples/recipes/angular*.ts", "examples/recipes/solid-inbox.tsx",
  ...["angular", "solid", "svelte", "vue"].map(peer => "tests/" + peer + ".types.ts"),
];
if (ts.version !== "5.4.5" || version !== "18.3.1") throw new Error("Check the installed versions.");
const project = ts.parseJsonConfigFileContent(config, ts.sys, process.cwd());
const program = ts.createProgram(project.fileNames, project.options);
const diagnostics = [...project.errors, ...ts.getPreEmitDiagnostics(program)];
if (diagnostics.length) {
  console.error(ts.formatDiagnostics(diagnostics, {
    getCanonicalFileName: file => file,
    getCurrentDirectory: process.cwd,
    getNewLine: () => "\\n",
  }));
  process.exit(1);
}
console.log("React", version, "and TypeScript", ts.version, "checked", project.fileNames.length, "files.");`;

try {
  await $`bun pm pack --ignore-scripts --filename ${app}/eventradio.tgz`.cwd(root).quiet();
  const offline = process.env.BUN_CONFIG_OFFLINE ? ["--offline"] : [];
  const dependencies = { eventradio: "file:eventradio.tgz" };
  await Bun.write(
    `${app}/package.json`,
    JSON.stringify({ private: true, type: "module", dependencies }),
  );
  await $`bun install --ignore-scripts ${offline}`.cwd(app);
  for (const peer of Object.keys(peerDependencies)) {
    if (await Bun.file(`${app}/node_modules/${peer}/package.json`).exists())
      throw new Error(
        `Installing eventradio alone also installed ${peer}. Check the optional peers.`,
      );
  }
  await $`node --input-type=module -e 'import { createClient } from "eventradio"; createClient({}).end();'`.cwd(
    app,
  );
  await Bun.write(
    `${app}/package.json`,
    JSON.stringify({
      private: true,
      type: "module",
      dependencies: { ...dependencies, react: "18.3.1", "react-dom": "18.3.1" },
      devDependencies: {
        ...Object.fromEntries(tools.map((name) => [name, devDependencies[name]])),
        // Newer Node declarations require iterator types missing from TypeScript 5.4.
        "@types/node": "20.19.43",
        "@types/react": "18.3.18",
        "@types/react-dom": "18.3.5",
        typescript: "5.4.5",
      },
    }),
  );
  await Bun.write(
    `${app}/tsconfig.json`,
    JSON.stringify({
      compilerOptions: {
        target: "ES2022",
        module: "NodeNext",
        moduleResolution: "NodeNext",
        lib: ["ES2022", "DOM", "DOM.Iterable"],
        jsx: "react-jsx",
        strict: true,
        exactOptionalPropertyTypes: true,
        noUncheckedIndexedAccess: true,
        verbatimModuleSyntax: true,
        noEmit: true,
        types: [],
      },
      include: ["examples", ...typeTests],
    }),
  );
  for (const file of [
    "bunfig.toml",
    ...typeTests,
    "tests/server-events.ts",
    "tests/setup.ts",
    "tests/helper.ts",
    ...new Bun.Glob("tests/*.types.ts").scanSync(root),
    ...new Bun.Glob("tests/*.test.tsx").scanSync(root),
  ]) {
    await cp(join(root, file), join(app, file));
  }
  // The apps and the moving programs have packages of their own.
  await cp(join(root, "examples"), join(app, "examples"), {
    recursive: true,
    filter: (path) => !/examples[\\/](apps|moving)/.test(path),
  });
  await $`bun install --ignore-scripts --prefer-offline ${offline}`.cwd(app);
  // Use the exact installed peers without letting the consumer resolve eventradio from src.
  for (const name of integrations) {
    const path = join(app, "node_modules", name);
    await mkdir(dirname(path), { recursive: true });
    await symlink(join(root, "node_modules", name), path, "junction");
  }
  // Keep the original projection witness in an independent declaration package. A
  // distinct package id prevents the checker from unifying the two private symbols.
  const legacy = `${app}/node_modules/legacy-feed`;
  const previous = `${legacy}/node_modules/eventradio`;
  await Bun.write(
    `${previous}/package.json`,
    JSON.stringify({
      name: "eventradio",
      version: "0.1.0-compat",
      type: "module",
      types: "index.d.ts",
    }),
  );
  await Bun.write(
    `${previous}/index.d.ts`,
    `
    declare const projectionTypes: unique symbol;
    export interface Projection<T, S> { readonly [projectionTypes]: readonly [T, S] }
    export interface Source<E> { readonly "eventradio.v1.source": E }
  `,
  );
  await Bun.write(
    `${legacy}/package.json`,
    JSON.stringify({
      name: "legacy-feed",
      type: "module",
      types: "index.d.ts",
    }),
  );
  await Bun.write(
    `${legacy}/index.d.ts`,
    `
    import type { Projection, Source } from "eventradio";
    export declare const rule: Projection<number, number>;
    export declare const feed: Source<{ readonly count: typeof rule }>;
  `,
  );
  await Bun.write(
    `${app}/examples/legacy.ts`,
    `
    import { createClient, keyed, type Channel, type Payload } from "eventradio";
    import { local } from "eventradio/local";
    import { rule, feed } from "legacy-feed";
    const bus = local({ count: rule });
    const live = createClient({ feed, next: bus.source });
    const first: Channel<number> = live.events.feed.count;
    const second: Channel<number> = live.events.next.count;
    const sample: Payload<typeof rule> = 3;
    keyed(rule);
    bus.emit("count", sample);
    // @ts-expect-error Older projections still enforce their payload type.
    bus.emit("count", "three");
    first.on(n => n.toFixed());
    second.value.getSnapshot()?.toFixed();
  `,
  );
  const reference = await Bun.file(`${app}/node_modules/eventradio/docs/api.md`).text();
  await Promise.all(
    examples(reference).map((code, i) => {
      const folder = /from "eventradio\/(angular|solid|svelte|vue)"/.test(code)
        ? "bindings"
        : "api";
      return Bun.write(`${app}/examples/${folder}/${i}.tsx`, code);
    }),
  );
  await $`bun check`.cwd(app);
  await $`bun -e ${compatibility}`.cwd(app);

  // A worker or mobile host can supply an abort signal without the rest of the DOM.
  await Bun.write(
    `${app}/host.ts`,
    `
    import { createClient } from "eventradio";
    import { webSocket } from "eventradio/websocket";
    import { sse } from "eventradio/sse";
    declare global { interface AbortSignal { readonly aborted: boolean } }
    // React Native provides four distinct listener overloads and may omit the close code.
    type Listen = {
      (name: "message", fn: (event: { data?: unknown }) => void): void;
      (name: "error", fn: (event: { message: string }) => void): void;
      (name: "open", fn: () => void): void;
      (name: "close", fn: (event: { code?: number | undefined }) => void): void;
    };
    declare class WebSocket {
      constructor(url: string, protocols: string[] | undefined, options: { headers: Record<string,string> });
      readyState: number;
      addEventListener: Listen;
      removeEventListener: Listen;
      send(data: string | ArrayBuffer): void;
      close(): void;
    }
    const market = webSocket("wss://example.org", { trade: Number }, {
      make: (url, protocols) => new WebSocket(url, protocols, { headers: { "X-App": "mobile" } }),
    });
    const news = sse("https://example.org", { message: String });
    const client = createClient({ market, news });
    if (!client.signal.aborted) client.end();
  `,
  );
  await Bun.write(
    `${app}/tsconfig.host.json`,
    JSON.stringify({
      extends: "./tsconfig.json",
      compilerOptions: { lib: ["ES2022"] },
      include: ["host.ts"],
    }),
  );
  await $`bun check -p tsconfig.host.json`.cwd(app);
  await $`bun test`.cwd(app);
} finally {
  await rm(app, { recursive: true });
}
