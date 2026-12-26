// Use only the tarball, not the checkout's path aliases. Run `bun run consumer` after a build.
import { $ } from "bun";
import { cp, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { devDependencies } from "../package.json";
import { examples } from "./api.js";

const root = join(import.meta.dir, "..");
const app = await mkdtemp(join(tmpdir(), "eventradio-consumer-"));
const tools = [
  "@happy-dom/global-registrator",
  "@testing-library/dom",
  "@testing-library/react",
  "happy-dom",
] as const;

// Bun checks the same project first. This second pass asks the oldest supported reader to
// check the declarations itself, including the cases that must remain type errors.
const compatibility = `
import ts from "typescript";
import { version } from "react";
import config from "./tsconfig.json";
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
  await Bun.write(
    `${app}/package.json`,
    JSON.stringify({
      private: true,
      type: "module",
      dependencies: { eventradio: "file:eventradio.tgz", react: "18.3.1", "react-dom": "18.3.1" },
      devDependencies: {
        ...Object.fromEntries(tools.map((name) => [name, devDependencies[name]])),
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
      include: ["examples", "tests/types.ts"],
    }),
  );
  for (const file of [
    "bunfig.toml",
    "tests/types.ts",
    "tests/setup.ts",
    "tests/helper.ts",
    ...new Bun.Glob("tests/*.test.tsx").scanSync(root),
  ]) {
    await cp(join(root, file), join(app, file));
  }
  await cp(join(root, "examples"), join(app, "examples"), { recursive: true });
  await $`bun install --ignore-scripts`.cwd(app);
  const reference = await Bun.file(`${app}/node_modules/eventradio/docs/api.md`).text();
  await Promise.all(
    examples(reference).map((code, i) => Bun.write(`${app}/examples/api/${i}.tsx`, code)),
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
