import { cp, mkdir } from "node:fs/promises";
import { join } from "node:path";
import { devDependencies } from "../package.json";
import { bun, offline, pack, root, run, workspace } from "./verify-workspace.js";

const folder = await workspace("history");
pack(folder);
const versions = ["v01", "v02", "v03", "v04", "v05", "v06", "v07", "v08", "v09", "v10", "v11"];
// These render a component, so they run with each version of React.
const withReact = ["v05", "v10"];
const supported = [22, 24];
function nodeMajor(binary: string) {
  const version = Bun.spawnSync([binary, "--version"]);
  return Number(/^v(\d+)\./.exec(version.stdout.toString())?.[1]);
}
const node = Bun.which("node");
if (!node) throw new Error("The history check needs Node.js. Install a supported version.");
const nodes = new Set([node]);
for (const major of supported) {
  const bin =
    process.env[`EVENTRADIO_NODE_${major}`] ??
    Bun.which(`node${major}`) ??
    (nodeMajor(node) === major ? node : undefined);
  if (!bin) {
    console.log(`Skip Node.js ${major}: use the CI matrix or set EVENTRADIO_NODE_${major}.`);
  } else if (nodeMajor(bin) !== major) {
    throw new Error(`${bin} is not Node.js ${major}. Check the runtime path.`);
  } else {
    nodes.add(bin);
  }
}
const tscVersion = "7.0.2";
const tsc = process.env.EVENTRADIO_TYPESCRIPT;
if (tsc && Bun.spawnSync([tsc, "--version"]).stdout.toString().trim() !== `Version ${tscVersion}`) {
  throw new Error(
    `Check EVENTRADIO_TYPESCRIPT. The history check requires TypeScript ${tscVersion}.`,
  );
}
const deno = Bun.which("deno");
const workerd = process.env.EVENTRADIO_WORKERD ?? Bun.which("workerd");
if (!deno) console.log("Skip Deno: its executable is not installed.");
if (!workerd) console.log("Skip workerd: its executable is not installed.");

for (const major of [18, 19]) {
  const app = join(folder, `react-${major}`);
  await mkdir(app);
  await cp(join(root, "tests/history"), join(app, "src"), { recursive: true });
  await cp(join(folder, "eventradio.tgz"), join(app, "eventradio.tgz"));
  const react = major === 18 ? "18.3.1" : devDependencies.react;
  const reactDom = major === 18 ? "18.3.1" : devDependencies["react-dom"];
  await Bun.write(
    join(app, "package.json"),
    JSON.stringify({
      private: true,
      type: "module",
      dependencies: { eventradio: "file:./eventradio.tgz", react, "react-dom": reactDom },
      devDependencies: {
        "@types/react": major === 18 ? "18.3.18" : devDependencies["@types/react"],
        "@types/react-dom": major === 18 ? "18.3.5" : devDependencies["@types/react-dom"],
        "typescript-5-4": "npm:typescript@5.4.5",
        ...(tsc ? {} : { typescript: tscVersion }),
      },
    }),
  );
  await Bun.write(
    join(app, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        target: "ES2022",
        module: "NodeNext",
        lib: ["ES2022", "DOM", "DOM.Iterable"],
        strict: true,
        exactOptionalPropertyTypes: true,
        noUncheckedIndexedAccess: true,
        verbatimModuleSyntax: true,
        types: [],
        noEmitOnError: true,
        rootDir: "src",
        outDir: "out",
      },
      include: ["src"],
    }),
  );
  await Bun.write(join(app, "bunfig.toml"), "[install]\nminimumReleaseAge = 1209600\n");
  run([bun, "install", "--ignore-scripts", ...offline], app);
  console.log(
    `Type checking with React ${react}, TypeScript 5.4.5, TypeScript ${tscVersion} and bun check.`,
  );
  run([node, "node_modules/typescript-5-4/bin/tsc", "--noEmit"], app);
  run(tsc ? [tsc] : [node, "node_modules/typescript/bin/tsc"], app);
  run([bun, "check", "--threads=4"], app);

  // Framework-independent programs are identical in both projects. Run them once per host.
  const entries = major === 18 ? versions : withReact;
  for (const runtime of [
    [bun],
    ...[...nodes].map((path) => [path]),
    ...(deno
      ? [[deno, "run", "--cached-only", "--node-modules-dir=manual", "--allow-env=NODE_ENV"]]
      : []),
  ]) {
    console.log(`${runtime[0]}: ${entries.join(", ")} against the installed tarball.`);
    for (const entry of entries) run([...runtime, `out/${entry}.js`], app);
  }
  if (workerd) {
    const workerTests = major === 18 ? versions : withReact;
    // Bundle imports to workerd's module format. No network or Node compatibility flags are used.
    await Bun.write(
      join(app, "worker.js"),
      workerTests
        .map(
          (entry) =>
            `export const ${entry} = { async test() { await import("./out/${entry}.js"); } };`,
        )
        .join("\n"),
    );
    const bundle = await Bun.build({
      entrypoints: [join(app, "worker.js")],
      target: "browser",
      conditions: ["workerd"],
    });
    if (!bundle.success || !bundle.outputs[0])
      throw new AggregateError(bundle.logs, "Check the workerd fixture bundle.");
    await Bun.write(join(app, "worker-bundle.js"), bundle.outputs[0]);
    await Bun.write(
      join(app, "worker.capnp"),
      `using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (services = [(name = "history", worker = (
  modules = [(name = "main", esModule = embed "worker-bundle.js")],
  compatibilityDate = "2024-01-01",
))]);\n`,
    );
    run([workerd, "test", "worker.capnp"], app);
  }
}
