// Run `bun tests/metro.ts` after a build. Keep Metro out of the normal install.
import { $ } from "bun";
import { cp, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const root = join(import.meta.dir, "..");
const app = await mkdtemp(join(tmpdir(), "eventradio-metro-"));
const measure = `
  import Metro from "metro";
  const config = await Metro.loadConfig({maxWorkers: 1}, {
    resolver: {useWatchman: false, unstable_enablePackageExports: true,
      unstable_conditionNames: ["require", "react-native"]},
  });
  if (config.maxWorkers !== 1) throw new Error("Run the Metro check in one process.");
  for (const profile of ["default", "hermes-stable"]) {
    const {code, map} = await Metro.runBuild(config, {
      entry: "app.js", platform: "ios", dev: false, minify: true, unstable_transformProfile: profile,
    });
    const {sources, sections} = JSON.parse(map);
    const modules = (sources ?? sections.flatMap(s => s.map.sources)).filter(s => s.includes("eventradio/dist/"));
    console.log(profile, Buffer.byteLength(code), "bytes,", Bun.gzipSync(code, {level: 9}).length, "gzip");
    if (!modules.some(s => s.endsWith("testing.js")) || modules.some(s => /\\/(contract|client|source|channel|dispatch)\\.js$/.test(s)))
      throw new Error("Keep the client out of the Metro test helpers: " + modules.join(", "));
  }
`;

try {
  await cp(join(root, "bunfig.toml"), join(app, "bunfig.toml"));
  await Bun.write(
    join(app, "package.json"),
    JSON.stringify({
      private: true,
      devDependencies: {
        metro: "0.88.2",
        "@babel/plugin-transform-modules-commonjs": "7.29.17",
      },
    }),
  );
  await $`bun install --ignore-scripts`.cwd(app);
  const library = join(app, "node_modules/eventradio");
  await cp(join(root, "package.json"), join(library, "package.json"));
  await cp(join(root, "dist"), join(library, "dist"), { recursive: true });
  await Bun.write(join(app, "metro.config.cjs"), "module.exports = {};");
  await Bun.write(
    join(app, "babel.config.cjs"),
    `module.exports = {plugins:["@babel/plugin-transform-modules-commonjs"]};`,
  );
  await Bun.write(
    join(app, "app.js"),
    `
    import {fakeClock, testSource} from "eventradio/testing";
    console.log(fakeClock().now(), testSource({n:Number}).starts);
  `,
  );
  // Metro starts its workers with the arguments of this process. Code from `bun -e` would run again in each of them.
  await Bun.write(join(app, "measure.js"), measure);
  await $`bun measure.js`.cwd(app);
} finally {
  await rm(app, { recursive: true });
}
