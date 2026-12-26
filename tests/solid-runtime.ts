import { transform } from "@solidjs/compiler";

type Runtime = "solid1" | "solid1-current" | "solid-js";
type App<R extends Runtime> = typeof import("eventradio/solid") &
  Pick<typeof import("eventradio"), "createClient"> &
  (R extends "solid-js"
    ? typeof import("../examples/recipes/solid-inbox.js") & {
        solid: typeof import("solid-js");
        store: typeof import("solid-js");
        web: typeof import("@solidjs/web");
      }
    : {
        solid: typeof import("solid1-current");
        store: typeof import("solid1-current/store");
        web: typeof import("solid1-current/web");
      });

/** Bundle a test app with its own renderer and Solid runtime. Bun's test process resolves Solid
 * to its server build, so select the browser condition without changing other tests.
 * @example
 * const app = await bundle("solid-js");
 */
export async function bundle<R extends Runtime>(
  runtime: R,
  target: "browser" | "node" = "browser",
): Promise<App<R>> {
  const app = `${import.meta.dir}/solid-app.ts`;
  const peer = `${import.meta.dir}/solid-peer.ts`;
  const modern = runtime === "solid-js";
  const build = await Bun.build({
    target,
    entrypoints: [app],
    files: {
      [app]: `export { createClient } from "eventradio";
        export * from "eventradio/solid";
        export * as solid from "solid-js";
        export * as store from "${modern ? "solid-js" : `${runtime}/store`}";
        export * as web from "${modern ? "@solidjs/web" : `${runtime}/web`}";
        ${modern ? 'export * from "../examples/recipes/solid-inbox.tsx";' : ""}`,
      [peer]: `export * from "${runtime}";`,
    },
    plugins: [
      {
        name: "solid",
        setup(builder) {
          if (!modern) builder.onResolve({ filter: /^solid-js$/ }, () => ({ path: peer }));
          builder.onLoad({ filter: /solid-inbox\.tsx$/ }, async ({ path }) => {
            const output = transform(await Bun.file(path).text(), {
              filename: path,
              generate: target === "browser" ? "dom" : "ssr",
              hydratable: true,
            });
            return { contents: output.code, loader: "ts" };
          });
        },
      },
    ],
  });
  if (!build.success) throw new AggregateError(build.logs);
  const url = URL.createObjectURL(build.outputs[0]!);
  try {
    return (await import(url)) as App<R>;
  } finally {
    URL.revokeObjectURL(url);
  }
}
