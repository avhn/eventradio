import { expect, test } from "bun:test";

test("Bun routes return a live Response and the sse source resumes across a disconnect", () => {
  const result = Bun.spawnSync([process.execPath, `${import.meta.dir}/server-sse-bun.ts`], {
    timeout: 5000,
  });
  expect(result.success, result.stderr.toString()).toBe(true);
});

test("node:http replays, waits for drain and releases idle or stalled readers on disconnect", async () => {
  const bundle = await Bun.build({
    entrypoints: [`${import.meta.dir}/server-sse-node.ts`],
    target: "node",
    format: "esm",
  });
  expect(bundle.success, bundle.logs.map((log) => log.message).join("\n")).toBe(true);
  const result = Bun.spawnSync(["node", "--input-type=module"], {
    stdin: new Uint8Array(await bundle.outputs[0]!.arrayBuffer()),
    timeout: 5000,
  });
  expect(result.success, result.stderr.toString()).toBe(true);
});
