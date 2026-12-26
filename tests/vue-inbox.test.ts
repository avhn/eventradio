import { expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { createApp, nextTick, type Component } from "vue";
import { compileScript, parse } from "vue/compiler-sfc";
import { createClient, type Projection } from "eventradio";
import { testSource } from "eventradio/testing";
import { compile, patience } from "./compile.js";
import { setup } from "./helper.js";

async function inbox() {
  const filename = join(import.meta.dir, "../examples/recipes/Inbox.vue");
  const { descriptor, errors } = parse(await Bun.file(filename).text(), { filename });
  expect(errors).toEqual([]);
  const script = `import { defineProps } from "vue";\n${descriptor.script!.content}\n${descriptor.scriptSetup!.content}`;
  expect(await compile([script])).toContain("No type errors");
  const output = compileScript(descriptor, { id: "inbox", inlineTemplate: true });
  const cache = join(import.meta.dir, "../node_modules/.cache");
  await mkdir(cache, { recursive: true });
  const dir = await mkdtemp(join(cache, "inbox-"));
  try {
    const file = join(dir, "Inbox.ts");
    await Bun.write(file, output.content);
    return (await import(file)) as {
      default: Component;
      inboxEvents: { unread: Projection<number, number> };
    };
  } finally {
    await rm(dir, { recursive: true });
  }
}

test(
  "the compiled Vue inbox shares one join and hides both counts until fresh again",
  async () => {
    const { default: Inbox, inboxEvents } = await inbox();
    const options = setup();
    const mail = testSource(inboxEvents);
    const live = createClient({ mail: mail.source }, options);
    const app = createApp(Inbox, { live });
    const container = document.createElement("div");
    app.mount(container);
    async function badges(text: string) {
      await nextTick();
      expect(container.querySelector("header")?.textContent?.trim()).toBe(`Inbox: ${text}`);
      expect(container.querySelector("nav")?.textContent?.trim()).toBe(`Mail: ${text}`);
    }
    try {
      const first = mail.at(0);
      first.open();
      expect(first.joins).toHaveLength(1);
      mail.raw("unread", 3);
      await badges("3 unread");
      first.down();
      await badges("stale");
      options.clock.advance(125);
      mail.at(1).open();
      await badges("stale");
      mail.raw("unread", 0);
      await badges("0 unread");
      expect(options.errors.map((problem) => problem.code)).toEqual(["transport"]);
    } finally {
      app.unmount();
      live.end();
    }
    expect(options.clock.pending()).toBe(0);
  },
  patience,
);
