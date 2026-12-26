// The demo and every document share a header. Serve the same files at any path.
import { existsSync } from "node:fs";
import { cp, readdir, rm } from "node:fs/promises";
import { join, posix } from "node:path";
import { createElement } from "react";
import { renderToString } from "react-dom/server";
import { Demo } from "../site/demo.js";
import { session } from "../site/session.js";
import { homepage } from "../package.json";

const root = join(import.meta.dir, "..");
const site = join(root, "site");
const dist = join(site, "dist");
const github = "https://github.com/avhn/eventradio";
const read = (file: string) => Bun.file(join(root, file)).text();
const write = (file: string, text: string) => Bun.write(join(dist, file), text);
const escape = Bun.escapeHTML;
const sources = [
  "README.md",
  ...(await readdir(join(root, "docs")))
    .filter((file) => file.endsWith(".md"))
    .sort()
    .map((file) => `docs/${file}`),
  "CHANGELOG.md",
  "CONTRIBUTING.md",
];
const pages = await Promise.all(
  sources.map(async (source) => {
    const guide = source === "README.md";
    const file = guide ? "guide.html" : `${posix.basename(source, ".md").toLowerCase()}.html`;
    let text = await read(source);
    // On this site the wordmark and links take the place of the badges.
    if (guide)
      text = `# Guide\n\n${text.replace(/^<h1[^]*?<\/h1>\s*(<p align="center">[^]*?<\/p>\s*)+/, "")}`;
    const title = /^# (.+)$/m.exec(text)?.[1]?.replaceAll("`", "") ?? file.slice(0, -5);
    return { source, file, title, text };
  }),
);

// Color strings and comments first, so a keyword inside one stays part of it. The input has
// already been escaped by the Markdown renderer. Only add spans, never change the copied text.
function highlight(html: string) {
  return html.replace(
    /<pre><code class="language-(?:tsx?|jsx?|json|sh|bash)">([^]*?)<\/code><\/pre>/g,
    (_, code: string) => {
      const tokens =
        /\/\*[^]*?\*\/|\/\/[^\n]*|&quot;.*?&quot;|&#39;.*?&#39;|`[^`]*`|\b(?:as|async|await|break|case|catch|class|const|declare|default|else|export|extends|for|from|function|if|import|in|interface|let|new|of|readonly|return|switch|throw|try|type|typeof|void|while)\b|\b(?:true|false|null|undefined|unknown|boolean|number|string|\d[\d_.]*)\b/g;
      const body = code.replace(tokens, (token) => {
        const kind = token.startsWith("/")
          ? "comment"
          : /^[&`]/.test(token)
            ? "string"
            : /^(?:true|false|null|undefined|unknown|boolean|number|string|\d)/.test(token)
              ? "literal"
              : "keyword";
        return `<span class="${kind}">${token}</span>`;
      });
      return `<pre><code>${body}</code></pre>`;
    },
  );
}

async function tabs() {
  const examples = [
    ["Source", "connect.ts"],
    ["Listen", "listen.ts"],
    ["React", "price.tsx"],
    ["Vue", "Price.vue"],
    ["Svelte", "Price.svelte"],
    ["Solid", "solid-price.tsx"],
    ["Angular", "angular-price.ts"],
  ] as const;
  const buttons = examples.map(([label], i) => {
    const selected = label === "React";
    return `<button role="tab" id="tab-${i}" aria-selected="${selected}" aria-controls="panel-${i}" tabindex="${selected ? 0 : -1}">${label}</button>`;
  });
  const panels = await Promise.all(
    examples.map(async ([label, file], i) => {
      const code = await read(`site/${file}`);
      const html = highlight(Bun.markdown.html(`\`\`\`tsx\n${code}\`\`\``));
      return `<div id="panel-${i}" role="tabpanel" aria-labelledby="tab-${i}" tabindex="0"${label === "React" ? "" : " hidden"}>${html}</div>`;
    }),
  );
  return `<div class="row" hidden><div role="tablist" aria-label="Demo code">${buttons.join("")}</div>
    <button data-copy="[role=tabpanel]:not([hidden]) code">Copy</button></div>
    <div class="example-panels">${panels.join("")}</div>`;
}

async function files() {
  const examples = [
    ["Shared event map", "events.ts"],
    ["Server", "hub.ts"],
    ["Client", "client.ts"],
  ] as const;
  const figures = await Promise.all(
    examples.map(async ([label, file]) => {
      const code = await read(`site/${file}`);
      const html = highlight(Bun.markdown.html(`\`\`\`ts\n${code}\`\`\``));
      return `<figure><figcaption>${label}: ${file}</figcaption>${html}</figure>`;
    }),
  );
  return figures.join("");
}

async function numbers() {
  // The size check keeps this table equal to the build.
  const size = /^\| `eventradio`\s*\|\s*(\d+) bytes/m.exec(await read("README.md"))?.[1];
  if (!size) throw new Error("README.md: Give the size of the core in bytes.");
  const kb = (Number(size) / 1000).toFixed(1);
  // Name the measured machine. Building this page on another one would give a different time.
  const report = await read("docs/benchmarks.md");
  const ns = /^\| WebSocket JSON\s*\|\s*([\d.]+) \|/m.exec(report)?.[1];
  const [, chip, bun] = /\ban? (Apple [^,]+),[^\n]*\bBun (\d+\.\d+\.\d+)/.exec(report) ?? [];
  const revision = /from revision `([a-f0-9]{7,40})`/.exec(report)?.[1];
  if (!ns || !chip || !bun || !revision)
    throw new Error("docs/benchmarks.md: Name the revision, time, chip and Bun version.");
  console.log(`Core: ${kb} kB gzip. WebSocket JSON at ${revision}, one listener: ${ns} ns.`);
  return `<div class="row"><span><b>${kb} kB</b>Core after gzip</span>
    <span><b>${ns} ns</b>Per JSON message</span></div>
    <p>At revision ${revision}, we measured the median time to parse one WebSocket message and call one listener without the network. We used an ${chip} with Bun ${bun}. <a href="./benchmarks.html">How to measure it</a>.</p>`;
}

function link(href: string, source: string) {
  if (href.startsWith(homepage)) return `./${href.slice(homepage.length)}`;
  if (href.startsWith("#")) return href;
  const local = [`${github}/blob/main/`, `${github}/tree/main/`].find((prefix) =>
    href.startsWith(prefix),
  );
  if (!local && /^[a-z]+:/i.test(href)) return href;
  const [path = "", anchor] = href.split("#");
  const target = local ? path.slice(local.length) : posix.join(posix.dirname(source), path);
  const page = pages.find((item) => item.source === target);
  const suffix = anchor ? `#${anchor}` : "";
  if (page) return `./${page.file}${suffix}`;
  if (target.startsWith("../") || !existsSync(join(root, target)))
    throw new Error(`${source}: missing link target ${target}`);
  if (target === "llms.txt") return `./llms.txt${suffix}`;
  return local ? href : `${github}/blob/main/${target}${suffix}`;
}

function documentPage(page: (typeof pages)[number]) {
  const html = new HTMLRewriter()
    .on("a[href]", {
      element(element) {
        element.setAttribute("href", link(element.getAttribute("href")!, page.source));
      },
    })
    .on("table", {
      element(element) {
        element.before('<div class="table" tabindex="0" role="region" aria-label="Table">', {
          html: true,
        });
        element.after("</div>", { html: true });
      },
    })
    .transform(highlight(Bun.markdown.html(page.text, { headings: true, autolinks: true })));
  const menu = pages
    .map(
      ({ file, title }) =>
        `<a href="./${file}"${page.file === file ? ' aria-current="page"' : ""}>${escape(title)}</a>`,
    )
    .join("");
  const toc = [...html.matchAll(/<h2 [^>]+>(.*?)<\/h2>/g)].map(([, title]) => title).join("");
  return `<div class="docs"><aside><nav aria-label="Documentation">${menu}</nav>
    ${
      toc
        ? `<nav class="contents" aria-label="On this page"><b>On this page</b>${toc}</nav>
      <details><summary>On this page</summary><nav class="contents" aria-label="On this page">${toc}</nav></details>`
        : ""
    }
    </aside><article>${html}<a class="edit" href="${github}/edit/main/${page.source}">Edit on GitHub</a></article></div>`;
}

await rm(dist, { recursive: true, force: true });
const bundle = await Bun.build({
  entrypoints: ["main.tsx", "controls.ts", "site.css"].map((file) => join(site, file)),
  outdir: dist,
  target: "browser",
  splitting: true,
  metafile: true,
  external: ["*.woff2"],
  minify: true,
  define: { "process.env.NODE_ENV": '"production"' },
});
if (!bundle.success) throw new AggregateError(bundle.logs, "Could not build the demo.");
const template = (await read("site/index.html")).replace("./controls.ts", "./controls.js");
const replace = (html: string) => ({
  element: (element: HTMLRewriterTypes.Element) =>
    void element.setInnerContent(html, { html: true }),
});
const set = (key: string, value: string) => ({
  element: (element: HTMLRewriterTypes.Element) => void element.setAttribute(key, value),
});
const home = new HTMLRewriter()
  .on("#demo", replace(renderToString(createElement(Demo, { initial: session("Ada") }))))
  .on(".example", replace(await tabs()))
  .on("#numbers", replace(await numbers()))
  .on(".files", replace(await files()))
  .transform(template.replace("./main.tsx", "./main.js"));
await write("index.html", home);

function render(file: string, name: string, html: string) {
  const title = `${name} | eventradio`;
  const description = `${name} for eventradio, a TypeScript library for live events from WebSocket, server-sent events and local code.`;
  return new HTMLRewriter()
    .on("title", replace(escape(title)))
    .on("meta[name=description],meta[property='og:description']", set("content", description))
    .on("meta[property='og:title']", set("content", title))
    .on("meta[property='og:url']", set("content", homepage + file))
    .on("link[rel=canonical]", set("href", homepage + file))
    .on(`header a[href="./${file}"]`, set("aria-current", "page"))
    .on('script[src="./main.tsx"]', { element: (element) => void element.remove() })
    .on("main", replace(html))
    .transform(template);
}
for (const page of pages) await write(page.file, render(page.file, page.title, documentPage(page)));
const missing = render(
  "404.html",
  "Page not found",
  '<h1>Page not found</h1><p class="lead"><a href="./">Try the demo</a> or <a href="./guide.html">read the guide</a>.</p>',
);
// The missing address may be several folders deep.
await write(
  "404.html",
  missing.replace(
    "<head>",
    `<head><script>const base = document.createElement("base"); base.href = "../".repeat(Math.max(0, location.pathname.split("/").length - 3)) || "./"; document.head.append(base);</script><meta name="robots" content="noindex">`,
  ),
);
const urls = ["", ...pages.map(({ file }) => file)].map(
  (file) => `<url><loc>${homepage}${file}</loc></url>`,
);
await write(
  "sitemap.xml",
  `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">${urls.join("")}</urlset>\n`,
);
await write("robots.txt", `User-agent: *\nAllow: /\nSitemap: ${homepage}sitemap.xml\n`);
const assets = ["favicon.svg", "og.png", "onest-latin-600.woff2", "OFL.txt"];
for (const file of assets) await cp(join(site, file), join(dist, file));
// The package links to its Markdown files. Here the same documents are pages.
const llms = await read("llms.txt");
await write(
  "llms.txt",
  llms.replace(
    /\]\(([^)]+)\)/g,
    (_, href: string) => `](${new URL(link(href, "llms.txt"), homepage).href})`,
  ),
);
// Count shared chunks once. The query and gap examples load only when selected.
const initial = new Set(["./main.js", "./controls.js", "./site.css"]);
for (const file of initial) {
  const output = bundle.metafile!.outputs[file];
  if (!output) throw new Error(`The site build did not report the imports of ${file}.`);
  for (const { kind, path } of output.imports) {
    if (kind === "import-statement") initial.add(path);
  }
}
let total = 0;
for (const file of ["index.html", ...initial, "favicon.svg", "onest-latin-600.woff2"]) {
  const data = new Uint8Array(await Bun.file(join(dist, file)).arrayBuffer());
  total += file.endsWith("woff2") ? data.byteLength : (Bun.gzipSync(data) as Uint8Array).byteLength;
}
console.log(
  `Built the demo (${total} bytes gzip including the font) and ${pages.length} documents.`,
);
if (total >= 120000) throw new Error("The first page must stay below 120 kB compressed.");
