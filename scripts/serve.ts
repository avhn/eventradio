// Only serve the built files, under the same prefix as on Pages.
export function serveSite() {
  const prefix = "/eventradio/";
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(request) {
      const path = new URL(request.url).pathname;
      const name = path.slice(prefix.length) || "index.html";
      if (path.startsWith(prefix) && /^[\w.-]+\.(html|js|css|svg|png|woff2|txt|xml)$/.test(name)) {
        const file = Bun.file(`${import.meta.dir}/../site/dist/${name}`);
        if (await file.exists()) {
          if (
            /\.(html|js|css|svg|xml|txt)$/.test(name) &&
            request.headers.get("accept-encoding")?.includes("gzip")
          )
            return new Response(file.stream().pipeThrough(new CompressionStream("gzip")), {
              headers: { "Content-Type": file.type, "Content-Encoding": "gzip" },
            });
          return new Response(file);
        }
      }
      return new Response("Not found", { status: 404 });
    },
  });
  return { url: `${server.url}eventradio/`, stop: () => server.stop(true) };
}
