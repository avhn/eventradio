import { GlobalRegistrator } from "@happy-dom/global-registrator";
import { compileScript, parse } from "@vue/compiler-sfc";
import { plugin } from "bun";

// The page needs a document. The server and the sockets stay the real ones of Bun.
const real = {
  AbortController,
  AbortSignal,
  Headers,
  Request,
  Response,
  TextDecoder,
  TextEncoder,
  URL,
  URLSearchParams,
  WebSocket,
  clearTimeout,
  crypto,
  fetch,
  setTimeout,
};
GlobalRegistrator.register();
Object.assign(globalThis, real);

plugin({
  name: "vue",
  setup(build) {
    build.onLoad({ filter: /\.vue$/ }, async ({ path }) => {
      const { descriptor } = parse(await Bun.file(path).text(), { filename: path });
      const { content } = compileScript(descriptor, { id: path, inlineTemplate: true });
      return { contents: content, loader: "ts" };
    });
  },
});
