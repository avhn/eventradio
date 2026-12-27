import { createServer } from "vite";
import { startChat } from "./chat.ts";

// One command: the chat server and the page, which reaches the server through a proxy.
const chat = startChat();
const vite = await createServer({
  server: { proxy: { "/api": { target: `http://127.0.0.1:${chat.port}`, ws: true } } },
});
await vite.listen();
vite.printUrls();
