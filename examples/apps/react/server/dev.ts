import { demoWord, startServer } from "./app.js";

const server = await startServer({ port: 8787, simulate: true });
console.log(`Depot service on ${server.url}. Sign in as noor or tomas with "${demoWord}".`);

// Vite runs beside it and forwards /api, /history and /live.
const vite = Bun.spawn(["bun", "x", "vite"], {
  cwd: new URL("..", import.meta.url).pathname,
  stdio: ["inherit", "inherit", "inherit"],
});
for (const signal of ["SIGINT", "SIGTERM"] as const) process.on(signal, () => vite.kill(signal));
await vite.exited;
await server.stop();
