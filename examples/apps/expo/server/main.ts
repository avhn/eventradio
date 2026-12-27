import { startServer } from "./app";

const server = startServer({
  host: (process.env.HOST as string | undefined) ?? "127.0.0.1",
  port: Number(process.env.PORT ?? 8787),
});
console.log(`Market server on ${server.url}. Accounts: ada or ben, password demo.`);
