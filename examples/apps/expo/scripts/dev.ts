// Start the market server and Expo together. Stopping one stops the other.
const run = (command: string[]) =>
  Bun.spawn(command, { stdin: "inherit", stdout: "inherit", stderr: "inherit" });

const built = await run(["bun", "run", "worker"]).exited;
if (built) process.exit(built);
const server = run(["bun", "server/main.ts"]);
const expo = run(["bun", "x", "expo", "start", ...process.argv.slice(2)]);
const stop = () => {
  server.kill();
  expo.kill();
};
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
await Promise.race([server.exited, expo.exited]);
stop();
