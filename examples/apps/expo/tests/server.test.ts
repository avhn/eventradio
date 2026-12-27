import { expect, test } from "bun:test";
import { startServer } from "../server/app";
import { connectionText } from "../src/copy";
import { readCredentials } from "../src/credentials";
import { keptOrders, upsert, type Order } from "../src/wire";

function server() {
  const running = startServer({ port: 0, tickMs: 0 });
  const post = (path: string, body: object, access?: string) =>
    fetch(running.url + path, {
      method: "POST",
      body: JSON.stringify(body),
      headers: access ? { authorization: `Bearer ${access}` } : {},
    });
  const signIn = async (name: string) =>
    (await (await post("/login", { name, password: "demo" })).json()) as { access: string };
  return { ...running, post, signIn };
}

test("an order sent twice with one reference is taken once", async () => {
  const running = server();
  const { access } = await running.signIn("ada");
  const order = { symbol: "ALFD", side: "buy", quantity: 5, ref: "same" };
  const first = (await (await running.post("/orders", order, access)).json()) as unknown;
  const second = (await (await running.post("/orders", order, access)).json()) as unknown;
  expect(second).toEqual(first);
  expect((await running.post("/orders", { ...order, quantity: 0 }, access)).status).toBe(400);
  await running.stop();
});

test("an account cannot read the orders of another", async () => {
  const running = server();
  const { access } = await running.signIn("ben");
  const read = (key: string) =>
    fetch(`${running.url}/history?event=order&key=${key}`, {
      headers: { authorization: `Bearer ${access}` },
    });
  expect((await read("ada")).status).toBe(403);
  expect((await read("ben")).status).toBe(200);
  await running.stop();
});

test("a socket that does not log in with a good token is closed", async () => {
  const running = server();
  const socket = new WebSocket(`${running.url.replace("http", "ws")}/feed`);
  const closed = new Promise<number>((resolve) => {
    socket.onclose = (event) => resolve(event.code);
  });
  socket.onopen = () => socket.send(JSON.stringify({ type: "login", token: "guess" }));
  expect(await closed).toBe(4401);
  await running.stop();
});

test("the connection line says what the user sees", () => {
  const phase = { ready: 1, failures: 1 };
  expect(connectionText({ ...phase, phase: "waiting", retryAt: 5000 }, 1000).text).toBe(
    "Connection lost. Trying again in 4 s. Prices are last known.",
  );
  expect(connectionText({ ...phase, phase: "open", retryAt: null }, 0).text).toBe("Live");
});

test("damaged stored text is not a sign-in, and only recent orders are kept", () => {
  expect(readCredentials("{")).toBeNull();
  expect(readCredentials('{"refresh":"x"}')).toBeNull();
  const order = (id: number): Order => ({
    id: String(id),
    symbol: "ALFD",
    side: "buy",
    quantity: 1,
    filled: 0,
  });
  let orders: readonly Order[] = [];
  for (let i = 0; i <= keptOrders; i++) orders = upsert(orders, order(i));
  expect(orders).toHaveLength(keptOrders);
  expect(upsert(orders, { ...order(5), filled: 1 })).toHaveLength(keptOrders);
});
