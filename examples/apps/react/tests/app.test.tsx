// What the user sees, rendered in happy-dom against the demo server.
import { GlobalRegistrator } from "@happy-dom/global-registrator";
import { afterAll, afterEach, beforeAll, expect, test } from "bun:test";
import { demoWord, startServer } from "../server/app.js";
import { createSessions } from "../src/sessions.js";
import { gate, memoryStorage, until } from "./helper.js";

// Keep native networking and a microtask queue that outlives each test window.
const native = {
  fetch,
  WebSocket,
  Response,
  Request,
  Headers,
  AbortController,
  AbortSignal,
  queueMicrotask,
};
let testing: typeof import("@testing-library/react/pure");
let App: typeof import("../src/App.js").App;

beforeAll(async () => {
  GlobalRegistrator.register();
  Object.assign(globalThis, native);
  // React and the testing library look for a document when they load.
  testing = await import("@testing-library/react/pure");
  ({ App } = await import("../src/App.js"));
});
afterAll(async () => {
  // Let React finish any scheduled work before the window goes away.
  await new Promise<void>((resolve) => setImmediate(resolve));
  await GlobalRegistrator.unregister();
});

let server: Awaited<ReturnType<typeof startServer>>;
afterEach(async () => {
  testing.cleanup();
  visibility("visible");
  await server.stop();
});

function visibility(state: "visible" | "hidden") {
  Object.defineProperty(document, "visibilityState", { configurable: true, get: () => state });
  Object.defineProperty(document, "hidden", { configurable: true, get: () => state === "hidden" });
  document.dispatchEvent(new window.Event("visibilitychange"));
}

async function start(load?: (url: string, init?: RequestInit) => Promise<Response>) {
  server = await startServer();
  const storage = memoryStorage();
  const sessions = createSessions({ base: server.url, storage, ...(load && { load }) });
  // What a second tab of the same browser does with the same storage.
  const otherTab = () => createSessions({ base: server.url, storage });
  const url = `${server.url.replace("http", "ws")}/live`;
  const view = testing.render(
    <App
      sessions={sessions}
      live={{ url, pauseAfterMs: 0, make: (address) => new native.WebSocket(address) }}
    />,
  );
  const seen = (text: string | RegExp) => view.findByText(text, undefined, { timeout: 4000 });
  const listed = (id: string) => view.findByText(id, { selector: "strong" }, { timeout: 4000 });
  function press(name: string | RegExp) {
    const button = view.getByRole("button", { name });
    button.focus();
    testing.fireEvent.click(button);
  }
  async function signIn(name: string) {
    testing.fireEvent.change(view.getByLabelText("Name"), { target: { value: name } });
    testing.fireEvent.change(view.getByLabelText("Password"), { target: { value: demoWord } });
    testing.fireEvent.submit(view.getByRole("button", { name: /Sign/ }).closest("form")!);
    await seen("Live");
  }
  return { view, seen, listed, press, signIn, sessions, otherTab };
}

test("a failed sign-in returns to the password and a successful one opens the board", async () => {
  const { seen, signIn, view } = await start();
  const password = view.getByLabelText("Password");
  testing.fireEvent.change(password, { target: { value: "incorrect" } });
  view.getByRole("button", { name: "Sign in" }).focus();
  testing.fireEvent.submit(password.closest("form")!);
  await seen("Check the name and the password.");
  expect(document.activeElement === password).toBe(true);
  await signIn("noor");
  expect(document.activeElement === view.getByRole("heading", { level: 1 })).toBe(true);
});

test("counts a single item", async () => {
  const { listed, press, signIn } = await start();
  await signIn("noor");
  for (let i = 0; i < 5; i++) press("New order");
  const order = await listed("N-1105");
  expect(order.closest("li")?.textContent).toContain("1 item, new");
});

test("keeps keyboard focus on an order after its last action", async () => {
  const { seen, listed, press, signIn } = await start();
  await signIn("noor");
  const order = await listed("N-1042");
  press("Mark sent N-1042");
  await seen("4 items, sent");
  expect(document.activeElement === order.closest("li")).toBe(true);
});

test("shows the board and loads the list again on an event", async () => {
  const { seen, listed, press, signIn, view } = await start();
  await signIn("noor");
  const amount = await seen("€240.00");
  expect(amount.getAttribute("aria-live")).toBe("polite");
  await seen("Harbour Bakery");
  expect(view.getByRole("list").getAttribute("aria-live")).toBe("polite");
  expect(view.queryByRole("button", { name: /^Rush/ })).toBeNull();
  press("New order");
  const order = await listed("N-1101");
  press("Toggle rush handling");
  await seen(/Rush handling is on/);
  press("Rush N-1101");
  await seen("€228.00");
  await seen(/new, rush/);
  expect(document.activeElement === order.closest("li")).toBe(true);
});

test("says what happens while the tab is in the background and afterwards", async () => {
  const { seen, press, signIn, view } = await start();
  await signIn("noor");
  await seen("€240.00");
  visibility("hidden");
  await seen("Paused while in the background.");
  visibility("visible");
  await seen(/Updates were paused while you were away/);
  press("Dismiss");
  expect(document.activeElement === view.getByRole("status")).toBe(true);
});

test("shows what may be out of date while the line is cut, then catches up", async () => {
  const { seen, listed, signIn, view, sessions, press } = await start();
  await signIn("noor");
  await seen("€240.00");
  await listed("N-1040");
  // Shorter than the button's 8 seconds, which keeps the test quick.
  await sessions
    .grant(sessions.getSnapshot().login!)
    .api("/api/demo/outage", { method: "POST", body: JSON.stringify({ ms: 900 }) });
  await seen("Connection lost. Trying again.");
  await seen("Last known amount. It may have changed.");
  await seen("This list may be out of date.");
  press("New order");
  await seen("The server cannot be reached right now.");
  press("Mark sent N-1042");
  await testing.waitFor(() => expect(view.getAllByRole("alert")).toHaveLength(2));
  // An order and a booking happened in between. Both arrive without a reload.
  await seen("Reconnected. The board is up to date again.");
  await seen("€265.00");
  await listed("N-1101");
  expect(view.queryByText("This list may be out of date.")).toBeNull();
  expect(view.queryByText("The server cannot be reached right now.")).toBeNull();
  expect(view.getByRole("alert").textContent).toContain("N-1042");
  press("Dismiss order error");
  await testing.waitFor(() => expect(view.queryByRole("alert")).toBeNull());
  expect(document.activeElement === view.getByText("Orders")).toBe(true);
});

test("an unconfirmed order change stays explained until another order action", async () => {
  let fail = true;
  const { seen, listed, signIn, view, press } = await start(async (url, init) => {
    if (fail && url.endsWith("/advance")) throw new TypeError("Failed to fetch");
    return fetch(url, init);
  });
  await signIn("noor");
  await listed("N-1042");
  window.dispatchEvent(new window.Event("offline"));
  try {
    press("Mark sent N-1042");
    await testing.waitFor(() => expect(view.queryByRole("alert")?.textContent).toContain("N-1042"));
  } finally {
    window.dispatchEvent(new window.Event("online"));
  }
  press("Add funds");
  await seen("€290.00");
  expect(view.getByRole("alert").textContent).toContain("N-1042");
  fail = false;
  press("Mark sent N-1042");
  await seen("4 items, sent");
  expect(view.queryByRole("alert")).toBeNull();
});

test("sends an ended session to the sign-in screen", async () => {
  const { seen, press, signIn, view } = await start();
  await signIn("noor");
  press("End my session");
  await seen("Your session ended. Sign in again to continue.");
  expect(view.queryByText("Harbour Bakery")).toBeNull();
  await signIn("noor");
});

test("switches the user without showing the earlier depot, then signs out", async () => {
  const { seen, listed, press, signIn, view } = await start();
  await signIn("noor");
  await listed("N-1040");
  press("Switch user");
  await signIn("tomas");
  await listed("S-1040");
  await seen("€96.00");
  expect(view.queryByText("N-1040", { selector: "strong" })).toBeNull();
  expect(view.queryByText("€240.00")).toBeNull();
  press("Sign out");
  await seen("Depot board");
  expect(view.queryByText("S-1040", { selector: "strong" })).toBeNull();
});

test("follows when another tab signs in as someone else", async () => {
  const { seen, listed, signIn, view, otherTab } = await start();
  await signIn("noor");
  await listed("N-1040");
  await otherTab().signIn("tomas", demoWord);
  window.dispatchEvent(new window.Event("storage"));
  await listed("S-1040");
  await seen("€96.00");
  await seen("Live");
  expect(view.queryByText("N-1040", { selector: "strong" })).toBeNull();
  expect(view.queryByText("€240.00")).toBeNull();
});

test("staying signed in gives up the switch that is on its way", async () => {
  const logins = gate("/api/login");
  const paths: string[] = [];
  const { seen, press, signIn, view } = await start((url, init) => {
    paths.push(new URL(url).pathname);
    return logins.load(url, init);
  });
  await signIn("noor");
  press("Switch user");
  logins.hold();
  testing.fireEvent.change(view.getByLabelText("Name"), { target: { value: "tomas" } });
  testing.fireEvent.change(view.getByLabelText("Password"), { target: { value: demoWord } });
  testing.fireEvent.submit(view.getByRole("button", { name: /Sign/ }).closest("form")!);
  await until(() => logins.held.length === 1, "the sign-in");
  press("Stay as Noor Halvorsen");
  await seen("€240.00");
  await testing.act(() => Promise.resolve(logins.open()));
  // The session nobody wanted is ended on the server.
  await testing.act(() => until(() => paths.includes("/api/logout"), "the sign-out"));
  expect(view.getByText("Noor Halvorsen, north depot")).toBeTruthy();
  expect(view.queryByText("€96.00")).toBeNull();
});

test("does not call the board current before the list is loaded again", async () => {
  const lists = gate("/api/orders");
  const { seen, listed, signIn, view, sessions } = await start(lists.load);
  await signIn("noor");
  await seen("€240.00");
  await listed("N-1040");
  visibility("hidden");
  await seen("Paused while in the background.");
  visibility("visible");
  await seen(/Updates were paused while you were away/);
  await sessions
    .grant(sessions.getSnapshot().login!)
    .api("/api/demo/outage", { method: "POST", body: JSON.stringify({ ms: 900 }) });
  lists.hold();
  await seen("Connection lost. Trying again.");
  await seen("€265.00");
  await seen("Live");
  await testing.act(() => until(() => lists.held.length > 0, "the list request"));
  expect(view.queryByText(/up to date again/)).toBeNull();
  await testing.act(() => Promise.resolve(lists.open()));
  await seen("Reconnected. The board is up to date again.");
  await listed("N-1101");
});
