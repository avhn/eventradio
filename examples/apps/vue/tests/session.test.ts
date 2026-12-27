/** The life of a session, seen through the page: a real server, real sockets, a fake clock. */
import { afterEach, beforeEach, expect, test } from "bun:test";
import { fakeClock, type FakeClock } from "eventradio/testing";
import type { Lifecycle } from "eventradio";
import { createPinia } from "pinia";
import { createApp, nextTick } from "vue";
import { startChat } from "../server/chat.ts";
import App from "../src/App.vue";
import { useSession } from "../src/stores/session.ts";

let clock: FakeClock;
let server: ReturnType<typeof startChat>;
let pages: (() => void)[] = [];

beforeEach(() => {
  clock = fakeClock();
  server = startChat({ port: 0, clock, accessMs: 60_000, outageMs: 3000 });
});
afterEach(async () => {
  for (const close of pages.splice(0)) close();
  document.body.replaceChildren();
  await server.stop();
});

/** Wait for real input and output, optionally letting time pass meanwhile. */
async function until(done: () => unknown, step = 0) {
  for (let i = 0; i < 400; i++) {
    await nextTick();
    if (done()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
    clock.advance(step);
  }
  throw new Error(`Timed out. The page says: ${document.body.textContent}`);
}

function openPage() {
  let controls: Parameters<Lifecycle>[0] | undefined;
  const root = document.body.appendChild(document.createElement("div"));
  const pinia = createPinia();
  const app = createApp(App).use(pinia);
  const session = useSession(pinia);
  session.configure({
    base: `http://127.0.0.1:${server.port}`,
    options: {
      clock,
      // Lost connections are expected here.
      onError: () => {},
      lifecycle: (given) => {
        controls = given;
        return () => {};
      },
    },
  });
  app.mount(root);
  pages.push(() => {
    void session.signOut();
    app.unmount();
  });

  const find = <E extends Element = HTMLElement>(selector: string) =>
    root.querySelector(selector) as E | null;
  const button = (label: string) =>
    [...root.querySelectorAll("button")].find((b) => b.textContent!.trim().startsWith(label))!;
  const type = (selector: string, text: string) => {
    const input = find<HTMLInputElement>(selector)!;
    input.value = text;
    input.dispatchEvent(new Event("input", { bubbles: true }));
  };
  const submit = () =>
    find("form")!.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
  return {
    session,
    button,
    type,
    find,
    get controls() {
      return controls!;
    },
    text: () => root.textContent!,
    messages: () => [...root.querySelectorAll(".messages p")].map((p) => p.textContent),
    banner: () => find(".banner")?.textContent ?? "",
    note: () => find(".note")?.textContent ?? "",
    badge: (room: string) => button(room).querySelector(".badge")?.firstChild?.textContent,
    click: (label: string) => button(label).click(),
    async signIn(name: string, password = "sunflower") {
      type("input[autocomplete=username]", name);
      type("input[type=password]", password);
      await nextTick();
      submit();
    },
    async send(text: string) {
      type("#text", text);
      await nextTick();
      submit();
    },
  };
}

async function signedIn(name: string) {
  const page = openPage();
  await page.signIn(name);
  const here = new RegExp(`Here now:[^.]*${name}`);
  await until(() => here.test(page.text()) && page.messages().length);
  return page;
}

test("signing in shows the room, who is there and what is unread", async () => {
  const page = openPage();
  page.button("Sign in").focus();
  await page.signIn("Noor", "wrong");
  await until(() => page.text().includes("do not match"));
  expect(document.activeElement === page.find("input[type=password]")).toBe(true);

  await page.signIn("Noor");
  await until(() => page.messages().length && page.badge("Watering rota") === "1");
  await until(() => page.text().includes("Here now: Noor") && !page.note());
  expect(page.messages()).toEqual(["Spare bean seeds are in the shed, take what you need."]);
  expect(page.banner()).toBe("");
  expect(page.button("Committee")).toBeDefined();
});

test("the composer has focus after sign-in and send, and rejects empty messages", async () => {
  const page = await signedIn("Noor");
  const input = page.find("#text");
  expect(document.activeElement === input).toBe(true);
  page.type("#text", "   ");
  await nextTick();
  expect(page.button("Send").disabled).toBe(true);
  page.type("#text", "I have some seeds.");
  await nextTick();
  page.button("Send").focus();
  page.click("Send");
  await until(() => page.messages().includes("I have some seeds."));
  expect(document.activeElement === input).toBe(true);
});

test("two people see each other, and unread counts follow what each has read", async () => {
  const noor = await signedIn("Noor");
  const ivo = await signedIn("Ivo");
  await until(() => noor.text().includes("Here now: Noor, Ivo"));
  expect(ivo.button("Committee")).toBeUndefined();

  ivo.click("Watering rota");
  await until(() => ivo.messages().includes("The north tap is fixed."));
  // A room that is left stays joined for a moment, so time has to pass.
  await until(() => !noor.text().includes("Noor, Ivo"), 50);
  await ivo.send("Who waters on Sunday?");
  await until(() => noor.badge("Watering rota") === "2");
  await until(() => ivo.find<HTMLInputElement>("#text")!.value === "");

  noor.click("Watering rota");
  await until(() => noor.messages().includes("Who waters on Sunday?"));
  noor.click("Seed swap");
  await until(() => noor.messages().length === 1);
  await until(() => !noor.badge("Watering rota"));
});

test("a lost connection keeps the old messages and fills the gap once", async () => {
  const page = await signedIn("Noor");
  page.click("Drop the connection");
  await until(() => page.banner().includes("Connection lost"));
  expect(page.note()).toBe("Newer messages may be missing.");
  expect(page.text()).toContain("Last seen here: Noor");
  expect(page.find(".note")?.getAttribute("role")).toBe("status");
  expect(page.messages()).toHaveLength(1);

  await server.post("Ivo", "seeds", "Posted while you were away.");
  await until(() => !page.banner() && !page.note() && page.messages().length === 2, 100);
  expect(page.messages()[1]).toBe("Posted while you were away.");
});

test("shows confirmed posts during a drop and keeps each one once after replay", async () => {
  const page = await signedIn("Noor");
  page.click("Drop the connection");
  await until(() => page.banner().includes("Connection lost"));
  await server.post("Ivo", "seeds", "I need two.");
  for (const text of ["I have three.", "Or four."]) {
    await page.send(text);
    await until(() => page.find<HTMLInputElement>("#text")!.value === "");
    expect(page.messages()).toContain(text);
  }
  expect(page.messages()).not.toContain("I need two.");
  expect(page.note()).toContain("Newer messages may be missing");
  await until(() => !page.banner() && !page.note(), 100);
  expect(page.messages().slice(1)).toEqual(["I need two.", "I have three.", "Or four."]);
});

test("several drops and renewals still leave a short wait for the next login check", async () => {
  const page = await signedIn("Noor");
  const status = () => page.session.status!.getSnapshot();
  for (let i = 0; i < 2; i++) {
    page.click("Drop the connection");
    await until(() => status().phase === "waiting");
    expect(status().retryAt! - clock.now()).toBeLessThanOrEqual(2000);
    await until(() => !page.banner() && !page.note(), 100);
    const before = status().ready;
    page.click("Expire my access token");
    await until(() => status().ready > before && !page.banner() && !page.note(), 100);
  }
});

test("a confirmed end of login does not wait for a socket retry", async () => {
  const page = await signedIn("Noor");
  page.click("Drop the connection");
  await until(() => page.banner().includes("Connection lost"));
  page.type("#text", "finish later");
  await page.session.demo("end");
  await nextTick();
  expect(page.session.expired).toBe("Noor");
  expect(page.text()).toContain("Your login ended");
  expect(page.text()).toContain("Passphrase: sunflower");
  expect(page.session.drafts.seeds).toBe("finish later");
});

test("an expired access token is renewed without asking the person", async () => {
  const page = await signedIn("Noor");
  const sockets = () => page.session.status;
  const ready = () => sockets()!.getSnapshot().ready;
  expect(ready()).toBe(1);

  // Natural expiry: the server closes the socket when the token runs out.
  for (let second = 0; second < 60; second++) {
    await new Promise((resolve) => setTimeout(resolve, 5));
    clock.advance(1000);
  }
  await until(() => ready() === 2 && !page.banner() && !page.note(), 10);
  await server.post("Ivo", "seeds", "Still arriving.");
  await until(() => page.messages().includes("Still arriving."));

  // An expired token also shows up on an ordinary request.
  page.click("Expire my access token");
  await until(() => ready() === 3 && !page.banner() && !page.note(), 10);
  await page.send("And I can still write.");
  await until(() => page.messages().includes("And I can still write."));
  expect(page.find("input[type=password]")).toBeNull();
});

test("a login that cannot be renewed asks to sign in again and keeps the draft", async () => {
  const page = await signedIn("Noor");
  page.type("#text", "half a sentence");
  page.click("End my login on the server");
  await until(() => page.text().includes("Your login ended"), 10);
  expect(page.messages()).toEqual([]);
  expect(page.find<HTMLInputElement>("input[autocomplete=username]")!.value).toBe("Noor");

  await page.signIn("Noor");
  await until(() => page.messages().length);
  expect(page.find<HTMLInputElement>("#text")!.value).toBe("half a sentence");
});

test("a refused renewal ends the login without posting the draft a second time", async () => {
  const page = await signedIn("Noor");
  page.controls.pause();
  clock.jump(8 * 3_600_000);
  const real = globalThis.fetch;
  let posts = 0;
  globalThis.fetch = ((url: string, init?: RequestInit) => {
    if (url.endsWith("/api/messages")) posts++;
    return real(url, init);
  }) as typeof fetch;
  try {
    await page.send("Keep this draft.");
    await until(() => page.session.expired === "Noor");
    expect(posts).toBe(1);
    expect(page.session.drafts.seeds).toBe("Keep this draft.");
  } finally {
    globalThis.fetch = real;
  }
});

test("switching the user carries nothing over", async () => {
  const page = await signedIn("Noor");
  page.click("Committee");
  await server.post("Tamsin", "committee", "Budget notes, members only.");
  await until(() => page.messages().includes("Budget notes, members only."));
  // The draft is in a room that the next person can open too.
  page.click("Seed swap");
  await nextTick();
  page.type("#text", "private draft");

  page.click("Switch user");
  await nextTick();
  page.click("Cancel");
  await until(() => page.messages().length);
  expect(page.find<HTMLInputElement>("#text")!.value).toBe("private draft");

  page.click("Switch user");
  await nextTick();
  const before = page.session.events!;
  await page.signIn("Ivo");
  await until(() => /Here now:[^.]*Ivo/.test(page.text()) && page.messages().length);
  expect(before.message("committee").status.getSnapshot().phase).toBe("ended");
  expect(page.text()).not.toContain("Budget notes");
  expect(page.button("Committee")).toBeUndefined();
  expect(page.find<HTMLInputElement>("#text")!.value).toBe("");
});

/** Keep the answer to the next sign-in from arriving until it is released. */
function holdSignIn() {
  const real = globalThis.fetch;
  const gate = Promise.withResolvers<void>();
  const answer = Promise.withResolvers<{ refresh: string }>();
  globalThis.fetch = (async (input: string, init?: RequestInit) => {
    if (!input.endsWith("/api/login")) return real(input, init);
    globalThis.fetch = real;
    const response = await real(input, init);
    await gate.promise;
    answer.resolve((await response.clone().json()) as { refresh: string });
    return response;
  }) as typeof fetch;
  return { release: gate.resolve, answer: answer.promise };
}

/** Whether the server still accepts a login. */
async function alive(refresh: string) {
  const response = await fetch(`http://127.0.0.1:${server.port}/api/refresh`, {
    method: "POST",
    body: JSON.stringify({ refresh }),
  });
  return response.ok;
}

test("a cancelled switch never replaces the current login", async () => {
  const page = await signedIn("Noor");
  page.click("Switch user");
  await nextTick();
  const held = holdSignIn();
  await page.signIn("Ivo");
  page.click("Cancel");
  await nextTick();
  held.release();

  const { refresh } = await held.answer;
  // The login that nobody wants is ended on the server too.
  for (let i = 0; i < 100 && (await alive(refresh)); i++) await Bun.sleep(5);
  expect(await alive(refresh)).toBe(false);
  expect(page.session.name).toBe("Noor");
  expect(page.button("Committee")).toBeDefined();
});

test("a switch is dropped when the current login expires before it is answered", async () => {
  const page = await signedIn("Noor");
  page.click("Switch user");
  await nextTick();
  const held = holdSignIn();
  await page.signIn("Ivo");
  // The server's login expires while the switch is pending. An HTTP request notices first.
  clock.jump(8 * 3_600_000);
  page.session.drafts[page.session.room] = "still being sent";
  await page.session.send().catch(() => {});
  await until(() => page.text().includes("Your login ended"));
  held.release();
  await held.answer;
  for (let i = 0; i < 20; i++) await Bun.sleep(5);
  expect(page.session.name).toBeUndefined();

  await page.signIn("Noor");
  await until(() => page.messages().length);
  expect(page.find("input[type=password]")).toBeNull();
});

test("signing out empties the screen and leaves the room", async () => {
  const noor = await signedIn("Noor");
  const ivo = await signedIn("Ivo");
  await until(() => noor.text().includes("Here now: Noor, Ivo"));

  ivo.click("Sign out");
  await until(() => !noor.text().includes("Noor, Ivo"));
  expect(ivo.find("input[type=password]")).not.toBeNull();
  expect(ivo.text()).not.toContain("Spare bean seeds");
  expect(ivo.session.events).toBeUndefined();
});

test("in the background the app pauses, and catches up on return", async () => {
  const page = await signedIn("Noor");
  page.controls.pause();
  await until(() => page.banner().includes("background"));

  await server.post("Ivo", "seeds", "You will see this later.");
  await server.post("Ivo", "watering", "And this counts as unread.");
  expect(page.messages()).toHaveLength(1);

  page.controls.resume();
  await until(() => !page.banner() && !page.note() && page.messages().length === 2, 10);
  await until(() => page.badge("Watering rota") === "2");
});

test("a room is closed to people who are not in it", async () => {
  const base = `http://127.0.0.1:${server.port}`;
  const login = await fetch(`${base}/api/login`, {
    method: "POST",
    body: JSON.stringify({ name: "Ivo", password: "sunflower" }),
  });
  const { access } = (await login.json()) as { access: string };
  const headers = { Authorization: `Bearer ${access}` };
  const post = await fetch(`${base}/api/messages`, {
    method: "POST",
    headers,
    body: JSON.stringify({ room: "committee", text: "let me in" }),
  });
  expect(post.status).toBe(403);
  const history = await fetch(`${base}/api/history?event=message&key=committee`, { headers });
  expect(history.status).toBe(403);
  expect((await fetch(`${base}/api/history?event=inbox&key=Noor`, { headers })).status).toBe(403);
});
