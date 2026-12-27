import { expect, test } from "bun:test";
import { createElement } from "react";
import { renderToString } from "react-dom/server";
import Page from "../app/page";
import config from "../next.config";
import { createApi } from "../server/api";
import { createDesk } from "../server/desk";

test("the development server creates no agent instructions or idle badge over the reply box", () => {
  expect(config.agentRules).toBe(false);
  expect(config.experimental?.agentUpgrade).toBe(false);
  expect(config.devIndicators).toBe(false);
});

test("the page renders on the server without a request", () => {
  const load = globalThis.fetch;
  let requests = 0;
  globalThis.fetch = (() => {
    requests++;
    return Promise.reject(new Error("offline"));
  }) as unknown as typeof fetch;
  try {
    const html = renderToString(createElement(Page));
    expect(html.replaceAll("<!-- -->", "")).toContain("Sign in as Ada Quill");
    expect(requests).toBe(0);
  } finally {
    globalThis.fetch = load;
  }
});

test("nothing is served without a live login", async () => {
  const api = createApi(createDesk());
  for (const path of ["stream", "inbox", "changes?after=0:0"]) {
    const response = await api(new Request(`http://desk.test/api/${path}`));
    expect(response.status).toBe(401);
  }
});

test("an open stream cannot deliver a later message after logout", async () => {
  const desk = createDesk();
  const { token } = desk.login("ada");
  const stream = desk.stream(desk.check(token)!, new Request("http://desk.test/api/stream"));
  const reader = stream.body!.getReader();
  expect((await reader.read()).done).toBe(false);
  const next = reader.read();
  await Bun.sleep(0);
  Bun.gc(true);
  desk.logout(token);
  desk.demo.message("ada");
  expect((await next).done).toBe(true);
});
