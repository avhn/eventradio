import { isUser, maxText, readPosition } from "../lib/model";
import { createDesk, type Desk } from "./desk";

const empty = (status: number, headers: Record<string, string> = {}) =>
  new Response(null, { status, headers });

const json = (value: unknown) =>
  Response.json(value, { headers: { "Cache-Control": "private, no-store" } });

async function body(request: Request): Promise<Record<string, unknown>> {
  try {
    const value: unknown = await request.json();
    return value && typeof value === "object" ? (value as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}

/** Every request below /api. Each one but the sign-in needs the bearer id of a live login. */
export function createApi(desk: Desk) {
  return async function handle(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const route = `${request.method} ${url.pathname}`;
    if (route === "POST /api/login") {
      const { user } = await body(request);
      return isUser(user) ? json(desk.login(user)) : empty(400);
    }
    const id = request.headers.get("Authorization")?.replace(/^Bearer /, "") ?? "";
    const login = desk.check(id);
    if (!login) return empty(401);
    switch (route) {
      case "GET /api/stream": {
        const wait = desk.wait();
        return wait ? empty(503, { "Retry-After": String(wait) }) : desk.stream(login, request);
      }
      case "GET /api/inbox":
        return json(desk.snapshot(login.user));
      case "GET /api/changes": {
        const after = readPosition(url.searchParams.get("after"));
        if (!after) return empty(400);
        const changes = desk.changes(login.user, after);
        return changes === "expired" ? empty(410) : json(changes);
      }
      case "POST /api/logout":
        desk.logout(id);
        return empty(204);
      case "POST /api/reply": {
        const { threadId, text } = await body(request);
        if (typeof threadId !== "string" || typeof text !== "string") return empty(400);
        const trimmed = text.trim();
        if (!trimmed || trimmed.length > maxText) return empty(400);
        return empty(desk.post(login.user, threadId, trimmed) ? 204 : 404);
      }
      case "POST /api/read": {
        const { threadId } = await body(request);
        if (typeof threadId !== "string") return empty(400);
        desk.read(login.user, threadId);
        return empty(204);
      }
      case "POST /api/demo": {
        const { action } = await body(request);
        if (action === "message") desk.demo.message(login.user);
        else if (action === "expire") desk.logout(id);
        else if (action === "drop") desk.demo.drop();
        else if (action === "deploy") desk.demo.deploy();
        else return empty(400);
        return empty(204);
      }
      default:
        return empty(404);
    }
  };
}

// Route files are bundled one by one, so the single desk of this process hangs on globalThis.
const host = globalThis as typeof globalThis & { harborDesk?: ReturnType<typeof createApi> };

export const api = (request: Request) => (host.harborDesk ??= createApi(createDesk()))(request);
