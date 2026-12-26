import { createHub } from "eventradio/server";

/** Pass Deno.upgradeWebSocket and serve the returned handler with Deno.serve.
 * @example
 * const notes = denoNotes(Deno.upgradeWebSocket);
 * Deno.serve(notes.fetch);
 */
export function denoNotes(
  upgrade: (request: Request) => { socket: WebSocket; response: Response },
) {
  const hub = createHub<{ note: typeof String }>({
    authorize: (_, event, key) => event === "note" && key === undefined,
  });
  function fetch(request: Request) {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket")
      return new Response(null, { status: 426 });
    const { socket, response } = upgrade(request);
    socket.onopen = () => {
      const client = hub.open(socket, null);
      socket.onmessage = ({ data }) => client.message(data);
      socket.onclose = socket.onerror = client.close;
    };
    return response;
  }
  return { hub, fetch };
}
