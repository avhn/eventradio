# Debugging

To see what the server sent, [listen in a terminal](#listen-in-a-terminal). To see why the app held a change, skipped it or asked for a snapshot, record a trace. A trace contains decisions, not messages.

## Record decisions

Create one recorder per login. Give its `trace` function to the client you already use. The recorder does not subscribe to any channel.

```ts
import { createClient, latest } from "eventradio";
import { local } from "eventradio/local";
import { createRecorder } from "eventradio/trace";

const recorder = createRecorder();
const desk = local({ unread: latest(Number) });
const live = createClient({ desk: desk.source }, { trace: recorder.trace });
live.events.desk.unread.on(console.log);
desk.emit("unread", 3);
console.table(recorder.read().rows);
live.end();
```

The listener prints `3`. The report shows `accept` and `current`, not the count. Without the `trace` option the client records nothing. You can also pass a synchronous [trace function](api.md#trace) of your own. If it throws, the client stops tracing for this session.

`recorder.read()` returns an immutable copy with `version`, `evicted` and `rows`, oldest first. Reading does not clear it. The default [limits](api.md#createrecorder) are 512 rows, 32768 bytes at 40 bytes per slot and 60000 ms. The oldest rows go first. `evicted` counts rows removed, not events lost on the connection. The byte limit applies to slots, not the exported JSON file.

## Read a gap

Each row has a number `n`, elapsed time `ms`, a source and a decision `code`. A channel decision also identifies the event and a channel number. Follow that number across reconnects in the same session.

For example, an [ordered channel](ordered.md) was at 41 when the connection broke. After reconnecting it received 43 while waiting for history. Here are its decisions in order:

| Codes                           | What happened                                                                     |
| ------------------------------- | --------------------------------------------------------------------------------- |
| `join`, `joined`, `replay`      | The subscription was accepted. The channel asked for changes after 41.            |
| `gap`, `buffer`                 | The channel held 43. The dense gap distance is 2, so one position was missing.    |
| `accept`, `duplicate`, `accept` | Replay supplied 42 and 43. Both were accepted. The second copy of 43 was skipped. |
| `current`                       | The channel had a complete value at that point.                                   |

The positions in this example come from the server, not the report. `loss` alone gives no count. `expired`, `snapshot`, `restored` means history ran out and a full copy replaced the value. A replacement does not count as an accepted change. For the value's freshness now, read `channel.status.getSnapshot()`.

## What stays out of a trace

The hook never receives event payloads, channel keys, absolute positions, addresses, headers, tokens, error messages or causes. **Source and event names are included.** Use public names such as `desk` and `unread`. Never put private data in them. Inspect the report before sharing it.

The client keeps a private mapping from channels to numbers for this session. Tracing stops if a new entry would exceed 4096 channels or 524288 key characters. Delivery continues. Ending the client does not erase a report you saved.

`onError` is separate. Its cause can include private data. A [test recording](recipes.md#repeating-a-failure) is also different. It contains the inputs your redactor returned. You cannot play back a trace.

## Open the panel

Import `mountPanel` from `eventradio/devtools`. In the example above, replace `console.table` and `live.end()` with `const close = mountPanel(document.body, recorder)`. Before switching users, call `close()` to remove the panel and `live.end()` to end the session.

The panel shows a connection timeline per source and lists decisions newest first. Filter by **Source**, **Code** or **Channel**. The totals cover only retained history. The panel reads at most four times a second while visible. It cannot reconnect a source or change a subscription.

**Copy report** and **Save report** include the whole displayed report, even rows hidden by filters. Save downloads `eventradio.json`. For TanStack Devtools, pass `panelPlugin(recorder)` to the [`@tanstack/devtools` core](api.md#panelplugin) in its `plugins` list instead of mounting the panel yourself. This is a core plugin, not a React component. Use the same recorder you pass to `createClient`. The standalone [panel recipe](recipes.md#showing-the-panel) needs no Devtools host.

```ts
import { TanStackDevtoolsCore } from "@tanstack/devtools";
import { panelPlugin } from "eventradio/devtools";
import { createRecorder } from "eventradio/trace";

const recorder = createRecorder();
const core = new TanStackDevtoolsCore({
  plugins: [panelPlugin(recorder)],
  eventBusConfig: { connectToServerBus: false },
});
core.mount(document.body);
window.addEventListener("pagehide", () => core.unmount(), { once: true });
```

## Listen in a terminal

Run `npx eventradio listen ws://127.0.0.1:3000 --count 1` against the [quick start](../README.md#quick-start). Without a join it prints the WebSocket message as text. Use your own address in these examples:

- `npx eventradio listen wss://market.example/live --join quote:NOVA --json --count 5` asks for one WebSocket channel. The server must [confirm the join id](api.md#channels) before sending events. Omit `:NOVA` for an event without a key.
- `npx eventradio listen https://news.example/events --join notice --header 'Accept-Language: en' --count 1 --timeout 5000` selects the SSE event named `notice`. Without `--join`, it selects `message`. Repeat `--header` for more request headers.

`--json` writes one object per event with `event`, optional `key` and `data`. An unjoined WebSocket frame becomes a `message` event with raw text in `data`. The first line below is from the quick start without `--join`. The second is a decoded event from the joined quote stream.

    {"event":"message","data":"{\"event\":\"unread\",\"data\":3}"}
    {"event":"quote","key":"NOVA","data":42}

Both output modes escape terminal controls, Unicode line and paragraph separators and bidirectional controls. For example, `listen` prints `\u009b` instead of sending that control to the terminal. Parsing a `--json` line restores the original characters in event names, keys and data.

This is stream output, not a trace. Some echoed headers and query values are hidden, but payloads can contain private data. Keep secrets out of command arguments and shell history.

`--count` stops after that many events. `--timeout` is a total deadline in milliseconds, including connection time. A stream that ends before the requested count is a stream failure. Run `npx eventradio --help` for usage. Exit codes are 0 for success, 1 for a file or stream failure, 2 for bad arguments, 124 for timeout and 130 for an interrupt.

## Share a report over MCP

Save a report as `report.json`. Run `npx eventradio mcp report.json` to serve that file over standard input and output. The command waits for a Model Context Protocol client. It opens no port and has no access to the running page. It checks the file at startup and reads it again for each question.

For a coding agent that reads a project `.mcp.json`, put this configuration in the project root. Replace both paths with absolute paths. This starts the installed command directly, so do not start a second copy in a terminal.

    {
      "mcpServers": {
        "eventradio": {
          "command": "node",
          "args": ["/app/node_modules/eventradio/dist/cli.js", "mcp", "/app/report.json"]
        }
      }
    }

Use a client that supports MCP `2026-07-28` over standard input and output. Clients that require the older `initialize` handshake cannot connect. To check the connection without a client, send this single line, including its final newline, on standard input:

    {"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"summary","arguments":{},"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}}

The reply has `id: 1` and `result.resultType: "complete"`. For a report containing `{"version":1,"evicted":0,"rows":[]}`, `result.structuredContent` is `{"retained":0,"evicted":0,"counts":{}}`. Close standard input when you are finished. With a compatible client, ask for `summary`, then ask which channel had a gap and what happened next.

| Tool      | What to ask                                                                                                    |
| --------- | -------------------------------------------------------------------------------------------------------------- |
| `summary` | Count retained and evicted rows and group retained decisions by code.                                          |
| `find`    | Find gaps with `{"code":"gap"}`. Optionally filter by `source`, `fromMs` and `toMs`. Both times are inclusive. |
| `explain` | Follow one channel with `{"channel":1}`. The answer includes decisions for its source as context.              |

`find` and `explain` return up to 64 rows. Pass `nextAfter` back as `after` for another page. The resource `eventradio://local/trace` returns the entire checked report. All three tools are read-only. None takes a file path.

If the server rejects the file, use a regular version 1 JSON report of at most 128 KiB and 2048 rows. Source and event names must be 1 to 128 letters, digits or characters from `_.@:-`. Save fewer rows with `createRecorder({ limits: { count: 100 } })` if needed.

For a report you already have in memory, use `await serveTrace(() => report)` from `eventradio/mcp` in a separate process. The reader can also return a promise. Keep standard output for protocol replies. See the [complete example](recipes.md#serving-a-trace).
