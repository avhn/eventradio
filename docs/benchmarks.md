# What delivery costs

One small WebSocket message took 241.3 nanoseconds to parse and deliver to one listener. Parsing the same JSON and calling the listener through a `Map` of `Set`s took 51.1 nanoseconds. If all you need is a list of callbacks, that loop does less work and costs less.

## How to repeat it

To repeat the measurements below, start with a checkout of revision `1a0a986`. Run `bun install --frozen-lockfile` there. On an otherwise quiet machine run `bun run bench` three times, one run at a time. The [benchmark](https://github.com/avhn/eventradio/blob/1a0a986/scripts/bench.ts) uses local data and opens no sockets.

These results are from revision `1a0a986`, an Apple M4 Pro, arm64, macOS 27.3.1 (Darwin 27.3.0), Bun 1.5.0. I used the run in the middle for WebSocket JSON with one listener: 238.5, **241.3**, 241.5 ns. All the rows below come from that same run.

Each row has two warmups and nine timed rounds. The time is the median round divided by its operation count. The range gives the fastest and slowest rounds, also per operation. One operation delivers one event to **all** the listeners in the row, or adds and removes one listener. Each round has 100000 operations except for the stream test. The script checks the sum of the values received after each round.

## Delivery

Times in nanoseconds per event. The columns give the number of listeners.

| Path               |     1 |     2 |     8 |    32 |
| ------------------ | ----: | ----: | ----: | ----: |
| Map of Sets        |   5.5 |   7.3 |  13.7 |  45.8 |
| Local `raw`        | 137.0 | 175.2 | 186.2 | 241.7 |
| Local `emit`       | 136.3 | 173.0 | 185.8 | 231.7 |
| JSON + Map of Sets |  51.1 |  55.5 |  62.0 |  88.1 |
| WebSocket JSON     | 241.3 | 265.7 | 292.8 | 337.6 |

Each listener adds the received number to a sum. The plain loop checks for a finite number, looks up the event name in a `Map` and calls each function in its `Set`. The JSON version also parses the message and checks for an event name and data. `raw` runs the same number check. `emit` accepts an already checked number.

The WebSocket test starts at the socket's message handler with a 27 byte JSON string. The client reads the frame, finds the subscription and checks the number. Both local and WebSocket delivery check the session, subscription, deadlines and limits, publish the value and isolate errors in each listener. Removing a listener during delivery takes effect at once. The client does not copy the listener list on each send.

## Other paths

| Operation                                    | Median ns |    Range in ns |
| -------------------------------------------- | --------: | -------------: |
| Direct call, one listener                    |       1.5 |     1.5 to 1.7 |
| Copy an array and call eight listeners       |      14.9 |   13.1 to 16.3 |
| Add and remove a ninth listener, Map of Sets |      19.9 |   17.3 to 22.0 |
| Add and remove a ninth listener, local       |      51.7 |   49.9 to 63.5 |
| WebSocket, one byte of binary data           |     238.0 | 234.9 to 241.9 |
| WebSocket, 40 bytes of JSON with a key       |     283.8 | 282.3 to 286.4 |
| Same key with 128 other channels listening   |     286.1 | 282.4 to 293.8 |
| Server-sent events, parse and deliver        |     482.7 | 471.1 to 519.8 |

The keyed test sends only to `NOVA`. The other channels receive nothing. The binary test uses a custom protocol that reads the first byte. Each of these tests has one listener on the active channel.

The stream test starts at subscription. An in-memory `fetch` returns 65536 events in 512 chunks. The client reads the bytes, decodes UTF-8, joins lines into events and sends the text to one listener. That took 482.7 ns per event, or 101.5 MB/s of input.

## What these numbers leave out

There is no network, real server, browser event queue, React render or application work beyond the sum. The input repeats. A runtime can optimize that loop more than it can optimize a changing feed. The results say nothing about memory use, time to reconnect, worst-case latency or how often a phone can redraw the screen. Measure your own messages and handlers before choosing a [sampling interval](api.md#sampled).
