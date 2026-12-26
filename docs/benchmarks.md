# What delivery costs

One small WebSocket message took 223.2 nanoseconds to parse and deliver to one listener. Parsing the same JSON and calling the listener through a `Map` of `Set`s took 54.9 nanoseconds. If all you need is a list of callbacks, that loop does less work and costs less.

## How to repeat it

To repeat the measurements below, start with a checkout of revision `42b8a5a`. Run `bun install --frozen-lockfile` there. On an otherwise quiet machine run `bun run bench` three times, one run at a time. The [benchmark](https://github.com/avhn/eventradio/blob/42b8a5a/scripts/bench.ts) uses local data and opens no sockets.

These results are from revision `42b8a5a`, an Apple M4 Pro, arm64, macOS 27.3.1 (Darwin 27.3.0), Bun 1.5.0. I used the run in the middle for WebSocket JSON with one listener: 222.4, **223.2**, 227.4 ns. All the rows below come from that same run.

Each row has two warmups and nine timed rounds. The time is the median round divided by its operation count. The range gives the fastest and slowest rounds, also per operation. One operation delivers one event to **all** the listeners in the row, or adds and removes one listener. Each round has 100000 operations except for the stream test. The script checks the sum of the values received after each round.

## Delivery

Times in nanoseconds per event. The columns give the number of listeners.

| Path               |     1 |     2 |     8 |    32 |
| ------------------ | ----: | ----: | ----: | ----: |
| Map of Sets        |   5.7 |   8.5 |  15.3 |  42.3 |
| Local `raw`        |  94.4 | 144.2 | 157.6 | 195.6 |
| Local `emit`       |  92.6 | 145.4 | 157.1 | 194.2 |
| JSON + Map of Sets |  54.9 |  60.5 |  68.3 |  95.7 |
| WebSocket JSON     | 223.2 | 260.4 | 268.3 | 310.7 |

Each listener adds the received number to a sum. The plain loop checks for a finite number, looks up the event name in a `Map` and calls each function in its `Set`. The JSON version also parses the message and checks for an event name and data. `raw` runs the same number check. `emit` accepts an already checked number.

The WebSocket test starts at the socket's message handler with a 27 byte JSON string. The client reads the frame, finds the subscription and checks the number. Both local and WebSocket delivery check the session, subscription, deadlines and limits, publish the value and isolate errors in each listener. Removing a listener during delivery takes effect at once. The client does not copy the listener list on each send.

## Other paths

| Operation                                    | Median ns |    Range in ns |
| -------------------------------------------- | --------: | -------------: |
| Direct call, one listener                    |       1.7 |     1.6 to 1.7 |
| Copy an array and call eight listeners       |      16.4 |   14.4 to 19.1 |
| Add and remove a ninth listener, Map of Sets |      22.3 |   19.9 to 25.3 |
| Add and remove a ninth listener, local       |      73.4 |   71.0 to 75.5 |
| WebSocket, one byte of binary data           |     214.4 | 211.1 to 221.6 |
| WebSocket, 40 bytes of JSON with a key       |     268.1 | 261.9 to 292.6 |
| Same key with 128 other channels listening   |     265.1 | 258.1 to 268.4 |
| Server-sent events, parse and deliver        |     508.8 | 501.7 to 535.7 |

The keyed test sends only to `NOVA`. The other channels receive nothing. The binary test uses a custom protocol that reads the first byte. Each of these tests has one listener on the active channel.

The stream test starts at subscription. An in-memory `fetch` returns 65536 events in 512 chunks. The client reads the bytes, decodes UTF-8, joins lines into events and sends the text to one listener. That took 508.8 ns per event, or 96.3 MB/s of input.

## What these numbers leave out

There is no network, real server, browser event queue, React render or application work beyond the sum. The input repeats. A runtime can optimize that loop more than it can optimize a changing feed. The results say nothing about memory use, time to reconnect, worst-case latency or how often a phone can redraw the screen. Measure your own messages and handlers before choosing a [sampling interval](api.md#sampled).
