import { createClient, keyed } from "eventradio";
import { socketIO, type Socket, type SocketAcks } from "eventradio/socket-io";
import type { Socket as ClientSocket } from "socket.io-client";

declare const plain: ClientSocket;
declare const typed: ClientSocket<
  { quote: (symbol: string, value: number) => void },
  { bid: (symbol: string, value: number, ack: (accepted: boolean) => void) => void }
>;
const input: Socket = typed;
const prices = socketIO(
  typed,
  { quote: keyed(Number) },
  {
    protocol: {
      read: ([event, symbol, data]) => ({ event, key: String(symbol), data }),
    },
  },
);
const chat = socketIO(plain, { message: String });
const news = socketIO(() => typed, { headlines: String });
const inbox = socketIO(({ signal }) => Promise.resolve(signal.aborted ? "refused" : plain), {
  unread: Number,
});
const live = createClient({ prices, chat, news, inbox });
live.events.prices.quote("NOVA").on((price) => price.toFixed(2));
live.events.chat.message.on((line) => line.toUpperCase());
live.events.inbox.unread.on((count) => count.toFixed());
typed.emit("bid", "NOVA", 3, (accepted) => console.log(accepted));
// @ts-expect-error Event names still come from the source's rules.
void live.events.chat.quote;
// @ts-expect-error A quote needs a key.
live.events.prices.quote();
// @ts-expect-error Prices are numbers.
live.events.prices.quote("NOVA").on((price: string) => price.toUpperCase());
// @ts-expect-error A decoder cannot be asynchronous.
socketIO(input, { bad: () => Promise.resolve(1) });
// @ts-expect-error Pass a namespace socket, not a manager.
socketIO(typed.io, { sample: Number });
// @ts-expect-error The app's own writer still checks its event map.
typed.emit("bid", "NOVA", "3", () => {});

const acks: SocketAcks = {
  heartbeat: {
    accept(args) {
      // @ts-expect-error The server arguments are readonly.
      args[0] = 1;
      return args[0] === "ok";
    },
    onRoundTrip: (ms) => ms.toFixed(),
  },
};
socketIO(
  typed,
  { quote: Number },
  {
    protocol: {
      read: () => undefined,
      heartbeat: { everyMs: 10, immediate: true, frame: () => ["beat"], confirms: true },
    },
    acks,
  },
);
// @ts-expect-error Only synchronous checks can confirm a heartbeat.
const invalid: SocketAcks = { heartbeat: { accept: () => Promise.resolve(true) } };
void invalid;

const roomAnswers: SocketAcks = {
  room: ({ key }) =>
    key === undefined
      ? undefined
      : {
          join: ["enter", key],
          leave: ["exit", key],
          classifyJoin: (args) => (args[0] === true ? "joined" : "denied"),
          acceptLeave: (args) => args[0] === true,
          limits: { count: 4 },
        },
};
const checked = socketIO(() => typed, { quote: keyed(Number) }, { acks: roomAnswers });
const health = createClient({ checked }).events.checked.quote("X").status.getSnapshot();
const failure: "retryable" | "denied" | undefined = health.joinFailure;
void failure;
const asyncRoom: SocketAcks = {
  // @ts-expect-error A join answer cannot be asynchronous.
  room: () => ({
    join: ["join"],
    leave: ["leave"],
    classifyJoin: () => Promise.resolve("joined"),
    acceptLeave: () => true,
  }),
};
void asyncRoom;
// @ts-expect-error A room cannot omit cleanup.
const incomplete: SocketAcks = { room: () => ({ join: ["join"], classifyJoin: () => "joined" }) };
void incomplete;
