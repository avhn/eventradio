// Step two: eventradio takes a new socket for each attempt and does the reconnecting.
import { createClient, latest } from "eventradio";
import { socketIO } from "eventradio/socket-io";
import { io, type Socket } from "socket.io-client";
import { count, mail, showMail, showProblem, showUnread, type Show } from "../shared/inbox.ts";

export function start(url: string, show: Show) {
  let socket: Socket | undefined;
  // A command left in a socket that never connects would be lost with it. Keep it here.
  const waiting: { send: () => void; drop: () => void }[] = [];
  let stopped = false;
  const inbox = socketIO(
    () => {
      socket = io(url, { transports: ["websocket"], forceNew: true, autoConnect: false });
      socket.on("connect", () => {
        for (const command of waiting.splice(0)) command.send();
      });
      return socket;
    },
    { unread: latest(count), mail },
  );
  const live = createClient({ inbox }, { onError: showProblem(show) });
  live.events.inbox.unread.on(showUnread(show));
  live.events.inbox.mail.on(showMail(show));
  return {
    seen: (id: number): Promise<unknown> =>
      new Promise((resolve, reject) => {
        const send = () => resolve(socket?.timeout(5000).emitWithAck("seen", id));
        const drop = () => reject(new Error("seen: The app stopped. The command was not sent."));
        if (stopped) drop();
        else if (socket?.connected) send();
        else if (waiting.length < 100) waiting.push({ send, drop });
        else reject(new Error("seen: Too many commands are waiting. Try again when online."));
      }),
    stop: () => {
      stopped = true;
      for (const command of waiting.splice(0)) command.drop();
      live.end();
    },
  };
}
