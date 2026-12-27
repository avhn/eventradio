// The server also sends frames such as {"event":"notice"} with no data. The old handler passed
// over them. webSocket counts such a frame as broken, so tell it to skip them.
import type { Protocol } from "eventradio/websocket";

export const notices: Protocol<string | ArrayBuffer> = {
  read: (frame) => {
    const { event, data } = JSON.parse(frame as string) as { event: string; data?: unknown };
    return data === undefined ? undefined : { event, data };
  },
};
