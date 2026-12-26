import { createClient, latest } from "eventradio";
import { mountPanel } from "eventradio/devtools";
import { local } from "eventradio/local";
import { createRecorder } from "eventradio/trace";

/** Show how a local counter reaches a listener without recording its value.
 * @example
 * const close = showCounter(document.body);
 * window.addEventListener("pagehide", close, { once: true });
 */
export function showCounter(host: HTMLElement) {
  const recorder = createRecorder();
  const desk = local({ unread: latest(Number) });
  const client = createClient({ desk: desk.source }, { trace: recorder.trace });
  client.events.desk.unread.on(console.log);
  desk.emit("unread", 3);
  const close = mountPanel(host, recorder);
  return () => {
    close();
    client.end();
  };
}
