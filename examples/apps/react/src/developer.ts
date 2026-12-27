import { mountPanel } from "eventradio/devtools";
import { createRecorder } from "eventradio/trace";

// The developer panel. Only a development build imports this file.
export function developer() {
  const recorder = createRecorder();
  const drawer = document.createElement("details");
  drawer.className = "developer";
  const title = document.createElement("summary");
  title.textContent = "Developer panel";
  const host = document.createElement("div");
  drawer.append(title, host);
  document.body.append(drawer);
  mountPanel(host, recorder);
  return recorder.trace;
}
