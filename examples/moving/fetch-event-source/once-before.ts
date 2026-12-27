// A stream that answers one request and must not be asked twice.
import { fetchEventSource } from "@microsoft/fetch-event-source";

export function ask(url: string, question: string): Promise<string> {
  let text = "";
  const stop = new AbortController();
  return new Promise((resolve, reject) => {
    void fetchEventSource(url, {
      method: "POST",
      redirect: "error",
      body: question,
      signal: stop.signal,
      // Otherwise the library sends the question again when a hidden page is shown again.
      openWhenHidden: true,
      onmessage({ event, data }) {
        if (event === "word") text += data;
        if (event === "done") {
          resolve(text);
          stop.abort();
        }
      },
      onerror(error) {
        reject(new Error("The request failed.", { cause: error }));
        // Throwing is how this library is told not to send the request again.
        throw error;
      },
    }).then(
      // The stream can end cleanly before the last event. After "done" this does nothing.
      () => reject(new Error("The answer ended early.")),
      reject,
    );
  });
}
