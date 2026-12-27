// eventradio reconnects when a stream ends. For one answer, end the client at the last event,
// and at the first problem, so that a broken connection cannot send the question again.
import { createClient } from "eventradio";
import { sse } from "eventradio/sse";

export function ask(url: string, question: string): Promise<string> {
  return new Promise((resolve, reject) => {
    let text = "";
    const reply = sse(
      () => ({ url, redirect: "error" }),
      { word: String, done: String },
      {
        fetch: (address, init) => fetch(address, { ...init, method: "POST", body: question }),
      },
    );
    const live = createClient(
      { reply },
      {
        onError: (problem) => {
          // Ending here cancels the retry that was just scheduled.
          live.end();
          reject(new Error(problem.message, { cause: problem.cause }));
        },
      },
    );
    live.events.reply.word.on((word) => {
      text += word;
    });
    live.events.reply.done.on(() => {
      resolve(text);
      live.end();
    });
    // HTTP 204 ends the stream without a problem to report. Do not wait for an answer then.
    live.status.reply.subscribe(() => {
      if (live.status.reply.getSnapshot().phase === "ended")
        reject(new Error("The server ended the stream without an answer."));
    });
  });
}
