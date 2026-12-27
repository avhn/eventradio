import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { Thread } from "../client/thread";
import { initial, update } from "../client/view";

const crane = { threadId: "crane", text: "See you there." };
const ferry = { threadId: "ferry", text: "On my way." };

test("opening another thread and returning keeps both drafts", () => {
  let view = update(initial, { type: "open", ...crane });
  view = update(view, { type: "edit", ...crane });
  view = update(view, { type: "open", ...ferry });
  view = update(view, { type: "edit", ...ferry });
  view = update(view, { type: "open", ...crane });
  expect(view.selected).toBe("crane");
  expect(view.replies.crane?.text).toBe(crane.text);
  expect(view.replies.ferry?.text).toBe(ferry.text);
  expect(initial.replies).toEqual({});
  expect(initial.selected).toBeUndefined();
});

test("a slow send stays with its thread and only clears the text it sent", () => {
  let view = update(initial, { type: "edit", ...crane });
  view = update(view, { type: "sending", ...crane });
  view = update(view, { type: "open", ...ferry });
  view = update(view, { type: "edit", ...ferry });
  expect(view.replies.crane?.status).toBe("sending");
  const sent = update(view, { type: "sent", ...crane });
  expect(sent.replies.crane?.text).toBe("");
  expect(sent.replies.ferry?.text).toBe(ferry.text);
  view = update(view, { type: "edit", ...crane, text: "More to say." });
  expect(update(view, { type: "sent", ...crane }).replies.crane?.text).toBe("More to say.");
  const failed = update(view, { type: "failed", ...crane });
  expect(failed.replies.crane?.status).toBe("failed");
  expect(failed.replies.crane?.text).toBe("More to say.");
});

test("alerts are per closed thread and opening or dismissing clears them", () => {
  let view = update(initial, { type: "notify", ...crane });
  view = update(view, { type: "notify", ...crane });
  expect(view.alerts).toEqual(["crane"]);
  view = update(view, { type: "notify", ...ferry });
  view = update(view, { type: "open", ...crane });
  view = update(view, { type: "notify", ...crane });
  expect(view.alerts).toEqual(["ferry"]);
  view = update(view, { type: "dismiss", ...ferry });
  expect(view.alerts).toEqual([]);
  expect(view.selected).toBe("crane");
});

test("the reply form labels incoming messages, keeps failed text and announces progress", () => {
  const render = (status: "idle" | "sending" | "failed", text = crane.text) =>
    renderToStaticMarkup(
      <Thread
        thread={{ id: "crane", subject: "Crane", unread: 0, messages: [] }}
        heading={{ current: null }}
        disabled={false}
        reply={{ text, status }}
        edit={() => {}}
        send={() => {}}
      />,
    );
  expect(render("idle")).toContain('aria-live="polite"');
  expect(render("idle")).toContain('aria-label="Messages"');
  expect(render("idle")).toContain('aria-label="Reply to Crane"');
  expect(render("idle", "  ")).toContain('disabled=""');
  expect(render("sending")).toContain("Sending");
  expect(render("sending")).toContain('disabled=""');
  expect(render("failed")).toContain(crane.text);
  expect(render("failed")).toContain("Not sent");
});
