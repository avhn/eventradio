import { expect, test } from "bun:test";
import { act, render } from "@testing-library/react";
import { createClient } from "eventradio";
import { fakeClock, testSource } from "eventradio/testing";
import { Inbox, inboxEvents } from "../examples/recipes/inbox.js";

test("both badges hide the old count until a new one arrives", () => {
  const clock = fakeClock([0]);
  const mail = testSource(inboxEvents);
  const errors: string[] = [];
  const live = createClient({ mail: mail.source }, { clock, onError: (p) => errors.push(p.code) });
  const view = render(<Inbox live={live} />);
  try {
    const first = mail.at(0);
    act(() => {
      first.open();
      mail.raw("unread", 3);
    });
    expect(first.joins).toHaveLength(1);
    expect(view.getAllByText("3 unread")).toHaveLength(2);
    act(first.down);
    expect(view.getAllByText("stale")).toHaveLength(2);
    act(() => {
      clock.advance(125);
      mail.at(1).open();
    });
    expect(view.getAllByText("stale")).toHaveLength(2);
    act(() => mail.raw("unread", 0));
    expect(view.getAllByText("0 unread")).toHaveLength(2);
    expect(errors).toEqual(["transport"]);
  } finally {
    view.unmount();
    live.end();
  }
  expect(clock.pending()).toBe(0);
});
