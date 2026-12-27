export interface Reply {
  readonly text: string;
  readonly status: "idle" | "sending" | "failed";
}

interface View {
  readonly selected?: string;
  readonly alerts: readonly string[];
  readonly replies: Readonly<Record<string, Reply>>;
}

type Action =
  | { type: "open" | "dismiss" | "notify"; threadId: string }
  | { type: "edit" | "sending" | "sent" | "failed"; threadId: string; text: string };

export const initial: View = { alerts: [], replies: {} };
export const blank: Reply = { text: "", status: "idle" };

/** Keep drafts and pending sends with their thread, not with the visible form. */
export function update(view: View, action: Action): View {
  const { threadId, type } = action;
  if (type === "notify") {
    if (view.selected === threadId || view.alerts.includes(threadId)) return view;
    return { ...view, alerts: [...view.alerts, threadId].slice(-3) };
  }
  if (type === "open" || type === "dismiss") {
    const alerts = view.alerts.filter((id) => id !== threadId);
    return { ...view, alerts, selected: type === "open" ? threadId : view.selected };
  }

  const current = view.replies[threadId] ?? blank;
  let reply: Reply;
  if (type === "edit") {
    reply = { text: action.text, status: current.status === "sending" ? "sending" : "idle" };
  } else if (type === "sent") {
    // The reader may have kept typing while the request was in flight.
    reply = { text: current.text === action.text ? "" : current.text, status: "idle" };
  } else {
    reply = { text: current.text, status: type };
  }
  return { ...view, replies: { ...view.replies, [threadId]: reply } };
}
