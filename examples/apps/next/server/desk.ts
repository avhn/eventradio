import { createStream } from "eventradio/server/sse";
import { apply, people, type Change, type Inbox, type Position, type UserId } from "../lib/model";

/** Time as the desk needs it. Tests pass their own. */
export interface DeskClock {
  readonly now: () => number;
  readonly after: (ms: number, run: () => void) => () => void;
}

const system: DeskClock = {
  now: () => Date.now(),
  after(ms, run) {
    const timer = setTimeout(run, ms);
    timer.unref?.();
    return () => clearTimeout(timer);
  },
};

function seed(now: number): Inbox {
  const thread = (id: string, subject: string, from: UserId, text: string, ago: number) => ({
    id,
    subject,
    unread: 0,
    messages: [{ id: `${id}-1`, from: people[from], text, sentAt: now - ago * 60000 }],
  });
  return {
    threads: [
      thread("berth", "Berth 4 is booked twice", "bo", "Both bookings are for Friday.", 42),
      thread("crane", "Crane inspection", "ada", "The inspector arrives at nine.", 190),
      thread("ferry", "Ferry timetable for spring", "bo", "Draft is ready for review.", 1500),
    ],
  };
}

/** One team, its sessions and one numbered stream for each person.
 * Everything is kept in memory and stands in for your database. */
export function createDesk({
  clock = system,
  sessionMs = 10 * 60000,
  retryMs = 1000,
}: { clock?: DeskClock; sessionMs?: number; retryMs?: number } = {}) {
  interface Login {
    readonly user: UserId;
    readonly expiresAt: number;
    readonly ended: AbortController;
    /** Cancels the timer that ends the login when its time is up. */
    readonly cancel: () => void;
  }
  const logins = new Map<string, Login>();
  const inboxes: Record<UserId, Inbox> = { ada: seed(clock.now()), bo: seed(clock.now()) };
  // A new process has lost the log, so it starts a greater epoch and browsers reload the inbox.
  let epoch = clock.now();
  const createFeeds = () => {
    const feed = () => createStream<{ inbox: Change }>({ history: { epoch, count: 100 }, retryMs });
    return { ada: feed(), bo: feed() };
  };
  let feeds = createFeeds();
  let cut = new AbortController();
  let downUntil = 0;
  let sent = 0;

  function record(user: UserId, change: Change) {
    feeds[user].publish("inbox", change);
    inboxes[user] = apply(inboxes[user], change, user);
  }

  function end(id: string) {
    const login = logins.get(id);
    logins.delete(id);
    login?.cancel();
    login?.ended.abort();
  }

  function disconnect() {
    cut.abort();
    cut = new AbortController();
  }

  function post(from: UserId, threadId: string, text: string) {
    if (!inboxes[from].threads.some((thread) => thread.id === threadId)) return false;
    const message = { id: `${epoch}-${++sent}`, from: people[from], text, sentAt: clock.now() };
    for (const user of ["ada", "bo"] as const) record(user, { kind: "message", threadId, message });
    return true;
  }

  return {
    login(user: UserId) {
      const id = crypto.randomUUID();
      logins.set(id, {
        user,
        expiresAt: clock.now() + sessionMs,
        ended: new AbortController(),
        // An open stream must not outlive its login.
        cancel: clock.after(sessionMs, () => end(id)),
      });
      return { token: id, user };
    },
    /** The login with this id, unless it has ended or run out. */
    check(id: string) {
      const login = logins.get(id);
      if (!login) return;
      if (clock.now() < login.expiresAt) return login;
      end(id);
      return;
    },
    logout: end,
    /** Seconds to wait while the server refuses streams, or zero. */
    wait: () => Math.max(0, Math.ceil((downUntil - clock.now()) / 1000)),
    stream(login: Pick<Login, "user" | "ended">, request: Request) {
      // The stream ends with the request, with the login and with a lost connection.
      const signal = AbortSignal.any([request.signal, login.ended.signal, cut.signal]);
      const { url, headers } = request;
      const stream = new Request(url, { headers, signal });
      // Keep the Request alive. Node can detach its signal when it collects the Request.
      return feeds[login.user].respond(stream, () => !stream.signal.aborted);
    },
    snapshot: (user: UserId) => feeds[user].snapshot(() => inboxes[user]),
    changes: (user: UserId, after: Position) => feeds[user].replay(after),
    post,
    read(user: UserId, threadId: string) {
      const thread = inboxes[user].threads.find((item) => item.id === threadId);
      if (thread?.unread) record(user, { kind: "read", threadId });
    },
    /** The buttons under "Try it": things that happen to a real app on a bad day. */
    demo: {
      message(reader: UserId) {
        post(reader === "ada" ? "bo" : "ada", "berth", "Can you take the Friday call?");
      },
      drop(ms = 5000) {
        downUntil = clock.now() + ms;
        disconnect();
      },
      deploy() {
        epoch = Math.max(clock.now(), epoch + 1);
        feeds = createFeeds();
        disconnect();
      },
    },
  };
}

export type Desk = ReturnType<typeof createDesk>;
