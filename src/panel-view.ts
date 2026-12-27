import { describe, reasons } from "./decisions.js";
import { style } from "./panel-style.js";
import type { Report, Row } from "./trace.js";

type Code = Row["code"];
const changes: Partial<Record<Code, string>> = {
  attempt: "Connecting",
  open: "Opened",
  down: "Closed",
  retry: "Retry",
  refused: "Refused",
  rebuild: "Rebuilding",
  pause: "Paused",
  resume: "Resumed",
  end: "Ended",
};
const totals = {
  join: "Join attempts",
  loss: "Losses",
  gap: "Gaps",
  replay: "Replays",
  duplicate: "Duplicates",
  restored: "Replacements",
};

function explain(row: Row) {
  const { code, distance } = row;
  if (code !== "gap" || distance === undefined || distance < 2) return describe(row);
  // The distance includes the event that revealed the gap.
  if (distance === 2) return "One event is missing.";
  return `${distance === 3 ? "Two" : distance - 1} events are missing.`;
}

/** Build the display in the host's document, which can belong to a pop-out window.
 * @example
 * const view = historyView(document.body);
 * view.paint({ version: 1, rows: [], evicted: 0 });
 */
export function historyView(host: HTMLElement) {
  const doc = host.ownerDocument;
  function el<K extends keyof HTMLElementTagNameMap>(tag: K, text = "", name = "") {
    const child = doc.createElement(tag);
    if (name) child.className = name;
    if (text) child.textContent = text;
    return child;
  }
  const node = el("div");
  const root = node.attachShadow({ mode: "open" });
  const panel = el("section");
  panel.setAttribute("aria-label", "eventradio retained history");
  root.append(el("style", style), panel);
  host.append(node);

  let report: Report;
  function json() {
    // A structural reader can have extra fields. Export only the trace contract.
    const { version, evicted, rows } = report;
    return JSON.stringify({
      version,
      evicted,
      rows: rows.map(({ n, ms, code, source, event, channel, distance }) => ({
        n,
        ms,
        code,
        source,
        event,
        channel,
        distance,
      })),
    });
  }
  const header = el("header");
  const title = el("h2", "eventradio");
  title.append(el("span", "Retained history"));
  const count = el("div", "", "count");
  const feedback = el("output");
  const copy = el("button", "Copy report");
  const save = el("button", "Save report");
  copy.type = save.type = "button";
  copy.disabled = save.disabled = true;
  copy.onblur = () => {
    feedback.textContent = "";
  };
  copy.onclick = async () => {
    try {
      await doc.defaultView!.navigator.clipboard.writeText(json());
      feedback.textContent = "Report copied.";
    } catch {
      feedback.textContent = "Cannot copy the report. Use Save report instead.";
    }
  };
  save.onclick = () => {
    const link = el("a");
    link.download = "eventradio.json";
    link.href = `data:application/json;charset=utf-8,${encodeURIComponent(json())}`;
    link.click();
  };
  header.append(title, count, copy, save);

  const timeline = el("div", "", "timeline");
  const summary = el("dl");
  const note = el(
    "p",
    "Live status, successful join totals and events outside this history are unavailable.",
  );
  const filters = el("div", "", "filters");
  const matches = el("strong");
  filters.append(matches);
  function filter(label: string) {
    const field = el("label", label);
    const select = el("select");
    select.name = label.toLowerCase();
    select.disabled = true;
    select.onchange = () => {
      if (!report) return;
      rows.replaceChildren();
      rows.scrollTop = 0;
      showRows();
    };
    field.append(select);
    filters.append(field);
    return select;
  }
  const source = filter("Source");
  const code = filter("Code");
  const channel = filter("Channel");
  const rows = el("ol");
  rows.tabIndex = 0;
  // Safari drops list semantics when CSS hides the markers.
  rows.setAttribute("role", "list");
  rows.setAttribute("aria-label", "Decisions, newest first");
  const headings = el("div", "", "headings");
  for (const label of ["Elapsed", "Source / event", "Channel", "Code", "Decision"])
    headings.append(el("span", label));
  const empty = el("p");
  panel.append(header, feedback, timeline, summary, note, filters, headings, rows, empty);

  function options(select: HTMLSelectElement, values: readonly string[]) {
    const chosen = select.selectedIndex > 0 ? select.value : undefined;
    if (chosen !== undefined && !values.includes(chosen)) values = [...values, chosen];
    if (
      select.length === values.length + 1 &&
      values.every((value, i) => select.options[i + 1]!.value === value)
    )
      return;
    const all = el("option", "All");
    all.value = "";
    select.replaceChildren(
      all,
      ...values.map((value) => {
        const option = el("option", select === channel ? `#${value}` : value || '""');
        option.value = value;
        return option;
      }),
    );
    select.selectedIndex = chosen === undefined ? 0 : values.indexOf(chosen) + 1;
  }
  options(code, Object.keys(reasons).sort());

  function showRows() {
    // Keep the reader's place and text selection as the retained window moves.
    while (
      rows.lastElementChild &&
      Number(rows.lastElementChild.getAttribute("value")) <= report.evicted
    )
      rows.lastElementChild.remove();
    const newest = Number(rows.firstElementChild?.getAttribute("value") ?? 0);
    const added = doc.createDocumentFragment();
    for (const row of report.rows) {
      if (
        row.n <= newest ||
        (source.selectedIndex > 0 && row.source !== source.value) ||
        (code.value && row.code !== code.value) ||
        (channel.value && String(row.channel) !== channel.value)
      )
        continue;
      const item = el("li");
      item.setAttribute("value", String(row.n));
      const route = el("span", row.source || '""', "route");
      if (row.event !== undefined) route.append(el("span", row.event || '""'));
      item.append(
        el("span", `${row.ms} ms`),
        route,
        el("span", row.channel === undefined ? "" : `#${row.channel}`),
        el("code", row.code, row.code),
        el("span", explain(row)),
      );
      added.prepend(item);
    }
    rows.prepend(added);
    const size = rows.childElementCount;
    matches.textContent = `${size} ${size === 1 ? "row" : "rows"}`;
    empty.textContent = size
      ? ""
      : report.rows.length
        ? "No rows match these filters."
        : "No decisions are retained.";
  }

  function paint(fresh: Report) {
    // Rows are immutable and numbered consecutively, even after eviction.
    if (fresh.evicted === report?.evicted && fresh.rows.length === report.rows.length) return;
    report = fresh;
    copy.disabled = save.disabled = false;
    source.disabled = code.disabled = channel.disabled = false;
    const { rows: entries, evicted } = report;
    count.textContent = `${entries.length} retained, ${evicted} evicted`;
    const sources = new Map<string, Row[]>();
    const channels = new Set<number>();
    const counts = new Map<string, number>();
    for (const row of entries) {
      if (!sources.has(row.source)) sources.set(row.source, []);
      sources.get(row.source)!.push(row);
      if (row.channel !== undefined) channels.add(row.channel);
      counts.set(row.code, (counts.get(row.code) ?? 0) + 1);
    }
    const names = [...sources.keys()].sort();
    options(source, names);
    options(channel, [...channels].sort((a, b) => a - b).map(String));
    summary.replaceChildren();
    for (const [key, label] of Object.entries(totals)) {
      const metric = el("div");
      metric.append(el("dt", label), el("dd", String(counts.get(key) ?? 0)));
      summary.append(metric);
    }
    showConnections(entries, names, sources);
    showRows();
  }

  function showConnections(entries: readonly Row[], names: string[], sources: Map<string, Row[]>) {
    timeline.replaceChildren();
    const first = entries[0]?.ms ?? 0;
    const last = entries.at(-1)?.ms ?? 0;
    const scale = el("div", "", "scale");
    const range = el("span", `${first} ms`);
    if (last !== first) range.append(el("span", `${last} ms`));
    scale.append(el("strong", "Connections"), range, el("span", "Last change"));
    if (entries.length) timeline.append(scale);
    for (const name of names) {
      const track = el("div", "", "track");
      const rail = el("div", "", "rail");
      let change: Code | undefined;
      for (const row of sources.get(name)!) {
        const transition = row.channel === undefined && changes[row.code];
        if (transition) change = row.code;
        else if (row.code !== "gap" && row.code !== "error" && row.code !== "loss") continue;
        const mark = el("i", "", transition ? row.code : "tick");
        mark.style.left = `${(100 * (row.ms - first)) / (last - first || 1)}%`;
        mark.title = `${row.ms} ms: ${explain(row)}`;
        rail.append(mark);
      }
      track.append(
        el("span", name || '""'),
        rail,
        el("span", change ? changes[change] : "Unknown", change),
      );
      timeline.append(track);
    }
  }
  return { node, paint };
}
