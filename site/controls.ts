// The same switch works on the documentation pages, without loading the demo.
const theme = document.querySelector<HTMLButtonElement>("#theme")!;
const system = matchMedia("(prefers-color-scheme: dark)");
const root = document.documentElement;
const dark = () => (root.dataset.theme ? root.dataset.theme === "dark" : system.matches);
const next = () => (dark() ? "light" : "dark");
function label() {
  theme.setAttribute("aria-label", `Switch to ${next()} mode`);
}
label();
system.addEventListener("change", label);
theme.onclick = () => {
  root.dataset.theme = next();
  label();
  try {
    localStorage.setItem("eventradio-theme", root.dataset.theme);
  } catch {
    // Storage can be off. The switch still works on this page.
  }
};

// A pending copy or its label must not carry over to another tab.
const copied = new Map<HTMLButtonElement, symbol>();
function reset(button: HTMLButtonElement) {
  copied.delete(button);
  button.textContent = "Copy";
}
async function put(text: string) {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    return false;
  }
}
const tabs = Array.from(document.querySelectorAll<HTMLButtonElement>("[role=tab]"));
for (const [index, tab] of tabs.entries()) {
  tab.onclick = () => {
    reset(document.querySelector<HTMLButtonElement>(".example [data-copy]")!);
    for (const item of tabs) {
      const selected = tab === item;
      item.tabIndex = selected ? 0 : -1;
      item.setAttribute("aria-selected", String(selected));
      document.getElementById(item.getAttribute("aria-controls")!)!.hidden = !selected;
    }
  };
  tab.onkeydown = (event) => {
    const to: Record<string, number> = {
      ArrowRight: (index + 1) % tabs.length,
      ArrowLeft: (index + tabs.length - 1) % tabs.length,
      Home: 0,
      End: tabs.length - 1,
    };
    const target = tabs[to[event.key]!];
    if (!target) return;
    event.preventDefault();
    target.focus();
    target.click();
  };
}

for (const button of document.querySelectorAll<HTMLButtonElement>("[data-copy]")) {
  button.onclick = async () => {
    const code = document.querySelector(button.dataset.copy!)!;
    const copy = Symbol();
    copied.set(button, copy);
    const done = await put(code.textContent);
    if (copied.get(button) !== copy) return;
    if (!done) {
      const range = document.createRange();
      range.selectNodeContents(code);
      window.getSelection()?.removeAllRanges();
      window.getSelection()?.addRange(range);
    }
    button.textContent = done ? "Copied" : "Selected";
    setTimeout(() => {
      if (copied.get(button) === copy) reset(button);
    }, 2000);
  };
}

const toolbar = document.querySelector<HTMLDivElement>(".example > .row");
if (toolbar) toolbar.hidden = false;

export {};
