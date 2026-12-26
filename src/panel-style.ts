/** Keep the panel's layout and colors inside its shadow root.
 * @example
 * const sheet = document.createElement("style");
 * sheet.textContent = style;
 */
export const style: string = `
:host {
  display: block;
  min-width: 0;
  max-height: 100%;
  overflow: auto;
  container-type: inline-size;
  color-scheme: light dark;
}
:host([data-theme="dark"]) {
  color-scheme: dark;
}
:host([data-theme="light"]) {
  color-scheme: light;
}
section {
  --er-page: light-dark(#f6f8f7,#0f1115);
  --er-card: light-dark(white,#17181c);
  --er-text: light-dark(#17181c,#f6f8f7);
  --er-soft: light-dark(#5d606b,#a3a8b3);
  --er-line: light-dark(#dfe3e1,#32353c);
  --er-accent: light-dark(#0a7f7d,#5fe3a1);
  --er-good: light-dark(#0a7f5a,#5fe3a1);
  --er-warn: light-dark(#b45309,#f5b54a);
  --er-bad: light-dark(#c62828,#ff8a80);
  --er-pad: 18px;
  --er-mono: ui-monospace,Menlo,Consolas,monospace;
  background: var(--er-card);
  color: var(--er-text);
  border: 1px solid var(--er-line);
  border-radius: 20px;
  font:
    13px/1.45 system-ui,
    sans-serif;
  font-variant-numeric: tabular-nums;
  text-align: left;
  letter-spacing: normal;
  text-transform: none;
  overflow: hidden;
  overflow-wrap: anywhere;
}
header,
.filters,
label,
h2,
.scale span {
  display: flex;
  align-items: center;
  gap: 8px;
}
header {
  padding: 14px var(--er-pad);
  border-bottom: 1px solid var(--er-line);
}
h2 {
  margin: 0;
  font:
    600 18px Onest,
    system-ui,
    sans-serif;
  letter-spacing: -0.025em;
}
h2:before {
  content: "";
  width: 24px;
  height: 24px;
  background: center/cover
    url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect x='2' y='12' width='4' height='8' rx='2' fill='%235fe3a1'/%3E%3Crect x='8' y='7' width='4' height='18' rx='2' fill='%233dd394'/%3E%3Cg fill='%2322c58b'%3E%3Ccircle cx='16' cy='4.5' r='3.5'/%3E%3Crect x='14' y='10' width='4' height='21' rx='2'/%3E%3C/g%3E%3Crect x='20' y='7' width='4' height='18' rx='2' fill='%230c9f86'/%3E%3Crect x='26' y='12' width='4' height='8' rx='2' fill='%230a7f7d'/%3E%3C/svg%3E");
}
h2 span {
  margin-left: 6px;
  font-size: 15px;
}
.count,
p,
.scale,
dt,
label,
li,
output {
  color: var(--er-soft);
  font-size: 12px;
}
.count {
  margin-left: auto;
  margin-right: 8px;
}
.filters strong {
  margin-right: auto;
}
button,
select {
  font:
    500 12px system-ui,
    sans-serif;
  background: var(--er-card);
  color: var(--er-text);
  border: 1px solid var(--er-line);
  border-radius: 7px;
  padding: 6px 10px;
  text-decoration: none;
  cursor: pointer;
}
button:hover,
select:hover {
  border-color: var(--er-accent);
  color: var(--er-accent);
}
:focus-visible {
  outline: 2px solid var(--er-accent);
  outline-offset: 2px;
}
output:not(:empty) {
  display: block;
  text-align: right;
  padding: 8px var(--er-pad) 0;
}
.timeline:not(:empty) {
  padding: 14px var(--er-pad) 0;
}
.scale,
.track {
  display: grid;
  grid-template-columns: 16% 1fr 92px;
  align-items: center;
  gap: 14px;
}
.scale {
  margin-bottom: 6px;
}
.scale span {
  justify-content: space-between;
}
.scale :last-child {
  justify-self: end;
}
.track {
  padding: 4px 0;
  font: 12px var(--er-mono);
}
.track span:last-child {
  text-align: right;
  font:
    500 12px system-ui,
    sans-serif;
}
.rail {
  height: 6px;
  position: relative;
  background: var(--er-line);
  border-radius: 4px;
}
i {
  position: absolute;
  inset: 0 0 0 auto;
  border-radius: 2px;
  background: currentColor;
  min-width: 2px;
  color: var(--er-soft);
}
i.tick {
  top: -3px;
  height: 12px;
  width: 2px;
  background: var(--er-warn);
  z-index: 1;
}
.open,
.current,
.restored,
.joined {
  color: var(--er-good);
}
.down,
.loss,
.retry,
.gap,
.expired,
.pause {
  color: var(--er-warn);
}
.refused,
.overflow,
.error {
  color: var(--er-bad);
}
dl {
  display: grid;
  grid-template-columns: repeat(6, 1fr);
  margin: 16px var(--er-pad) 0;
  gap: 10px;
}
dd {
  margin: 2px 0 0;
  font: 600 16px var(--er-mono);
}
p {
  margin: 10px var(--er-pad) 14px;
}
.filters {
  background: var(--er-page);
  border-block: 1px solid var(--er-line);
  padding: 10px var(--er-pad);
  gap: 16px;
}
label {
  min-width: 0;
  font-weight: 500;
}
select {
  min-width: 0;
  width: 122px;
  padding: 5px 6px;
}
ol {
  padding: 0;
  margin: 0;
  max-height: clamp(300px, 55vh, 640px);
  overflow: auto;
  list-style: none;
}
ol:focus-visible {
  outline-offset: -2px;
}
li,
.headings {
  display: grid;
  align-items: baseline;
  padding: 8px var(--er-pad);
  grid-template-columns: 10% 24% 9% 12% minmax(0, 1fr);
  gap: 12px;
}
li {
  font-family: var(--er-mono);
}
.headings {
  font-size: 12px;
  color: var(--er-soft);
  border-bottom: 1px solid var(--er-line);
  font-weight: 500;
}
li + li {
  border-top: 1px solid var(--er-line);
}
li:hover {
  background: var(--er-page);
}
.route,
li > span:last-child {
  color: var(--er-text);
}
.route span {
  color: var(--er-soft);
}
.route span:before {
  content: " / ";
}
code {
  font: 600 12px var(--er-mono);
}
li > span:last-child {
  font:
    13px/1.4 system-ui,
    sans-serif;
}
p:empty,
ol:empty {
  display: none;
}
@container (max-width:760px) {
  header {
    flex-wrap: wrap;
  }
  h2 {
    width: 100%;
  }
  .count {
    margin: 0 auto 0 0;
  }
  .headings {
    display: none;
  }
  .filters {
    gap: 10px;
  }
  label {
    flex: 1;
    display: grid;
    gap: 4px;
  }
  .filters strong {
    align-self: end;
    line-height: 30px;
  }
  select {
    width: 100%;
  }
  li {
    grid-template-columns: 10ch 1fr auto 10ch;
    gap: 4px 10px;
  }
  li > span:last-child {
    grid-column: 1/-1;
  }
}
@container (max-width:540px) {
  section {
    --er-pad: 12px;
  }
  header {
    gap: 10px 6px;
  }
  .count {
    flex: 1;
  }
  button {
    padding: 6px 8px;
  }
  .scale,
  .track {
    grid-template-columns: 84px 1fr 74px;
    gap: 8px;
  }
  dl {
    grid-template-columns: repeat(3, 1fr);
  }
  .filters {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 6px;
  }
  .filters strong {
    grid-column: 1/-1;
    line-height: 1.3;
  }
  li {
    grid-template-columns: 9ch 1fr auto;
    gap: 5px 8px;
  }
  code {
    grid-column: 1;
    grid-row: 2;
  }
  li > span:last-child {
    grid-column: 2/-1;
  }
}
`;
