// Draws from numbers only. Nothing here decides anything.
const SVG = "http://www.w3.org/2000/svg";

export const number = (value) => value.toLocaleString("en-US");

export function make(name, attributes = {}, ...children) {
  const node = document.createElement(name);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  node.append(...children);
  return node;
}

function shape(name, attributes = {}) {
  const node = document.createElementNS(SVG, name);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  return node;
}

// The gate: rows held back stand above the line, rows let through hang below it.
export function stream(steps, most, batches) {
  const [top, line, width] = [500, 16, 10];
  const height = top + line + most;
  const long = batches * width;
  const svg = shape("svg", { viewBox: `0 0 ${long} ${height}`, preserveAspectRatio: "none", class: "stream", "aria-hidden": "true" });
  svg.style.height = `${Math.round(height / 8)}px`;
  const paths = {};
  for (const name of ["held", "released", "replayed"]) svg.append((paths[name] = shape("path", { class: name })));
  svg.append(shape("rect", { x: 0, y: top, width: long, height: line, class: "gate" }));
  const now = shape("rect", { y: 0, width: long / 400, height, class: "now" });
  svg.append(now);
  const bar = (k, y, h) => (h > 0 ? `M${k * width + 1} ${y}h${width - 2}v${h}h${2 - width}z` : "");
  return {
    svg,
    show(k) {
      const text = { held: "", released: "", replayed: "" };
      for (let i = 0; i <= k; i += 1) {
        const [held, released, replayed] = [steps.held[i], steps.released[i], steps.replayed[i]];
        text.held += bar(i, top - held, held);
        text.released += bar(i, top + line, released);
        text.replayed += bar(i, top + line + released + 12, replayed - 12);
      }
      for (const name of Object.keys(paths)) paths[name].setAttribute("d", text[name]);
      now.setAttribute("x", (k + 1) * width);
    },
  };
}

// Every wrong row is one cross. A block holds 100, and the first block is the budget.
export function crosses(total, budget) {
  const box = make("div", { class: "blocks", "aria-hidden": "true" });
  const blocks = [];
  for (let b = 0; b < Math.max(1, Math.ceil(total / budget)); b += 1) {
    const svg = shape("svg", { viewBox: "0 0 100 100", class: b ? "block" : "block budget" });
    const assumed = shape("path", { class: "assumed" });
    const marks = shape("path", { class: "cross" });
    svg.append(assumed, marks);
    box.append(svg);
    blocks.push({ svg, assumed, marks });
  }
  const at = (i) => [(i % 10) * 10, Math.floor(i / 10) * 10];
  return {
    box,
    show(count, assumed) {
      blocks.forEach(({ svg, marks }, b) => {
        const here = Math.min(budget, Math.max(0, count - b * budget));
        svg.classList.toggle("empty", b > 0 && here === 0);
        let path = "";
        for (let i = 0; i < here; i += 1) {
          const [x, y] = at(i);
          path += `M${x + 2.4} ${y + 2.4}l5.2 5.2m0-5.2l-5.2 5.2`;
        }
        marks.setAttribute("d", path);
      });
      let area = "";
      for (let i = 0; i < assumed; i += 1) {
        const [x, y] = at(i);
        area += `M${x + 0.5} ${y + 0.5}h9v9h-9z`;
      }
      blocks[0].assumed.setAttribute("d", area);
    },
  };
}

// Policies down, error rate across. Each cell is a bar with its number, so it is also the table.
export function policyTable(table, rows, metric, labels) {
  const errors = [...new Set(rows.map((r) => r.error))];
  const most = Math.max(...rows.map((r) => r[metric]), 1);
  const show = (value) => (metric === "mean_wrong" ? value.toFixed(value < 100 ? 1 : 0) : number(value));
  const head = make("tr", {}, make("td"));
  for (const error of errors) head.append(make("th", { scope: "col" }, `${Math.round(error * 100)}%`));
  const body = make("tbody");
  for (const [policy, label] of labels) {
    const line = make("tr", { class: policy === "harm_budget" ? "ours" : "" }, make("th", { scope: "row" }, label));
    for (const error of errors) {
      const value = rows.find((r) => r.policy === policy && r.error === error)[metric];
      const bar = shape("svg", { viewBox: "0 0 10 100", preserveAspectRatio: "none", "aria-hidden": "true" });
      const height = value ? Math.max(1.5, (value / most) * 100) : 0;
      bar.append(shape("rect", { x: 0, y: 100 - height, width: 10, height }));
      const cell = make("td", { "data-value": value }, bar, make("span", {}, show(value)));
      line.append(cell);
    }
    body.append(line);
  }
  const caption = make("caption", {}, "Share of the agent’s proposals that are wrong");
  table.replaceChildren(caption, make("thead", {}, head), body);
}

export function ringChart(figure, values) {
  const [width, height, edge, most] = [600, 240, 8, 300];
  const svg = shape("svg", { viewBox: `0 0 ${width} ${height}`, "aria-hidden": "true", class: "ring-chart" });
  const y = (v) => height / 2 - (Math.max(-most, Math.min(most, v)) / most) * (height / 2 - edge);
  const points = values.map((v, k) => `${(k / (values.length - 1)) * width},${y(v).toFixed(1)}`);
  svg.append(shape("path", { class: "target", d: `M0 ${height / 2}H${width}` }));
  svg.append(shape("polyline", { class: "backlog", points: points.join(" ") }));
  figure.replaceChildren(
    make("figcaption", {}, "Rows waiting, compared with where they should settle (dashed line)"),
    svg,
  );
}
