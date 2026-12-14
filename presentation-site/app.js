"use strict";
const byId = id => document.getElementById(id);
const svgNS = "http://www.w3.org/2000/svg";
let examples = [];
let selected = null;
function node(tag, className, text) {
  const el = document.createElement(tag);
  if (className) el.className = className;
  if (text !== undefined) el.textContent = String(text);
  return el;
}
function fillFilters() {
  for (const [id, field] of [["detector", "detector"], ["coverage", "coverage"]]) {
    for (const value of [...new Set(examples.map(e => e[field]))].sort()) {
      const option = node("option", "", value.replaceAll("_", " "));
      option.value = value;
      byId(id).append(option);
    }
  }
}
function visible() {
  return examples.filter(e => (!byId("detector").value || e.detector === byId("detector").value) &&
    (!byId("coverage").value || e.coverage === byId("coverage").value));
}
function renderCases() {
  const list = visible();
  byId("cases").replaceChildren();
  byId("count").textContent = `${list.length} / ${examples.length}`;
  byId("empty").hidden = list.length !== 0;
  if (!list.includes(selected)) selected = list[0] || null;
  for (const example of list) {
    const button = node("button", "case-item");
    button.type = "button";
    button.setAttribute("role", "listitem");
    button.setAttribute("aria-pressed", example === selected ? "true" : "false");
    const top = node("div", "case-top");
    top.append(node("span", "", example.case), node("span", "", `FIXTURE: ${example.status.toUpperCase()}`));
    const meta = node("div", "case-meta");
    meta.append(node("span", "", example.participants.join(" + ")), node("span", "tag", example.coverage.replaceAll("_", " ")));
    button.append(top, node("div", "case-type", example.detector), meta);
    button.addEventListener("click", () => { selected = example; renderCases(); });
    byId("cases").append(button);
  }
  renderDetail();
}
function renderPlot(example) {
  const plot = byId("plot-point");
  plot.replaceChildren();
  if (!example || !example.point) return;
  const [longitude, latitude] = example.point;
  if (longitude < -78 || longitude > -69 || latitude < 35 || latitude > 43) return;
  const x = 15 + (longitude + 78) * 470 / 9;
  const y = 200 - (latitude - 35) * 185 / 8;
  for (const [radius, className] of [[15, "point-halo"], [5, "point-core"]]) {
    const circle = document.createElementNS(svgNS, "circle");
    circle.setAttribute("cx", x); circle.setAttribute("cy", y);
    circle.setAttribute("r", radius); circle.setAttribute("class", className);
    plot.append(circle);
  }
  const label = document.createElementNS(svgNS, "text");
  label.setAttribute("x", Math.min(x + 13, 340));
  label.setAttribute("y", Math.max(y - 11, 17));
  label.setAttribute("class", "point-name");
  label.textContent = `${example.case} · synthetic point`;
  plot.append(label);
}
function renderDetail() {
  const detail = byId("detail");
  detail.replaceChildren();
  byId("case-index").textContent = selected ? selected.case : "—";
  renderPlot(selected);
  if (!selected) { detail.append(node("p", "muted", "No example selected.")); return; }
  detail.append(node("h3", "", selected.detector + " example"));
  const bar = node("div", "detail-bar");
  bar.append(node("span", "detail-badge", "SYNTHETIC"), node("span", "sub", "Fixture state: " + selected.status));
  detail.append(bar);
  const grid = node("div", "detail-grid");
  for (const [label, value] of [["PARTICIPANTS", selected.participants.join(" + ")],
    ["COVERAGE STATE", selected.coverage.replaceAll("_", " ")],
    ["EXAMPLE START (UTC)", selected.start || "unknown"],
    ["EXAMPLE END (UTC)", selected.end || "open / right-censored"]]) {
    const cell = node("div", "");
    cell.append(node("span", "", label), node("strong", "", value));
    grid.append(cell);
  }
  detail.append(grid);
  const evidence = node("div", "evidence-list");
  for (const [key, value] of Object.entries(selected.evidence)) {
    evidence.append(node("span", "", `${key.replaceAll("_", " ")}: ${value}`));
  }
  detail.append(node("p", "sub", "Hand-written fixture inputs (not measured)"), evidence);
  const limit = node("div", "limit");
  limit.append(node("strong", "", "WHAT THIS DOES NOT ESTABLISH"), node("span", "", selected.limitations));
  detail.append(limit);
}
async function load(path) {
  const response = await fetch(path, {cache: "no-store"});
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json();
}
async function start() {
  try {
    const [status, fixture] = await Promise.all([load("data/status.json"), load("data/examples.json")]);
    if (status.year !== 2024 || status.evaluation.state !== "incomplete" ||
        status.evaluation.expected_days !== 366 || fixture.provenance !== "SYNTHETIC_FIXTURE" ||
        !Array.isArray(fixture.events)) throw new Error("unrecognized public demo data");
    byId("evaluated").textContent = status.evaluation.accepted_days;
    byId("expected").textContent = status.evaluation.expected_days;
    byId("silver-day").textContent = status.published_silver.day;
    byId("silver-rows").textContent = status.published_silver.positions_rows.toLocaleString("en-US");
    examples = fixture.events;
    fillFilters();
    renderCases();
  } catch (error) {
    byId("count").textContent = "Data unavailable";
    byId("cases").append(node("p", "empty", "Could not load the curated demo data. No evidence is displayed."));
    byId("detail").textContent = "Data unavailable; check the static build.";
    console.error("Presentation data load failed", error);
  }
}
for (const id of ["detector", "coverage"]) byId(id).addEventListener("change", renderCases);
byId("reset").addEventListener("click", () => { byId("detector").value = ""; byId("coverage").value = ""; renderCases(); });
start();
