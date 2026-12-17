const el = id => document.getElementById(id);
const menu = el("runs");
let samples = [];
let fetching = false;
const labels = {advertising: "Advertising", community: "Community"};

function add(parent, tag, value) {
  const node = document.createElement(tag);
  node.textContent = value;
  parent.append(node);
  return node;
}

function chart() {
  const canvas = el("timeline");
  const width = canvas.clientWidth;
  const height = canvas.clientHeight;
  if (!width || !height) return;
  const density = window.devicePixelRatio || 1;
  canvas.width = width * density;
  canvas.height = height * density;
  const context = canvas.getContext("2d");
  context.scale(density, density);
  const left = 45, right = width - 18, top = 18, bottom = height - 28;
  const peak = Math.max(0, ...samples.map(sample => sample.outstanding));
  const max = Math.max(1, peak);
  const end = Math.max(1, samples.at(-1)?.seconds || 0);
  const x = sample => left + sample.seconds / end * (right - left);
  const y = sample => bottom - sample.outstanding / max * (bottom - top);
  context.font = '12px "Segoe UI", sans-serif';
  context.fillStyle = "#505c7a";
  context.strokeStyle = "#d4dbee";
  for (const value of new Set([0, Math.round(max / 2), max])) {
    const line = y({outstanding: value});
    context.beginPath(); context.moveTo(left, line); context.lineTo(right, line); context.stroke();
    context.fillText(String(value), 8, line + 4);
  }
  context.fillText("0 s", left, bottom + 18);
  const endLabel = end.toFixed(1) + " s";
  context.fillText(endLabel, right - context.measureText(endLabel).width, bottom + 18);
  context.beginPath();
  samples.forEach((sample, index) => {
    if (index === 0) context.moveTo(x(sample), y(sample));
    else context.lineTo(x(sample), y(sample));
  });
  context.strokeStyle = "#4436bc";
  context.lineWidth = 3;
  context.stroke();
  canvas.setAttribute("aria-label", "Sampled backlog over " + end.toFixed(1) + " seconds. Peak " + peak + " events.");
}

function render(state, summary) {
  el("message").hidden = true;
  el("results").hidden = false;
  el("phase").textContent = state.phase;
  el("topology").replaceChildren();
  for (const [title, value] of [["Topic", state.topic], ["Consumer group", state.group], ["Partitions", state.partitions]]) {
    const group = add(el("topology"), "div", "");
    add(group, "dt", title);
    add(group, "dd", value);
  }
  const tail = state.samples.at(-1);
  const durable = /^(durable|crash|link)-/.test(state.profile);
  const isLink = state.profile === "link-batch";
  const metrics = durable ? [
    ["Unique durable effects", summary?.unique_observed ?? tail?.observed ?? 0],
    ["Delivery attempts", summary?.delivery_attempts],
    ["Replays suppressed", summary?.replayed],
    ["P95 queue-to-effect", summary?.p95_ms, "ms"],
    [isLink ? "First commit after reconnect" : "Replay drain after restart", summary?.recovery_ms, "ms"],
  ] : [
    ["Observed events", summary?.unique_observed ?? tail?.observed ?? 0],
    ["Throughput", summary?.processed_per_second, "evt/s"],
    ["P95 latency", summary?.p95_ms ?? tail?.p95_ms, "ms"],
    ["P99 latency", summary?.p99_ms, "ms"],
    ["Restart recovery", summary?.recovery_ms, "ms"],
  ];
  el("method").textContent = durable
    ? "Recovery trial. All events enter Kafka before the consumer starts."
    : "Streaming trial. The producer and consumer run concurrently.";
  el("metrics").replaceChildren();
  for (const [name, value, unit] of metrics) {
    const metric = add(el("metrics"), "div", "");
    metric.className = "metric";
    add(metric, "span", name);
    const figure = add(metric, "strong", value == null ? "—" : value);
    if (value != null && unit) add(figure, "small", " " + unit);
  }
  el("offsets").replaceChildren();
  for (const item of summary?.partitions || []) {
    const row = add(el("offsets"), "tr", "");
    for (const value of [item.partition, item.end_offset, item.committed_offset ?? "—", item.lag]) add(row, "td", value);
  }
  if (!summary) {
    const cell = add(add(el("offsets"), "tr", ""), "td", "Offsets appear after the run closes its consumer group.");
    cell.colSpan = 4;
  }
  el("events").replaceChildren();
  for (const event of state.events) add(el("events"), "li", `${event.seconds.toFixed(2)} s · ${event.message}`);
  if (!summary) {
    const assignments = Object.entries(state.assignments).map(([worker, partitions]) => `#${worker}: ${partitions.join(", ")}`);
    if (assignments.length) add(el("events"), "li", "Current worker assignments: " + assignments.join(" / "));
  }
  el("exports").hidden = !summary;
  if (summary) {
    const base = "/api/runs/" + state.run_id;
    el("json-link").href = base + "/summary.json";
    el("csv-link").href = base + "/observed.csv";
    el("attempts-link").hidden = !durable;
    if (durable) el("attempts-link").href = base + "/attempts.csv";
  }
  samples = state.samples;
  chart();
}

async function read(path) {
  const response = await fetch(path);
  if (!response.ok) throw new Error("HTTP " + response.status);
  return response.json();
}

async function refresh() {
  if (fetching) return;
  fetching = true;
  try {
    const runs = await read("/api/runs");
    if (!runs.length) {
      el("phase").textContent = "No runs";
      return;
    }
    const selected = menu.value || runs[0].run_id;
    const choices = runs.map(run => run.run_id).join(",");
    if (menu.dataset.choices !== choices) {
      menu.replaceChildren();
      for (const run of runs) {
        const option = add(menu, "option", `${labels[run.scenario]} / ${run.profile} / ${run.run_id}`);
        option.value = run.run_id;
      }
      menu.dataset.choices = choices;
      menu.value = runs.some(run => run.run_id === selected) ? selected : runs[0].run_id;
    }
    const current = menu.value;
    const base = "/api/runs/" + current;
    const state = await read(base + "/status.json");
    const terminal = ["Complete", "Verification failed"].includes(state.phase);
    const summary = terminal ? await read(base + "/summary.json").catch(() => null) : null;
    if (menu.value === current) render(state, summary);
  } catch {
    el("phase").textContent = "Refresh failed";
  } finally {
    fetching = false;
  }
}
menu.addEventListener("change", refresh);
window.addEventListener("resize", chart);
refresh();
setInterval(refresh, 1000);
