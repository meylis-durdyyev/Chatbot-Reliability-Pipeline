"use strict";

const el = (id) => document.getElementById(id);
const rate = (good, total) => total ? `${(100 * good / total).toFixed(1)}%` : "—";
const stages = {
  baseline: ["Baseline", "Five requests arrived in the 10:00 UTC hour."],
  incident: ["Timeout spike", "A late reply updated 10:00 UTC. In the next hour, two small-model requests timed out."],
  replay: ["Batch replay", "The same incident batch was processed again. Request totals and quarantine counts stayed the same."],
};

function add(parent, tag, text = "") {
  const node = document.createElement(tag);
  node.textContent = text;
  parent.append(node);
  return node;
}

function init(snapshots) {
  let selected = "baseline";
  const models = new Set(snapshots.incident.hours.map((row) => row.model));
  for (const model of models) el("model").add(new Option(model, model));

  function render() {
    const snapshot = snapshots[selected];
    const model = el("model").value;
    const objective = Number(el("objective").value);
    const hours = new Map();
    const totals = { requests: 0, on_time: 0, timeouts: 0 };
    for (const row of snapshot.hours) {
      if (model && row.model !== model) continue;
      const hour = hours.get(row.hour_utc) || { requests: 0, on_time: 0 };
      hour.requests += row.requests;
      hour.on_time += row.on_time;
      hours.set(row.hour_utc, hour);
      for (const key of Object.keys(totals)) totals[key] += row[key];
    }

    const [title, description] = stages[selected];
    el("snapshot-title").textContent = title;
    el("summary").textContent = description;
    el("version").textContent = `Delta version ${snapshot.version}`;
    const metrics = el("metrics");
    metrics.replaceChildren();
    for (const [label, value] of [
      ["Requests", totals.requests], ["On-time rate", rate(totals.on_time, totals.requests)],
      ["Timeouts", totals.timeouts]
    ]) {
      const item = add(metrics, "div");
      add(item, "dt", label);
      add(item, "dd", value);
    }
    const misses = totals.requests - totals.on_time;
    const allowed = Math.floor(totals.requests * (100 - objective) / 100);
    el("budget").textContent = totals.requests
      ? `${misses <= allowed ? "Objective met" : "Objective missed"} · ${misses} late or failed out of ${allowed} allowed`
      : "No requests for this model.";
    const chart = el("chart");
    chart.replaceChildren();
    for (const [time, hour] of hours) {
      const row = add(chart, "div");
      row.className = "bar-row";
      add(row, "span", time.slice(11, 16));
      const track = add(row, "div");
      track.className = "track";
      track.setAttribute("aria-hidden", "true");
      const bar = add(track, "div");
      bar.style.width = rate(hour.on_time, hour.requests);
      const marker = add(track, "span");
      marker.style.left = `${objective}%`;
      add(row, "strong", `${rate(hour.on_time, hour.requests)} · ${hour.on_time}/${hour.requests}`);
    }
    if (!hours.size) add(chart, "p", "No matching requests.");

    const latency = el("latency");
    latency.replaceChildren();
    for (const row of snapshot.hours) {
      if (model && row.model !== model) continue;
      const line = add(latency, "tr");
      add(line, "td", row.hour_utc.slice(11, 16));
      add(line, "td", row.model);
      add(line, "td", row.successes);
      add(line, "td", row.p95_success_ms === null ? "—" : `${row.p95_success_ms / 1000} s`);
    }

    const rejects = el("rejections");
    rejects.replaceChildren();
    for (const row of snapshot.rejections) {
      add(rejects, "li", `${row.reason} · ${row.count} · ${row.source}`);
    }
    if (!snapshot.rejections.length) add(rejects, "li", "No events quarantined.");
  }

  for (const button of document.querySelectorAll("[data-stage]")) {
    button.addEventListener("click", () => {
      selected = button.dataset.stage;
      for (const option of document.querySelectorAll("[data-stage]")) {
        option.setAttribute("aria-pressed", String(option === button));
      }
      render();
    });
  }
  el("model").addEventListener("change", render);
  el("objective").addEventListener("change", render);
  render();
  el("app").hidden = false;
  el("status").hidden = true;
}

fetch("incident.json")
  .then((response) => {
    if (!response.ok) throw Error("Could not load incident data");
    return response.json();
  })
  .then(init)
  .catch(() => { el("status").textContent = "Incident data could not be loaded. Refresh to try again."; });
