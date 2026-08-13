const modules = [
  ["Orientation", "Beam, Dataflow, jobs, and service selection"],
  ["Beam primitives", "PCollections, transforms, keys, and shuffle"],
  ["Correct transforms", "Schemas, coders, joins, and hot keys"],
  ["Testing", "Pure functions, TestPipeline, and assertions"],
  ["First cloud job", "IAM, staging, workers, graphs, and logs"],
  ["Production batch", "Cloud Storage, validation, and BigQuery"],
  ["Streaming foundations", "Event time, windows, watermarks, triggers"],
  ["Pub/Sub streaming", "Live events, late data, and dead letters"],
  ["State and timers", "Deduplication, streaming joins, and memory"],
  ["Operations", "Metrics, bottlenecks, drain, cancel, and recovery"],
  ["Performance and cost", "Shuffle, scaling, batching, and evidence"],
  ["Security", "Least privilege, networking, and encryption"],
  ["Templates and CI/CD", "Flex Templates, releases, and rollback"],
  ["Architecture judgment", "Choose Dataflow—or the better alternative"]
];
const key = "dataflow-learning-progress";
let complete = new Set(JSON.parse(localStorage.getItem(key) || "[]"));
const container = document.querySelector("#modules");

function render() {
  container.innerHTML = modules.map(([title, detail], index) => `
    <button class="module ${complete.has(index) ? "done" : ""}" data-index="${index}" aria-pressed="${complete.has(index)}">
      <span class="module-num">${String(index).padStart(2, "0")}</span>
      <span><h3>${title}</h3><p>${detail}</p></span>
      <span class="check" aria-hidden="true">${complete.has(index) ? "✓" : ""}</span>
    </button>`).join("");
  const count = complete.size;
  document.querySelector("#progressBar").style.width = `${(count / modules.length) * 100}%`;
  document.querySelector("#progressText").value = `${count} of ${modules.length} complete`;
}

container.addEventListener("click", event => {
  const button = event.target.closest(".module");
  if (!button) return;
  const index = Number(button.dataset.index);
  complete.has(index) ? complete.delete(index) : complete.add(index);
  localStorage.setItem(key, JSON.stringify([...complete]));
  render();
});
render();

