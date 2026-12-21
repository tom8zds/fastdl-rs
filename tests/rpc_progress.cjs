// Synthetic job data for pixel and interaction checks. The actual console
// runs against the disposable, authenticated daemon from tests/rpc.py.
const assert = require("node:assert/strict");
const M = 1024 ** 2;
const ips = Array.from({ length: 6 }, (_, i) => "127.0.0." + (i + 1));

function job(i, name, state, size, bytes, host) {
  const now = Date.now() / 1000;
  return {
    id: i.toString(16).padStart(32, "0"), kind: "download", state, name, phase: state === "running" ? "downloading" : "interrupted",
    url: "https://" + host + ".example", directory: "/home/demo/Downloads",
    created: now - 720 + i * 60, started: state === "queued" ? null : now - 240,
    finished: state === "completed" ? now - 20 : null, speed: 0, total: size,
    bytes, new_bytes: bytes, reused_bytes: 0, workers: ips, worker_progress: [],
    error: "", chunks: null,
  };
}

function exampleQueue() {
  // Six concurrent ranges, each with a packet received partway through it.
  const blocks = [];
  const lanes = [];
  let received = 0;
  const rates = [3.5, 2.25, 3, 2.75, 3.25, 2.5];
  for (const [ready, progress, gap] of [
    [125, 5.5, 23], [56, 9.75, 42], [89, 3.25, 20],
    [73, 8.25, 0], [33, 1.75, 64], [55, 4.5, 90],
  ]) {
    blocks.push(..."2".repeat(ready));
    const index = blocks.length;
    const lane = lanes.length;
    lanes.push({
      ip: ips[lane], speed: M * rates[lane], bytes: M * (ready + progress),
      current: { index, start: index * M, bytes: progress * M, total: 16 * M },
    });
    blocks.push(..."2".repeat(Math.floor(progress)), ..."1".repeat(16 - Math.floor(progress)));
    blocks.push(..."0".repeat(gap));
    received += (ready + progress) * M;
  }
  const live = job(1, "Cityscapes-train-2026.tar.zst", "running", blocks.length * M, received, "datasets");
  live.chunks = { states: blocks.join(""), size: live.total, count: blocks.length, chunk_bytes: M };
  live.worker_progress = lanes;
  live.speed = lanes.reduce((n, w) => n + w.speed, 0);
  live.avg_speed = 14.25 * M;
  const paused = job(2, "Studio-reference-audio.zip", "paused", 512 * M, 208 * M, "archive");
  paused.chunks = {
    count: 512, chunk_bytes: M, size: paused.total,
    states: "2".repeat(136) + "0".repeat(40) + "2".repeat(72) + "0".repeat(264),
  };
  const completed = job(4, "Render-toolkit-linux-x64.tar.gz", "completed", 96 * M, 96 * M, "releases");
  completed.avg_speed = 8 * M;
  completed.requests = 12;
  return [
    live, paused,
    job(3, "Terrain-tiles-west.7z", "queued", null, 0, "maps"),
    completed,
  ];
}

module.exports = async ({ page, base, onScreen, shot }) => {
  const settings = {
    ips, max_workers: ips.length, local: true, output: "/home/demo/Downloads",
    request_mib: 0, max_concurrent_downloads: 3, pool_ready: ips.length, pool_enabled: true, pool_status: "ready",
    range: { start: ips[0], end: ips.at(-1), count: ips.length },
  };
  let jobs = [];
  // Replace snapshots with a known layout. Keep the real event listener and
  // feed it additional progress data at deterministic byte positions.
  await page.route(base + "/api/state*", route => route.fulfill({ json: { settings, jobs } }));
  await page.addInitScript(() => {
    window.EventSource = class extends EventSource {
      constructor(...args) {
        super(...args);
        window.testFeed = this;
      }
    };
  });
  await onScreen(1360);
  await page.mouse.move(2, 2);
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.locator("#empty").waitFor();
  await shot("empty");
  jobs = exampleQueue();
  await page.reload({ waitUntil: "domcontentloaded" });
  const task = page.locator(".job").filter({ hasText: jobs[0].name });
  const strip = task.locator(".range-strip");
  const tip = task.locator(".range-tooltip");
  await strip.waitFor();
  assert.equal(await task.getByRole("progressbar").count(), 1);
  await shot("desktop");
  const done = page.locator(".job").filter({ hasText: jobs.at(-1).name });
  assert.equal(await task.locator(".current-rate").innerText(), "144.70 Mbps");
  assert.equal(await task.locator(".average-rate").innerText(), "119.54 Mbps");
  assert.equal(await page.locator("#rate").innerText(), "144.70 Mbps");
  assert.equal(await done.locator(".average-rate").innerText(), "67.11 Mbps");
  assert.equal(await done.locator(".request-count").innerText(), "12 requests");
  assert.ok(await done.locator(".current-rate").isHidden());
  assert.ok(await page.locator(".job[data-state=paused] .average-rate").isHidden());
  await done.getByRole("button", { name: "Delete task", exact: true }).click();
  assert.equal(await page.locator("#discard-partial").isVisible(), false);
  await page.locator("#keep-task").click();
  await task.getByRole("button", { name: "Delete task", exact: true }).click();
  await shot("delete");
  await page.keyboard.press("Escape");
  await page.locator("#delete-dialog").waitFor({ state: "hidden" });
  await page.locator("h1:visible").click();
  await page.mouse.move(1, 1);
  await page.evaluate(() => window.scrollTo(0, 0));
  for (const width of [1001, 768, 441, 320, 390]) await onScreen(width);
  await shot("mobile");
  const box = await strip.boundingBox();
  await page.touchscreen.tap(box.x + box.width * 0.18, box.y + box.height / 2);
  await tip.waitFor();
  await page.mouse.move(1, 1);
  await onScreen(1360);

  // Exactly 2.25 MiB complete, plus 0.375 MiB inside the 2..4 MiB
  // assignment. A truncated last block occupies only 4% of this bar.
  const total = 6.25 * M;
  const patch = {
    id: jobs[0].id, bytes: 2.625 * M, new_bytes: 2.625 * M, total,
    reused_bytes: 0, speed: 0.5 * M, avg_speed: 0.75 * M, requests: 7,
    chunks: { states: "2011202", size: total, chunk_bytes: M, count: 7 },
    worker_progress: [{ ip: ips[0], speed: 0.5 * M, bytes: 2.625 * M,
      current: { index: 2, start: 2 * M, bytes: 0.375 * M, total: 2 * M } }],
  };
  const update = async data => {
    Object.assign(jobs[0], data);
    await page.evaluate(data => {
      window.testFeed.dispatchEvent(new MessageEvent("progress", { data: JSON.stringify(data) }));
    }, data);
    await page.evaluate(() => new Promise(resolve =>
      requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
  };
  // Worker details are optional in older snapshots. Inspect live recovery
  // counters independently of the number of bytes credited to this file.
  const toggle = task.locator(".worker-button");
  const summary = task.locator(".worker-summary");
  await toggle.click();
  assert.equal(await summary.count(), 0);
  const beforeRecovery = await strip.getAttribute("aria-valuenow");
  const recovery = { id: jobs[0].id, restarts: 1, replayed_bytes: M / 2, handoffs: 2 };
  await update(recovery);
  assert.equal(await summary.innerText(), "1 connection restart · 512 KiB retried · 2 ranges reassigned");
  assert.equal(await strip.getAttribute("aria-valuenow"), beforeRecovery);
  assert.equal(await task.locator(".workers .worker").count(), ips.length);
  assert.match(await task.locator(".request-size").first().innerText(), /16 MiB request/);
  await update({ id: jobs[0].id, requests: 42, restarts: 2, peer_restarts: 1 });
  assert.equal(await summary.innerText(), "42 requests · 2 connection restarts (1 below peer speed) · 512 KiB retried · 2 ranges reassigned");
  assert.equal(await strip.getAttribute("aria-valuenow"), beforeRecovery);
  // Extending a range changes the active span without another GET or any
  // new bytes. A midpoint split can shrink the cap on the same response.
  const [worker, fixed, ...other] = jobs[0].worker_progress;
  const extend = (total, cap, extensions) => update({
    id: jobs[0].id, worker_progress: [
      { ...worker, current: { ...worker.current, total: total * M, reserved_bytes: cap * M, extensions } },
      { ...fixed, current: { ...fixed.current, reserved_bytes: fixed.current.total, extensions: 0 } },
      ...other,
    ],
  });
  const range = task.locator(".request-size").first();
  await extend(16, 32, 0);
  assert.match(await range.innerText(), /16 MiB active range/);
  assert.match(await range.getAttribute("title"), /32 MiB reserved \(33,554,432 bytes\)/);
  assert.match(await task.locator(".request-size").nth(1).innerText(), /16 MiB range/);
  await extend(24, 32, 1);
  assert.match(await range.innerText(), /24 MiB active range/);
  assert.match(await range.getAttribute("title"), /32 MiB reserved .* · 1 extension$/);
  await extend(24, 24, 1);
  assert.match(await range.innerText(), /24 MiB active range/);
  assert.match(await range.getAttribute("title"), /24 MiB reserved/);
  assert.match(await summary.innerText(), /^42 requests/);
  assert.equal(await strip.getAttribute("aria-valuenow"), beforeRecovery);
  await shot("recovery");
  await onScreen(320);
  assert.ok(await summary.isVisible());
  await shot("workers-mobile");
  await update({ ...recovery, requests: 0, restarts: 2, peer_restarts: 0, replayed_bytes: 0, handoffs: 1 });
  assert.equal(await summary.innerText(), "2 connection restarts · 1 range reassigned");
  await update({ ...recovery, restarts: 0, replayed_bytes: 0, handoffs: 0 });
  assert.equal(await summary.count(), 0);
  await update({ id: jobs[0].id, worker_progress: [], phase:"waiting" });
  assert.equal(await toggle.getAttribute("aria-expanded"), "true");
  await update({ ...patch, phase:"downloading" });
  assert.equal(await toggle.getAttribute("aria-expanded"), "true");
  assert.match(await task.locator(".request-size").innerText(), /2 MiB request/);
  assert.equal(await task.locator(".average-rate").innerText(), "6.29 Mbps");
  assert.equal(await task.locator(".current-rate").innerText(), "4.19 Mbps");
  assert.equal(await task.locator(".eta").innerText(), "8s left");
  await toggle.click();
  await onScreen(1360);
  console.log("PASS live recovery details, zero counters, mobile layout and unchanged file progress");

  await update(patch);
  await page.waitForFunction(() => {
    const bar = document.querySelector(".job .badge.running")?.closest(".job").querySelector(".range-strip");
    return Number(bar?.getAttribute("aria-valuenow")) === 42;
  });
  // Canvas colors can vary by theme, but positions and distinct states must
  // agree with the same byte map shown by pointer and keyboard inspection.
  const sample = async (position, description) => {
    const rect = await strip.boundingBox();
    await page.mouse.move(rect.x + position * rect.width, rect.y + rect.height / 2);
    await tip.waitFor();
    assert.match(await tip.innerText(), description);
    return strip.evaluate((canvas, fraction) => {
      const ctx = canvas.getContext("2d");
      const pixel = ctx.getImageData(Math.floor(canvas.width * fraction), canvas.height >> 1, 1, 1);
      return Array.from(pixel.data).join(",");
    }, position);
  };
  const complete = await sample(0.5 / 6.25, /complete/i);
  const missing = await sample(1.3 / 6.25, /pending/i);
  const received = await sample(2.125 / 6.25, /received/i);
  await shot("tooltip");
  const pending = await sample(2.65 / 6.25, /in flight/i);
  assert.equal(new Set([complete, missing, received, pending]).size, 4);
  assert.equal(await sample(3.7 / 6.25, /in flight/i), pending);
  assert.equal(await sample(4.3 / 6.25, /complete/i), complete);
  assert.equal(await sample(5.75 / 6.25, /pending/i), missing);
  assert.equal(await sample(6.1 / 6.25, /complete/i), complete);
  // The writable cap alone never marks reserved bytes as in flight.
  const lane = patch.worker_progress[0];
  await update({ ...patch, bytes: 1.375 * M, new_bytes: 1.375 * M,
    chunks: { ...patch.chunks, states: "2011000" },
    worker_progress: [{ ...lane, bytes: 1.375 * M,
      current: { ...lane.current, reserved_bytes: 4 * M, extensions: 0 } }] });
  assert.equal(await sample(3.7 / 6.25, /in flight/i), pending);
  assert.equal(await sample(4.3 / 6.25, /pending/i), missing);
  await update(patch);
  await strip.focus();
  await strip.press("Home");
  assert.match(await tip.innerText(), /complete/i);
  await strip.press("End");
  assert.match(await tip.innerText(), /complete/i);

  // A compact bucket containing both downloaded and missing bytes cannot
  // be advertised as complete. Adjacent buckets remain distinguishable.
  const count = 11 * 1024;
  const index = 8500;
  const bins = "2".repeat(2000) + "3".repeat(1000) + "0".repeat(1250) + "1" + "0".repeat(1381);
  assert.equal(bins.length * 2, count);
  await update({ ...patch, bytes: 5000.25 * M, new_bytes: 5000.25 * M, total: count * M,
    worker_progress: [{ ip: ips[0], speed: M, bytes: 5000.25 * M,
      current: { index, start: index * M, bytes: M / 4, total: M } }],
    chunks: { count, size: count * M, chunk_bytes: M, display_block_bytes: 2 * M,
      display_states: bins } });
  await sample(0.45, /mixed/i);
  // A 256 KiB write is narrower than a pixel in an 11 GiB file. It should
  // leave a visible tick at the top and not exaggerate the downloaded bytes.
  const marked = await strip.evaluate((canvas, fraction) => {
    const x = Math.floor(canvas.width * fraction);
    const ctx = canvas.getContext("2d");
    const color = (x, y) => ctx.getImageData(x, y, 1, 1).data.join(",");
    const tick = color(x, 1);
    return tick !== color(x, canvas.height >> 1) &&
      tick !== color(x - 5, 1) && tick !== color(x + 5, 1);
  }, (index + 0.25) / count);
  assert.ok(marked, "Subpixel write position is indicated independently of completed bytes");
  await shot("large");
  await update({ ...patch, worker_progress: [], chunks: null, bytes: M, total: 4 * M });
  assert.equal(Number(await strip.getAttribute("aria-valuenow")), 25);
  await update({ ...patch, worker_progress: [], chunks: null, bytes: M, total: null });
  assert.equal(await strip.getAttribute("aria-valuenow"), null);
  assert.doesNotMatch(await task.innerText(), /NaN|Infinity/);
  await update({ ...patch, worker_progress: [], phase: "finalizing", chunks: null, bytes: total });
  assert.equal(await task.locator(".badge").innerText(), "Saving");
  console.log("PASS sparse offsets, short tail, 11 GiB subpixel tick, mixed buckets, unknown size, saving and responsive UI");
};
