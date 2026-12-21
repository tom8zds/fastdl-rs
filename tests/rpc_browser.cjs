// Playwright checks run by tests/rpc.py against a disposable loopback daemon.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require("playwright");
const { base, secret, url, home } = JSON.parse(fs.readFileSync(0, "utf8"));
const origin = new URL(base);
assert.equal(origin.hostname, "127.0.0.1");
assert.equal(new URL(url).hostname, "127.0.0.1");

async function run() {
  const browser = await chromium.launch({ headless: true, executablePath: process.env.CHROMIUM_BIN });
  const page = await browser.newPage({ viewport: { width: 1300, height: 940 }, hasTouch: true });
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.name + " " + error.message));
  page.on("console", msg => {
    if (msg.type() === "error" && /Content Security Policy/i.test(msg.text())) errors.push("CSP violation");
  });
  await page.route("**/*", route => new URL(route.request().url()).origin === origin.origin
    ? route.continue() : route.abort());
  // Inspect the actual event stream without changing delivery to the console.
  const cdp = await page.context().newCDPSession(page);
  await cdp.send("Network.enable");
  let patches = 0;
  const liveIds = new Set();
  cdp.on("Network.eventSourceMessageReceived", e => {
    if (e.eventName !== "progress") return;
    const patch = JSON.parse(e.data);
    if (e.data.includes(secret) || e.data.includes("://") ||
        ["url", "directory", "name", "destination_identity", "jobs"].some(k => k in patch)) {
      errors.push("Private state in progress event");
    }
    if (patch.id && patch.chunks && patch.worker_progress) {
      if (!Number.isFinite(patch.avg_speed) || patch.avg_speed < 0) errors.push("Invalid run average");
      if (patch.peer_restarts > patch.restarts) errors.push("Peer restarts exceed total restarts");
      for (const key of ["restarts", "peer_restarts", "replayed_bytes", "handoffs", "requests"]) {
        if (!Number.isSafeInteger(patch[key]) || patch[key] < 0) {
          errors.push("Missing or invalid per-attempt counter " + key);
        }
      }
      patches++;
      if (patch.bytes > 0) liveIds.add(patch.id);
    }
  });
  const shot = async name => {
    if (process.env.FASTDL_TEST_SCREENSHOTS !== "1") return;
    await page.screenshot({
      path: path.resolve(__dirname, "../target/console-" + name + ".png"),
      animations: "disabled", fullPage: true,
    });
  };
  const button = (job, name) => job.getByRole("button", { name, exact: true });
  const onScreen = async width => {
    await page.setViewportSize({ width, height: 900 });
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth);
    assert.ok(overflow <= 1, "horizontal overflow at " + width + "px");
  };
  try {
    await page.goto(base, { waitUntil: "domcontentloaded" });
    const events = page.waitForResponse(r => r.url().startsWith(base + "/api/events?") && r.status() === 200);
    await page.locator("#token").fill(secret);
    await page.locator("#login-form button").click();
    await page.locator("#download-form").waitFor();
    await page.locator("#empty").waitFor();
    await page.locator("#settings-open").click();
    await page.locator("#settings-dialog #ips .chip").first().waitFor();
    assert.equal(await page.locator("#rpc-endpoint").textContent(), base + "/jsonrpc");
    const limit = page.getByLabel("Concurrent downloads", { exact: true });
    const requestSize = page.getByLabel("Request size", { exact: true });
    const chooseSize = async mib => {
      const change = page.waitForResponse(r => r.url() === base + "/api/request-size");
      await requestSize.selectOption(String(mib));
      const saved = await change;
      assert.equal(saved.status(), 200);
      assert.deepEqual(saved.request().postDataJSON(), { request_mib:mib });
      assert.equal((await saved.json()).settings.request_mib, mib);
      await page.locator("#request-mib:enabled").waitFor();
      assert.equal(await requestSize.inputValue(), String(mib));
    };
    const pool = page.getByRole("switch", { name: "Keep workers ready" });
    const ready = page.locator("#pool-status").filter({ hasText: "2 of 2 workers ready" });
    await ready.waitFor();
    assert.equal(await limit.inputValue(), "1");
    assert.equal(await limit.locator("option").count(), 2);
    assert.equal(await requestSize.inputValue(), "0");
    assert.deepEqual(await requestSize.locator("option").allTextContents(),
      ["Auto", "1 MiB", "2 MiB", "4 MiB", "8 MiB", "16 MiB", "32 MiB", "64 MiB"]);
    await shot("pool-settings");
    await onScreen(320);
    assert.ok(await pool.isVisible());
    assert.ok(await requestSize.isVisible());
    assert.ok(await page.locator("#settings-dialog").evaluate(el => el.scrollWidth <= el.clientWidth + 1));
    await shot("pool-settings-mobile");
    await pool.setChecked(false);
    await page.locator("#pool-status").filter({ hasText: "Pool stopped" }).waitFor();
    await page.locator("#settings-close").click();
    await page.locator("#pool-manage").click();
    await pool.setChecked(true);
    await ready.waitFor();
    await onScreen(1300);
    await page.locator("#settings-close").click();
    const feed = await events;
    assert.equal(new URL(feed.url()).searchParams.get("compact"), "1");
    assert.match(feed.headers()["content-type"], /text\/event-stream/);
    const rpc = async (method, ...params) => {
      const res = await page.request.post(base + "/jsonrpc", {
        data: { jsonrpc: "2.0", id: 1, method: "aria2." + method, params: ["token:" + secret, ...params] },
      });
      const d = await res.json();
      if ("error" in d) throw new Error(d.error.message);
      return d.result;
    };
    const gid = await rpc("addUri", [url], { out: "sse.bin", pause: "true" });
    const remote = page.locator(".job").filter({ hasText: "sse.bin" });
    await remote.locator(".badge.paused").waitFor({ timeout: 2800 });
    await button(remote, "Cancel").click();
    await remote.locator(".badge.cancelled").waitFor();
    assert.equal((await rpc("tellStatus", gid)).status, "removed");
    await rpc("removeDownloadResult", gid);
    await remote.waitFor({ state: "detached", timeout: 2800 });
    console.log("PASS Chromium live RPC updates via SSE and browser control of an RPC task");

    const add = async (name, source = url + "?hold=1") => {
      await page.locator("#url").fill(source);
      await page.locator("#name").fill(name);
      await page.locator("#directory").fill(home + "/browser");
      await page.locator("#download-form button[type=submit]").click();
      const job = page.locator(".job").filter({ hasText: name });
      await job.waitFor();
      return job;
    };
    const remove = async (job, discard = false) => {
      await button(job, "Delete task").click();
      await page.locator("#delete-dialog").waitFor();
      const box = page.locator("#discard-partial");
      assert.equal(await box.isChecked(), false);
      if (discard) await box.check();
      await page.locator("#confirm-delete").click();
      await page.locator("#delete-dialog").waitFor({ state: "hidden" });
      await job.waitFor({ state: "detached" });
    };
    const job = await add("browser.bin");
    await job.locator(".badge.running").waitFor();
    await job.locator(".range-strip[aria-valuenow]").waitFor();
    assert.equal(await job.getByRole("progressbar").count(), 1);
    assert.equal(await page.locator(".chunk-canvas").count(), 0);
    await page.locator("#settings-open").click();
    assert.ok(await pool.isDisabled());
    await chooseSize(8);
    await page.locator("#settings-close").click();
    assert.ok(await job.locator(".badge.running").isVisible());
    const next = await add("queued.bin");
    await next.locator(".badge.queued").waitFor();
    await button(next, "Cancel").click();
    await next.locator(".badge.cancelled").waitFor();
    await remove(next);
    const queued = await add("defer.bin");
    await queued.locator(".badge.queued").waitFor();
    await button(queued, "Delete task").click();
    await page.locator("#keep-task").click();
    await queued.locator(".badge.queued").waitFor();
    await remove(queued);
    await button(job, "Pause").click();
    await job.locator(".badge.paused").waitFor();
    assert.ok(Number(await job.locator(".range-strip").getAttribute("aria-valuenow")) > 0);
    await page.reload({ waitUntil: "domcontentloaded" });
    await job.locator(".badge.paused").waitFor();
    assert.ok(await job.locator(".average-rate").isVisible());
    assert.ok(await job.locator(".current-rate").isHidden());
    await page.locator("#settings-open").click();
    assert.equal(await requestSize.inputValue(), "8");
    await chooseSize(0);
    await page.locator("#settings-close").click();
    await button(job, "Resume").click();
    await job.locator(".badge.running").waitFor();
    for (const width of [1300, 390]) await onScreen(width);
    await button(job, "Cancel").click();
    await job.locator(".badge.cancelled").waitFor();
    await button(job, "Log").click();
    await page.locator("#log-dialog").waitFor();
    await page.locator("#close-log").click();
    assert.ok(patches > 0, "Expected a compact named SSE event from daemon");
    console.log("PASS single bar, progress stream, queued delete, pause/reload/resume, cancel and log");

    await remove(job, true);
    const replacement = await add("requeue.bin");
    await replacement.locator(".badge.running").waitFor();
    await replacement.locator(".range-strip[aria-valuenow]").waitFor();
    await button(replacement, "Pause").click();
    await replacement.locator(".badge.paused").waitFor();
    await remove(replacement);
    const active = await add("unfinished.bin");
    await active.locator(".badge.running").waitFor();
    await active.locator(".range-strip[aria-valuenow]").waitFor();
    await remove(active);
    assert.equal((await rpc("tellActive")).length, 0);
    await page.locator("#empty").waitFor();
    console.log("PASS delete dialog dismissal, task removal and explicit partial discard");

    // Increase a running limit through the UI. Verify two independently
    // advancing progress bars, with real compact events and real output files.
    await onScreen(1360);
    liveIds.clear();
    const a = await add("Field-recordings.zip", url + "?parallel=1");
    await a.locator(".range-strip[aria-valuenow]").waitFor();
    const b = await add("Satellite-images.tif", url + "?parallel=1");
    await b.locator(".badge.queued").waitFor();
    await page.locator("#settings-open").click();
    assert.ok(await pool.isDisabled());
    assert.ok(await limit.isEnabled());
    const saved = page.waitForResponse(r => r.url() === base + "/api/concurrency");
    await limit.selectOption("2");
    assert.equal((await saved).status(), 200);
    assert.equal((await rpc("getGlobalOption"))["max-concurrent-downloads"], "2");
    await page.locator("#settings-close").click();
    await b.locator(".badge.running").waitFor();
    await page.mouse.move(2, 2);
    await page.locator("#notice").waitFor({ state: "hidden" });
    await page.waitForFunction(() => {
      const rates = [...document.querySelectorAll(".job[data-state=running] .current-rate")];
      const averages = [...document.querySelectorAll(".job[data-state=running] .average-rate")];
      const count = id => Number(document.getElementById(id).textContent);
      return count("active-count") === 2 && count("active-limit") === 2 &&
        count("queued-count") === 0 && count("worker-count") === 2 && count("worker-capacity") === 2 &&
        rates.length === 2 && rates.every(node => parseFloat(node.textContent) > 0) &&
        averages.length === 2 && averages.every(node => parseFloat(node.textContent) > 0) &&
        [...document.querySelectorAll(".job .range-strip")].every(node => Number(node.getAttribute("aria-valuenow")) > 0);
    });
    const difference = await page.evaluate(() => {
      const total = [...document.querySelectorAll(".job .current-rate")]
        .reduce((sum, rate) => sum + parseFloat(rate.textContent), 0);
      return Math.abs(parseFloat(document.querySelector("#rate").textContent) - total);
    });
    assert.ok(difference < 0.05, "Combined speed differs from current task speeds");
    const activeJobs = await rpc("tellActive", ["gid"]);
    assert.equal(activeJobs.length, 2);
    for (const { gid } of activeJobs) {
      assert.ok([...liveIds].some(id => id.startsWith(gid)), "Each job needs its own SSE progress");
    }
    await shot("pool-active");
    await onScreen(390);
    await shot("pool-active-mobile");
    await onScreen(1300);
    for (const row of [a, b]) {
      await row.locator(".badge.completed").waitFor({ timeout: 15000 });
      assert.ok(parseFloat(await row.locator(".average-rate").innerText()) > 0);
      assert.ok(parseInt(await row.locator(".request-count").innerText()) > 0);
      assert.ok(await row.locator(".current-rate").isHidden());
    }
    console.log("PASS request size during transfer, persistence, compact SSE rates and completed run average");
    await remove(a);
    await remove(b);
    await page.reload({ waitUntil: "domcontentloaded" });
    await page.locator("#empty").waitFor();
    assert.equal(await page.locator("#active-limit").textContent(), "2");
    console.log("PASS live limit change, pool off/on, simultaneous progress, aggregate speed and mobile settings");

    await require("./rpc_progress.cjs")({ page, base, onScreen, shot });
    await page.locator("#logout").click();
    await page.locator("#login-form").waitFor();
    assert.deepEqual(errors, []);
    console.log("PASS Chromium sign-in, settings, logout and browser security policy");
  } finally {
    await browser.close();
  }
}

run().catch(error => {
  console.error(String(error.stack || error).replaceAll(secret, "[redacted]"));
  process.exitCode = 1;
});
