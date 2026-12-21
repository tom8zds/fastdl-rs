"use strict";

const $ = id => document.getElementById(id);
const active = new Set(["queued","running","pausing","cancelling","paused"]);
const busy = new Set(["running","pausing","cancelling"]);
const colors = { Complete:"#5edac0", Received:"#83baff", "In flight":"#365781", Pending:"#283545", Mixed:"#567c77" };
const cards = new Map();
const svgNS = "http://www.w3.org/2000/svg";
let jobs = [], feed = null, initialized = false, authenticated = false;
let pendingRefresh = false, refreshing = false, noticeTimeout, logId, deleteId, deleting = false;
const patches = new Map();
let settings = null, savingSchedule = false;
let session = 0;

function node(tag, cls = "", text) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined) e.textContent = text;
  return e;
}
function icon(name) {
  const svg = document.createElementNS(svgNS, "svg");
  svg.classList.add("icon");
  svg.setAttribute("aria-hidden", "true");
  const use = document.createElementNS(svgNS, "use");
  use.setAttribute("href", "#i-" + name);
  svg.append(use);
  return svg;
}
function set(el, text) {
  if (el.textContent !== text) el.textContent = text;
}
function fmt(n) {
  if (n == null || !Number.isFinite(n)) return "—";
  const units = ["B","KiB","MiB","GiB","TiB","PiB"];
  let i = 0;
  while (n >= 1024 && i < units.length-1) { n /= 1024; i++; }
  return Number(n.toFixed(i ? n < 10 ? 2 : 1 : 0)) + " " + units[i];
}
function speed(n) { return n > 0 ? (n * 8 / 1e6).toFixed(2) + " Mbps" : "0 Mbps"; }
function eta(j) {
  if (!j.speed || !j.total) return "Estimating…";
  const t = Math.ceil(Math.max(0, j.total - j.bytes) / j.speed);
  if (t === 0) return "Finishing";
  if (t < 60) return t + "s left";
  const m = Math.floor(t / 60);
  return m < 60 ? m + "m " + t%60 + "s left" : Math.floor(m/60) + "h " + m%60 + "m left";
}
function message(text, bad = false) {
  clearTimeout(noticeTimeout);
  $("notice").hidden = !text;
  $("notice").classList.toggle("bad", bad);
  $("notice").textContent = text;
  noticeTimeout = setTimeout(() => $("notice").hidden = true, bad ? 8500 : 3500);
}
async function api(path, data) {
  const opts = { credentials:"same-origin", cache:"no-store" };
  if (data !== undefined) {
    opts.method = "POST";
    opts.headers = {"Content-Type":"application/json", "X-FastDL":"1"};
    opts.body = JSON.stringify(data);
  }
  const r = await fetch("/api/" + path, opts);
  if (r.status === 401 && path !== "login") { showLogin(); throw Error("Login required"); }
  const d = await r.json();
  if (!r.ok) throw Error(d.error || "Request failed");
  return d;
}
function showLogin() {
  session++;
  feed?.close();
  feed = null;
  authenticated = initialized = pendingRefresh = false;
  patches.clear();
  settings = null;
  savingSchedule = false;
  for (const dialog of document.querySelectorAll("dialog[open]")) dialog.close();
  for (const card of cards.values()) card.destroy();
  cards.clear();
  jobs = [];
  $("download-form").reset();
  $("pool-form").reset();
  $("tools").hidden = $("app").hidden = $("notice").hidden = true;
  $("login").hidden = false;
  $("token").focus({preventScroll:true});
}
function connection(label) {
  $("connection").lastElementChild.textContent = label;
  $("connection").classList.toggle("live", label === "Live");
}
function showApp() {
  session++;
  authenticated = true;
  $("login").hidden = true;
  $("app").hidden = $("tools").hidden = false;
  refresh();
  feed?.close();
  if (!("EventSource" in window)) { connection("Polling"); return; }
  feed = new EventSource("/api/events?compact=1");
  feed.onopen = () => connection("Live");
  feed.onerror = () => connection("Reconnecting");
  feed.onmessage = refresh;
  feed.addEventListener("progress", event => {
    let patch;
    try { patch = JSON.parse(event.data); } catch { refresh(); return; }
    if (refreshing) patches.set(patch.id, Object.assign(patches.get(patch.id) || {}, patch));
    else if (!applyPatch(patch)) refresh();
  });
}
function applyPatch(patch) {
  const j = jobs.find(v => v.id === patch.id);
  if (!j) return false;
  if (!busy.has(j.state)) return true;
  Object.assign(j, patch);
  cards.get(j.id)?.update(j);
  stats();
  updateDelete();
  return true;
}
function scheduling(s) {
  const enabled = s.pool_enabled !== false;
  const state = s.pool_status || (enabled ? "ready" : "stopped");
  const ready = s.pool_ready ?? s.ips.length;
  const supported = Number.isInteger(s.max_concurrent_downloads);
  const activeTasks = jobs.filter(j => busy.has(j.state)).length;
  const running = activeTasks > 0;
  const draining = activeTasks > s.max_concurrent_downloads;
  const limit = $("max-concurrent-downloads");
  const requestSize = $("request-mib");
  const pool = $("pool-enabled");
  $("request-setting").hidden = !Number.isInteger(s.request_mib);
  $("scheduling").hidden = !supported;
  $("limit-ratio").hidden = !supported || draining;
  set($("active-limit"), String(s.max_concurrent_downloads ?? 1));
  set($("limit-hint"), draining
    ? activeTasks + " active transfers will continue. The new limit applies to queued downloads."
    : "Active downloads share the pool. Lowering the limit lets them finish.");
  set($("worker-capacity"), String(ready));
  $("worker-ratio").hidden = !supported || ready === 0;
  set($("worker-label"), ready === 1 ? "worker" : "workers");
  $("worker-stat").title = "Workers transferring data / workers ready";
  $("active-stat").title = draining
    ? "Limit " + s.max_concurrent_downloads + ". Existing transfers are finishing."
    : "Active tasks / concurrent download limit";
  if (limit.options.length !== s.ips.length) {
    limit.replaceChildren(...s.ips.map((_,i) => new Option(String(i+1), String(i+1))));
  }
  if (!savingSchedule) {
    limit.value = String(s.max_concurrent_downloads ?? 1);
    requestSize.value = String(s.request_mib ?? 0);
    pool.checked = enabled;
  }
  limit.disabled = requestSize.disabled = savingSchedule;
  pool.disabled = savingSchedule || running || state === "stopping";
  const readyLabel = ready + " of " + s.ips.length + (s.ips.length === 1 ? " worker ready" : " workers ready");
  const labels = {starting:"Starting workers", stopping:"Stopping workers", stopped:"Pool stopped",
    offline:"Pool unavailable", degraded:readyLabel, ready:readyLabel};
  const status = labels[state] || readyLabel;
  set($("pool-status"), status);
  $("pool-status").classList.toggle("ready", state === "ready");
  set($("pool-help"), running ? ". Pause active transfers to release the pool."
    : enabled ? ". Switch off to release workers for the CLI."
    : ". Switch on to start queued downloads.");
  const notices = {
    stopped:"Worker pool stopped. Queued downloads will wait.",
    stopping:"Releasing workers…", starting:"Starting workers…",
    offline:"Worker pool unavailable. FastDL will retry automatically.",
    degraded:readyLabel + ". FastDL is restoring the pool."
  };
  $("pool-notice").hidden = !notices[state];
  set($("pool-message"), notices[state] || "");
  $("benchmark").disabled = !!s.local || !enabled || state !== "ready";
  set($("selection-hint"), running ? "Worker selection is locked during transfers." : "Select workers from the existing allocation.");
  for (const field of $("pool-form").elements) field.disabled = running || savingSchedule;
}
async function saveSchedule(path, data) {
  if (!settings || savingSchedule) return;
  const epoch = session;
  savingSchedule = true;
  scheduling(settings);
  set($("scheduler-error"), "");
  try {
    const result = await api(path, data);
    if (epoch === session) settings = result.settings;
  } catch (err) {
    if (epoch === session) set($("scheduler-error"), err.message);
  } finally {
    if (epoch === session) {
      savingSchedule = false;
      scheduling(settings);
      refresh();
    }
  }
}
function configure(s) {
  settings = s;
  scheduling(s);
  $("count").max = s.max_workers;
  set($("destination"), s.output);
  $("directory").placeholder = s.output;
  $("directory").title = "Default folder · " + s.output;
  set($("rpc-endpoint"), location.origin + "/jsonrpc");
  const changed = $("ips").dataset.key !== s.ips.join();
  if (changed) {
    $("ips").dataset.key = s.ips.join();
    $("ips").replaceChildren(...s.ips.map(ip => node("span", "chip", ip)));
  }
  if (!initialized || changed || !$("settings-dialog").open) {
    $("start").value = s.range.start;
    $("end").value = s.range.end;
    $("count").value = s.range.count;
    initialized = true;
  }
}
function stats() {
  let live = 0, queued = 0, totalSpeed = 0;
  // A lease may move to a different task between progress events.
  const inUse = new Set();
  for (const j of jobs) {
    if (j.state === "queued") queued++;
    if (!busy.has(j.state)) continue;
    live++;
    if (["finalizing","complete","waiting","probing"].includes(j.phase)) continue;
    if (j.state === "running") totalSpeed += j.speed || 0;
    for (const w of j.worker_progress || []) if (w.current) inUse.add(w.ip);
  }
  set($("active-count"), String(live));
  set($("queued-count"), String(queued));
  set($("worker-count"), String(inUse.size));
  set($("rate"), speed(totalSpeed));
}
async function refresh() {
  if (!authenticated) return;
  if (refreshing) { pendingRefresh = true; return; }
  refreshing = true;
  const epoch = session;
  try {
    const d = await api("state?compact=1");
    if (epoch !== session) return;
    jobs = d.jobs;
    configure(d.settings);
    stats();
    render();
    updateDelete();
    if (logId && $("log-dialog").open) await refreshLog(logId);
  } catch(e) {
    if (authenticated && epoch === session) message(e.message, true);
  } finally {
    refreshing = false;
    for (const patch of patches.values()) if (!applyPatch(patch)) pendingRefresh = true;
    patches.clear();
    if (pendingRefresh) { pendingRefresh = false; queueMicrotask(refresh); }
  }
}

// Intervals are half open. Keep offsets in bytes until the final canvas scaling.
// A completed block supersedes the same prefix of an in-flight HTTP range.
function fileMap(job) {
  const c = job.chunks;
  const size = job.total ?? c?.size;
  const states = c?.display_states || c?.states || "";
  const block = c?.display_block_bytes || c?.chunk_bytes;
  const live = busy.has(job.state);
  const ranges = [];
  if (live && size) {
    for (const p of job.worker_progress || []) {
      const r = p.current;
      if (!r) continue;
      const start = r.start ?? (r.index || 0) * (c?.chunk_bytes || 0);
      const end = Math.min(size, start + (r.total ?? size));
      if (start >= 0 && end > start) {
        ranges.push({start,end,received:Math.min(end, start + (r.bytes || 0)),ip:p.ip});
      }
    }
  }
  const spans = [];
  function add(a,b,type) {
    if (!(a < b)) return;
    const prev = spans.at(-1);
    if (prev?.type === type && prev.b === a) prev.b = b;
    else spans.push({a,b,type});
  }
  if (job.state === "completed") add(0, size, "Complete");
  else if (!c && size > 0) {
    const bytes = Math.min(size, job.bytes || 0);
    add(0, bytes, "Received");
    add(bytes, size, live && ranges.length ? "In flight" : "Pending");
  } else if (size > 0 && states && block > 0) {
    // Start at every change of block state, and split again at actual range boundaries.
    const edges = [0,size];
    for (let i=1; i<states.length; i++) if (states[i] !== states[i-1]) edges.push(i*block);
    for (const r of ranges) edges.push(r.start, r.received, r.end);
    edges.sort((a,b) => a-b);
    for (let i=1; i<edges.length; i++) {
      const a = edges[i-1], b = edges[i];
      if (a >= b || a >= size) continue;
      const code = states[Math.floor(a/block)];
      const r = ranges.find(v => v.start <= a && a < v.end);
      const type = code === "2" ? "Complete" :
        r ? a < r.received ? "Received" : "In flight" :
        code === "3" ? "Mixed" : code === "1" && live && !c.display_states ? "In flight" : "Pending";
      add(a,Math.min(b,size),type);
    }
  } else if (size > 0) add(0, size, "Pending");
  return {size, spans, ranges, blockBytes:c?.chunk_bytes || size};
}

const redraw = new ResizeObserver(entries => {
  for (const entry of entries) entry.target.draw?.();
});
function stripView(parent) {
  const box = node("div","range-box");
  const canvas = node("canvas","range-strip");
  canvas.tabIndex = 0;
  canvas.setAttribute("role","progressbar");
  canvas.setAttribute("aria-label","Download progress by file position");
  canvas.setAttribute("aria-valuemin","0");
  canvas.setAttribute("aria-valuemax","100");
  const tip = node("div","range-tooltip");
  tip.setAttribute("role","tooltip");
  const hint = node("span","sr-only","Use the arrow keys to explore file positions.");
  tip.hidden = true;
  const ruler = node("div","ruler");
  const left = node("span","","0 B"), right = node("span");
  const legend = node("div","legend");
  const keys = Object.keys(colors);
  for (const label of keys) {
    const key = node("span","key");
    key.append(node("i","swatch " + label.toLowerCase().replace(" ","-")), label);
    legend.append(key);
  }
  ruler.append(left,legend,right);
  box.append(canvas,tip,hint,ruler);
  parent.append(box);
  const ctx = canvas.getContext("2d");
  let map, fraction = null, lastWidth = 0;
  function describe() {
    if (fraction == null || !(map?.size > 0)) { tip.hidden = true; return; }
    const offset = Math.min(map.size-1, Math.floor(fraction * map.size));
    const span = map.spans.find(s => offset >= s.a && offset < s.b);
    const range = map.ranges.find(r => offset >= r.start && offset < r.end);
    const pct = (100*fraction).toFixed(1);
    const label = span?.type || "Pending";
    const ip = range && label !== "Complete" ? " · " + range.ip : "";
    tip.textContent = label + ip + " · " + pct + "% · " + offset.toLocaleString("en-US") + " B";
    tip.hidden = false;
    const half = tip.offsetWidth / 2;
    tip.style.left = Math.max(half, Math.min(lastWidth-half, lastWidth*fraction)) + "px";
  }
  function inspect(x) {
    fraction = Math.max(0,Math.min(1,x));
    describe();
  }
  function pointer(e) {
    const r = canvas.getBoundingClientRect();
    if (r.width) inspect((e.clientX - r.left) / r.width);
  }
  function hide() { fraction = null; tip.hidden = true; }
  canvas.addEventListener("pointermove",pointer);
  canvas.addEventListener("pointerdown",pointer);
  canvas.addEventListener("pointerleave", e => { if (e.pointerType !== "touch") hide(); });
  canvas.addEventListener("focus", () => { if (fraction == null) inspect(0); });
  canvas.addEventListener("blur",hide);
  canvas.addEventListener("keydown",e => {
    const next = {Home:0,End:1,ArrowLeft:(fraction || 0)-0.01,ArrowRight:(fraction || 0)+0.01};
    if (e.key === "Escape") hide();
    if (Object.hasOwn(next,e.key)) { e.preventDefault(); inspect(next[e.key]); }
  });
  function draw() {
    if (!map || !canvas.isConnected) return;
    const rect = canvas.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    lastWidth = rect.width;
    const dpr = Math.min(3, window.devicePixelRatio || 1);
    const w = Math.round(lastWidth*dpr), h = Math.round(rect.height*dpr);
    if (canvas.width !== w) canvas.width = w;
    if (canvas.height !== h) canvas.height = h;
    ctx.fillStyle = colors.Pending;
    ctx.fillRect(0,0,w,h);
    if (map.size > 0) {
      for (const s of map.spans) {
        if (s.type === "Pending") continue;
        const x = Math.round(w*s.a/map.size), end = Math.round(w*s.b/map.size);
        ctx.fillStyle = colors[s.type];
        ctx.fillRect(x,0,end-x,h);
      }
      // A write head can move inside one pixel for many events on large files.
      // Mark that position at the top edge without enlarging any data interval.
      const mark = Math.round(3*dpr);
      ctx.fillStyle = "#c1e6ff";
      for (const r of map.ranges) {
        const partial = (r.received - r.start) % map.blockBytes;
        if (r.received >= r.end || partial * lastWidth / map.size >= 3) continue;
        const x = Math.round(w * r.received / map.size - mark / 2);
        ctx.fillRect(Math.max(0,Math.min(w-mark,x)),0,mark,Math.round(4*dpr));
      }
    } else if (canvas.dataset.finished === "true") {
      ctx.fillStyle = colors.Complete;
      ctx.fillRect(0,0,w,h);
    } else {
      ctx.strokeStyle = colors["In flight"];
      ctx.lineWidth = 4*dpr;
      ctx.beginPath();
      for (let x=-h; x<w; x+=12*dpr) { ctx.moveTo(x,h); ctx.lineTo(x+h,0); }
      ctx.stroke();
    }
    describe();
  }
  canvas.draw = draw;
  redraw.observe(canvas);
  return {
    update(j,percent) {
      map = fileMap(j);
      const known = map.size > 0 || j.state === "completed";
      canvas.dataset.finished = String(j.state === "completed");
      if (known) canvas.setAttribute("aria-valuenow", String(percent));
      else canvas.removeAttribute("aria-valuenow");
      canvas.setAttribute("aria-valuetext", known ? percent + "% downloaded" : fmt(j.bytes || 0) + " downloaded, size unknown");
      canvas.tabIndex = map.size > 0 ? 0 : -1;
      set(right, known ? fmt(map.size) : "Size unknown");
      legend.hidden = !map.size;
      for (let i=0; i<keys.length; i++) {
        const type = keys[i];
        legend.children[i].hidden = type === "Mixed" ? !map.spans.some(s => s.type === type)
          : type === "Complete" && !j.chunks || (type === "Received" || type === "In flight") && !busy.has(j.state);
      }
      draw();
    },
    destroy() { redraw.unobserve(canvas); }
  };
}

function button(name, glyph, fn, compact = false) {
  const b = node("button",compact ? "round" : "");
  b.type = "button";
  b.setAttribute("aria-label",name);
  b.title = name;
  b.append(icon(glyph));
  if (!compact) b.append(name);
  b.onclick = async () => {
    b.disabled = true;
    try { await fn(); } catch(e) { message(e.message,true); }
    finally { b.disabled = false; }
  };
  return b;
}
async function operate(action, id) {
  await api(action,{id});
  await refresh();
}
function rateReadout(label, cls, title) {
  const group = node("span","rate-readout");
  group.title = title;
  const value = node("strong",cls);
  group.append(node("span","",label),value);
  return { group, value };
}
function createCard(j) {
  const card = node("article","job panel");
  card.dataset.job = j.id;
  const top = node("div","job-head");
  const file = node("div","file-icon");
  file.append(icon(j.kind === "download" ? "file" : "speed"));
  const info = node("div","job-info");
  const title = node("div","name-row");
  const name = node("h3","job-name");
  const badge = node("span","badge");
  title.append(name,badge);
  const metadata = node("div","job-meta");
  const source = node("span"), stamp = node("span","stamp");
  metadata.append(source,stamp);
  info.append(title, metadata);
  const actions = node("div","actions");
  top.append(file,info,actions);
  card.append(top);
  const detail = node("div","detail");
  const metrics = node("div","metrics");
  const pct = node("strong","percent"), sizes = node("span","sizes");
  const rate = rateReadout("5s avg","current-rate","Download speed in megabits per second over the last 5 seconds");
  const average = rateReadout("Run avg","average-rate","Average in megabits per second since the latest start or resume. Includes waiting time and excludes data from previous runs.");
  const requestCount = node("span","request-count");
  const left = node("span","eta");
  const toggle = node("button","worker-button");
  toggle.type = "button";
  const workers = node("div","workers");
  workers.hidden = true;
  toggle.setAttribute("aria-expanded","false");
  const workerCount = node("span");
  const workerUnit = node("span","worker-unit");
  toggle.append(icon("pool"), workerCount, workerUnit, icon("arrow"));
  function workerDetails() {
    if (workers.hidden) return;
    const rows = (j.worker_progress || []).map(p => {
      const item = node("div","worker");
      const r = p.current;
      const start = r?.start ?? (r?.index || 0)*(j.chunks?.chunk_bytes || 0);
      const request = node("span","request-size",r ? "Streaming" : "Idle");
      if (r?.total != null) {
        // The active span can grow within one response. A split can reduce the writable limit.
        const reserved = Number.isSafeInteger(r.reserved_bytes) && r.reserved_bytes >= r.total;
        const growing = reserved && (r.reserved_bytes > r.total || r.extensions > 0);
        request.textContent = fmt(r.total) + (growing ? " active range" : reserved ? " range" : " request");
        request.title = "Bytes " + start.toLocaleString("en-US") + " – " + (start + r.total - 1).toLocaleString("en-US");
        if (reserved) {
          request.title += "\n" + fmt(r.reserved_bytes) + " reserved (" + r.reserved_bytes.toLocaleString("en-US") + " bytes)";
          if (r.extensions > 0) request.title += " · " + r.extensions + (r.extensions === 1 ? " extension" : " extensions");
        }
        request.append(node("span","offset"," at " + fmt(start)));
      }
      item.append(node("strong","",p.ip),request,
        node("span","",fmt(p.bytes || 0)+" received"),node("span","",speed(p.speed)));
      return item;
    });
    const summary = [];
    if (j.requests > 0) summary.push(requestCount.textContent);
    if (j.restarts > 0) {
      const peers = j.peer_restarts > 0 ? " (" + j.peer_restarts + " below peer speed)" : "";
      summary.push(j.restarts + (j.restarts === 1 ? " connection restart" : " connection restarts") + peers);
    }
    if (j.replayed_bytes > 0) summary.push(fmt(j.replayed_bytes) + " retried");
    if (j.handoffs > 0) summary.push(j.handoffs + (j.handoffs === 1 ? " range reassigned" : " ranges reassigned"));
    if (summary.length) rows.unshift(node("p","worker-summary",summary.join(" · ")));
    if (!rows.length) rows.push(node("p","worker-pending","Waiting for a worker…"));
    workers.replaceChildren(...rows);
  }
  toggle.onclick = () => {
    workers.hidden = !workers.hidden;
    toggle.setAttribute("aria-expanded",String(!workers.hidden));
    workerDetails();
  };
  metrics.append(pct,sizes,rate.group,average.group,requestCount,left,toggle);
  detail.append(metrics);
  let strip;
  const note = node("p","job-note"), error = node("p","error");
  card.append(detail,workers,note,error);
  let actionKey = "";
  function updateControls() {
    const key = j.state + "-" + !!j.delete_pending;
    if (actionKey === key) return;
    actionKey = key;
    const buttons = [];
    const op = (label, glyph, path, compact) => button(label,glyph,()=>operate(path,j.id),compact);
    if (["running","queued"].includes(j.state)) buttons.push(op("Pause","pause","pause"));
    if (j.state === "paused") buttons.push(op("Resume","play","unpause"));
    if (["failed","cancelled"].includes(j.state)) buttons.push(op("Retry","retry","retry"));
    if (["running","queued","paused","pausing"].includes(j.state)) buttons.push(op("Cancel","x","cancel",true));
    buttons.push(button("Log","log",()=>openLog(j),true));
    const trash = button("Delete task","trash",()=>showDelete(j),true);
    trash.classList.add("trash");
    trash.disabled = !!j.delete_pending;
    buttons.push(trash);
    actions.replaceChildren(...buttons);
  }
  const result = {
    card,
    update(row) {
      j = row;
      const live = busy.has(j.state);
      const saving = live && ["finalizing","complete"].includes(j.phase);
      const waiting = j.state === "running" && j.phase === "waiting";
      const probing = j.state === "running" && j.phase === "probing";
      card.dataset.state = j.state;
      set(name,j.name);
      name.title = j.name;
      badge.className = "badge " + j.state;
      set(badge, j.delete_pending ? "Deleting" : saving ? "Saving" : j.state === "running" ? "Downloading" : j.state[0].toUpperCase()+j.state.slice(1));
      if (waiting) set(badge,"Waiting for worker");
      if (probing) set(badge,"Checking file");
      if (j.kind === "benchmark" && j.state === "running") set(badge,"Measuring");
      let host = "";
      try { host = new URL(j.url).hostname; } catch { /* No URL for a benchmark. */ }
      const date = new Date(j.created*1000).toLocaleString(undefined,{month:"short",day:"numeric",hour:"2-digit",minute:"2-digit"});
      const meta = [host || (j.kind === "benchmark" ? "Network test" : ""),j.directory].filter(Boolean).join("  ·  ");
      set(source,meta);
      set(stamp,(meta ? "  ·  " : "") + date);
      metadata.title = meta + stamp.textContent;
      updateControls();
      detail.hidden = j.kind !== "download" || j.state === "queued" ||
        (!live && j.state !== "completed" && !j.total && !j.bytes);
      if (!detail.hidden) {
        const total = j.total ?? j.chunks?.size;
        const bytes = j.bytes || 0;
        const percent = j.state === "completed" ? 100 : total > 0 ? Math.min(100,Math.floor(bytes/total*1000)/10) : null;
        set(pct,percent == null ? "—" : (live && percent < 100 ? percent.toFixed(1) : percent) + "%");
        set(sizes,fmt(bytes) + (total != null ? " / " + fmt(total) : " received"));
        set(rate.value,speed(j.speed));
        rate.group.hidden = left.hidden = j.state !== "running" || saving || waiting || probing;
        average.group.hidden = !Number.isFinite(j.avg_speed) || probing || (waiting && !j.requests);
        set(average.value,speed(j.avg_speed));
        requestCount.hidden = live || !(j.requests > 0);
        set(requestCount,j.requests > 0 ? j.requests + (j.requests === 1 ? " request" : " requests") : "");
        set(left,eta(j));
        const progress = j.worker_progress || [];
        const count = progress.filter(w=>w.current).length;
        // An empty lease during a handoff should not collapse the open panel.
        toggle.hidden = !live || saving || (workers.hidden && (!progress.length || waiting || probing));
        if (toggle.hidden) { workers.hidden=true; toggle.setAttribute("aria-expanded","false"); }
        set(workerCount,String(count));
        set(workerUnit,count === 1 ? "worker" : "workers");
        toggle.setAttribute("aria-label",count + " " + workerUnit.textContent);
        workerDetails();
        if (!strip) strip = stripView(detail);
        strip.update(j,percent);
      }
      const text = j.kind === "benchmark" && j.state === "completed" ? "Open the log for benchmark results."
        : j.state === "completed" && j.reused_bytes ? "Reused " + fmt(j.reused_bytes) + " · Transferred " + fmt(j.new_bytes)
        : j.state === "running" && !saving && !waiting && !j.total && !j.bytes ? "Checking file size and range support…" : "";
      set(note,text);
      set(error,j.error || "");
    },
    destroy() { strip?.destroy(); card.remove(); }
  };
  return result;
}
function render() {
  // Snapshots put recent history first. Restore the daemon's queue order
  // for pending transfers, including positions changed through RPC.
  const visible = [
    ...jobs.filter(j => busy.has(j.state)),
    ...jobs.filter(j => j.state === "queued").reverse(),
    ...jobs.filter(j => j.state === "paused"),
    ...($("active-only").checked ? [] : jobs.filter(j => !active.has(j.state)))
  ];
  const ids = new Set(visible.map(j=>j.id));
  for (const [id, c] of cards) {
    if (!ids.has(id)) { c.destroy(); cards.delete(id); }
  }
  set($("job-count"),String(visible.length));
  $("empty").hidden = visible.length > 0;
  set($("empty-title"),jobs.length ? "No active downloads" : "Your queue is empty");
  set($("empty-copy"),jobs.length ? "Turn off Active only to see earlier transfers." : "Add a link above to start your first download.");
  const root = $("jobs");
  visible.forEach((j,i) => {
    if (!cards.has(j.id)) cards.set(j.id, createCard(j));
    const c = cards.get(j.id);
    if (root.children[i] !== c.card) root.insertBefore(c.card,root.children[i] || null);
    c.update(j);
  });
}
async function refreshLog(id) {
  const d = await api("log/"+encodeURIComponent(id));
  if (id === logId) set($("log-content"),d.log || "No log output yet.");
}
async function openLog(j) {
  logId = j.id;
  set($("log-title"),j.name + " · Log");
  await refreshLog(logId);
  if (logId === j.id && !$("log-dialog").open) $("log-dialog").showModal();
}
function showDelete(j) {
  deleteId = j.id;
  $("delete-form").reset();
  set($("delete-error"),"");
  updateDelete();
  if (deleteId) $("delete-dialog").showModal();
}
function updateDelete() {
  if (!deleteId || deleting) return;
  const j = jobs.find(v => v.id === deleteId);
  if (!j || j.delete_pending) {
    deleteId = null;
    $("delete-dialog").close();
    return;
  }
  const hasData = !!(j.chunks || j.bytes);
  const discard = j.kind === "download" && j.state !== "completed" && hasData &&
    ["downloading","interrupted"].includes(j.phase);
  $("discard-option").hidden = !discard;
  $("discard-partial").disabled = !discard;
  if (!discard) $("discard-partial").checked = false;
  set($("delete-name"),j.name);
  const detail = busy.has(j.state) ? "This stops the transfer and removes it from the queue." : "This removes the task from your queue.";
  set($("delete-message"),detail + (j.kind !== "download" ? "" : j.state === "completed" ? " Your downloaded file stays on disk." :
    " Finished files stay on disk." + (discard ? " Keep partial data to resume later." : hasData ? " Existing partial data will stay on disk." : "")));
}
$("delete-dialog").addEventListener("cancel",e=>{ if (deleting) e.preventDefault(); });
$("delete-dialog").addEventListener("close",()=>{ deleteId=null; $("delete-form").reset(); });
$("keep-task").onclick = () => $("delete-dialog").close();
$("delete-form").onsubmit = async e => {
  e.preventDefault();
  if (deleting) return;
  updateDelete();
  if (!deleteId) return;
  deleting = true;
  $("confirm-delete").disabled = $("keep-task").disabled = true;
  const discard = $("discard-partial");
  try {
    const d = await api("delete",{id:deleteId,discard_partial:!discard.disabled && discard.checked});
    $("delete-dialog").close();
    message(d.pending ? "Stopping and deleting task…" : "Task deleted.");
    await refresh();
  } catch(err) { set($("delete-error"),err.message); }
  finally {
    deleting = false;
    $("confirm-delete").disabled = $("keep-task").disabled = false;
    updateDelete();
  }
};

$("close-log").onclick = () => $("log-dialog").close();
$("log-dialog").addEventListener("close",()=>logId=null);
$("settings-open").onclick = $("pool-manage").onclick = () => {
  set($("settings-error"),"");
  set($("scheduler-error"),"");
  $("settings-dialog").showModal();
  $("settings-dialog").scrollTop = 0;
};
$("max-concurrent-downloads").onchange = e => saveSchedule("concurrency", {max_concurrent_downloads:Number(e.target.value)});
$("request-mib").onchange = e => saveSchedule("request-size", {request_mib:Number(e.target.value)});
$("pool-enabled").onchange = e => saveSchedule("pool-enabled", {pool_enabled:e.target.checked});
$("settings-close").onclick = () => $("settings-dialog").close();
$("active-only").onchange = render;
$("login-form").onsubmit = async e => {
  e.preventDefault();
  try {
    await api("login",{token:$("token").value.trim()});
    $("token").value="";
    set($("login-error"),"");
    showApp();
  } catch (err) { set($("login-error"),err.message); }
};
$("logout").onclick = async () => {
  try { await api("logout",{}); showLogin(); }
  catch(err) { message(err.message,true); }
};
$("download-form").onsubmit = async e => {
  e.preventDefault();
  const button = e.currentTarget.querySelector('[type="submit"]');
  if (button.disabled) return;
  button.disabled = true;
  try {
    await api("download",{url:$("url").value.trim(),name:$("name").value.trim(),directory:$("directory").value.trim()});
    $("download-form").reset();
    message("Download added to queue.");
    await refresh();
  } catch(err) { message(err.message,true); }
  finally { button.disabled = false; }
};
$("set-default").onclick = async () => {
  const directory = $("directory").value.trim();
  if (!directory) { $("directory").focus(); message("Enter a folder first.",true); return; }
  try {
    await api("default-directory",{directory});
    $("directory").value="";
    message("Default folder saved.");
    await refresh();
  } catch(err) { message(err.message,true); }
};
$("pool-form").onsubmit = async e => {
  e.preventDefault();
  try {
    await api("pool",{start:$("start").value.trim(),end:$("end").value.trim(),count:Number($("count").value),reserved:$("reserved").checked});
    $("reserved").checked=false;
    $("settings-dialog").close();
    message("Worker pool updated.");
    await refresh();
  } catch(err) { set($("settings-error"),err.message); }
};
$("benchmark").onclick = async () => {
  try {
    await api("benchmark",{seconds:15});
    $("settings-dialog").close();
    message("Benchmark added to queue.");
    await refresh();
  } catch(err) { set($("settings-error"),err.message); }
};
for (const key of ["copy-command","copy-endpoint"]) {
  $(key).onclick = async () => {
    const button = $(key);
    const code = button.previousElementSibling;
    try {
      await navigator.clipboard.writeText(code.textContent);
      button.replaceChildren(icon("check"));
      setTimeout(()=>button.replaceChildren(icon("copy")),1500);
    } catch {
      const range = document.createRange();
      range.selectNodeContents(code);
      window.getSelection().removeAllRanges();
      window.getSelection().addRange(range);
    }
  };
}
api("session").then(d=>d.authenticated ? showApp() : showLogin()).catch(showLogin);
setInterval(()=>{ if (authenticated && (!feed || feed.readyState !== 1)) refresh(); },4000);
