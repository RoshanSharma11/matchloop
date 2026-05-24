// ================================================================
// app.js — Matchloop Simulator UI logic
// Depends on: charts.js (loaded first), Chart.js CDN
// ================================================================

// ── Preset definitions ────────────────────────────────────────
const PRESETS = {
  baseline: {
    numIntents: 1000,
    ratePerSec: 500,
    numSymbols: 3,
    numEngines: 1,
    buySellRatio: 0.5,
    cancellationRate: 0.05,
    maxWaitSec: 30,
    groupSize: 2,
    burstMode: false,
  },
  stress: {
    numIntents: 100000,
    ratePerSec: 10000,
    numSymbols: 10,
    numEngines: 4,
    buySellRatio: 0.5,
    cancellationRate: 0.03,
    maxWaitSec: 30,
    groupSize: 2,
    burstMode: false,
  },
  peak: {
    numIntents: 1000000,
    ratePerSec: 100000,
    numSymbols: 20,
    numEngines: 8,
    buySellRatio: 0.5,
    cancellationRate: 0.02,
    maxWaitSec: 60,
    groupSize: 2,
    burstMode: true,
  },
  ultra: {
    numIntents: 5000000,
    ratePerSec: 200000,
    numSymbols: 20,
    numEngines: 16,
    buySellRatio: 0.5,
    cancellationRate: 0.01,
    maxWaitSec: 120,
    groupSize: 2,
    burstMode: true,
  },
};

// ── State ─────────────────────────────────────────────────────
let metricsSse = null;
let matchesSse = null;
let activePreset = null;
let activeSymbol = "BTC-USD";
let simRunning = false;

// Simulated order book state (priority → {price, qty}) per symbol side
const bookState = {};

// ── Utility ───────────────────────────────────────────────────
const $ = (id) => document.getElementById(id);

function fmt(v) {
  return fmtNum(Number(v));
}

function fmtLatUs(us) {
  if (!us || us === 0) return "—";
  if (us < 1) return `${(us * 1000).toFixed(0)} ns`;
  if (us < 1000) return `${us.toFixed(1)} μs`;
  return `${(us / 1000).toFixed(2)} ms`;
}

let animFrames = {};
function animateCounter(id, target, formatter = fmt) {
  const el = $(id);
  if (!el) return;
  cancelAnimationFrame(animFrames[id]);
  const start = parseFloat(el.dataset.val || "0");
  const delta = target - start;
  if (Math.abs(delta) < 0.5) {
    el.textContent = formatter(target);
    return;
  }
  const startTime = performance.now();
  const dur = Math.min(300, Math.abs(delta) > 10000 ? 200 : 300);
  function step(now) {
    const t = Math.min(1, (now - startTime) / dur);
    const cur = start + delta * (t < 0.5 ? 2 * t * t : -1 + (4 - 2 * t) * t);
    el.textContent = formatter(cur);
    el.dataset.val = cur;
    if (t < 1) animFrames[id] = requestAnimationFrame(step);
    else {
      el.textContent = formatter(target);
      el.dataset.val = target;
    }
  }
  animFrames[id] = requestAnimationFrame(step);
}

// ── Preset handling ───────────────────────────────────────────
function applyPreset(name) {
  const p = PRESETS[name];
  if (!p) return;
  activePreset = name;

  // Update sliders
  $("p-intents").value = p.numIntents;
  $("p-rate").value = p.ratePerSec;
  $("p-symbols").value = p.numSymbols;
  $("p-engines").value = p.numEngines;
  $("p-buyratio").value = Math.round(p.buySellRatio * 100);
  $("p-cancel").value = Math.round(p.cancellationRate * 100);
  $("p-maxwait").value = p.maxWaitSec;
  $("p-group").value = p.groupSize;
  $("p-burst").checked = p.burstMode;

  // Update labels
  $("lbl-intents").textContent = fmt(p.numIntents);
  $("lbl-rate").textContent = fmt(p.ratePerSec);
  $("lbl-symbols").textContent = p.numSymbols;
  $("lbl-engines").textContent = p.numEngines;
  $("lbl-buyratio").textContent = Math.round(p.buySellRatio * 100) + "%";
  $("lbl-cancel").textContent = Math.round(p.cancellationRate * 100) + "%";
  $("lbl-maxwait").textContent = p.maxWaitSec + "s";
  $("lbl-group").textContent = p.groupSize;

  // Highlight active preset button
  document
    .querySelectorAll(".preset-btn")
    .forEach((b) => b.classList.remove("active"));
  const btn = $("preset-" + name);
  if (btn) btn.classList.add("active");

  // Rebuild symbol selector
  rebuildSymbolSelector(p.numSymbols);

  // Auto-start
  startSim();
}

function syncLabel(key, value, fmtFn) {
  $("lbl-" + key).textContent = fmtFn(value);
  activePreset = null;
  document
    .querySelectorAll(".preset-btn")
    .forEach((b) => b.classList.remove("active"));
  // Rebuild symbol selector if needed
  if (key === "symbols") {
    rebuildSymbolSelector(parseInt(value, 10));
  }
}

// ── Symbol selector ───────────────────────────────────────────
const SYMBOL_POOL = [
  "BTC-USD",
  "ETH-USD",
  "SOL-USD",
  "BNB-USD",
  "AVAX-USD",
  "DOT-USD",
  "LINK-USD",
  "UNI-USD",
  "MATIC-USD",
  "ADA-USD",
  "ATOM-USD",
  "FTM-USD",
  "NEAR-USD",
  "APT-USD",
  "ARB-USD",
  "OP-USD",
  "DOGE-USD",
  "XRP-USD",
  "LTC-USD",
  "BCH-USD",
];

function rebuildSymbolSelector(n) {
  const sel = $("symbol-select");
  sel.innerHTML = "";
  for (let i = 0; i < Math.min(n, SYMBOL_POOL.length); i++) {
    const opt = document.createElement("option");
    opt.value = opt.textContent = SYMBOL_POOL[i];
    sel.appendChild(opt);
  }
  activeSymbol = SYMBOL_POOL[0];
}

function setActiveSymbol(sym) {
  activeSymbol = sym;
  renderOrderBook();
}

// ── Order book simulation ─────────────────────────────────────
// We simulate the top-of-book based on match events and random fills.
// Since we don't have real book data from the server, we synthesise it.
const MAX_BOOK_ROWS = 8;

// Realistic per-symbol reference prices (keeps numbers short in the book display)
const SYMBOL_MID_PRICE = {
  "BTC-USD": 67000,
  "ETH-USD": 3500,
  "SOL-USD": 180,
  "BNB-USD": 590,
  "AVAX-USD": 38,
  "DOT-USD": 8.5,
  "LINK-USD": 18,
  "UNI-USD": 12,
  "MATIC-USD": 0.9,
  "ADA-USD": 0.5,
  "ATOM-USD": 10,
  "FTM-USD": 0.7,
  "NEAR-USD": 7.5,
  "APT-USD": 12,
  "ARB-USD": 1.2,
  "OP-USD": 2.4,
  "DOGE-USD": 0.17,
  "XRP-USD": 0.6,
  "LTC-USD": 85,
  "BCH-USD": 450,
};

function seedOrderBook(numSymbols) {
  for (let i = 0; i < Math.min(numSymbols, SYMBOL_POOL.length); i++) {
    const sym = SYMBOL_POOL[i];
    const midPrice = SYMBOL_MID_PRICE[sym] ?? 100;
    const spread = midPrice * 0.0002; // 0.02% tick spread
    bookState[sym] = { buys: [], sells: [], mid: midPrice };
    for (let j = 0; j < MAX_BOOK_ROWS; j++) {
      bookState[sym].buys.push({
        price: midPrice - (j + 1) * spread * (1 + Math.random()),
        qty: 0.01 + Math.random() * 9.99,
      });
      bookState[sym].sells.push({
        price: midPrice + (j + 1) * spread * (1 + Math.random()),
        qty: 0.01 + Math.random() * 9.99,
      });
    }
  }
}

function nudgeOrderBook(matchEvent) {
  // When a match fires on a symbol, randomly update that book side slightly.
  const sym = matchEvent.key;
  if (!bookState[sym]) return;
  const book = bookState[sym];
  const side = Math.random() < 0.5 ? "buys" : "sells";
  const idx = Math.floor(Math.random() * book[side].length);
  book[side][idx].qty = Math.max(
    0.001,
    book[side][idx].qty + (Math.random() - 0.5) * 2,
  );
  if (Math.random() < 0.05) {
    // Occasionally shift price
    const dir = side === "buys" ? -1 : 1;
    book[side][idx].price += dir * Math.random() * 0.05;
  }
}

function fmtPrice(p) {
  if (p >= 10000) return p.toFixed(1);
  if (p >= 100) return p.toFixed(2);
  if (p >= 1) return p.toFixed(3);
  return p.toFixed(4);
}

function renderOrderBook() {
  const book = bookState[activeSymbol];
  if (!book) return;

  const maxQty = Math.max(
    ...book.buys.map((r) => r.qty),
    ...book.sells.map((r) => r.qty),
    1,
  );

  function renderRows(containerId, rows, cls) {
    const el = $(containerId);
    el.innerHTML = "";
    rows.slice(0, MAX_BOOK_ROWS).forEach((row) => {
      const div = document.createElement("div");
      div.className = `book-row ${cls}`;
      const barW = ((row.qty / maxQty) * 100).toFixed(1);
      div.innerHTML = `
        <div class="bar" style="width:${barW}%"></div>
        <span class="price">${fmtPrice(row.price)}</span>
        <span class="qty">${row.qty.toFixed(2)}</span>
      `;
      el.appendChild(div);
    });
  }

  renderRows("book-buys", book.buys, "buy-row");
  renderRows("book-sells", book.sells, "sell-row");
}

// ── Shard distribution ────────────────────────────────────────
function renderShards(shardStats, totalSubmitted) {
  const container = $("shard-rows");
  const total = totalSubmitted || 1;

  // Rebuild if engine count changed
  if (container.children.length !== shardStats.length) {
    container.innerHTML = "";
    shardStats.forEach((s) => {
      const row = document.createElement("div");
      row.className = "shard-row";
      row.id = `shard-row-${s.engineId}`;
      row.innerHTML = `
        <div class="shard-label">Engine ${s.engineId}</div>
        <div class="shard-track"><div class="shard-fill" id="shard-fill-${s.engineId}" style="width:0%"></div></div>
        <div class="shard-count" id="shard-count-${s.engineId}">0</div>
      `;
      container.appendChild(row);
    });
  }

  shardStats.forEach((s) => {
    const pct = ((s.submitted / total) * 100).toFixed(1);
    const fill = $(`shard-fill-${s.engineId}`);
    const count = $(`shard-count-${s.engineId}`);
    if (fill) fill.style.width = pct + "%";
    if (count) count.textContent = fmt(s.submitted);
  });
}

// ── Match feed ────────────────────────────────────────────────
const MAX_FEED_ITEMS = 50;

function appendMatchFeed(events) {
  const list = $("feed-list");
  events.forEach((ev) => {
    const item = document.createElement("div");
    item.className = "feed-item";
    const ts = new Date(ev.matchedAt).toLocaleTimeString();
    const ids = ev.intentIds
      .slice(0, 2)
      .map((id) => id.substring(id.length - 8))
      .join(" ↔ ");
    item.innerHTML = `
      <div style="display:flex;justify-content:space-between;">
        <span class="feed-key">${ev.key}</span>
        <span class="feed-lat">${fmtLatUs(ev.latencyUs)}</span>
      </div>
      <div class="feed-ids">${ids} · ${ts}</div>
    `;
    list.prepend(item);
    nudgeOrderBook(ev);
  });

  // Trim list
  while (list.children.length > MAX_FEED_ITEMS) {
    list.removeChild(list.lastChild);
  }

  renderOrderBook();
}

// ── SSE connections ───────────────────────────────────────────
function openSseStreams() {
  closeSseStreams();

  metricsSse = new EventSource("/api/sim/metrics/stream");
  metricsSse.addEventListener("metrics", (e) => {
    const m = JSON.parse(e.data);
    updateMetrics(m);
  });
  metricsSse.onerror = () => {
    /* silently handle */
  };

  matchesSse = new EventSource("/api/sim/matches/stream");
  matchesSse.addEventListener("matches", (e) => {
    const events = JSON.parse(e.data);
    appendMatchFeed(events);
  });
  matchesSse.onerror = () => {};
}

function closeSseStreams() {
  if (metricsSse) {
    metricsSse.close();
    metricsSse = null;
  }
  if (matchesSse) {
    matchesSse.close();
    matchesSse = null;
  }
}

// ── Metrics update ────────────────────────────────────────────
function updateMetrics(m) {
  // KPI counters
  animateCounter("k-ips", m.intentsPerSec, fmt);
  animateCounter("k-mps", m.matchesPerSec, fmt);
  animateCounter("k-queue", m.queueDepth, fmt);
  animateCounter("k-cancel", m.totalCancelled, fmt);

  $("k-total-sub").textContent = fmt(m.totalSubmitted) + " total";
  $("k-total-mat").textContent = fmt(m.totalMatched) + " total";
  $("k-engines").textContent =
    m.numEngines + (m.numEngines === 1 ? " engine" : " engines");
  $("k-timedout").textContent = fmt(m.totalTimedOut) + " timed out";

  // Latency KPIs
  $("k-lat").textContent = fmtLatUs(m.avgLatencyUs);
  $("k-p99").textContent = "P99 " + fmtLatUs(m.p99LatencyUs);

  // Progress bar
  const pct = Math.min(100, m.progressPct || 0);
  $("progress-fill").style.width = pct + "%";
  $("progress-label").textContent = pct.toFixed(0) + "%";

  // Status badge
  const badge = $("status-badge");
  const running = m.running;
  badge.className = "status-badge " + (running ? "running" : "stopped");
  $("status-text").textContent = running
    ? "Running"
    : pct >= 100
      ? "Complete"
      : "Idle";

  // Charts
  pushThroughput(m.intentsPerSec, m.matchesPerSec);
  updateLatencyBuckets(m.latencyBuckets);
  pushQueueDepth(m.queueDepth);

  // Shard distribution
  if (m.shardStats && m.shardStats.length > 0) {
    renderShards(m.shardStats, m.totalSubmitted);
  }

  // If simulation finished, update button states
  if (!running && simRunning) {
    if (pct >= 100) {
      simRunning = false;
      setButtonState(false);
    }
  }
}

// ── Simulation controls ───────────────────────────────────────
function buildConfig() {
  return {
    numIntents: parseInt($("p-intents").value, 10),
    ratePerSec: parseInt($("p-rate").value, 10),
    numSymbols: parseInt($("p-symbols").value, 10),
    numEngines: parseInt($("p-engines").value, 10),
    buySellRatio: parseInt($("p-buyratio").value, 10) / 100,
    cancellationRate: parseInt($("p-cancel").value, 10) / 100,
    maxWaitSec: parseInt($("p-maxwait").value, 10),
    groupSize: parseInt($("p-group").value, 10),
    burstMode: $("p-burst").checked,
  };
}

async function startSim() {
  if (simRunning) return;
  const cfg = buildConfig();

  // Seed order book with current symbols
  seedOrderBook(cfg.numSymbols);
  rebuildSymbolSelector(cfg.numSymbols);
  renderOrderBook();
  resetCharts();
  $("feed-list").innerHTML = "";

  try {
    const res = await fetch("/api/sim/start", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(cfg),
    });
    if (!res.ok) throw new Error(await res.text());
    simRunning = true;
    setButtonState(true);
    openSseStreams();
  } catch (err) {
    console.error("Start failed:", err);
  }
}

async function stopSim() {
  try {
    await fetch("/api/sim/stop", { method: "POST" });
  } catch (_) {}
  simRunning = false;
  setButtonState(false);
  closeSseStreams();
}

async function resetSim() {
  await stopSim();
  try {
    await fetch("/api/sim/reset", { method: "POST" });
  } catch (_) {}
  resetCharts();
  $("feed-list").innerHTML = "";
  $("progress-fill").style.width = "0%";
  $("progress-label").textContent = "0%";
  ["k-ips", "k-mps", "k-queue", "k-cancel"].forEach((id) => {
    const el = $(id);
    if (el) {
      el.textContent = "0";
      el.dataset.val = "0";
    }
  });
  $("k-lat").textContent = "—";
  $("k-p99").textContent = "P99 —";
  $("k-total-sub").textContent = "0 total";
  $("k-total-mat").textContent = "0 total";
  $("k-timedout").textContent = "0 timed out";
  $("status-badge").className = "status-badge stopped";
  $("status-text").textContent = "Idle";
}

function setButtonState(running) {
  $("btn-start").disabled = running;
  $("btn-stop").disabled = !running;
}

// ── Idle overlay ─────────────────────────────────────────────
function dismissOverlay() {
  const overlay = $("idle-overlay");
  overlay.classList.add("hidden");
  setTimeout(() => {
    overlay.style.display = "none";
  }, 400);
}

// ── Init ──────────────────────────────────────────────────────
(function init() {
  // Load Chart.js from CDN (charts.js already created chart objects)
  // Apply baseline values to labels on first load
  syncLabel("intents", $("p-intents").value, fmt);
  syncLabel("rate", $("p-rate").value, fmt);
  syncLabel("symbols", $("p-symbols").value, (v) => v);
  syncLabel("engines", $("p-engines").value, (v) => v);
  syncLabel("buyratio", $("p-buyratio").value, (v) => v + "%");
  syncLabel("cancel", $("p-cancel").value, (v) => v + "%");
  syncLabel("maxwait", $("p-maxwait").value, (v) => v + "s");
  syncLabel("group", $("p-group").value, (v) => v);

  rebuildSymbolSelector(3);
  seedOrderBook(3);
  renderOrderBook();
  setButtonState(false);
})();
