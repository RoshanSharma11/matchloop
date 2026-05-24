// ================================================================
// charts.js — Chart.js configuration for Matchloop Simulator
// Loaded via CDN; Chart object is globally available.
// ================================================================

// ── Shared theme ──────────────────────────────────────────────
const COLORS = {
  accent: "#00D4AA",
  buy: "#00C853",
  sell: "#FF4757",
  warn: "#FFB300",
  dim: "#1E2D45",
  textSec: "#8892A4",
  bg: "#0F1623",
};

const FONT = { family: "'Inter', sans-serif", size: 10 };

Chart.defaults.color = COLORS.textSec;
Chart.defaults.font = FONT;
Chart.defaults.borderColor = COLORS.dim;
Chart.defaults.backgroundColor = "transparent";

// Shared grid style
const gridOpts = {
  color: COLORS.dim,
  drawTicks: false,
};

const tickOpts = {
  font: FONT,
  color: COLORS.textSec,
  padding: 4,
  maxRotation: 0,
};

// ── Throughput chart (rolling 30s line) ───────────────────────
const WINDOW = 60; // data points (one per 500 ms = 30 s)

function emptyWindow() {
  return Array(WINDOW).fill(null);
}

const throughputData = {
  labels: emptyWindow(),
  intents: emptyWindow(),
  matches: emptyWindow(),
};

const throughputCtx = document
  .getElementById("chart-throughput")
  .getContext("2d");
const throughputChart = new Chart(throughputCtx, {
  type: "line",
  data: {
    labels: throughputData.labels,
    datasets: [
      {
        label: "Intents/s",
        data: throughputData.intents,
        borderColor: COLORS.accent,
        backgroundColor: "rgba(0,212,170,0.08)",
        fill: true,
        tension: 0.4,
        borderWidth: 2,
        pointRadius: 0,
        pointHoverRadius: 4,
      },
      {
        label: "Matches/s",
        data: throughputData.matches,
        borderColor: COLORS.buy,
        backgroundColor: "rgba(0,200,83,0.08)",
        fill: true,
        tension: 0.4,
        borderWidth: 2,
        pointRadius: 0,
        pointHoverRadius: 4,
      },
    ],
  },
  options: {
    responsive: true,
    maintainAspectRatio: false,
    animation: { duration: 0 },
    interaction: { intersect: false, mode: "index" },
    plugins: {
      legend: { display: false },
      tooltip: {
        backgroundColor: "#141D2E",
        borderColor: COLORS.dim,
        borderWidth: 1,
        callbacks: {
          label: (ctx) => `${ctx.dataset.label}: ${fmtNum(ctx.parsed.y)}`,
        },
      },
    },
    scales: {
      x: {
        display: false,
        grid: gridOpts,
        ticks: tickOpts,
      },
      y: {
        display: true,
        grid: gridOpts,
        ticks: {
          ...tickOpts,
          callback: (v) => fmtNum(v),
        },
        min: 0,
      },
    },
  },
});

// ── Latency histogram (bar) ────────────────────────────────────
const LAT_LABELS = [
  "<1 μs",
  "1–10 μs",
  "10–100 μs",
  "100 μs–1 ms",
  "1–10 ms",
  ">10 ms",
];
const LAT_COLORS = [
  COLORS.accent,
  COLORS.accent,
  "#00a884",
  COLORS.warn,
  "#FF8C00",
  COLORS.sell,
];

const latencyCtx = document.getElementById("chart-latency").getContext("2d");
const latencyChart = new Chart(latencyCtx, {
  type: "bar",
  data: {
    labels: LAT_LABELS,
    datasets: [
      {
        label: "Matches",
        data: [0, 0, 0, 0, 0, 0],
        backgroundColor: LAT_COLORS,
        borderRadius: 4,
        borderWidth: 0,
      },
    ],
  },
  options: {
    responsive: true,
    maintainAspectRatio: false,
    animation: { duration: 150 },
    plugins: {
      legend: { display: false },
      tooltip: {
        backgroundColor: "#141D2E",
        borderColor: COLORS.dim,
        borderWidth: 1,
        callbacks: {
          label: (ctx) => `${fmtNum(ctx.parsed.y)} matches`,
        },
      },
    },
    scales: {
      x: {
        grid: { display: false },
        ticks: { ...tickOpts, font: { ...FONT, size: 9 } },
      },
      y: {
        display: true,
        grid: gridOpts,
        ticks: {
          ...tickOpts,
          callback: (v) => fmtNum(v),
        },
        min: 0,
      },
    },
  },
});

// ── Queue depth chart (area) ───────────────────────────────────
const queueData = {
  labels: emptyWindow(),
  depth: emptyWindow(),
};

const queueCtx = document.getElementById("chart-queue").getContext("2d");
const queueChart = new Chart(queueCtx, {
  type: "line",
  data: {
    labels: queueData.labels,
    datasets: [
      {
        label: "Queue Depth",
        data: queueData.depth,
        borderColor: COLORS.warn,
        backgroundColor: "rgba(255,179,0,0.08)",
        fill: true,
        tension: 0.4,
        borderWidth: 2,
        pointRadius: 0,
        pointHoverRadius: 4,
      },
    ],
  },
  options: {
    responsive: true,
    maintainAspectRatio: false,
    animation: { duration: 0 },
    interaction: { intersect: false, mode: "index" },
    plugins: {
      legend: { display: false },
      tooltip: {
        backgroundColor: "#141D2E",
        borderColor: COLORS.dim,
        borderWidth: 1,
        callbacks: {
          label: (ctx) => `Queue: ${fmtNum(ctx.parsed.y)}`,
        },
      },
    },
    scales: {
      x: { display: false, grid: gridOpts },
      y: {
        display: true,
        grid: gridOpts,
        ticks: { ...tickOpts, callback: (v) => fmtNum(v) },
        min: 0,
      },
    },
  },
});

// ── Exported chart updaters ────────────────────────────────────

function pushThroughput(ips, mps) {
  const label = new Date().toLocaleTimeString();
  throughputData.labels.push(label);
  throughputData.intents.push(ips);
  throughputData.matches.push(mps);
  if (throughputData.labels.length > WINDOW) {
    throughputData.labels.shift();
    throughputData.intents.shift();
    throughputData.matches.shift();
  }
  throughputChart.data.labels = throughputData.labels;
  throughputChart.data.datasets[0].data = throughputData.intents;
  throughputChart.data.datasets[1].data = throughputData.matches;
  throughputChart.update("none");
}

function updateLatencyBuckets(buckets) {
  if (!buckets || buckets.length !== 6) return;
  latencyChart.data.datasets[0].data = buckets;
  latencyChart.update("none");
}

function pushQueueDepth(depth) {
  queueData.labels.push("");
  queueData.depth.push(depth);
  if (queueData.labels.length > WINDOW) {
    queueData.labels.shift();
    queueData.depth.shift();
  }
  queueChart.data.labels = queueData.labels;
  queueChart.data.datasets[0].data = queueData.depth;
  queueChart.update("none");
}

function resetCharts() {
  throughputData.labels = emptyWindow();
  throughputData.intents = emptyWindow();
  throughputData.matches = emptyWindow();
  throughputChart.data.labels = throughputData.labels;
  throughputChart.data.datasets[0].data = throughputData.intents;
  throughputChart.data.datasets[1].data = throughputData.matches;
  throughputChart.update("none");

  latencyChart.data.datasets[0].data = [0, 0, 0, 0, 0, 0];
  latencyChart.update("none");

  queueData.labels = emptyWindow();
  queueData.depth = emptyWindow();
  queueChart.data.labels = queueData.labels;
  queueChart.data.datasets[0].data = queueData.depth;
  queueChart.update("none");
}

// ── Number formatter (shared with app.js) ─────────────────────
function fmtNum(v) {
  if (v === null || v === undefined || isNaN(v)) return "0";
  if (v >= 1_000_000) return (v / 1_000_000).toFixed(1) + "M";
  if (v >= 1_000) return (v / 1_000).toFixed(1) + "K";
  return Math.round(v).toString();
}
