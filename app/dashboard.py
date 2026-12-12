"""Lightweight offline-ready web dashboard for the Big Data Mini-Project.

Reads:
  1. Speed Layer:  app/live_snapshot.json (updated every 10s by Spark Streaming)
  2. Batch Layer:  HBase table `sales_stats` via HBase REST inside `mp-hadoop-master`

Run on Windows (outside Docker):
    python app/dashboard.py
Then open http://localhost:8500
"""
import argparse
import base64
import json
import os
import subprocess
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

APP_DIR = os.path.dirname(os.path.abspath(__file__))
LIVE_PATH = os.path.join(APP_DIR, "live_snapshot.json")
PORT = 8500
CONTAINER = "mp-hadoop-master"
HBASE_REST_URL = "http://localhost:8070/sales_stats/*"

_hbase_lock = threading.Lock()
_hbase_cache = {
    "connected": False,
    "error": "Waiting for first HBase scan...",
    "updated_at": None,
    "rows": [],
}


def fetch_hbase_once():
    """Fetch and base64-decode all rows from HBase table `sales_stats`."""
    py_snippet = (
        "import urllib.request; "
        f"req=urllib.request.Request('{HBASE_REST_URL}', headers={{'Accept':'application/json'}}); "
        "print(urllib.request.urlopen(req, timeout=4).read().decode())"
    )
    try:
        proc = subprocess.run(
            ["docker", "exec", CONTAINER, "python3", "-c", py_snippet],
            capture_output=True,
            text=True,
            timeout=8,
        )
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or "docker exec failed").strip().splitlines()[-1]
            return {"connected": False, "error": err, "updated_at": time.strftime("%H:%M:%S"), "rows": []}

        payload = json.loads(proc.stdout or "{}")
        rows = []
        for item in payload.get("Row", []):
            rowkey = base64.b64decode(item["key"]).decode("utf-8")
            prefix, _, label = rowkey.partition(":")
            record = {"rowkey": rowkey, "prefix": prefix, "label": label or rowkey}
            for cell in item.get("Cell", []):
                col_name = base64.b64decode(cell["column"]).decode("utf-8").split(":")[-1]
                val_str = base64.b64decode(cell["$"]).decode("utf-8")
                try:
                    record[col_name] = int(val_str) if col_name == "nb_sales" else round(float(val_str), 2)
                except ValueError:
                    record[col_name] = val_str
            rows.append(record)

        rows.sort(key=lambda r: r["rowkey"])
        return {
            "connected": True,
            "error": None,
            "updated_at": time.strftime("%H:%M:%S"),
            "rows": rows,
        }
    except Exception as exc:
        return {
            "connected": False,
            "error": str(exc),
            "updated_at": time.strftime("%H:%M:%S"),
            "rows": [],
        }


def hbase_poller():
    global _hbase_cache
    while True:
        fresh = fetch_hbase_once()
        with _hbase_lock:
            _hbase_cache = fresh
        time.sleep(5)


def read_live_snapshot():
    if not os.path.exists(LIVE_PATH):
        return {
            "active": False,
            "updated_at": None,
            "alert_threshold": 500.0,
            "total_sales": 0,
            "total_revenue": 0.0,
            "stores": {},
            "history": [],
            "alerts": [],
        }
    try:
        with open(LIVE_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        data["active"] = True
        return data
    except Exception:
        return {"active": False, "total_sales": 0, "total_revenue": 0.0, "stores": {}, "history": [], "alerts": []}


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Big Data Mini-Project — Sales Lambda Dashboard</title>
<style>
  :root {
    --bg: #f4f6fa;
    --card: #ffffff;
    --text: #14213d;
    --muted: #64748b;
    --border: #e2e8f0;
    --blue: #0f62fe;
    --teal: #0d9488;
    --amber: #d97706;
    --red: #dc2626;
    --purple: #6d28d9;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: "Segoe UI", Arial, sans-serif;
    background: var(--bg);
    color: var(--text);
    padding: 20px 28px 40px;
  }
  header {
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 12px;
    margin-bottom: 18px;
  }
  h1 { margin: 0; font-size: 22px; }
  .subtitle { color: var(--muted); font-size: 13px; margin-top: 3px; }
  .status-bar { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .pill {
    font-size: 12px;
    font-weight: 600;
    padding: 6px 12px;
    border-radius: 999px;
    background: #e2e8f0;
    color: #334155;
  }
  .pill.ok { background: #dcfce7; color: #166534; }
  .pill.warn { background: #fef3c7; color: #92400e; }
  button {
    border: none;
    background: var(--blue);
    color: #fff;
    padding: 8px 14px;
    border-radius: 8px;
    font-weight: 600;
    font-size: 13px;
    cursor: pointer;
  }
  button:hover { opacity: 0.92; }
  .kpis {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
    gap: 14px;
    margin-bottom: 18px;
  }
  .kpi {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 14px 18px;
  }
  .kpi .label { font-size: 12px; color: var(--muted); font-weight: 600; text-transform: uppercase; }
  .kpi .value { font-size: 26px; font-weight: 700; margin-top: 6px; }
  .kpi .hint { font-size: 12px; color: var(--muted); margin-top: 4px; }
  .section-title {
    font-size: 15px;
    font-weight: 700;
    margin: 22px 0 10px;
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .badge {
    font-size: 11px;
    padding: 2px 8px;
    border-radius: 6px;
    background: #dbeafe;
    color: #1e40af;
    font-weight: 600;
  }
  .badge.batch { background: #ede9fe; color: #5b21b6; }
  .grid-2 {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(360px, 1fr));
    gap: 16px;
  }
  .grid-3 {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(290px, 1fr));
    gap: 16px;
  }
  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 16px 18px;
  }
  .card h3 { margin: 0 0 12px; font-size: 15px; }
  .bar-row {
    display: grid;
    grid-template-columns: 105px 1fr 110px;
    align-items: center;
    gap: 10px;
    margin-bottom: 9px;
    font-size: 13px;
  }
  .bar-track {
    height: 12px;
    background: #f1f5f9;
    border-radius: 999px;
    overflow: hidden;
  }
  .bar-fill {
    height: 100%;
    border-radius: 999px;
    transition: width 0.35s ease;
  }
  .bar-val { text-align: right; font-variant-numeric: tabular-nums; font-weight: 600; }
  table {
    width: 100%;
    border-collapse: collapse;
    font-size: 13px;
  }
  th, td {
    text-align: left;
    padding: 8px 10px;
    border-bottom: 1px solid var(--border);
  }
  th { color: var(--muted); font-weight: 600; font-size: 12px; }
  .empty { color: var(--muted); font-size: 13px; padding: 14px 0; }
  .tabs { display: flex; gap: 6px; margin-bottom: 10px; flex-wrap: wrap; }
  .tab {
    background: #e2e8f0;
    color: #334155;
    padding: 5px 11px;
    font-size: 12px;
    border-radius: 6px;
  }
  .tab.active { background: var(--purple); color: #fff; }
  .donut-wrap { display: flex; align-items: center; gap: 18px; flex-wrap: wrap; }
  .legend-item { display: flex; align-items: center; gap: 8px; font-size: 13px; margin-bottom: 6px; }
  .dot { width: 11px; height: 11px; border-radius: 3px; display: inline-block; }
  .alert-amt { color: var(--red); font-weight: 700; }
</style>
</head>
<body>
<header>
  <div>
    <h1>Tunisia Retail — Big Data Lambda Dashboard</h1>
    <div class="subtitle">Kafka &rarr; Spark Streaming &rarr; HDFS &rarr; Spark Batch (YARN) &rarr; HBase (<code>sales_stats</code>)</div>
  </div>
  <div class="status-bar">
    <span id="stream-pill" class="pill warn">Stream: Waiting</span>
    <span id="hbase-pill" class="pill warn">HBase: Checking</span>
    <button onclick="refreshNow(true)">Refresh HBase</button>
  </div>
</header>

<section class="kpis">
  <div class="kpi">
    <div class="label">Live Revenue (Stream)</div>
    <div class="value" id="kpi-live-rev">0 DT</div>
    <div class="hint" id="kpi-live-time">Waiting for Spark Streaming...</div>
  </div>
  <div class="kpi">
    <div class="label">Live Purchases</div>
    <div class="value" id="kpi-live-count">0</div>
    <div class="hint">Processed in 10s micro-batches</div>
  </div>
  <div class="kpi">
    <div class="label">HBase Batch Revenue</div>
    <div class="value" id="kpi-batch-rev">0 DT</div>
    <div class="hint" id="kpi-batch-count">0 archived sales in HBase</div>
  </div>
  <div class="kpi">
    <div class="label">High-Value Alerts</div>
    <div class="value" id="kpi-alerts">0</div>
    <div class="hint">Purchases &ge; 500 DT (real-time)</div>
  </div>
</section>

<div class="section-title">Speed Layer (Real-Time) <span class="badge">Kafka + Spark Structured Streaming</span></div>
<section class="grid-2">
  <div class="card">
    <h3>Live Revenue per 10s Micro-Batch (DT)</h3>
    <div id="line-chart"></div>
  </div>
  <div class="card">
    <h3>Live Revenue by Store</h3>
    <div id="live-stores"></div>
  </div>
</section>

<div class="card" style="margin-top: 16px;">
  <h3>Latest High-Value Purchase Alerts (&ge; 500 DT)</h3>
  <div id="alerts-box"></div>
</div>

<div class="section-title">Batch Layer (Historical) <span class="badge batch">HDFS + Spark YARN + HBase sales_stats</span></div>
<section class="grid-3">
  <div class="card">
    <h3>HBase Revenue by Store</h3>
    <div id="hbase-stores"></div>
  </div>
  <div class="card">
    <h3>HBase Revenue by Category</h3>
    <div id="hbase-categories"></div>
  </div>
  <div class="card">
    <h3>HBase Sales by Payment Method</h3>
    <div id="hbase-payments"></div>
  </div>
</section>

<div class="card" style="margin-top: 16px;">
  <h3>HBase <code>sales_stats</code> Table Explorer (RowKey Prefix Scan)</h3>
  <div class="tabs">
    <button class="tab active" onclick="setPrefix('all', this)">All Rows</button>
    <button class="tab" onclick="setPrefix('store', this)">store:*</button>
    <button class="tab" onclick="setPrefix('category', this)">category:*</button>
    <button class="tab" onclick="setPrefix('payment', this)">payment:*</button>
  </div>
  <div id="hbase-table"></div>
</div>

<script>
let currentPrefix = 'all';
let lastData = null;

function setPrefix(prefix, btn) {
  currentPrefix = prefix;
  document.querySelectorAll('.tab').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  if (lastData) renderHBaseTable(lastData.hbase);
}

function fmtMoney(n) {
  return Number(n || 0).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 }) + ' DT';
}

function renderBars(elId, items, color, emptyMsg) {
  const el = document.getElementById(elId);
  if (!items || items.length === 0) {
    el.innerHTML = `<div class="empty">${emptyMsg}</div>`;
    return;
  }
  const max = Math.max(...items.map(i => i.revenue || 0), 1);
  el.innerHTML = items.map(i => {
    const pct = Math.max(2, Math.round((i.revenue / max) * 100));
    const sub = i.avg_basket !== undefined ? ` &middot; avg ${i.avg_basket}` : '';
    return `
      <div class="bar-row">
        <div><strong>${i.label}</strong><br><span style="color:#64748b;font-size:11px">${i.nb_sales} sales${sub}</span></div>
        <div class="bar-track"><div class="bar-fill" style="width:${pct}%;background:${color}"></div></div>
        <div class="bar-val">${fmtMoney(i.revenue)}</div>
      </div>`;
  }).join('');
}

function renderLineChart(history) {
  const el = document.getElementById('line-chart');
  if (!history || history.length === 0) {
    el.innerHTML = '<div class="empty">Start streaming_job.py and producer.py to see the live curve.</div>';
    return;
  }
  const w = 520, h = 190, padL = 52, padR = 16, padT = 16, padB = 28;
  const maxV = Math.max(...history.map(p => p.revenue), 10);
  const innerW = w - padL - padR;
  const innerH = h - padT - padB;
  const pts = history.map((p, idx) => {
    const x = history.length === 1 ? padL + innerW / 2 : padL + (idx / (history.length - 1)) * innerW;
    const y = padT + innerH - (p.revenue / maxV) * innerH;
    return { x, y, ...p };
  });
  const linePath = pts.map((p, i) => `${i === 0 ? 'M' : 'L'}${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(' ');
  const areaPath = `${linePath} L${pts[pts.length - 1].x.toFixed(1)},${padT + innerH} L${pts[0].x.toFixed(1)},${padT + innerH} Z`;

  const circles = pts.map(p =>
    `<circle cx="${p.x.toFixed(1)}" cy="${p.y.toFixed(1)}" r="3.5" fill="#0f62fe"><title>${p.time}: ${p.revenue} DT (${p.sales} sales)</title></circle>`
  ).join('');
  const firstT = history[0].time, lastT = history[history.length - 1].time;

  el.innerHTML = `
    <svg viewBox="0 0 ${w} ${h}" style="width:100%;height:auto;display:block">
      <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${padT + innerH}" stroke="#cbd5e1" />
      <line x1="${padL}" y1="${padT + innerH}" x2="${w - padR}" y2="${padT + innerH}" stroke="#cbd5e1" />
      <text x="${padL - 6}" y="${padT + 8}" text-anchor="end" font-size="10" fill="#64748b">${Math.round(maxV)}</text>
      <text x="${padL - 6}" y="${padT + innerH}" text-anchor="end" font-size="10" fill="#64748b">0</text>
      <text x="${padL}" y="${h - 6}" font-size="10" fill="#64748b">${firstT}</text>
      <text x="${w - padR}" y="${h - 6}" text-anchor="end" font-size="10" fill="#64748b">${lastT}</text>
      <path d="${areaPath}" fill="rgba(15, 98, 254, 0.12)" />
      <path d="${linePath}" fill="none" stroke="#0f62fe" stroke-width="2.5" />
      ${circles}
    </svg>`;
}

function renderDonut(elId, items) {
  const el = document.getElementById(elId);
  if (!items || items.length === 0) {
    el.innerHTML = '<div class="empty">Run batch_job.py and load_hbase.sh to see payment methods.</div>';
    return;
  }
  const colors = ['#0f62fe', '#0d9488', '#d97706', '#6d28d9', '#dc2626'];
  const total = items.reduce((s, i) => s + (i.nb_sales || 0), 0) || 1;
  const r = 46, c = 2 * Math.PI * r;
  let offset = 0;
  const segments = items.map((item, idx) => {
    const frac = (item.nb_sales || 0) / total;
    const len = frac * c;
    const seg = `<circle cx="60" cy="60" r="${r}" fill="none" stroke="${colors[idx % colors.length]}" stroke-width="18" stroke-dasharray="${len.toFixed(2)} ${c.toFixed(2)}" stroke-dashoffset="${(-offset).toFixed(2)}" transform="rotate(-90 60 60)"/>`;
    offset += len;
    return seg;
  }).join('');

  const legend = items.map((item, idx) => {
    const pct = Math.round(((item.nb_sales || 0) / total) * 100);
    return `<div class="legend-item"><span class="dot" style="background:${colors[idx % colors.length]}"></span><strong>${item.label}</strong>: ${item.nb_sales} (${pct}%) &middot; ${fmtMoney(item.revenue)}</div>`;
  }).join('');

  el.innerHTML = `
    <div class="donut-wrap">
      <svg width="120" height="120" viewBox="0 0 120 120">
        <circle cx="60" cy="60" r="${r}" fill="none" stroke="#f1f5f9" stroke-width="18"/>
        ${segments}
        <text x="60" y="64" text-anchor="middle" font-size="13" font-weight="700" fill="#14213d">${total}</text>
      </svg>
      <div>${legend}</div>
    </div>`;
}

function renderAlerts(alerts) {
  const el = document.getElementById('alerts-box');
  if (!alerts || alerts.length === 0) {
    el.innerHTML = '<div class="empty">No purchases &ge; 500 DT recorded yet in this stream session.</div>';
    return;
  }
  el.innerHTML = `
    <table>
      <thead><tr><th>Timestamp</th><th>Store</th><th>Category</th><th>Payment</th><th>Amount</th></tr></thead>
      <tbody>
        ${alerts.map(a => `
          <tr>
            <td>${a.ts || ''}</td>
            <td><strong>${a.store || ''}</strong></td>
            <td>${a.category || ''}</td>
            <td>${a.payment || ''}</td>
            <td class="alert-amt">${fmtMoney(a.amount)}</td>
          </tr>`).join('')}
      </tbody>
    </table>`;
}

function renderHBaseTable(hbase) {
  const el = document.getElementById('hbase-table');
  const rows = (hbase.rows || []).filter(r => currentPrefix === 'all' || r.prefix === currentPrefix);
  if (rows.length === 0) {
    el.innerHTML = `<div class="empty">${hbase.error || 'No rows found in HBase table sales_stats.'}</div>`;
    return;
  }
  el.innerHTML = `
    <table>
      <thead><tr><th>RowKey</th><th>stats:nb_sales</th><th>stats:revenue</th><th>stats:avg_basket</th></tr></thead>
      <tbody>
        ${rows.map(r => `
          <tr>
            <td><code>${r.rowkey}</code></td>
            <td>${r.nb_sales ?? ''}</td>
            <td>${fmtMoney(r.revenue)}</td>
            <td>${fmtMoney(r.avg_basket)}</td>
          </tr>`).join('')}
      </tbody>
    </table>`;
}

function render(data) {
  lastData = data;
  const live = data.live || {};
  const hbase = data.hbase || {};

  const sPill = document.getElementById('stream-pill');
  if (live.active) {
    sPill.className = 'pill ok';
    sPill.textContent = 'Stream: Active (' + (live.updated_at || '').split(' ').pop() + ')';
  } else {
    sPill.className = 'pill warn';
    sPill.textContent = 'Stream: Waiting';
  }

  const hPill = document.getElementById('hbase-pill');
  if (hbase.connected) {
    hPill.className = 'pill ok';
    hPill.textContent = 'HBase: Connected (' + hbase.rows.length + ' rows)';
  } else {
    hPill.className = 'pill warn';
    hPill.textContent = 'HBase: Offline';
  }

  document.getElementById('kpi-live-rev').textContent = fmtMoney(live.total_revenue);
  document.getElementById('kpi-live-count').textContent = live.total_sales || 0;
  document.getElementById('kpi-live-time').textContent = live.updated_at ? 'Last batch: ' + live.updated_at : 'Waiting for Spark Streaming...';
  document.getElementById('kpi-alerts').textContent = (live.alerts || []).length;

  const storeItems = Object.entries(live.stores || {})
    .map(([label, v]) => ({ label, nb_sales: v.nb_sales, revenue: v.revenue }))
    .sort((a, b) => b.revenue - a.revenue);
  renderBars('live-stores', storeItems, '#0f62fe', 'Waiting for streaming batches...');
  renderLineChart(live.history || []);
  renderAlerts(live.alerts || []);

  const rows = hbase.rows || [];
  const hbStores = rows.filter(r => r.prefix === 'store').sort((a, b) => (b.revenue || 0) - (a.revenue || 0));
  const hbCats = rows.filter(r => r.prefix === 'category').sort((a, b) => (b.revenue || 0) - (a.revenue || 0));
  const hbPay = rows.filter(r => r.prefix === 'payment').sort((a, b) => (b.nb_sales || 0) - (a.nb_sales || 0));

  const batchRev = hbStores.reduce((s, r) => s + (r.revenue || 0), 0);
  const batchCount = hbStores.reduce((s, r) => s + (r.nb_sales || 0), 0);
  document.getElementById('kpi-batch-rev').textContent = fmtMoney(batchRev);
  document.getElementById('kpi-batch-count').textContent = `${batchCount} archived sales in HBase`;

  renderBars('hbase-stores', hbStores, '#0d9488', 'Run batch_job.py + load_hbase.sh to populate HBase.');
  renderBars('hbase-categories', hbCats, '#6d28d9', 'Run batch_job.py + load_hbase.sh to populate HBase.');
  renderDonut('hbase-payments', hbPay);
  renderHBaseTable(hbase);
}

async function refreshNow(forceHBase = false) {
  try {
    const res = await fetch('/api/data' + (forceHBase ? '?refresh=1' : ''));
    const data = await res.json();
    render(data);
  } catch (e) {
    console.error(e);
  }
}

refreshNow(false);
setInterval(() => refreshNow(false), 3000);
</script>
</body>
</html>
"""


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return  # keep console clean

    def do_GET(self):
        if self.path.startswith("/api/data"):
            if "refresh=1" in self.path:
                fresh = fetch_hbase_once()
                with _hbase_lock:
                    _hbase_cache.update(fresh)
            with _hbase_lock:
                hbase_copy = dict(_hbase_cache)
            body = json.dumps({"live": read_live_snapshot(), "hbase": hbase_copy}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return

        body = HTML_PAGE.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(body)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=PORT)
    parser.add_argument("--no-browser", action="store_true")
    args = parser.parse_args()

    with _hbase_lock:
        _hbase_cache.update(fetch_hbase_once())
    threading.Thread(target=hbase_poller, daemon=True).start()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), DashboardHandler)
    url = f"http://localhost:{args.port}"
    print(f"Dashboard running at {url}  (Ctrl+C to stop)")
    if not args.no_browser:
        threading.Timer(0.8, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nDashboard stopped.")


if __name__ == "__main__":
    main()
