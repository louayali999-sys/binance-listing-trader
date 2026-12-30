import asyncio
import json
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import httpx
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from app.market_scanner import router as market_scanner_router, market_scanner_tick, market_signal_outcomes_tick
from app.strategy_research import router as strategy_research_router

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("listing-monitor")

# Public Binance market-data endpoint; no account credentials are required.
BINANCE_BASE_URL = os.getenv("BINANCE_BASE_URL", "https://data-api.binance.vision")
POLL_SECONDS = max(30, int(os.getenv("POLL_SECONDS", "60")))
DB_PATH = os.getenv("DB_PATH", "/data/listings.db")
Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)


def db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS symbols (
            symbol TEXT PRIMARY KEY,
            base_asset TEXT NOT NULL,
            quote_asset TEXT NOT NULL,
            status TEXT NOT NULL,
            first_seen TEXT NOT NULL,
            last_seen TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS listing_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL,
            base_asset TEXT NOT NULL,
            quote_asset TEXT NOT NULL,
            first_seen TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS scan_state (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS market_candles (
            symbol TEXT NOT NULL,
            open_time INTEGER NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL,
            close_time INTEGER NOT NULL,
            quote_volume REAL NOT NULL,
            trade_count INTEGER NOT NULL,
            PRIMARY KEY(symbol, open_time)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS listing_depth_capture (
            symbol TEXT PRIMARY KEY, detected_at_ms INTEGER NOT NULL,
            started_at_ms INTEGER, finished_at_ms INTEGER, status TEXT NOT NULL,
            samples INTEGER NOT NULL DEFAULT 0, last_error TEXT
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS listing_depth_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL,
            captured_at_ms INTEGER NOT NULL, last_update_id INTEGER,
            bids_json TEXT NOT NULL, asks_json TEXT NOT NULL,
            bid_quote_depth REAL NOT NULL, ask_quote_depth REAL NOT NULL,
            UNIQUE(symbol, captured_at_ms)
        )
    """)
    conn.commit()
    return conn


async def fetch_symbols(client: httpx.AsyncClient):
    response = await client.get(f"{BINANCE_BASE_URL}/api/v3/exchangeInfo", timeout=20)
    response.raise_for_status()
    payload = response.json()
    return [
        item for item in payload.get("symbols", [])
        if item.get("quoteAsset") == "USDT"
        and item.get("status") == "TRADING"
        and item.get("isSpotTradingAllowed", False)
    ]


async def scan_once(client: httpx.AsyncClient):
    symbols = await fetch_symbols(client)
    now = datetime.now(timezone.utc).isoformat()
    added = []
    conn = db()
    try:
        existing = {row[0] for row in conn.execute("SELECT symbol FROM symbols")}
        for item in symbols:
            symbol = item["symbol"]
            if symbol not in existing:
                conn.execute(
                    "INSERT INTO symbols(symbol, base_asset, quote_asset, status, first_seen, last_seen) VALUES(?,?,?,?,?,?)",
                    (symbol, item["baseAsset"], item["quoteAsset"], item["status"], now, now)
                )
                # The first scan creates a baseline; only later discoveries become events.
                if existing:
                    added.append(symbol)
                    conn.execute(
                        "INSERT INTO listing_events(symbol, base_asset, quote_asset, first_seen) VALUES(?,?,?,?)",
                        (symbol, item["baseAsset"], item["quoteAsset"], now)
                    )
            else:
                conn.execute(
                    "UPDATE symbols SET last_seen=?, status=? WHERE symbol=?",
                    (now, item["status"], symbol)
                )
        conn.execute(
            "INSERT INTO scan_state(key, value) VALUES('last_successful_scan', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (now,)
        )
        conn.execute(
            "INSERT INTO scan_state(key, value) VALUES('last_scan_count', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(len(symbols)),)
        )
        conn.execute(
            "INSERT INTO scan_state(key, value) VALUES('last_new_symbols', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (json.dumps(added),)
        )
        conn.commit()
    finally:
        conn.close()
    if added:
        log.warning("NEW_SPOT_USDT_SYMBOLS %s", json.dumps(added))
    else:
        log.info("Scan complete: %d active Spot USDT symbols; new=%d", len(symbols), len(added))
    return {"scanned": len(symbols), "new_symbols": added, "checked_at": now}


async def collect_recent_listing_candles(client: httpx.AsyncClient):
    """Backfill closed 1-minute candles for newly observed markets, paging through recent history."""
    cutoff_ms = int(datetime.now(timezone.utc).timestamp() * 1000) - 24 * 60 * 60 * 1000
    cutoff = datetime.fromtimestamp(cutoff_ms / 1000, timezone.utc).isoformat()
    conn = db()
    try:
        events = conn.execute(
            "SELECT symbol, first_seen FROM listing_events WHERE first_seen >= ? ORDER BY id DESC LIMIT 20",
            (cutoff,)
        ).fetchall()
        for symbol, first_seen in events:
            last = conn.execute(
                "SELECT MAX(open_time) FROM market_candles WHERE symbol=?", (symbol,)
            ).fetchone()[0]
            start_ms = (int(last) + 60000) if last is not None else int(
                datetime.fromisoformat(first_seen).timestamp() * 1000
            )
            # A 24-hour window can contain 1,440 one-minute candles. Page until caught up,
            # but cap each cycle to avoid monopolizing the monitor if an API behaves oddly.
            for _page in range(3):
                try:
                    response = await client.get(
                        f"{BINANCE_BASE_URL}/api/v3/klines",
                        params={"symbol": symbol, "interval": "1m", "startTime": start_ms, "limit": 1000},
                        timeout=20,
                    )
                    response.raise_for_status()
                    rows = response.json()
                    if not rows:
                        break
                    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
                    closed_rows = [row for row in rows if int(row[6]) < now_ms]
                    for row in closed_rows:
                        conn.execute(
                            """INSERT INTO market_candles
                            (symbol, open_time, open, high, low, close, volume, close_time, quote_volume, trade_count)
                            VALUES(?,?,?,?,?,?,?,?,?,?)
                            ON CONFLICT(symbol, open_time) DO UPDATE SET
                                open=excluded.open, high=excluded.high, low=excluded.low,
                                close=excluded.close, volume=excluded.volume,
                                close_time=excluded.close_time, quote_volume=excluded.quote_volume,
                                trade_count=excluded.trade_count""",
                            (symbol, int(row[0]), float(row[1]), float(row[2]), float(row[3]),
                             float(row[4]), float(row[5]), int(row[6]), float(row[7]), int(row[8]))
                        )
                    if closed_rows:
                        conn.commit()
                        log.info("Stored %d closed one-minute candles for %s", len(closed_rows), symbol)
                    # Advance from the final API row, including an open candle, so the next
                    # cycle can revisit it after it closes rather than repeatedly fetching it.
                    next_start = int(rows[-1][0]) + 60000
                    if next_start <= start_ms or len(rows) < 1000:
                        break
                    start_ms = next_start
                except httpx.HTTPStatusError as exc:
                    log.warning("Kline request for %s returned HTTP %s", symbol, exc.response.status_code)
                    break
                except (httpx.HTTPError, ValueError, TypeError, IndexError):
                    log.exception("Could not collect one-minute candles for %s", symbol)
                    break
    finally:
        conn.close()


# Order-book research is isolated from the existing paper-trading engine.
_depth_tasks = {}

async def capture_listing_orderbook(symbol: str, detected_at_ms: int):
    conn=db()
    try:
        conn.execute("""INSERT INTO listing_depth_capture(symbol,detected_at_ms,started_at_ms,status,samples)
                        VALUES(?,?,?,'running',0) ON CONFLICT(symbol) DO NOTHING""",
                     (symbol,detected_at_ms,int(datetime.now(timezone.utc).timestamp()*1000)))
        conn.commit()
    finally:
        conn.close()
    started=int(datetime.now(timezone.utc).timestamp()*1000)
    samples=0
    async with httpx.AsyncClient(headers={"User-Agent":"ListingDepthResearch/1.0"},timeout=8) as client:
        while int(datetime.now(timezone.utc).timestamp()*1000)-started < 600000:
            captured=int(datetime.now(timezone.utc).timestamp()*1000)
            try:
                response=await client.get(f"{BINANCE_BASE_URL}/api/v3/depth",
                    params={"symbol":symbol,"limit":100},timeout=8)
                response.raise_for_status()
                payload=response.json()
                bids=payload.get("bids",[]); asks=payload.get("asks",[])
                bid_depth=sum(float(p)*float(q) for p,q in bids)
                ask_depth=sum(float(p)*float(q) for p,q in asks)
                conn=db()
                try:
                    conn.execute("""INSERT OR IGNORE INTO listing_depth_snapshots
                        (symbol,captured_at_ms,last_update_id,bids_json,asks_json,bid_quote_depth,ask_quote_depth)
                        VALUES(?,?,?,?,?,?,?)""",(symbol,captured,payload.get("lastUpdateId"),
                        json.dumps(bids,separators=(",",":")),json.dumps(asks,separators=(",",":")),
                        bid_depth,ask_depth))
                    samples+=1
                    conn.execute("UPDATE listing_depth_capture SET samples=?,last_error=NULL WHERE symbol=?",(samples,symbol))
                    conn.commit()
                finally:
                    conn.close()
            except Exception as exc:
                conn=db()
                try:
                    conn.execute("UPDATE listing_depth_capture SET last_error=? WHERE symbol=?",(str(exc)[:300],symbol))
                    conn.commit()
                finally:
                    conn.close()
                log.warning("Depth capture failed for %s: %s",symbol,exc)
            await asyncio.sleep(1)
    conn=db()
    try:
        conn.execute("UPDATE listing_depth_capture SET status='complete',finished_at_ms=?,samples=? WHERE symbol=?",
            (int(datetime.now(timezone.utc).timestamp()*1000),samples,symbol))
        conn.commit()
    finally:
        conn.close()
    log.info("ORDERBOOK_CAPTURE_COMPLETE %s samples=%d",symbol,samples)


async def monitor():
    await asyncio.sleep(2)
    async with httpx.AsyncClient(headers={"User-Agent": "BinanceListingMonitor/0.1"}) as client:
        while True:
            try:
                scan=await scan_once(client)
                for symbol in scan.get("new_symbols",[]):
                    if symbol not in _depth_tasks or _depth_tasks[symbol].done():
                        detected=int(datetime.now(timezone.utc).timestamp()*1000)
                        _depth_tasks[symbol]=asyncio.create_task(capture_listing_orderbook(symbol,detected))
                await collect_recent_listing_candles(client)
                await historical_listing_import_tick(client)
                await research_candle_import_tick(client)
                paper_tick()
                await market_scanner_tick()
                await market_signal_outcomes_tick()
            except Exception:
                log.exception("Monitoring cycle failed; will retry")
            await asyncio.sleep(POLL_SECONDS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(monitor())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="Binance Listing Monitor", version="0.4.0", lifespan=lifespan)
app.include_router(market_scanner_router)
app.include_router(strategy_research_router)


DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="theme-color" content="#0b1220">
<title>Binance Listing Trader | Dashboard</title>
<style>
:root{color-scheme:dark;--bg:#0b1220;--panel:#121c2d;--line:#24334a;--muted:#91a2bb;--text:#edf3fb;--green:#2dd4a7;--red:#fb7185;--blue:#7cb7ff}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 Inter,ui-sans-serif,system-ui,-apple-system,Segoe UI,sans-serif}
.wrap{max-width:1200px;margin:auto;padding:28px 22px 48px}.top{display:flex;justify-content:space-between;align-items:center;gap:16px;margin-bottom:24px;flex-wrap:wrap}
h1{font-size:24px;margin:0;letter-spacing:-.5px}.sub{color:var(--muted);margin-top:5px}.pill{border:1px solid var(--line);padding:7px 11px;border-radius:99px;color:var(--muted);font-size:12px}
.dot{display:inline-block;width:8px;height:8px;background:var(--green);border-radius:50%;margin-right:7px}
.grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:14px;margin-bottom:16px}
.card{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:18px;min-width:0}
.kicker{color:var(--muted);font-size:12px}.value{font-size:28px;font-weight:700;margin-top:7px;letter-spacing:-.5px}.hint{color:var(--muted);font-size:12px;margin-top:4px}
.section{margin-top:16px}.section-head{display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:12px;flex-wrap:wrap}
h2{font-size:16px;margin:0}.tools{display:flex;gap:9px;align-items:center;flex-wrap:wrap}
input{background:#0b1423;color:var(--text);border:1px solid var(--line);border-radius:9px;padding:10px 12px;min-width:220px;outline:none}
input:focus{border-color:var(--blue)}button{background:#1b2a40;color:var(--text);border:1px solid var(--line);padding:9px 12px;border-radius:9px;cursor:pointer}.sort-btn{padding:5px 7px;font-size:11px;text-transform:uppercase;letter-spacing:.04em;background:transparent;color:var(--muted);border-color:transparent}.sort-btn:hover,.sort-btn.active{color:var(--blue);border-color:var(--line);background:#17263a}
.table-wrap{overflow:auto}table{width:100%;border-collapse:collapse;min-width:620px}#researchTable{min-width:1450px}th,td{text-align:left;padding:12px 10px;border-bottom:1px solid var(--line);white-space:nowrap}
th{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.06em;font-weight:600}td{font-size:13px}
.mono{font-variant-numeric:tabular-nums;font-family:ui-monospace,SFMono-Regular,monospace}.status{color:var(--green)}.empty{color:var(--muted);padding:22px;text-align:center}
.footer{color:var(--muted);font-size:11px;margin-top:20px}.notice{border:1px solid #594b2b;background:#241f13;color:#e8d39a;padding:12px 14px;border-radius:10px;margin:16px 0;font-size:12px}
@media(max-width:850px){.grid{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:480px){.wrap{padding:20px 14px}.grid{gap:9px}.card{padding:14px}.value{font-size:23px}h1{font-size:20px}}
</style>
</head>
<body><main class="wrap">
<header class="top"><div><h1>Binance Listing Trader</h1><div class="sub">Spot USDT market monitor · Live dashboard</div></div><div class="pill"><span class="dot"></span><span id="systemStatus">Connecting…</span></div></header>
<div class="grid">
 <section class="card"><div class="kicker">Tracked Spot USDT pairs</div><div class="value" id="tracked">—</div><div class="hint">Currently active markets in the database</div></section>
 <section class="card"><div class="kicker">Last successful scan</div><div class="value" id="lastScan" style="font-size:18px">—</div><div class="hint">UTC time</div></section>
 <section class="card"><div class="kicker">Scan interval</div><div class="value" id="interval">—</div><div class="hint">Automatic polling</div></section>
 <section class="card"><div class="kicker">Newly observed markets</div><div class="value" id="eventCount">0</div><div class="hint">Since monitoring baseline was created</div></section>
 <section class="card"><div class="kicker">Stored 1-minute candles</div><div class="value" id="candleCount">—</div><div class="hint">Persisted in the database</div></section>
 <section class="card"><div class="kicker">Markets with candle data</div><div class="value" id="marketsWithCandles">—</div><div class="hint">Newly observed markets</div></section>
 <section class="card"><div class="kicker">Latest candle (UTC)</div><div class="value" id="latestCandle" style="font-size:18px">—</div><div class="hint">Most recent stored candle</div></section>
</div>
<section class="card section"><h2>Paper trading · Virtual USDT</h2><div id="paperSummary" class="hint">Loading…</div><div class="table-wrap"><table><thead><tr><th>Symbol</th><th>Status</th><th>Entry</th><th>Exit</th><th>Net P&amp;L</th></tr></thead><tbody id="paperRows"></tbody></table></div></section>
<section class="card section"><div class="section-head"><h2>New listing research · First 24 hours</h2><span class="pill">Historical study · Paper only</span></div><div id="researchSummary" class="hint">Loading historical research…</div><div class="hint">Results are ordered by official listing start time, newest first. Only verified full 24-hour datasets are displayed.</div><div class="table-wrap"><table id="researchTable"><thead><tr><th>Symbol</th><th>Theoretical peak %</th><th>Peak minute</th><th>Peak close %</th><th>Sustained 1m %</th><th>Sustained 3m %</th><th>Sustained 5m %</th><th>Peak-to-trough %</th><th>24h return %</th><th>Peak to 24h close %</th><th>5m return %</th><th>15m return %</th><th>30m return %</th><th>1h return %</th><th>4h return %</th><th>24h quote volume</th><th>24h trades</th></tr></thead><tbody id="researchRows"><tr><td colspan="13" class="empty">Collecting historical candles…</td></tr></tbody></table></div><div class="hint">Theoretical peak uses the highest intraminute price in OHLC candles. Sustained gain uses consecutive minute closes, not executable fills. Executable gain requires historical trade/order-book data and is not inferred from candles. Metrics are descriptive, not a live signal.</div></section>
<div class="notice">Paper simulation only. This dashboard does not place real trades and does not connect to your Binance account. “First observed” is when this monitor detected a market, not necessarily Binance’s official announcement time.</div>
<section class="card section"><div class="section-head"><h2>Newly observed markets</h2><span class="pill">Latest 20 events</span></div><div class="table-wrap"><table><thead><tr><th>Symbol</th><th>Base asset</th><th>First observed (UTC)</th></tr></thead><tbody id="events"><tr><td colspan="3" class="empty">Loading…</td></tr></tbody></table></div></section>
<section class="card section"><div class="section-head"><h2>Tracked markets</h2><div class="tools"><input id="search" type="search" placeholder="Search symbol or asset…"><span class="pill" id="shown">0 shown</span></div></div><div class="table-wrap"><table><thead><tr><th>Symbol</th><th>Base asset</th><th>Quote</th><th>Status</th><th>First observed (UTC)</th><th>Last seen (UTC)</th></tr></thead><tbody id="markets"><tr><td colspan="6" class="empty">Loading…</td></tr></tbody></table></div></section>
<div class="footer">Data source: Binance public market-data API · Dashboard refreshes every 30 seconds · No API keys required</div>
</main>
<script>
let allMarkets=[];let researchResults=[];
function fmt(v){if(!v)return "—";const d=new Date(v);return Number.isNaN(d.getTime())?v:d.toISOString().replace("T"," ").slice(0,19)}
function fmtPct(x){return x==null?"—":(x>=0?"+":"")+Number(x).toFixed(2)+"%"}
function esc(v){return String(v??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]))}
function renderMarkets(){const q=document.getElementById("search").value.trim().toLowerCase();const rows=allMarkets.filter(x=>(x.symbol+" "+x.base_asset+" "+x.quote_asset).toLowerCase().includes(q));document.getElementById("shown").textContent=rows.length+" shown";document.getElementById("markets").innerHTML=rows.length?rows.map(x=>"<tr><td class='mono'><b>"+esc(x.symbol)+"</b></td><td>"+esc(x.base_asset)+"</td><td>"+esc(x.quote_asset)+"</td><td class='status'>"+esc(x.status)+"</td><td class='mono'>"+fmt(x.first_seen)+"</td><td class='mono'>"+fmt(x.last_seen)+"</td></tr>").join(""):"<tr><td colspan='6' class='empty'>No matching markets</td></tr>"}
async function refresh(){try{const [h,s]=await Promise.all([fetch("/health",{cache:"no-store"}),fetch("/symbols?limit=500",{cache:"no-store"})]);if(!h.ok||!s.ok)throw new Error("API unavailable");const health=await h.json(),data=await s.json();document.getElementById("systemStatus").textContent="Monitor online";document.getElementById("tracked").textContent=health.tracked_symbols.toLocaleString();document.getElementById("lastScan").textContent=fmt(health.last_successful_scan);document.getElementById("interval").textContent=health.poll_seconds+" sec";document.getElementById("eventCount").textContent=(health.newly_observed_total??0).toLocaleString();document.getElementById("candleCount").textContent=(health.stored_candles??0).toLocaleString();document.getElementById("marketsWithCandles").textContent=(health.markets_with_candles??0).toLocaleString();document.getElementById("latestCandle").textContent=health.latest_candle_open_time?fmt(new Date(health.latest_candle_open_time).toISOString()):"—";allMarkets=data.symbols||[];renderMarkets();const ev=health.recent_new_symbols||[];document.getElementById("events").innerHTML=ev.length?ev.map(x=>"<tr><td class='mono'><b>"+esc(x.symbol)+"</b></td><td>"+esc(x.base_asset)+"</td><td class='mono'>"+fmt(x.first_seen)+"</td></tr>").join(""):"<tr><td colspan='3' class='empty'>No newly observed markets yet. The monitor is building its baseline and watching for additions.</td></tr>"}catch(e){document.getElementById("systemStatus").textContent="Connection issue";}}
document.getElementById("search").addEventListener("input",renderMarkets);function renderResearchRows(){const rows=researchResults;const pct=k=>fmtPct(k);const num=(v,d=0)=>v==null?"—":Number(v).toLocaleString(undefined,{maximumFractionDigits:d});document.getElementById("researchRows").innerHTML=rows.length?rows.map(x=>"<tr><td class='mono'><b>"+esc(x.symbol)+"</b></td><td class='mono'>"+pct(x.peak_gain_pct)+"</td><td class='mono'>"+num(x.minutes_to_peak)+"</td><td class='mono'>"+pct(x.peak_close_gain_pct)+"</td><td class='mono'>"+pct(x.sustained_1m_gain_pct)+"</td><td class='mono'>"+pct(x.sustained_3m_gain_pct)+"</td><td class='mono'>"+pct(x.sustained_5m_gain_pct)+"</td><td class='mono'>"+pct(x.peak_to_trough_pct)+"</td><td class='mono'>"+pct(x.return_24h_pct)+"</td><td class='mono'>"+pct(x.peak_to_24h_close_pct)+"</td><td class='mono'>"+pct(x.return_5m_pct)+"</td><td class='mono'>"+pct(x.return_15m_pct)+"</td><td class='mono'>"+pct(x.return_30m_pct)+"</td><td class='mono'>"+pct(x.return_1h_pct)+"</td><td class='mono'>"+pct(x.return_4h_pct)+"</td><td class='mono'>"+num(x.quote_volume_24h,2)+"</td><td class='mono'>"+num(x.trades_24h)+"</td></tr>").join(""):"<tr><td colspan='17' class='empty'>Waiting for verified complete 24-hour datasets</td></tr>"} async function paperRefresh(){try{const p=await (await fetch("/paper")).json();document.getElementById("paperSummary").textContent="Cash: $"+p.cash.toFixed(2)+" | Equity: $"+p.equity.toFixed(2)+" | Realized: $"+p.pnl.toFixed(2)+" | Unrealized: $"+p.unrealized_pnl.toFixed(2)+" | Max drawdown: "+p.max_drawdown_pct.toFixed(2)+"% | Closed: "+p.closed+" | Win rate: "+p.win_rate.toFixed(1)+"%";document.getElementById("paperRows").innerHTML=p.trades.map(t=>"<tr><td>"+esc(t.symbol)+"</td><td>"+esc(t.status)+"</td><td>"+t.entry.toFixed(6)+"</td><td>"+(t.exit??0).toFixed(6)+"</td><td>"+(t.pnl??0).toFixed(2)+"</td></tr>").join("")||"<tr><td colspan='5'>Waiting for signals</td></tr>";}catch(e){document.getElementById("paperSummary").textContent="Paper data unavailable";}}async function researchRefresh(){try{const [s,m]=await Promise.all([fetch("/research/listings/candle-status",{cache:"no-store"}),fetch("/research/listings/metrics",{cache:"no-store"})]);if(!s.ok||!m.ok)throw new Error("Research API unavailable");const st=await s.json(),mt=await m.json();const done=(st.jobs_by_status||[]).find(x=>x.status==="complete")?.jobs||0;const pending=(st.jobs_by_status||[]).find(x=>x.status==="pending")?.jobs||0;const unavailable=(st.jobs_by_status||[]).find(x=>x.status==="unavailable")?.jobs||0;document.getElementById("researchSummary").textContent="Completed first-day datasets: "+done+" | Pending: "+pending+" | Unavailable: "+unavailable+" | Stored 1m candles: "+(st.total_candles||0).toLocaleString()+" | Median peak gain: "+fmtPct(mt.median_peak_gain_pct)+" | Median time-to-peak: "+(mt.median_minutes_to_peak==null?"—":Math.round(mt.median_minutes_to_peak)+" min")+" | Median peak-to-trough: "+fmtPct(mt.median_peak_to_trough_pct)+" | Current metric sample: "+mt.sample_size+" listings"+(mt.sample_size<30?" · preliminary sample — not a strategy conclusion":"");researchResults=mt.results||[];renderResearchRows()}catch(e){document.getElementById("researchSummary").textContent="Historical research data is temporarily unavailable";}}refresh();paperRefresh();researchRefresh();setInterval(refresh,30000);setInterval(paperRefresh,30000);setInterval(researchRefresh,30000);
</script></body></html>"""


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return DASHBOARD_HTML


@app.get("/health")
async def health():
    conn = db()
    try:
        count = conn.execute("SELECT COUNT(*) FROM symbols").fetchone()[0]
        state = dict(conn.execute("SELECT key, value FROM scan_state").fetchall())
        total_events = conn.execute("SELECT COUNT(*) FROM listing_events").fetchone()[0]
        candle_stats = conn.execute(
            "SELECT COUNT(*), COUNT(DISTINCT symbol), MAX(open_time) FROM market_candles"
        ).fetchone()
        recent = conn.execute(
            "SELECT symbol, base_asset, first_seen FROM listing_events ORDER BY id DESC LIMIT 20"
        ).fetchall()
    finally:
        conn.close()
    return {
        "status": "ok",
        "tracked_symbols": count,
        "poll_seconds": POLL_SECONDS,
        "last_successful_scan": state.get("last_successful_scan"),
        "last_scan_count": int(state["last_scan_count"]) if state.get("last_scan_count") else None,
        "newly_observed_total": total_events,
        "stored_candles": candle_stats[0],
        "markets_with_candles": candle_stats[1],
        "latest_candle_open_time": candle_stats[2],
        "recent_new_symbols": [
            {"symbol": r[0], "base_asset": r[1], "first_seen": r[2]} for r in recent
        ],
    }


@app.get("/events")
async def list_events(limit: int = 100):
    limit = min(max(limit, 1), 500)
    conn = db()
    try:
        rows = conn.execute(
            """SELECT e.symbol, e.base_asset, e.quote_asset, e.first_seen,
                      COUNT(c.open_time), MAX(c.open_time)
               FROM listing_events e LEFT JOIN market_candles c ON c.symbol=e.symbol
               GROUP BY e.id ORDER BY e.id DESC LIMIT ?""", (limit,)
        ).fetchall()
    finally:
        conn.close()
    return {"count": len(rows), "events": [
        {"symbol": r[0], "base_asset": r[1], "quote_asset": r[2], "first_seen": r[3],
         "candles_1m": r[4], "latest_candle_open_time": r[5]} for r in rows
    ]}



@app.get("/diagnostics/storage")
async def diagnose_storage():
    """Verify SQLite write, commit, close, reopen, read, and cleanup on the mounted database."""
    marker = f"storage-check-{datetime.now(timezone.utc).isoformat()}"
    conn = db()
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS storage_diagnostics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                marker TEXT NOT NULL,
                checked_at TEXT NOT NULL
            )
        """)
        conn.execute(
            "INSERT INTO storage_diagnostics(marker, checked_at) VALUES(?, ?)",
            (marker, datetime.now(timezone.utc).isoformat()),
        )
        conn.commit()
    finally:
        conn.close()

    reopened = db()
    try:
        row = reopened.execute(
            "SELECT marker, checked_at FROM storage_diagnostics WHERE marker=?",
            (marker,),
        ).fetchone()
        if row is None:
            return {"status": "failed", "write_committed": True, "read_after_reopen": False}
        reopened.execute("DELETE FROM storage_diagnostics WHERE marker=?", (marker,))
        reopened.commit()
        remaining = reopened.execute(
            "SELECT COUNT(*) FROM storage_diagnostics WHERE marker=?", (marker,)
        ).fetchone()[0]
        return {
            "status": "ok" if remaining == 0 else "failed",
            "database_path": DB_PATH,
            "write_committed": True,
            "read_after_reopen": True,
            "cleanup_successful": remaining == 0,
            "checked_at": row[1],
        }
    finally:
        reopened.close()


@app.get("/diagnostics/candle-storage")
async def diagnose_candle_storage():
    """Verify the market_candles table can commit, reopen, read, and clean up a test row."""
    test_symbol = "__DIAGNOSTIC_TEST_ONLY__"
    test_open_time = int(datetime.now(timezone.utc).timestamp() * 1000)
    test_row = (
        test_symbol, test_open_time, 1.0, 1.0, 1.0, 1.0, 0.0,
        test_open_time + 59999, 0.0, 0,
    )
    conn = db()
    try:
        conn.execute(
            """INSERT INTO market_candles
            (symbol, open_time, open, high, low, close, volume, close_time, quote_volume, trade_count)
            VALUES(?,?,?,?,?,?,?,?,?,?)""",
            test_row,
        )
        conn.commit()
    finally:
        conn.close()

    reopened = db()
    try:
        row = reopened.execute(
            "SELECT symbol, open_time FROM market_candles WHERE symbol=? AND open_time=?",
            (test_symbol, test_open_time),
        ).fetchone()
        read_ok = row == (test_symbol, test_open_time)
        reopened.execute(
            "DELETE FROM market_candles WHERE symbol=? AND open_time=?",
            (test_symbol, test_open_time),
        )
        reopened.commit()
        remaining = reopened.execute(
            "SELECT COUNT(*) FROM market_candles WHERE symbol=? AND open_time=?",
            (test_symbol, test_open_time),
        ).fetchone()[0]
        cleanup_ok = remaining == 0
        return {
            "status": "ok" if read_ok and cleanup_ok else "failed",
            "table": "market_candles",
            "write_committed": True,
            "read_after_reopen": read_ok,
            "cleanup_successful": cleanup_ok,
            "test_row_remaining": remaining,
        }
    finally:
        reopened.close()


@app.get("/diagnostics/candle-pagination")
async def diagnose_candle_pagination():
    """Exercise two real Binance kline pages in an isolated table, then remove every test row."""
    run_id = f"pagination-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S%f')}"
    symbol = "BTCUSDT"
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    start_ms = now_ms - (1500 * 60 * 1000)
    page_summaries = []
    saved_total = 0
    read_total = 0
    cleanup_ok = False

    conn = db()
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS candle_pagination_diagnostics (
                run_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                open_time INTEGER NOT NULL,
                close_time INTEGER NOT NULL,
                close REAL NOT NULL,
                PRIMARY KEY(run_id, symbol, open_time)
            )
        """)
        conn.commit()

        async with httpx.AsyncClient(headers={"User-Agent": "BinanceListingMonitor/0.1"}) as client:
            cursor = start_ms
            for page_number in range(1, 3):
                response = await client.get(
                    f"{BINANCE_BASE_URL}/api/v3/klines",
                    params={"symbol": symbol, "interval": "1m", "startTime": cursor, "limit": 1000},
                    timeout=20,
                )
                response.raise_for_status()
                rows = response.json()
                if not rows:
                    page_summaries.append({"page": page_number, "received": 0, "stored": 0})
                    break

                current_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
                closed_rows = [row for row in rows if int(row[6]) < current_ms]
                for row in closed_rows:
                    conn.execute("""
                        INSERT INTO candle_pagination_diagnostics
                        (run_id, symbol, open_time, close_time, close)
                        VALUES(?,?,?,?,?)
                        ON CONFLICT(run_id, symbol, open_time) DO UPDATE SET
                            close_time=excluded.close_time, close=excluded.close
                    """, (run_id, symbol, int(row[0]), int(row[6]), float(row[4])))
                conn.commit()
                saved_total += len(closed_rows)
                page_summaries.append({
                    "page": page_number,
                    "received": len(rows),
                    "stored": len(closed_rows),
                    "first_open_time": int(rows[0][0]),
                    "last_open_time": int(rows[-1][0]),
                })

                next_cursor = int(rows[-1][0]) + 60000
                if next_cursor <= cursor or len(rows) < 1000:
                    break
                cursor = next_cursor

        # Re-run the same page data through the upsert key check: no duplicate rows may appear.
        before = conn.execute(
            "SELECT COUNT(*) FROM candle_pagination_diagnostics WHERE run_id=?", (run_id,)
        ).fetchone()[0]
        conn.commit()
        conn.close()

        reopened = db()
        try:
            read_total = reopened.execute(
                "SELECT COUNT(*) FROM candle_pagination_diagnostics WHERE run_id=?", (run_id,)
            ).fetchone()[0]
            ordered = reopened.execute(
                "SELECT open_time FROM candle_pagination_diagnostics WHERE run_id=? ORDER BY open_time",
                (run_id,),
            ).fetchall()
            strictly_increasing = all(
                ordered[i][0] < ordered[i + 1][0] for i in range(len(ordered) - 1)
            )
            reopened.execute(
                "DELETE FROM candle_pagination_diagnostics WHERE run_id=?", (run_id,)
            )
            reopened.commit()
            remaining = reopened.execute(
                "SELECT COUNT(*) FROM candle_pagination_diagnostics WHERE run_id=?", (run_id,)
            ).fetchone()[0]
            cleanup_ok = remaining == 0
        finally:
            reopened.close()

        two_pages = len(page_summaries) >= 2 and page_summaries[0]["received"] == 1000
        success = two_pages and saved_total > 1000 and read_total == before and strictly_increasing and cleanup_ok
        return {
            "status": "ok" if success else "incomplete",
            "test": "real_binance_two_page_klines",
            "symbol": symbol,
            "pages": page_summaries,
            "saved_closed_candles": saved_total,
            "read_after_reopen": read_total,
            "timestamps_strictly_increasing": strictly_increasing,
            "cleanup_successful": cleanup_ok,
            "test_rows_remaining": remaining,
        }
    except Exception as exc:
        try:
            conn.execute(
                "DELETE FROM candle_pagination_diagnostics WHERE run_id=?", (run_id,)
            )
            conn.commit()
        except Exception:
            pass
        return {"status": "failed", "stage": "pagination_test", "error": str(exc)}
    finally:
        try:
            conn.close()
        except Exception:
            pass


@app.get("/diagnostics/candle-pipeline")
async def diagnose_candle_pipeline():
    """Fetch a real Binance candle, persist it in an isolated temporary table, verify, and clean up."""
    async with httpx.AsyncClient(headers={"User-Agent": "BinanceListingMonitor/0.1"}) as client:
        response = await client.get(
            f"{BINANCE_BASE_URL}/api/v3/klines",
            params={"symbol": "BTCUSDT", "interval": "1m", "limit": 1},
            timeout=15,
        )
        response.raise_for_status()
        rows = response.json()
    if not rows:
        return {"status": "failed", "stage": "binance_fetch", "reason": "No candle returned"}

    row = rows[0]
    values = (
        "BTCUSDT", int(row[0]), float(row[1]), float(row[2]), float(row[3]),
        float(row[4]), float(row[5]), int(row[6]), float(row[7]), int(row[8]),
    )
    conn = db()
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS candle_pipeline_diagnostics (
                symbol TEXT NOT NULL, open_time INTEGER NOT NULL,
                open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
                close REAL NOT NULL, volume REAL NOT NULL, close_time INTEGER NOT NULL,
                quote_volume REAL NOT NULL, trade_count INTEGER NOT NULL,
                PRIMARY KEY(symbol, open_time)
            )
        """)
        conn.execute("""
            INSERT OR REPLACE INTO candle_pipeline_diagnostics
            (symbol, open_time, open, high, low, close, volume, close_time, quote_volume, trade_count)
            VALUES(?,?,?,?,?,?,?,?,?,?)
        """, values)
        conn.commit()
    finally:
        conn.close()

    reopened = db()
    try:
        saved = reopened.execute(
            "SELECT symbol, open_time, close, trade_count FROM candle_pipeline_diagnostics WHERE symbol=? AND open_time=?",
            ("BTCUSDT", int(row[0])),
        ).fetchone()
        read_ok = saved is not None and saved[0] == "BTCUSDT" and saved[1] == int(row[0])
        reopened.execute(
            "DELETE FROM candle_pipeline_diagnostics WHERE symbol=? AND open_time=?",
            ("BTCUSDT", int(row[0])),
        )
        reopened.commit()
        remaining = reopened.execute(
            "SELECT COUNT(*) FROM candle_pipeline_diagnostics WHERE symbol=? AND open_time=?",
            ("BTCUSDT", int(row[0])),
        ).fetchone()[0]
        cleanup_ok = remaining == 0
        return {
            "status": "ok" if read_ok and cleanup_ok else "failed",
            "source": "Binance public klines",
            "symbol": "BTCUSDT",
            "interval": "1m",
            "binance_http_status": response.status_code,
            "candle_received": True,
            "database_write_committed": True,
            "read_after_reopen": read_ok,
            "cleanup_successful": cleanup_ok,
            "test_rows_remaining": remaining,
        }
    finally:
        reopened.close()


@app.get("/diagnostics/klines")
async def diagnose_klines():
    """Check Binance public klines access without changing the production database."""
    async with httpx.AsyncClient(headers={"User-Agent": "BinanceListingMonitor/0.1"}) as client:
        try:
            response = await client.get(
                f"{BINANCE_BASE_URL}/api/v3/klines",
                params={"symbol": "BTCUSDT", "interval": "1m", "limit": 1},
                timeout=15,
            )
            response.raise_for_status()
            rows = response.json()
            return {
                "status": "ok",
                "http_status": response.status_code,
                "symbol": "BTCUSDT",
                "interval": "1m",
                "candles_received": len(rows),
                "sample_open_time": rows[0][0] if rows else None,
                "database_modified": False,
            }
        except httpx.HTTPStatusError as exc:
            return {
                "status": "failed",
                "http_status": exc.response.status_code,
                "error": "Binance rejected the public klines request",
                "database_modified": False,
            }
        except (httpx.HTTPError, ValueError) as exc:
            return {
                "status": "failed",
                "error": str(exc),
                "database_modified": False,
            }

@app.get("/candles/{symbol}")
async def list_candles(symbol: str, limit: int = 1500):
    symbol = symbol.upper()
    limit = min(max(limit, 1), 2000)
    conn = db()
    try:
        rows = conn.execute(
            """SELECT open_time, open, high, low, close, volume, close_time,
                      quote_volume, trade_count
               FROM market_candles WHERE symbol=? ORDER BY open_time DESC LIMIT ?""",
            (symbol, limit)
        ).fetchall()
    finally:
        conn.close()
    rows.reverse()
    return {"symbol": symbol, "interval": "1m", "count": len(rows), "candles": [
        {"open_time": r[0], "open": r[1], "high": r[2], "low": r[3], "close": r[4],
         "volume": r[5], "close_time": r[6], "quote_volume": r[7], "trade_count": r[8]}
        for r in rows
    ]}


@app.get("/symbols")
async def list_symbols(limit: int = 100):
    limit = min(max(limit, 1), 500)
    conn = db()
    try:
        rows = conn.execute(
            "SELECT symbol, base_asset, quote_asset, status, first_seen, last_seen "
            "FROM symbols ORDER BY first_seen DESC LIMIT ?", (limit,)
        ).fetchall()
    finally:
        conn.close()
    return {"count": len(rows), "symbols": [
        {"symbol": r[0], "base_asset": r[1], "quote_asset": r[2], "status": r[3],
         "first_seen": r[4], "last_seen": r[5]} for r in rows
    ]}

# Paper-only simulator. No exchange account or order endpoints.
def paper_init(c):
    c.execute("CREATE TABLE IF NOT EXISTS paper_state (id INTEGER PRIMARY KEY, cash REAL NOT NULL)")
    c.execute("CREATE TABLE IF NOT EXISTS paper_equity (id INTEGER PRIMARY KEY AUTOINCREMENT, checked_at INTEGER NOT NULL, equity REAL NOT NULL)")
    c.execute("INSERT OR IGNORE INTO paper_state VALUES (1,1000)")
    c.execute("CREATE TABLE IF NOT EXISTS paper_cursor (symbol TEXT PRIMARY KEY, t INTEGER NOT NULL)")
    c.execute("""CREATE TABLE IF NOT EXISTS paper_trades (
      id INTEGER PRIMARY KEY, symbol TEXT NOT NULL, status TEXT NOT NULL,
      entry REAL NOT NULL, qty REAL NOT NULL, exit REAL, pnl REAL,
      opened INTEGER NOT NULL, closed INTEGER)""")

def paper_tick(test_conn=None):
    c=test_conn if test_conn is not None else db()
    try:
        paper_init(c)
        cash=c.execute("SELECT cash FROM paper_state WHERE id=1").fetchone()[0]
        now=int(datetime.now(timezone.utc).timestamp()*1000)
        symbols=c.execute("SELECT DISTINCT symbol FROM listing_events").fetchall()
        for (sym,) in symbols:
            last=c.execute("SELECT t FROM paper_cursor WHERE symbol=?",(sym,)).fetchone()
            latest=c.execute("SELECT MAX(open_time) FROM market_candles WHERE symbol=? AND close_time<?",(sym,now)).fetchone()[0]
            if latest is None: continue
            if last is None:
                c.execute("INSERT INTO paper_cursor VALUES (?,?)",(sym,latest))
                continue
            rows=c.execute("SELECT open_time,open,high,low,close,volume FROM market_candles WHERE symbol=? AND open_time>? AND close_time<? ORDER BY open_time",(sym,last[0],now)).fetchall()
            for t,o,h,l,cl,v in rows:
                pos=c.execute("SELECT id,entry,qty FROM paper_trades WHERE symbol=? AND status='OPEN' LIMIT 1",(sym,)).fetchone()
                if pos:
                    ident,entry,qty=pos
                    stop=entry*.96; target=entry*1.08
                    if l<=stop or h>=target:
                        raw=min(o,stop) if l<=stop else max(o,target)
                        exit=raw*.999
                        proceeds=qty*exit*.999
                        pnl=proceeds-qty*entry*1.001
                        cash+=proceeds
                        c.execute("UPDATE paper_trades SET status='CLOSED',exit=?,pnl=?,closed=? WHERE id=?",(exit,pnl,t,ident))
                else:
                    # Signal from prior closed candle; fill at this candle's open.
                    hist=c.execute("SELECT open_time,high,close,volume FROM market_candles WHERE symbol=? AND open_time<? ORDER BY open_time DESC LIMIT 21",(sym,t)).fetchall()
                    if len(hist)==21 and hist[0][0]==t-60000 and hist[0][2]>max(x[1] for x in hist[1:6]) and hist[0][3]>sum(x[3] for x in hist[1:])/20:
                        exposure=c.execute("SELECT COALESCE(SUM(entry*qty*1.001),0) FROM paper_trades WHERE status='OPEN'").fetchone()[0]
                        spend=min(cash,(cash+exposure)*.1)
                        if spend>0 and o>0:
                            entry=o*1.001; qty=spend/(entry*1.001)
                            c.execute("INSERT INTO paper_trades(symbol,status,entry,qty,opened) VALUES (?,'OPEN',?,?,?)",(sym,entry,qty,t))
                            cash-=spend
                            stop=entry*.96; target=entry*1.08
                            if l<=stop or h>=target:
                                raw=min(o,stop) if l<=stop else max(o,target)
                                exit=raw*.999
                                proceeds=qty*exit*.999
                                pnl=proceeds-qty*entry*1.001
                                cash+=proceeds
                                c.execute("UPDATE paper_trades SET status='CLOSED',exit=?,pnl=?,closed=? WHERE id=last_insert_rowid()",(exit,pnl,t))
                c.execute("UPDATE paper_cursor SET t=? WHERE symbol=?",(t,sym))
        c.execute("UPDATE paper_state SET cash=? WHERE id=1",(cash,))
        open_positions=c.execute("SELECT symbol,qty,entry FROM paper_trades WHERE status='OPEN'").fetchall()
        market_value=0.0
        for sym,qty,entry in open_positions:
            quote=c.execute("SELECT close FROM market_candles WHERE symbol=? ORDER BY open_time DESC LIMIT 1",(sym,)).fetchone()
            market_value += qty*(quote[0] if quote else entry)*.999*.999
        c.execute("INSERT INTO paper_equity(checked_at,equity) VALUES(?,?)",(now,cash+market_value))
        c.commit()
    finally:
        if test_conn is None: c.close()

@app.get("/paper")
async def paper_report():
    c=db()
    try:
        paper_init(c)
        cash=c.execute("SELECT cash FROM paper_state WHERE id=1").fetchone()[0]
        n,w,pnl=c.execute("SELECT COUNT(*),COALESCE(SUM(CASE WHEN pnl>0 THEN 1 ELSE 0 END),0),COALESCE(SUM(pnl),0) FROM paper_trades WHERE status='CLOSED'").fetchone()
        open_rows=c.execute("SELECT symbol,entry,qty,opened FROM paper_trades WHERE status='OPEN' ORDER BY id DESC").fetchall()
        open_positions=[]
        unrealized=0.0
        market_value=0.0
        for sym,entry,qty,opened in open_rows:
            quote=c.execute("SELECT close FROM market_candles WHERE symbol=? ORDER BY open_time DESC LIMIT 1",(sym,)).fetchone()
            mark=quote[0] if quote else entry
            liquidation=qty*mark*.999*.999
            upnl=liquidation-qty*entry*1.001
            unrealized+=upnl
            market_value+=liquidation
            open_positions.append({"symbol":sym,"entry":entry,"mark":mark,"qty":qty,"unrealized_pnl":upnl,"opened":opened})
        equity=cash+market_value
        history=[1000.0]+[r[0] for r in c.execute("SELECT equity FROM paper_equity ORDER BY id").fetchall()]+[equity]
        running_peak=history[0]
        max_dd=0.0
        for value in history:
            running_peak=max(running_peak,value)
            if running_peak>0: max_dd=max(max_dd,(running_peak-value)/running_peak*100)
        rows=c.execute("SELECT symbol,status,entry,exit,pnl FROM paper_trades ORDER BY id DESC LIMIT 100").fetchall()
        return {"cash":cash,"equity":equity,"market_value":market_value,"unrealized_pnl":unrealized,"max_drawdown_pct":max_dd,"closed":n,"win_rate":100*w/n if n else 0,"pnl":pnl,"open_positions":open_positions,"trades":[dict(zip(("symbol","status","entry","exit","pnl"),r)) for r in rows]}
    finally: c.close()

@app.get("/diagnostics/paper")
async def diagnose_paper():
    import sqlite3
    c=sqlite3.connect(":memory:")
    try:
        c.execute("CREATE TABLE listing_events(symbol TEXT)")
        c.execute("CREATE TABLE market_candles(symbol TEXT, open_time INTEGER, open REAL, high REAL, low REAL, close REAL, volume REAL, close_time INTEGER)")
        c.execute("INSERT INTO listing_events VALUES ('TEST')")
        paper_init(c)
        base=1600000000000
        for i in range(21):
            c.execute("INSERT INTO market_candles VALUES (?,?,?,?,?,?,?,?)",('TEST',base+i*60000,100,101,99,102 if i==20 else 100,30 if i==20 else 10,base+i*60000+59999))
        c.execute("INSERT INTO paper_cursor VALUES (?,?)",('TEST',base+20*60000))
        c.execute("INSERT INTO market_candles VALUES (?,?,?,?,?,?,?,?)",('TEST',base+21*60000,102,104,101,103,20,base+21*60000+59999))
        c.commit()
        paper_tick(c)
        opened=c.execute("SELECT COUNT(*) FROM paper_trades WHERE status='OPEN'").fetchone()[0]
        c.execute("INSERT INTO market_candles VALUES (?,?,?,?,?,?,?,?)",('TEST',base+22*60000,103,112,102,110,20,base+22*60000+59999))
        c.commit()
        paper_tick(c)
        row=c.execute("SELECT status,pnl FROM paper_trades").fetchone()
        cash=c.execute("SELECT cash FROM paper_state WHERE id=1").fetchone()[0]
        ok=opened==1 and row is not None and row[0]=='CLOSED' and row[1]>0 and abs(cash-1000-row[1])<0.00001
        return {"status":"ok" if ok else "failed","opened":opened,"trade":row,"cash":cash,"isolated":True}
    finally: c.close()


@app.get("/diagnostics/listing-announcements")
async def diagnose_listing_announcements(page_no: int = 1, page_size: int = 100):
    """Inspect a paginated slice of Binance's public Spot listing-announcement archive."""
    list_url = "https://www.binance.com/bapi/composite/v1/public/cms/article/list/query"
    detail_url = "https://www.binance.com/bapi/composite/v1/public/cms/article/detail/query"
    headers = {"User-Agent": "Mozilla/5.0 BinanceListingResearch/1.0", "clienttype": "web"}
    page_no = min(max(page_no, 1), 100)
    page_size = min(max(page_size, 1), 20)
    async with httpx.AsyncClient(headers=headers, timeout=25) as client:
        try:
            response = await client.get(
                list_url,
                params={"type": 1, "catalogId": 48, "pageNo": page_no, "pageSize": page_size},
            )
            response.raise_for_status()
            payload = response.json()
            catalogs = payload.get("data", {}).get("catalogs", [])
            catalog = next((x for x in catalogs if x.get("catalogId") == 48), {})
            articles = catalog.get("articles", [])
            candidates = [
                a for a in articles
                if "will list" in a.get("title", "").lower()
                and "futures" not in a.get("title", "").lower()
                and "bstocks" not in a.get("title", "").lower()
            ]
            detail = None
            if candidates:
                article = candidates[0]
                detail_response = await client.get(
                    detail_url, params={"articleCode": article.get("code")}
                )
                detail_response.raise_for_status()
                detail_data = detail_response.json().get("data", {})
                body = detail_data.get("body", "") if isinstance(detail_data, dict) else ""
                detail = {
                    "article_title": article.get("title"),
                    "article_code": article.get("code"),
                    "release_date_ms": article.get("releaseDate"),
                    "detail_keys": list(detail_data.keys()) if isinstance(detail_data, dict) else [],
                    "body_preview": str(body)[:6000],
                    "pairs": detail_data.get("pairs") if isinstance(detail_data, dict) else None,
                }
            return {
                "status": "ok",
                "source": "Binance official public announcement CMS",
                "catalog_id": 48,
                "page_no": page_no,
                "page_size": page_size,
                "catalog_total": catalog.get("total"),
                "articles_received": len(articles),
                "candidate_count": len(candidates),
                "candidate_new_coin_announcements": [
                    {"title": a.get("title"), "code": a.get("code"), "release_date_ms": a.get("releaseDate")}
                    for a in candidates
                ],
                "detail": detail,
            }
        except Exception as exc:
            log.exception("Binance listing announcement diagnostic failed")
            return {"status": "failed", "error": str(exc)}


# Historical Binance listing research importer. Kept separate from live paper-trading tables.
def research_init(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS research_announcements (
      article_code TEXT PRIMARY KEY, title TEXT NOT NULL, release_date_ms INTEGER,
      pairs_json TEXT, body_text TEXT, classification TEXT NOT NULL,
      imported_at TEXT NOT NULL, page_no INTEGER NOT NULL
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS research_import_state (
      key TEXT PRIMARY KEY, value TEXT NOT NULL
    )""")
    columns={r[1] for r in conn.execute("PRAGMA table_info(research_announcements)").fetchall()}
    if "asset_hint" not in columns:
        conn.execute("ALTER TABLE research_announcements ADD COLUMN asset_hint TEXT")
    import re
    for code,title,hint in conn.execute("SELECT article_code,title,asset_hint FROM research_announcements WHERE asset_hint IS NULL").fetchall():
        m=re.search(r"\(([^()]{2,20})\)",title)
        if not m: m=re.search(r"will list\s+([A-Z0-9]{2,20})",title,re.I)
        if m: conn.execute("UPDATE research_announcements SET asset_hint=? WHERE article_code=?",(m.group(1).strip().upper(),code))
    conn.execute("INSERT OR IGNORE INTO research_import_state(key,value) VALUES('next_page','1')")
    conn.commit()


def _flatten_rich_text(value):
    parts = []
    def walk(x):
        if isinstance(x, str):
            s=x.strip()
            if s: parts.append(s)
        elif isinstance(x, dict):
            for k,v in x.items():
                if k.lower() in ('text','content','children','value','paragraph','title'):
                    walk(v)
                elif isinstance(v,(dict,list)):
                    walk(v)
        elif isinstance(x,list):
            for item in x: walk(item)
    try:
        walk(json.loads(value) if isinstance(value,str) and value.lstrip().startswith(('{','[')) else value)
    except Exception:
        if isinstance(value,str): parts.append(value)
    # preserve order while removing adjacent duplicates
    out=[]
    for p in parts:
        if not out or out[-1] != p: out.append(p)
    return "\\n".join(out)


async def historical_listing_import_tick(client):
    conn=db()
    try:
        research_init(conn)
        qualified=conn.execute("SELECT COUNT(*) FROM research_announcements").fetchone()[0]
        if qualified >= 300:
            return {"done":True,"saved":qualified}
        page=int(conn.execute("SELECT value FROM research_import_state WHERE key='next_page'").fetchone()[0])
    finally:
        conn.close()

    list_url="https://www.binance.com/bapi/composite/v1/public/cms/article/list/query"
    detail_url="https://www.binance.com/bapi/composite/v1/public/cms/article/detail/query"
    headers={"User-Agent":"Mozilla/5.0 BinanceListingResearch/1.0","clienttype":"web","lang":"en","Referer":"https://www.binance.com/"}
    processed_pages=0
    saved_now=0
    async with httpx.AsyncClient(headers=headers,timeout=25) as research_client:
        # Bounded batches: ten archive pages per monitor cycle, with sequential detail requests.
        for page_no in range(page,min(page+10,117)):
            try:
                resp=await research_client.get(list_url,params={"type":1,"catalogId":48,"pageNo":page_no,"pageSize":20})
                resp.raise_for_status()
                payload=resp.json()
                catalogs=payload.get("data",{}).get("catalogs",[])
                catalog=next((x for x in catalogs if x.get("catalogId")==48),{})
                articles=catalog.get("articles",[])
                if not articles:
                    conn=db()
                    try:
                        research_init(conn)
                        conn.execute("UPDATE research_import_state SET value=? WHERE key='next_page'",(str(page_no+1),))
                        conn.commit()
                    finally: conn.close()
                    processed_pages+=1
                    continue
                for article in articles:
                    title=article.get("title","")
                    low=title.lower()
                    if "will list" not in low or any(x in low for x in ("futures","bstocks","margin")):
                        continue
                    code=article.get("code")
                    if not code: continue
                    check=db()
                    try:
                        research_init(check)
                        exists=check.execute("SELECT 1 FROM research_announcements WHERE article_code=?",(code,)).fetchone()
                    finally: check.close()
                    if exists: continue
                    try:
                        dr=await research_client.get(detail_url,params={"articleCode":code})
                        dr.raise_for_status()
                        detail=dr.json().get("data",{})
                        body=_flatten_rich_text(detail.get("body","")) if isinstance(detail,dict) else ""
                        pairs=detail.get("pairs") if isinstance(detail,dict) else None
                        # Do not silently equate a new pair with a newly listed asset.
                        import re
                        match=re.search(r"\(([^()]{2,20})\)",title)
                        asset_hint=match.group(1).strip() if match else None
                        if not asset_hint:
                            after=re.search(r"will list\s+([A-Z0-9]{2,20})",title,re.I)
                            asset_hint=after.group(1).upper() if after else None
                        classification="needs_asset_and_time_validation"
                        if asset_hint and asset_hint.endswith("USD"):
                            classification="possible_stablecoin_or_usd_product_exclude_pending"
                        elif not asset_hint:
                            classification="needs_manual_asset_identification"
                        conn=db()
                        try:
                            research_init(conn)
                            conn.execute("""INSERT OR IGNORE INTO research_announcements
                              (article_code,title,release_date_ms,pairs_json,body_text,classification,imported_at,page_no,asset_hint)
                              VALUES(?,?,?,?,?,?,?,?,?)""",
                              (code,title,article.get("releaseDate"),json.dumps(pairs,ensure_ascii=False),body,classification,datetime.now(timezone.utc).isoformat(),page_no,asset_hint))
                            conn.commit()
                            saved_now+=1
                        finally: conn.close()
                        await asyncio.sleep(0.15)
                    except Exception:
                        log.exception("Historical listing detail import failed for article %s",code)
                conn=db()
                try:
                    research_init(conn)
                    conn.execute("UPDATE research_import_state SET value=? WHERE key='next_page'",(str(page_no+1),))
                    conn.commit()
                finally: conn.close()
                processed_pages+=1
                await asyncio.sleep(0.2)
            except Exception:
                log.exception("Historical listing archive page %s failed",page_no)
                break
    conn=db()
    try:
        research_init(conn)
        total=conn.execute("SELECT COUNT(*) FROM research_announcements").fetchone()[0]
        next_page=int(conn.execute("SELECT value FROM research_import_state WHERE key='next_page'").fetchone()[0])
        return {"done":total>=300 or next_page>116,"saved_total":total,"saved_this_cycle":saved_now,"pages_this_cycle":processed_pages,"next_page":next_page}
    finally: conn.close()


async def research_candle_import_tick(client):
    import re
    conn=db()
    try:
        research_init(conn)
        conn.execute("""CREATE TABLE IF NOT EXISTS research_listing_jobs (
          article_code TEXT PRIMARY KEY, symbol TEXT NOT NULL, start_time_ms INTEGER NOT NULL,
          status TEXT NOT NULL, candle_count INTEGER NOT NULL DEFAULT 0,
          error TEXT, updated_at TEXT NOT NULL
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS research_market_candles (
          article_code TEXT NOT NULL, symbol TEXT NOT NULL, open_time INTEGER NOT NULL,
          open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
          volume REAL NOT NULL, close_time INTEGER NOT NULL, quote_volume REAL NOT NULL,
          trade_count INTEGER NOT NULL, PRIMARY KEY(article_code, open_time)
        )""")
        # Re-open previously "complete" samples that did not actually contain 1,440
        # consecutive candles so the importer can fill the missing minute data.
        conn.execute("""UPDATE research_listing_jobs SET status='partial'
          WHERE status='complete' AND (
            candle_count!=1440 OR
            (SELECT MIN(open_time) FROM research_market_candles WHERE article_code=research_listing_jobs.article_code)!=start_time_ms OR
            (SELECT MAX(open_time) FROM research_market_candles WHERE article_code=research_listing_jobs.article_code)!=start_time_ms+1439*60000
          )""")
        rows=conn.execute("""SELECT article_code,title,asset_hint,body_text FROM research_announcements
                             ORDER BY release_date_ms DESC""").fetchall()
        for code,title,asset,body in rows:
            if not asset or asset.upper().endswith("USD") or asset.upper() in {"USDC","USDT","BUSD","FDUSD","TUSD","USDP","DAI","USDE","USD1","USDS","EURI","KGST","RLUSD","BFUSD","USTC","AEUR","EURC","EUR","USDD","PYUSD","USDG","EURT"}:
                continue
            clean=re.sub(r"\s+"," ",(body or "").replace("\\n"," "))
            tm=re.search(r"(20\d{2}-\d{2}-\d{2})\s+(\d{2}:\d{2})(?::\d{2})?\s*\(UTC\)",clean,re.I)
            if not tm:
                continue
            try:
                start_ms=int(datetime.strptime(tm.group(1)+" "+tm.group(2),"%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp()*1000)
            except ValueError:
                continue
            pairs=set(re.findall(r"\b([A-Z0-9]{2,20})/(USDT|USDC|BTC|BNB|FDUSD|TRY)\b",clean))
            if (asset.upper(),"USDT") not in pairs:
                continue
            symbol=asset.upper()+"USDT"
            conn.execute("""INSERT OR IGNORE INTO research_listing_jobs
                (article_code,symbol,start_time_ms,status,candle_count,error,updated_at)
                VALUES(?,?,?,'pending',0,NULL,?)""",
                (code,symbol,start_ms,datetime.now(timezone.utc).isoformat()))
        conn.commit()
        jobs=conn.execute("""SELECT article_code,symbol,start_time_ms FROM research_listing_jobs
                             WHERE status IN ('pending','partial') ORDER BY start_time_ms DESC LIMIT 10""").fetchall()
    finally:
        conn.close()

    for code,symbol,start_ms in jobs:
        cursor=start_ms
        end_ms=start_ms+24*60*60*1000
        fetched=0
        error=None
        try:
            while cursor<end_ms:
                response=await client.get(f"{BINANCE_BASE_URL}/api/v3/klines",
                    params={"symbol":symbol,"interval":"1m","startTime":cursor,
                            "endTime":end_ms-1,"limit":1000},timeout=25)
                response.raise_for_status()
                data=response.json()
                if not data:
                    break
                conn=db()
                try:
                    for row in data:
                        ot=int(row[0])
                        if ot<start_ms or ot>=end_ms:
                            continue
                        conn.execute("""INSERT OR IGNORE INTO research_market_candles
                          (article_code,symbol,open_time,open,high,low,close,volume,close_time,quote_volume,trade_count)
                          VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                          (code,symbol,ot,float(row[1]),float(row[2]),float(row[3]),float(row[4]),
                           float(row[5]),int(row[6]),float(row[7]),int(row[8])))
                    conn.commit()
                finally:
                    conn.close()
                fetched+=len(data)
                nxt=int(data[-1][0])+60000
                if nxt<=cursor or len(data)<1000:
                    break
                cursor=nxt
            conn=db()
            try:
                count=conn.execute("SELECT COUNT(*) FROM research_market_candles WHERE article_code=?",(code,)).fetchone()[0]
                status="complete" if count==1440 and conn.execute("SELECT MIN(open_time)=? AND MAX(open_time)=? FROM research_market_candles WHERE article_code=?",(start_ms,start_ms+1439*60000,code)).fetchone()[0] else ("partial" if count>0 else "unavailable")
                reason=None if count else "Binance returned no historical 1m candles for this symbol/window"
                conn.execute("""UPDATE research_listing_jobs SET status=?,candle_count=?,error=?,updated_at=?
                                WHERE article_code=?""",
                             (status,count,reason,datetime.now(timezone.utc).isoformat(),code))
                conn.commit()
            finally:
                conn.close()
            log.info("Historical listing candles %s: %s rows=%s",symbol,status,count)
        except httpx.HTTPStatusError as exc:
            error=f"Binance HTTP {exc.response.status_code}"
            conn=db()
            try:
                conn.execute("""UPDATE research_listing_jobs SET status='unavailable',error=?,updated_at=?
                                WHERE article_code=?""",(error,datetime.now(timezone.utc).isoformat(),code))
                conn.commit()
            finally:
                conn.close()
            log.warning("Historical research candles unavailable for %s: %s",symbol,error)
        except Exception as exc:
            log.exception("Historical research candle import failed for %s",symbol)
            conn=db()
            try:
                conn.execute("""UPDATE research_listing_jobs SET error=?,updated_at=? WHERE article_code=?""",
                             (str(exc)[:300],datetime.now(timezone.utc).isoformat(),code))
                conn.commit()
            finally:
                conn.close()
        await asyncio.sleep(0.15)


@app.get("/research/listings/metrics")
async def historical_listing_metrics():
    import statistics, math
    conn=db()
    try:
        jobs=conn.execute("""SELECT article_code,symbol,start_time_ms,candle_count
                             FROM research_listing_jobs WHERE status IN ('complete','partial')
                             ORDER BY start_time_ms DESC""").fetchall()
        results=[]
        quality={"jobs_checked":len(jobs),"valid_full_24h":0,"excluded_incomplete":0,
                 "excluded_timestamp_gaps":0,"invalid_ohlc":0}
        for code,symbol,start_ms,count in jobs:
            rows=conn.execute("""SELECT open_time,open,high,low,close,volume,quote_volume,trade_count
                                 FROM research_market_candles WHERE article_code=? ORDER BY open_time""",(code,)).fetchall()
            if len(rows)!=1440:
                quality["excluded_incomplete"]+=1
                continue
            times=[int(x[0]) for x in rows]
            if times[0]!=int(start_ms) or times[-1]!=int(start_ms)+1439*60000 or any(times[i]-times[i-1]!=60000 for i in range(1,1440)):
                quality["excluded_timestamp_gaps"]+=1
                continue
            opens=[float(x[1]) for x in rows]; highs=[float(x[2]) for x in rows]
            lows=[float(x[3]) for x in rows]; closes=[float(x[4]) for x in rows]
            volumes=[float(x[5]) for x in rows]; quote_volumes=[float(x[6]) for x in rows]
            trade_counts=[int(x[7]) for x in rows]
            if any(not math.isfinite(v) or v<=0 for arr in (opens,highs,lows,closes) for v in arr):
                quality["invalid_ohlc"]+=1
                continue
            if any(highs[i]<max(opens[i],closes[i],lows[i]) or lows[i]>min(opens[i],closes[i],highs[i]) for i in range(1440)):
                quality["invalid_ohlc"]+=1
                continue
            if any(not math.isfinite(v) or v<0 for arr in (volumes,quote_volumes) for v in arr) or any(v<0 for v in trade_counts):
                quality["invalid_ohlc"]+=1
                continue
            first=opens[0]
            peak_i=max(range(1440),key=lambda i:highs[i])
            peak=highs[peak_i]
            trough=min(lows[peak_i+1:]) if peak_i<1439 else None
            def sustained_gain(window):
                best=min(closes[:window])
                for i in range(1,1440-window+1):
                    candidate=min(closes[i:i+window])
                    if candidate>best: best=candidate
                return (best/first-1)*100
            peak_close=max(closes)
            quote_volume=sum(quote_volumes); trades=sum(trade_counts)
            def ret_at(minutes): return (closes[minutes-1]/first-1)*100
            results.append({"symbol":symbol,"listing_start_ms":int(start_ms),"candles":1440,
                "first_open":first,"peak_high":peak,"peak_gain_pct":(peak/first-1)*100,
                "minutes_to_peak":peak_i+1,"peak_close_gain_pct":(peak_close/first-1)*100,
                "sustained_1m_gain_pct":sustained_gain(1),
                "sustained_3m_gain_pct":sustained_gain(3),
                "sustained_5m_gain_pct":sustained_gain(5),
                "lowest_low_after_peak":trough,
                "peak_to_trough_pct":(trough/peak-1)*100 if trough is not None else None,
                "peak_to_24h_close_pct":(closes[-1]/peak-1)*100,
                "first_minute_close_return_pct":(closes[0]/first-1)*100,
                "return_5m_pct":ret_at(5),"return_15m_pct":ret_at(15),
                "return_30m_pct":ret_at(30),"return_1h_pct":ret_at(60),
                "return_4h_pct":ret_at(240),"return_24h_pct":(closes[-1]/first-1)*100,
                "quote_volume_24h":quote_volume,"trades_24h":trades,
                "executable_gain_status":"requires_trade_level_data"})
        quality["valid_full_24h"]=len(results)
        def med(key):
            vals=[x[key] for x in results if x.get(key) is not None]
            return statistics.median(vals) if vals else None
        return {"status":"ok","sample_size":len(results),"quality":quality,
            "median_peak_gain_pct":med("peak_gain_pct"),
            "median_sustained_1m_gain_pct":med("sustained_1m_gain_pct"),
            "median_sustained_3m_gain_pct":med("sustained_3m_gain_pct"),
            "median_sustained_5m_gain_pct":med("sustained_5m_gain_pct"),
            "median_minutes_to_peak":med("minutes_to_peak"),
            "median_peak_to_trough_pct":med("peak_to_trough_pct"),
            "median_peak_to_24h_close_pct":med("peak_to_24h_close_pct"),
            "results":results[:100]}
    finally:
        conn.close()


@app.get("/research/listings/detail")
async def historical_listing_detail(symbol: str = "APTUSDT", minutes: int = 15):
    import math
    symbol=symbol.upper().strip()
    minutes=min(max(minutes,1),60)
    conn=db()
    try:
        job=conn.execute("""SELECT article_code,symbol,start_time_ms,status,candle_count,error
                            FROM research_listing_jobs WHERE symbol=? ORDER BY start_time_ms DESC LIMIT 1""",
                         (symbol,)).fetchone()
        if not job:
            return {"status":"not_found","symbol":symbol}
        code,sym,start_ms,job_status,count,error=job
        rows=conn.execute("""SELECT open_time,open,high,low,close,volume,quote_volume,trade_count
                             FROM research_market_candles WHERE article_code=? ORDER BY open_time LIMIT 1440""",
                          (code,)).fetchall()
        bars=[{"minute":i+1,"open_time_ms":int(r[0]),"open":float(r[1]),"high":float(r[2]),
               "low":float(r[3]),"close":float(r[4]),"base_volume":float(r[5]),
               "quote_volume":float(r[6]),"trades":int(r[7])} for i,r in enumerate(rows)]
        peak=max(bars,key=lambda x:x["high"]) if bars else None
        first=bars[0] if bars else None
        first_window=bars[:minutes]
        def gain(v):
            return (v/first["open"]-1)*100 if first and first["open"] else None
        return {"status":"ok","symbol":sym,"article_code":code,"listing_start_ms":int(start_ms),
            "job_status":job_status,"stored_candles":count,"rows_returned":len(bars),"job_error":error,
            "integrity":{"exact_1440":len(bars)==1440,
                "starts_at_listing_open":bool(bars and bars[0]["open_time_ms"]==int(start_ms)),
                "one_minute_contiguous":all(bars[i]["open_time_ms"]-bars[i-1]["open_time_ms"]==60000 for i in range(1,len(bars))),
                "finite_positive_ohlc":all(all(math.isfinite(b[k]) and b[k]>0 for k in ("open","high","low","close")) for b in bars)},
            "first_minute":first,"peak_candle":peak,
            "peak_gain_pct":gain(peak["high"]) if peak else None,
            "peak_close_gain_pct":gain(max((b["close"] for b in bars),default=0)) if bars else None,
            "first_minutes":first_window}
    finally:
        conn.close()


@app.get("/research/listings/trade-audit")
async def historical_listing_trade_audit(symbol: str = "APTUSDT", minutes: int = 1):
    # Fetch Binance aggregate trades for a bounded opening window. This verifies
    # whether the candle high came from actual executions and measures quantity
    # traded near that high; it does not imply that a large order could fill there.
    import math
    symbol=symbol.upper().strip()
    minutes=min(max(minutes,1),10)
    conn=db()
    try:
        job=conn.execute("""SELECT j.symbol,j.start_time_ms,c.open
                            FROM research_listing_jobs j
                            LEFT JOIN research_market_candles c ON c.article_code=j.article_code AND c.open_time=j.start_time_ms
                            WHERE j.symbol=? ORDER BY j.start_time_ms DESC LIMIT 1""",(symbol,)).fetchone()
    finally:
        conn.close()
    if not job:
        return {"status":"not_found","symbol":symbol}
    start_ms=int(job[1]); first_open=float(job[2]) if job[2] is not None else None; end_ms=start_ms+minutes*60000
    async with httpx.AsyncClient() as client:
        params={"symbol":symbol,"startTime":start_ms,"endTime":end_ms-1,"limit":1000}
        data=[]; pages=0; next_id=None
        while pages<50:
            if next_id is not None:
                params={"symbol":symbol,"fromId":next_id,"limit":1000}
            response=await client.get(f"{BINANCE_BASE_URL}/api/v3/aggTrades",params=params,timeout=25)
            response.raise_for_status()
            batch=response.json()
            pages+=1
            if not batch:
                break
            in_window=[x for x in batch if start_ms<=int(x["T"])<end_ms]
            data.extend(in_window)
            last_id=int(batch[-1]["a"])
            if int(batch[-1]["T"])>=end_ms-1 or len(batch)<1000:
                break
            next_id=last_id+1
            await asyncio.sleep(0.12)
    archive_used=False
    if not data:
        # Binance's live REST aggregate-trades endpoint may not expose very old
        # history. Fall back to the official daily public data archive.
        import csv, io, zipfile
        day=datetime.fromtimestamp(start_ms/1000,tz=timezone.utc).strftime("%Y-%m-%d")
        archive_url=f"https://data.binance.vision/data/spot/daily/aggTrades/{symbol}/{symbol}-aggTrades-{day}.zip"
        async with httpx.AsyncClient() as archive_client:
            archive_response=await archive_client.get(archive_url,timeout=100)
            if archive_response.status_code==200:
                with zipfile.ZipFile(io.BytesIO(archive_response.content)) as zf:
                    csv_name=next((n for n in zf.namelist() if n.lower().endswith(".csv")),None)
                    if csv_name:
                        with zf.open(csv_name) as raw:
                            reader=csv.reader(io.TextIOWrapper(raw,encoding="utf-8"))
                            for row in reader:
                                if len(row)<8 or not row[0].isdigit():
                                    continue
                                ts=int(row[5])
                                if ts>100_000_000_000_000:
                                    ts//=1000
                                if start_ms<=ts<end_ms:
                                    data.append({"a":int(row[0]),"p":row[1],"q":row[2],"T":ts,"m":row[6].strip().lower()=="true"})
                archive_used=True
    if not data:
        return {"status":"no_trade_data","symbol":symbol,"start_ms":start_ms,"end_ms":end_ms,
                "pages":pages,"archive_attempted":True}
    data.sort(key=lambda x:int(x["T"]))
    prices=[float(x["p"]) for x in data]
    peak=max(prices)
    peak_trades=[x for x in data if float(x["p"])==peak]
    first_trade=data[0]
    first_ts=int(first_trade["T"])
    opening_activity={}
    for seconds in (1,5,10,30,60):
        window=[x for x in data if int(x["T"])<first_ts+seconds*1000]
        q=sum(float(x["p"])*float(x["q"]) for x in window)
        qty=sum(float(x["q"]) for x in window)
        opening_activity[str(seconds)+"s"]={"trade_count":len(window),"quote_notional_usdt":q,
            "base_quantity":qty,"vwap":q/qty if qty else None,
            "buyer_taker_quote_usdt":sum(float(x["p"])*float(x["q"]) for x in window if not x.get("m",False)),
            "seller_taker_quote_usdt":sum(float(x["p"])*float(x["q"]) for x in window if x.get("m",False)),
            "last_trade_price":float(window[-1]["p"]) if window else None}
    near=[x for x in data if float(x["p"])>=peak*0.99]
    post_entry_trades=[x for x in data if int(x["T"])>=first_ts+1000]
    post_entry_peak=max((float(x["p"]) for x in post_entry_trades),default=None)
    post_entry_peak_trade=next((x for x in post_entry_trades if float(x["p"])==post_entry_peak),None)
    peak_qty=sum(float(x["q"]) for x in peak_trades)
    near_qty=sum(float(x["q"]) for x in near)
    near_quote=sum(float(x["p"])*float(x["q"]) for x in near)
    notionals=[float(x["p"])*float(x["q"]) for x in data]
    peak_close=max((float(x["p"]) for x in data),default=0)
    opening_vwap_1s=opening_activity.get("1s",{}).get("vwap")
    opening_vwap_5s=opening_activity.get("5s",{}).get("vwap")
    realistic_entry_metrics={}
    for label,entry,seconds in (("first_1s_vwap",opening_vwap_1s,1),("first_5s_vwap",opening_vwap_5s,5)):
        remaining=[x for x in data if int(x["T"])>=first_ts+seconds*1000]
        post_peak=max((float(x["p"]) for x in remaining),default=None)
        if entry and entry>0 and post_peak is not None:
            realistic_entry_metrics[label]={"entry_price_proxy":entry,
                "entry_window_seconds":seconds,"peak_price_after_entry_window":post_peak,
                "peak_gain_pct":(post_peak/entry-1)*100,
                "last_trade_gain_pct":(float(remaining[-1]["p"])/entry-1)*100 if remaining else None}
    target_turnover={}
    if first_open and first_open>0:
        for multiple in (2,4,5,10,20):
            target=first_open*multiple
            at_or_above=[x for x in data if float(x["p"])>=target]
            quote=sum(float(x["p"])*float(x["q"]) for x in at_or_above)
            buyer_taker_quote=sum(float(x["p"])*float(x["q"]) for x in at_or_above if not x.get("m",False))
            seller_taker_quote=sum(float(x["p"])*float(x["q"]) for x in at_or_above if x.get("m",False))
            target_turnover[str(multiple)+"x"]={"target_price":target,"aggregate_trade_count":len(at_or_above),
                "base_quantity":sum(float(x["q"]) for x in at_or_above),"quote_notional_usdt":quote,
                "buyer_taker_quote_usdt":buyer_taker_quote,"seller_taker_quote_usdt":seller_taker_quote,
                "coverage_of_100":quote/100,"coverage_of_500":quote/500,"coverage_of_1000":quote/1000}
    realistic_target_turnover={}
    if opening_vwap_1s and opening_vwap_1s>0:
        for multiple in (2,3,4,5,10,20):
            target=opening_vwap_1s*multiple
            at_or_above=[x for x in post_entry_trades if float(x["p"])>=target]
            quote=sum(float(x["p"])*float(x["q"]) for x in at_or_above)
            realistic_target_turnover[str(multiple)+"x"]={"target_price":target,
                "aggregate_trade_count":len(at_or_above),
                "quote_notional_usdt":quote,
                "buyer_taker_quote_usdt":sum(float(x["p"])*float(x["q"]) for x in at_or_above if not x.get("m",False)),
                "seller_taker_quote_usdt":sum(float(x["p"])*float(x["q"]) for x in at_or_above if x.get("m",False))}
    return {"status":"ok","symbol":symbol,"window_minutes":minutes,"first_candle_open":first_open,
        "start_ms":start_ms,"end_ms":end_ms,"aggregate_trades_returned":len(data),
        "first_executed_trade":{"timestamp_ms":first_ts,"price":float(first_trade["p"]),
            "quantity":float(first_trade["q"]),"quote_notional_usdt":float(first_trade["p"])*float(first_trade["q"])},
        "opening_activity_from_first_print":opening_activity,
        "realistic_entry_metrics":realistic_entry_metrics,
        "peak_price_in_window":peak,"peak_price_after_first_second":post_entry_peak,
        "seconds_to_peak_after_entry_window":((int(post_entry_peak_trade["T"])-first_ts)/1000 if post_entry_peak_trade else None),
        "peak_gain_from_first_candle_open_pct":(peak/first_open-1)*100 if first_open else None,
        "target_turnover_at_or_above_price":target_turnover,
        "realistic_entry_target_turnover":realistic_target_turnover,"pages_fetched":pages,"official_daily_archive_used":archive_used,
        "archive_scan_complete":archive_used,
        "last_trade_timestamp_ms":max(int(x["T"]) for x in data),
        "trade_price_high":peak,"peak_trade_count":len(peak_trades),
        "base_quantity_at_peak":peak_qty,"quote_notional_at_peak":peak*peak_qty,
        "trades_within_1pct_of_peak":len(near),"base_quantity_within_1pct":near_qty,
        "quote_notional_within_1pct":near_quote,
        "max_single_trade_quote_notional":max(notionals),
        "warning":"Executed trade tape confirms prints, not available order-book depth or guaranteed fill size."}


@app.get("/research/listings/execution-feasibility")
async def historical_listing_execution_feasibility(limit: int = 20, minutes: int = 10, offset: int = 0):
    limit=min(max(limit,1),30)
    offset=max(0,offset)
    minutes=min(max(minutes,1),10)
    study=await historical_first10_study(minute=0)
    candidates=[]
    for coin in study.get("per_coin") or []:
        h=coin.get("horizons",{}).get(str(minutes),{})
        candidates.append({"symbol":coin["symbol"],"first_open":coin["first_open"],
            "peak_gain_pct":h.get("peak_gain_pct",0),"peak_minute":h.get("peak_minute")})
    candidates.sort(key=lambda x:x["peak_gain_pct"],reverse=True)
    selected=candidates[offset:offset+limit]
    semaphore=asyncio.Semaphore(2)
    async def audit_one(item):
        async with semaphore:
            try:
                audit=await historical_listing_trade_audit(item["symbol"],minutes)
                return {**item,"trade_audit":audit}
            except Exception as exc:
                return {**item,"trade_audit":{"status":"error","message":str(exc)[:240]}}
    audited=await asyncio.gather(*(audit_one(x) for x in selected))
    summary={}
    for size in (100,500,1000):
        summary[str(size)]={}
        for multiple in ("4x","5x","10x","20x"):
            summary[str(size)][multiple]=sum(
                1 for item in audited
                if item.get("trade_audit",{}).get("realistic_entry_target_turnover",{}).get(multiple,{}).get("seller_taker_quote_usdt",0)>=size)
    realistic={}
    for threshold in (100,200,300,400,900,1900):
        realistic[str(threshold)]=sum(
            1 for item in audited if item.get("trade_audit",{}).get("realistic_entry_metrics",{}).get("first_1s_vwap",{}).get("peak_gain_pct",-999)>=threshold)
    entry_side={}
    for size in (100,500,1000):
        entry_side[str(size)]=sum(1 for item in audited
            if item.get("trade_audit",{}).get("opening_activity_from_first_print",{}).get("1s",{}).get("buyer_taker_quote_usdt",0)>=size)
    status_counts={}
    for item in audited:
        status=item.get("trade_audit",{}).get("status","missing")
        status_counts[status]=status_counts.get(status,0)+1
    return {"status":"ok","audited_cohort_size":study.get("sample_size"),
        "candidate_count":len(candidates),"offset":offset,"audited_count":len(audited),"window_minutes":minutes,
        "realistic_entry_gain_summary_pct":realistic,"entry_side_liquidity_proxy_coins_meeting_size":entry_side,
        "exit_side_liquidity_proxy_coins_meeting_size":summary,
        "trade_data_status_counts":status_counts,"results":audited,
        "methodology_warning":"Executed trade turnover at/above a target price is NOT proof that a simulated sell order of the same size would fill. AggTrades do not reveal historical order-book depth or queue position. This is a liquidity activity screen, not realized P&L."}


@app.get("/research/listings/execution-report", response_class=HTMLResponse)
async def historical_listing_execution_report(limit: int = 20, minutes: int = 10, offset: int = 0):
    data=await historical_listing_execution_feasibility(limit,minutes,offset)
    rows=[]
    for item in data.get("results",[]):
        audit=item.get("trade_audit",{})
        turnover=audit.get("realistic_entry_target_turnover",{})
        vals=[]
        for target in ("4x","5x","10x","20x"):
            amount=turnover.get(target,{}).get("seller_taker_quote_usdt")
            vals.append("{:,.0f} USDT".format(amount) if isinstance(amount,(int,float)) else "غير متاح")
        first=audit.get("first_executed_trade",{})
        opening=audit.get("opening_activity_from_first_print",{}).get("1s",{})
        entry=audit.get("realistic_entry_metrics",{}).get("first_1s_vwap",{})
        rows.append("<tr><td>{}</td><td>{:.1f}%</td><td>{}</td><td>{}</td><td>{:.6f}</td><td>{:.4f}</td><td>{:,.0f} USDT</td><td>{:.1f}%</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
            item["symbol"],item["peak_gain_pct"],item.get("peak_minute") or "—",
            audit.get("aggregate_trades_returned","—"),first.get("price",0),opening.get("vwap",0) or 0,
            opening.get("buyer_taker_quote_usdt",0),entry.get("peak_gain_pct",0) or 0,
            vals[0],vals[1],vals[2],vals[3]))
    html="""<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>اختبار قابلية تنفيذ الأرباح</title><style>body{font-family:Arial;background:#10151f;color:#edf2f7;padding:22px;margin:0}
    main{max-width:1250px;margin:auto}p{line-height:1.8;color:#c4cedb}.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px}
    .card{background:#1b2635;padding:16px;border-radius:12px}.n{font-size:26px;font-weight:bold}.wrap{overflow:auto;margin-top:18px}
    table{border-collapse:collapse;width:100%;min-width:1050px;background:#1b2635}th,td{padding:11px;border-bottom:1px solid #344154;text-align:right}
    th{background:#26364b}a{color:#8dc5ff}.warning{background:#352a1e;padding:14px;border-radius:10px}</style></head><body><main>
    <h1>هل يمكن تنفيذ الأرباح فعلياً؟</h1>
    <p>فحصنا أعلى العملات أداءً ضمن العينة المدققة، وجمعنا الصفقات المنفذة فعلياً في أول """+str(minutes)+""" دقائق. أضفنا سعر أول صفقة ومتوسط أول ثانية كي لا نعتمد على طبعة سعر صغيرة قد لا تسمح بشراء كمية مفيدة.</p>
    <div class="cards"><div class="card"><div>حجم العينة المدققة</div><div class="n">"""+str(data.get("audited_cohort_size",0))+"""</div></div>
    <div class="card"><div>عملات تم فحص تداولاتها</div><div class="n">"""+str(data.get("audited_count",0))+"""</div></div>
    <div class="card"><div>نافذة التداول</div><div class="n">"""+str(minutes)+""" دقائق</div></div></div>
    <div class="warning"><b>تنبيه أساسي:</b> «البيع المنفذ» هنا هو قيمة الصفقات التي كان فيها البائع هو الطرف المبادر عند السعر المستهدف أو أعلى؛ وهو مؤشر تاريخي على نشاط المشترين كطرف مقابل، وليس ضماناً لملء طلبك. سجل الصفقات لا يكشف عمق دفتر الأوامر أو ترتيب طلبك، لذلك لا نعتبره ربحاً مضموناً.</div>
    <div class="wrap"><table><thead><tr><th>العملة</th><th>أقصى ارتفاع نظري من أول سعر</th><th>دقيقة القمة</th><th>عدد الصفقات</th><th>أول صفقة (USDT)</th><th>متوسط أول ثانية</th><th>شراء منفذ أول ثانية</th><th>ارتفاع القمة من متوسط أول ثانية</th><th>بيع منفذ عند 4x+</th><th>بيع منفذ عند 5x+</th><th>بيع منفذ عند 10x+</th><th>بيع منفذ عند 20x+</th></tr></thead><tbody>"""+ "".join(rows)+"""</tbody></table></div>
    <p><a href="/research/listings/first10-report">دراسة أول 10 دقائق</a> · <a href="/research/listings/cohort-report">تدقيق العملات</a> · <a href="/">الداشبورد</a></p>
    </main></body></html>"""
    return HTMLResponse(html)


@app.get("/research/listings/first10-study")
async def historical_first10_study(minute: int = 0):
    import math, statistics
    cohort=await historical_listing_cohort_audit()
    eligible_codes={r["article_code"] for r in cohort.get("records",[]) if r.get("eligible_first10")}
    conn=db()
    try:
        jobs=conn.execute("""SELECT article_code,symbol,start_time_ms
                             FROM research_listing_jobs WHERE status='complete'
                             ORDER BY start_time_ms DESC""").fetchall()
        rows_out=[]; excluded={"not_in_verified_cohort":max(0,len(jobs)-len(eligible_codes)),"missing_or_incomplete":0,"bad_timestamps":0,"bad_ohlc":0}
        for code,symbol,start_ms in jobs:
            if code not in eligible_codes:
                continue
            bars=conn.execute("""SELECT open_time,open,high,low,close
                                 FROM research_market_candles WHERE article_code=?
                                 ORDER BY open_time LIMIT 10""",(code,)).fetchall()
            if len(bars)!=10:
                excluded["missing_or_incomplete"]+=1; continue
            times=[int(x[0]) for x in bars]
            if times[0]!=int(start_ms) or any(times[i]-times[i-1]!=60000 for i in range(1,10)):
                excluded["bad_timestamps"]+=1; continue
            vals=[[float(x[j]) for x in bars] for j in range(1,5)]
            opens,highs,lows,closes=vals
            if any(not math.isfinite(v) or v<=0 for arr in vals for v in arr) or any(highs[i]<max(opens[i],lows[i],closes[i]) or lows[i]>min(opens[i],highs[i],closes[i]) for i in range(10)):
                excluded["bad_ohlc"]+=1; continue
            base=opens[0]
            horizons={}
            for m in range(1,11):
                peak=max(highs[:m]); peak_close=max(closes[:m])
                horizons[str(m)]={"peak_gain_pct":(peak/base-1)*100,
                    "best_close_gain_pct":(peak_close/base-1)*100,
                    "end_close_gain_pct":(closes[m-1]/base-1)*100,
                    "peak_minute":highs[:m].index(peak)+1}
            rows_out.append({"symbol":symbol,"listing_start_ms":int(start_ms),"first_open":base,"horizons":horizons})
        thresholds=[("4x",300),("5x",400),("10x",900),("20x",1900)]
        summary={}
        for m in range(1,11):
            h=str(m); item={"minutes":m,"sample_size":len(rows_out)}
            for name,threshold in thresholds:
                item[name+"_peak_count"]=sum(r["horizons"][h]["peak_gain_pct"]>=threshold for r in rows_out)
                item[name+"_close_count"]=sum(r["horizons"][h]["best_close_gain_pct"]>=threshold for r in rows_out)
            item["any_100pct_peak_count"]=sum(r["horizons"][h]["peak_gain_pct"]>=100 for r in rows_out)
            summary[h]=item
        # A success in an earlier minute remains a success in later cumulative windows.
        return {"status":"ok","definition":"Buy at first 1m candle open; cumulative maximum high within first N minutes. Close-confirmed count uses the best minute close. Candle-based theoretical screen only; not executable fills.",
            "sample_size":len(rows_out),"excluded":excluded,"thresholds":{"4x":300,"5x":400,"10x":900,"20x":1900},
            "summary":summary.get(str(minute)) if 1<=minute<=10 else summary,"summary_by_minute":summary if minute==0 else None,"per_coin":rows_out if minute==0 else None}
    finally:
        conn.close()



@app.get("/research/listings/cohort-audit")
async def historical_listing_cohort_audit():
    """Audit whether every candle sample maps to a genuine new Spot USDT listing."""
    import re, math
    conn=db()
    try:
        research_init(conn)
        jobs=conn.execute("""SELECT article_code,symbol,start_time_ms,status,candle_count,error
                             FROM research_listing_jobs""").fetchall()
        job_map={r[0]:r for r in jobs}
        announcements=conn.execute("""SELECT article_code,title,release_date_ms,asset_hint,body_text,pairs_json,page_no
                                      FROM research_announcements ORDER BY release_date_ms DESC""").fetchall()
        records=[]
        for code,title,released,asset,body,pairs_json,page_no in announcements:
            clean=re.sub(r"\s+"," ",(body or "").replace("\\n"," ")).strip()
            tm=re.search(r"(20\d{2}-\d{2}-\d{2})\s+(\d{2}:\d{2})(?::\d{2})?\s*\(UTC\)",clean,re.I)
            start_ms=None
            if tm:
                try:
                    start_ms=int(datetime.strptime(tm.group(1)+" "+tm.group(2),"%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp()*1000)
                except ValueError:
                    pass
            asset=(asset or "").strip().upper() or None
            pairs=sorted(set(re.findall(r"\b([A-Z0-9]{2,20})/(USDT|USDC|BTC|BNB|FDUSD|TRY)\b",clean)))
            stable=bool(asset and (asset.endswith("USD") or asset in {"USDC","USDT","BUSD","FDUSD","TUSD","USDP","DAI","USDE","USD1","USDS","EURI","KGST","RLUSD","BFUSD","USTC","AEUR","EURC","EUR","USDD","PYUSD","USDG","EURT"}))
            title_ok=("will list" in (title or "").lower() and not any(x in (title or "").lower() for x in ("futures","margin","bstocks")))
            has_usdt=bool(asset and (asset,"USDT") in pairs)
            job=job_map.get(code)
            reasons=[]
            if not title_ok: reasons.append("العنوان لا يثبت إدراج Spot جديد")
            if not asset: reasons.append("رمز الأصل غير محدد")
            if stable: reasons.append("عملة مستقرة أو منتج مرتبط بالدولار")
            if not start_ms: reasons.append("وقت بدء التداول غير موجود أو غير قابل للقراءة")
            if not has_usdt: reasons.append("لا يوجد زوج USDT مطابق للأصل")
            if not job: reasons.append("لا توجد مهمة شموع مرتبطة بالإعلان")
            candle_integrity=False
            first10_valid=False
            if job:
                jcode,symbol,job_start,status,candle_count,error=job
                if start_ms and int(job_start)!=start_ms: reasons.append("وقت مهمة الشموع لا يطابق وقت الإعلان")
                if int(candle_count)==1440:
                    bars=conn.execute("""SELECT open_time,open,high,low,close FROM research_market_candles
                                         WHERE article_code=? ORDER BY open_time""",(code,)).fetchall()
                    candle_integrity=(len(bars)==1440 and int(bars[0][0])==int(job_start)
                        and int(bars[-1][0])==int(job_start)+1439*60000
                        and all(int(bars[i][0])-int(bars[i-1][0])==60000 for i in range(1,len(bars)))
                        and all(all(math.isfinite(float(v)) and float(v)>0 for v in row[1:5])
                                and float(row[2])>=max(float(row[1]),float(row[3]),float(row[4]))
                                and float(row[3])<=min(float(row[1]),float(row[2]),float(row[4])) for row in bars))
                    first10_valid=(candle_integrity and len(bars)>=10 and
                        all(int(bars[i][0])-int(bars[i-1][0])==60000 for i in range(1,10)))
                if not candle_integrity: reasons.append("بيانات الشموع غير مكتملة أو بها فجوات/قيم غير سليمة")
            eligible=bool(title_ok and asset and not stable and start_ms and has_usdt and job and
                          int(job[2])==start_ms and candle_integrity and first10_valid)
            if eligible: reasons=["مطابق لشروط عينة أول 10 دقائق"]
            records.append({"article_code":code,"title":title,"symbol":job[1] if job else (asset+"USDT" if asset else None),
                "asset":asset,"announcement_release_ms":released,"listing_start_ms":start_ms,
                "pairs":[a+"/"+b for a,b in pairs],"page":page_no,
                "job_status":job[3] if job else None,"candle_count":int(job[4]) if job else 0,
                "candle_integrity_24h":candle_integrity,"eligible_first10":eligible,
                "reason":"؛ ".join(reasons)})
        symbol_counts={}
        for r in records:
            if r["eligible_first10"] and r["symbol"]:
                symbol_counts[r["symbol"]]=symbol_counts.get(r["symbol"],0)+1
        for r in records:
            if r["eligible_first10"] and symbol_counts.get(r["symbol"],0)>1:
                r["eligible_first10"]=False
                r["reason"]="تكرار لنفس الرمز ضمن عينة الإعلانات؛ يحتاج مراجعة يدوية"
        eligible=[r for r in records if r["eligible_first10"]]
        return {"status":"ok","announcement_count":len(records),"job_count":len(jobs),
            "eligible_first10_count":len(eligible),"excluded_or_review_count":len(records)-len(eligible),
            "eligible_symbols":[r["symbol"] for r in eligible],
            "records":records}
    finally:
        conn.close()


@app.get("/research/listings/cohort-report", response_class=HTMLResponse)
async def historical_listing_cohort_report():
    data=await historical_listing_cohort_audit()
    records=data.get("records",[])
    rows=[]
    for r in records:
        state="مؤهل" if r["eligible_first10"] else "مستبعد / مراجعة"
        color="#b7f0c2" if r["eligible_first10"] else "#ffd1a8"
        rows.append("<tr><td>"+str(r.get("symbol") or "—")+"</td><td>"+state+"</td><td>"+
            str(r.get("job_status") or "—")+"</td><td>"+str(r.get("candle_count",0))+"</td><td>"+
            str(r.get("reason") or "—")+"</td><td>"+str(r.get("title") or "—")+"</td></tr>")
    html="""<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1"><title>تدقيق عينة العملات</title>
    <style>body{font-family:Arial,sans-serif;background:#10151f;color:#edf2f7;margin:0;padding:22px}
    main{max-width:1200px;margin:auto}h1{font-size:25px}p{line-height:1.8;color:#c4cedb}
    .cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px}
    .card{background:#1b2635;padding:16px;border-radius:12px}.n{font-size:28px;font-weight:bold}
    .muted{font-size:13px;color:#aab7c7}.tablewrap{overflow:auto;margin-top:18px}
    table{border-collapse:collapse;width:100%;min-width:950px;background:#1b2635}
    th,td{padding:11px;text-align:right;border-bottom:1px solid #344154;vertical-align:top}
    th{background:#26364b}a{color:#8dc5ff}</style></head><body><main>
    <h1>تدقيق عينة العملات قبل اعتماد الدراسة</h1>
    <p>هذا التدقيق يطابق كل إعلان من Binance مع رمز الأصل وزوج USDT ووقت بدء التداول وبيانات الشموع. لا يتم اعتماد العملة في دراسة أول 10 دقائق إلا بعد اجتياز الشروط كلها.</p>
    <div class="cards">
    <div class="card"><div class="muted">الإعلانات المحفوظة</div><div class="n">"""+str(data.get("announcement_count",0))+"""</div></div>
    <div class="card"><div class="muted">مهام الشموع</div><div class="n">"""+str(data.get("job_count",0))+"""</div></div>
    <div class="card"><div class="muted">عملات مؤهلة بعد التدقيق</div><div class="n">"""+str(data.get("eligible_first10_count",0))+"""</div></div>
    <div class="card"><div class="muted">مستبعدة أو تحتاج مراجعة</div><div class="n">"""+str(data.get("excluded_or_review_count",0))+"""</div></div></div>
    <p>«مؤهل» يعني أن الإعلان يطابق إدراج Spot جديداً، وله وقت تداول وزوج USDT مطابق، وأن 24 ساعة من الشموع مكتملة ومتتابعة وسليمة. الحالات الأخرى لا تدخل في الحساب النهائي قبل المراجعة.</p>
    <div class="tablewrap"><table><thead><tr><th>الرمز</th><th>الحالة</th><th>حالة البيانات</th><th>عدد الشموع</th><th>سبب القرار</th><th>إعلان Binance</th></tr></thead><tbody>"""+ "".join(rows)+"""</tbody></table></div>
    <p class="muted"><a href="/research/listings/first10-report">العودة إلى دراسة أول 10 دقائق</a> · <a href="/">الداشبورد</a></p>
    </main></body></html>"""
    return HTMLResponse(html)


@app.get("/research/listings/first10-report", response_class=HTMLResponse)
async def historical_first10_report():
    data=await historical_first10_study(minute=0)
    summary=data.get("summary_by_minute") or {}
    rows=[]
    for m in range(1,11):
        x=summary.get(str(m),{})
        rows.append("<tr><td>"+str(m)+"</td>"+ "".join(
            "<td>"+str(x.get(k+"_peak_count","—"))+"</td><td>"+str(x.get(k+"_close_count","—"))+"</td>"
            for k in ("4x","5x","10x","20x"))+"</tr>")
    body="".join(rows)
    html="""<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>دراسة أول 10 دقائق</title><style>
    body{font-family:Arial,sans-serif;background:#10151f;color:#edf2f7;margin:0;padding:22px}
    main{max-width:1100px;margin:auto}h1{font-size:26px}p{line-height:1.8;color:#c4cedb}
    .cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px}
    .card{background:#1b2635;padding:16px;border-radius:12px}.n{font-size:28px;font-weight:bold}
    .muted{font-size:13px;color:#aab7c7} .tablewrap{overflow:auto;margin-top:18px}
    table{border-collapse:collapse;width:100%;min-width:800px;background:#1b2635}
    th,td{padding:12px;text-align:center;border-bottom:1px solid #344154}
    th{background:#26364b} .note{background:#26364b;padding:14px;border-radius:10px;margin:18px 0}
    a{color:#8dc5ff}</style></head><body><main>
    <h1>دراسة أداء العملات في أول 10 دقائق</h1>
    <p>درسنا """+str(data.get("sample_size",0))+""" عملة لديها 10 شموع دقيقة متتالية من بداية التداول. الجدول يوضح كم عملة وصلت إلى كل هدف.</p>
    <div class="cards">
    <div class="card"><div class="muted">عدد العملات المدروسة</div><div class="n">"""+str(data.get("sample_size",0))+"""</div></div>
    <div class="card"><div class="muted">4 أضعاف أو أكثر خلال 10 دقائق</div><div class="n">"""+str(summary.get("10",{}).get("4x_peak_count","—"))+"""</div></div>
    <div class="card"><div class="muted">10 أضعاف أو أكثر</div><div class="n">"""+str(summary.get("10",{}).get("10x_peak_count","—"))+"""</div></div>
    <div class="card"><div class="muted">20 ضعفاً أو أكثر</div><div class="n">"""+str(summary.get("10",{}).get("20x_peak_count","—"))+"""</div></div></div>
    <div class="note"><b>كيف تقرأ الجدول؟</b><br>
    "لمست الهدف" تعني أن أعلى سعر داخل الشموع وصل إليه ولو للحظة. "أغلقت عند الهدف" تعني أن إغلاق شمعة دقيقة وصل إليه أو تجاوزه. الأرقام تراكمية: الدقيقة 5 تشمل الدقائق 1 إلى 5.<br>
    هذه نتائج نظرية من الشموع، وليست أرباحاً مضمونة أو إثباتاً أن أمر شراء أو بيع كان سينفذ فعلياً.</div>
    <div class="tablewrap"><table><thead><tr><th rowspan="2">حتى الدقيقة</th>
    <th colspan="2">4 أضعاف</th><th colspan="2">5 أضعاف</th><th colspan="2">10 أضعاف</th><th colspan="2">20 ضعفاً</th></tr>
    <tr><th>لمست</th><th>إغلاق</th><th>لمست</th><th>إغلاق</th><th>لمست</th><th>إغلاق</th><th>لمست</th><th>إغلاق</th></tr></thead><tbody>"""+body+"""</tbody></table></div>
    <p class="muted">المصدر: بيانات الشموع التاريخية المخزنة في نظام مراقبة الإدراجات. <a href="/">العودة إلى الداشبورد</a></p>
    </main></body></html>"""
    return HTMLResponse(html)


@app.get("/research/listings/candle-status")
async def historical_listing_candle_status():
    conn=db()
    try:
        research_init(conn)
        conn.execute("""CREATE TABLE IF NOT EXISTS research_listing_jobs (
          article_code TEXT PRIMARY KEY, symbol TEXT NOT NULL, start_time_ms INTEGER NOT NULL,
          status TEXT NOT NULL, candle_count INTEGER NOT NULL DEFAULT 0,
          error TEXT, updated_at TEXT NOT NULL
        )""")
        counts=conn.execute("SELECT status,COUNT(*),COALESCE(SUM(candle_count),0) FROM research_listing_jobs GROUP BY status").fetchall()
        total=conn.execute("SELECT COUNT(*),COUNT(DISTINCT article_code),MAX(open_time) FROM research_market_candles").fetchone() if conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='research_market_candles'").fetchone() else (0,0,None)
        recent=conn.execute("""SELECT symbol,start_time_ms,status,candle_count,error,updated_at
                               FROM research_listing_jobs ORDER BY start_time_ms DESC LIMIT 15""").fetchall()
        return {"status":"ok","jobs_by_status":[{"status":r[0],"jobs":r[1],"candles":r[2]} for r in counts],
                "total_candles":total[0],"listings_with_candles":total[1],"latest_candle_open_ms":total[2],
                "recent_jobs":[{"symbol":r[0],"listing_start_ms":r[1],"status":r[2],"candles":r[3],"error":r[4],"updated_at":r[5]} for r in recent]}
    finally:
        conn.close()


@app.get("/research/listings/inspect")
async def historical_listing_research_inspect(limit: int = 20):
    limit = min(max(limit, 1), 50)
    conn = db()
    try:
        research_init(conn)
        rows = conn.execute(
            """SELECT title, release_date_ms, classification, page_no, asset_hint,
                      substr(COALESCE(body_text,''),1,1800), pairs_json
               FROM research_announcements ORDER BY release_date_ms DESC LIMIT ?""",
            (limit,)
        ).fetchall()
        return {"status":"ok","count":len(rows),"items":[
            {"title":r[0],"release_date_ms":r[1],"classification":r[2],
             "page":r[3],"asset_hint":r[4],"body_preview":r[5],"pairs":r[6]}
            for r in rows
        ]}
    finally:
        conn.close()


@app.get("/research/listings/audit")
async def historical_listing_research_audit():
    import re
    conn = db()
    try:
        research_init(conn)
        rows = conn.execute(
            """SELECT title, release_date_ms, page_no, asset_hint, body_text, pairs_json
               FROM research_announcements ORDER BY release_date_ms DESC"""
        ).fetchall()
        audited=[]
        for title, released, page_no, asset, body, pairs in rows:
            body=body or ""
            # Binance CMS rich text is flattened with literal backslash-n separators.
            clean=body.replace("\\n", " ")
            clean=re.sub(r"\s+", " ", clean)
            tm=re.search(r"(20\d{2}-\d{2}-\d{2})\s+(\d{2}:\d{2})(?::\d{2})?\s*\(UTC\)",clean,re.I)
            start_ms=None
            if tm:
                try:
                    start_ms=int(datetime.strptime(tm.group(1)+" "+tm.group(2),"%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp()*1000)
                except ValueError:
                    pass
            pair_list=sorted(set(re.findall(r"\b([A-Z0-9]{2,20})/(USDT|USDC|BTC|BNB|FDUSD|TRY)\b",clean)))
            stable=bool(asset and (asset.upper().endswith("USD") or asset.upper() in {"USDC","USDT","BUSD","FDUSD","TUSD","USDP","DAI","USDE","USD1","USDS","EURI","KGST","RLUSD","BFUSD","USTC","AEUR","EURC","EUR","USDD","PYUSD","USDG","EURT"}))
            non_listing=any(x in title.lower() for x in ("will list and open trading","will list")) is False
            has_usdt=bool(asset and (asset.upper(),"USDT") in pair_list)
            eligible=bool(asset and start_ms and has_usdt and not stable and not non_listing)
            audited.append({"title":title,"asset":asset,"start_time_ms":start_ms,
                "pairs":[a+"/"+b for a,b in pair_list],"eligible":eligible,
                "reason":"ready_for_klines" if eligible else ("stablecoin_or_usd_product" if stable else ("missing_open_time" if not start_ms else ("missing_usdt_pair" if not has_usdt else "needs_review"))),
                "release_date_ms":released,"page":page_no})
        ready=[x for x in audited if x["eligible"]]
        return {"status":"ok","announcement_count":len(audited),"eligible_with_time_and_pair":len(ready),
            "missing_open_time":sum(x["reason"]=="missing_open_time" for x in audited),
            "missing_usdt_pair":sum(x["reason"]=="missing_usdt_pair" for x in audited),
            "excluded_stablecoin_or_usd":sum(x["reason"]=="stablecoin_or_usd_product" for x in audited),
            "latest_eligible":ready[:30],"latest_review":audited[:10]}
    finally:
        conn.close()


@app.get("/research/listings/status")
async def historical_listing_research_status():
    conn=db()
    try:
        research_init(conn)
        total=conn.execute("SELECT COUNT(*) FROM research_announcements").fetchone()[0]
        page=int(conn.execute("SELECT value FROM research_import_state WHERE key='next_page'").fetchone()[0])
        rows=conn.execute("SELECT title,release_date_ms,classification,page_no,asset_hint FROM research_announcements ORDER BY release_date_ms DESC LIMIT 20").fetchall()
        return {"status":"ok","source":"Binance official Spot listing announcement CMS","saved_announcements":total,"target":100,"next_archive_page":page,"latest_saved":[{"title":r[0],"release_date_ms":r[1],"classification":r[2],"page":r[3],"asset_hint":r[4]} for r in rows]}
    finally: conn.close()


@app.get("/research/listings/depth-status")
async def listing_depth_status():
    conn=db()
    try:
        captures=conn.execute("""SELECT c.symbol,c.detected_at_ms,c.started_at_ms,c.finished_at_ms,c.status,c.samples,c.last_error,
            (SELECT COUNT(*) FROM listing_depth_snapshots s WHERE s.symbol=c.symbol),
            (SELECT MIN(captured_at_ms) FROM listing_depth_snapshots s WHERE s.symbol=c.symbol),
            (SELECT MAX(captured_at_ms) FROM listing_depth_snapshots s WHERE s.symbol=c.symbol)
            FROM listing_depth_capture c ORDER BY c.detected_at_ms DESC LIMIT 50""").fetchall()
        return {"status":"ok","sampling_interval_seconds":1,"capture_window_minutes":10,"depth_levels_per_side":100,
            "timing_note":"Capture starts when the monitor first detects the new symbol, not at the official first trade. It therefore cannot claim to cover the true first 10 listing minutes.",
            "captures":[{"symbol":r[0],"detected_at_ms":r[1],"started_at_ms":r[2],"finished_at_ms":r[3],
                "capture_status":r[4],"samples_recorded":r[5],"last_error":r[6],"stored_snapshots":r[7],
                "first_snapshot_ms":r[8],"last_snapshot_ms":r[9]} for r in captures]}
    finally:
        conn.close()


def _simulate_buy(asks, budget):
    remaining=float(budget); qty=0.0; spent=0.0
    for p,q in sorted(((float(x[0]),float(x[1])) for x in asks),key=lambda z:z[0]):
        take=min(remaining,p*q)
        if take<=0: break
        qty+=take/p; spent+=take; remaining-=take
        if remaining<1e-8: break
    return {"filled_quote":spent,"fill_fraction":spent/max(float(budget),1e-12),
            "base_qty_after_fee":qty*0.999,"vwap":spent/qty if qty else None,
            "unfilled_quote":max(0,float(budget)-spent)}


def _simulate_target_sell(bids, qty, target):
    remaining=float(qty); sold=0.0; proceeds=0.0
    eligible=sorted(((float(x[0]),float(x[1])) for x in bids if float(x[0])>=target),key=lambda z:z[0],reverse=True)
    for p,q in eligible:
        take=min(remaining,q); sold+=take; proceeds+=take*p; remaining-=take
        if remaining<1e-12: break
    return {"filled_qty":sold,"fill_fraction":sold/max(float(qty),1e-12),
            "gross_quote":proceeds,"net_quote_after_fee":proceeds*0.999,
            "average_exit":proceeds/sold if sold else None,"unfilled_qty":remaining}


@app.get("/research/listings/depth-simulation")
async def listing_depth_simulation(symbol: str, budgets: str = "100,500,1000"):
    symbol=symbol.upper()
    try:
        sizes=[float(x) for x in budgets.split(",") if float(x)>0][:3]
    except Exception:
        return {"status":"error","message":"budgets must be comma-separated positive USDT amounts"}
    conn=db()
    try:
        cap=conn.execute("SELECT detected_at_ms,started_at_ms,finished_at_ms,status,samples FROM listing_depth_capture WHERE symbol=?",(symbol,)).fetchone()
        if not cap:
            return {"status":"not_found","symbol":symbol,"message":"No live order-book capture exists for this symbol yet."}
        snaps=conn.execute("""SELECT captured_at_ms,bids_json,asks_json FROM listing_depth_snapshots
            WHERE symbol=? ORDER BY captured_at_ms""",(symbol,)).fetchall()
    finally:
        conn.close()
    if not snaps:
        return {"status":"collecting","symbol":symbol,"capture_status":cap[3],"samples":cap[4]}
    first_ts,first_bids_json,first_asks_json=snaps[0]
    results=[]
    for budget in sizes:
        entry=_simulate_buy(json.loads(first_asks_json),budget)
        targets=[]
        if entry["vwap"]:
            for multiple in (2,3,4,5,10,20):
                target=entry["vwap"]*multiple
                best=None
                for ts,bids_json,_ in snaps[1:]:
                    sell=_simulate_target_sell(json.loads(bids_json),entry["base_qty_after_fee"],target)
                    if sell["fill_fraction"]>0:
                        item={"multiple":multiple,"target_price":target,"snapshot_at_ms":ts,**sell,
                            "net_pnl_usdt":sell["net_quote_after_fee"]-budget,
                            "net_return_pct":(sell["net_quote_after_fee"]/budget-1)*100}
                        if best is None or item["net_quote_after_fee"]>best["net_quote_after_fee"]:
                            best=item
                targets.append(best or {"multiple":multiple,"target_price":target,"filled_qty":0,
                    "fill_fraction":0,"net_quote_after_fee":0,"net_pnl_usdt":-budget,"net_return_pct":-100})
        results.append({"budget_usdt":budget,"entry":entry,"target_exits":targets})
    return {"status":"ok","symbol":symbol,"capture_status":cap[3],"samples":len(snaps),
        "detected_at_ms":cap[0],"capture_started_at_ms":cap[1],"capture_finished_at_ms":cap[2],
        "first_snapshot_at_ms":first_ts,"entry_assumption":"Market buy consumes first captured asks; 0.1% buy fee is deducted from received base quantity.",
        "exit_assumption":"For each target, scans later captured snapshots and simulates selling only into bids at or above the target; 0.1% sell fee is deducted. Best observed net proceeds are reported.",
        "limitations":"REST snapshots are sampled about once per second, not a sequence-reconstructed WebSocket order book. The first snapshot occurs after monitor detection, not necessarily at the official listing open. This is a paper estimate, not a guaranteed fill or full historical order-book replay.",
        "budgets":results}


@app.get("/research/listings/depth-report", response_class=HTMLResponse)
async def listing_depth_report():
    data=await listing_depth_status()
    rows=[]
    for x in data["captures"]:
        rows.append("<tr><td>"+x["symbol"]+"</td><td>"+x["capture_status"]+"</td><td>"+str(x["samples_recorded"])+"</td><td>"+(str(x["last_error"] or "—"))+"</td></tr>")
    html="""<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>مراقبة دفتر أوامر العملات الجديدة</title><style>body{font-family:Arial,sans-serif;background:#10151f;color:#edf2f7;padding:22px;line-height:1.8}
    main{max-width:1050px;margin:auto}.card{background:#1b2635;border:1px solid #344154;border-radius:12px;padding:16px;margin:14px 0}
    table{border-collapse:collapse;width:100%;background:#1b2635}td,th{padding:11px;border-bottom:1px solid #344154;text-align:right}
    th{background:#26364b}.muted{color:#b7c4d4;font-size:13px}a{color:#8dc5ff}</style></head><body><main>
    <h1>مراقبة دفتر أوامر العملات الجديدة</h1>
    <p>النظام يحفظ لقطة من عروض الشراء والبيع تقريباً كل ثانية، ولمدة 10 دقائق لكل عملة يكتشفها حديثاً. بعدها نستطيع محاكاة شراء 100 و500 و1000 USDT وقياس كمية البيع المتاحة عند أهداف سعرية مختلفة.</p>
    <div class="card"><b>تنبيه مهم:</b> يبدأ التسجيل عند اكتشاف النظام للعملة، وليس بالضرورة عند أول صفقة رسمية على Binance. لذلك لا نعتبره حتى الآن قياساً لأول 10 دقائق من الإدراج الحقيقي. كما أن اللقطات الدورية لا تعادل إعادة بناء دفتر أوامر لحظياً متصلاً.</div>
    <table><thead><tr><th>العملة</th><th>حالة التسجيل</th><th>اللقطات المحفوظة</th><th>آخر خطأ</th></tr></thead><tbody>"""+("".join(rows) or "<tr><td colspan='4'>لم يتم رصد عملة جديدة بعد تفعيل هذه المرحلة.</td></tr>")+"""</tbody></table>
    <p class="muted">لتحليل عملة: أضف الرمز إلى الرابط <code>/research/listings/depth-simulation?symbol=ABCUSDT</code> مع استبدال ABCUSDT بالرمز المطلوب. <a href="/">الداشبورد</a></p>
    </main></body></html>"""
    return HTMLResponse(html)


@app.get("/research/listings/depth-status-report", response_class=HTMLResponse)
async def listing_depth_status_report():
    data=await listing_depth_status()
    rows=[]
    for x in data.get("captures",[]):
        detected=datetime.fromtimestamp(x["detected_at_ms"]/1000,timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") if x.get("detected_at_ms") else "—"
        started=datetime.fromtimestamp(x["started_at_ms"]/1000,timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") if x.get("started_at_ms") else "—"
        finished=datetime.fromtimestamp(x["finished_at_ms"]/1000,timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") if x.get("finished_at_ms") else "لم ينتهِ بعد"
        status={"running":"جارٍ التسجيل","complete":"اكتمل التسجيل"}.get(x.get("capture_status"),x.get("capture_status","غير معروف"))
        err=x.get("last_error") or "لا يوجد"
        rows.append("<tr><td>{}</td><td>{}</td><td>{:,}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
            x["symbol"],status,x.get("samples_recorded",0),detected,started,finished,err))
    table="".join(rows) or "<tr><td colspan='7'>لم يكتشف النظام عملة جديدة منذ تفعيل هذه الميزة. سيظهر أول تسجيل هنا تلقائياً عند اكتشاف إدراج جديد.</td></tr>"
    html="""<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>حالة تسجيل دفتر الأوامر</title><style>
    body{margin:0;padding:20px;background:#10151f;color:#edf2f7;font-family:Arial,sans-serif;line-height:1.8}
    main{max-width:1200px;margin:auto}h1{font-size:26px}.intro,.note{background:#1b2635;border:1px solid #344154;border-radius:12px;padding:15px;margin:14px 0}
    .note{border-color:#765b2c;background:#30291e}table{border-collapse:collapse;width:100%;min-width:900px;background:#1b2635}
    .scroll{overflow-x:auto;border-radius:10px}th,td{padding:12px;border-bottom:1px solid #344154;text-align:right;white-space:nowrap}
    th{background:#26364b}a{color:#8dc5ff}.muted{color:#b7c4d4;font-size:13px}
    </style></head><body><main><h1>حالة تسجيل دفتر أوامر العملات الجديدة</h1>
    <div class="intro"><b>ماذا يفعل النظام؟</b><br>عندما يكتشف عملة جديدة على Binance Spot مقابل USDT، يحاول تسجيل عروض الشراء والبيع لمدة 10 دقائق، بلقطات تقريباً كل ثانية، مع حفظ أفضل 100 مستوى من كل جهة.</div>
    <div class="note"><b>ملاحظة مهمة:</b> يبدأ التسجيل عند اكتشاف النظام للعملة، وليس بالضرورة عند لحظة أول صفقة رسمية. لذلك لا نعتبره حتى الآن تسجيلاً مضموناً لأول 10 دقائق منذ الإدراج.</div>
    <div class="scroll"><table><thead><tr><th>العملة</th><th>حالة التسجيل</th><th>عدد اللقطات</th><th>وقت الاكتشاف</th><th>وقت بدء التسجيل</th><th>وقت الانتهاء</th><th>آخر خطأ</th></tr></thead><tbody>"""+table+"""</tbody></table></div>
    <p class="muted">تُحدّث هذه الصفحة عند إعادة فتحها. <a href="/research/listings/depth-report">صفحة الشرح والمراقبة</a> · <a href="/">الداشبورد الرئيسي</a></p>
    </main></body></html>"""
    return HTMLResponse(html)