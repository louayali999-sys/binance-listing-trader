import asyncio
import json
import os
import sqlite3
import time
from datetime import datetime, timezone

import httpx
from fastapi import APIRouter, Query
from fastapi.responses import HTMLResponse

router = APIRouter()
DB_PATH = os.getenv("DB_PATH", "/data/listings.db")
BASE_URL = os.getenv("BINANCE_BASE_URL", "https://data-api.binance.vision")
UNIVERSE_LIMIT = max(20, min(120, int(os.getenv("EXPLOSION_UNIVERSE_LIMIT", "60"))))
MIN_QUOTE_VOLUME = float(os.getenv("EXPLOSION_MIN_QUOTE_VOLUME", "5000000"))
SCAN_GUARD = asyncio.Lock()
LAST_SCAN_MONO = 0.0


def _db():
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=20000")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS market_scanner_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            scanned_at_ms INTEGER NOT NULL,
            markets_considered INTEGER NOT NULL,
            markets_analyzed INTEGER NOT NULL,
            signal_count INTEGER NOT NULL,
            errors INTEGER NOT NULL DEFAULT 0
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS market_scanner_signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT NOT NULL,
            strategy TEXT NOT NULL,
            candle_time_ms INTEGER NOT NULL,
            detected_at_ms INTEGER NOT NULL,
            reference_price REAL NOT NULL,
            score REAL NOT NULL,
            compression_pct REAL,
            volume_ratio REAL,
            move_3m_pct REAL,
            spread_pct REAL,
            resistance REAL,
            payload_json TEXT NOT NULL,
            UNIQUE(symbol, strategy, candle_time_ms)
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_market_scanner_signals_time ON market_scanner_signals(detected_at_ms DESC)")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS market_signal_outcomes (
            signal_id INTEGER PRIMARY KEY,
            symbol TEXT NOT NULL,
            strategy TEXT NOT NULL,
            signal_candle_ms INTEGER NOT NULL,
            entry_time_ms INTEGER,
            entry_price REAL,
            status TEXT NOT NULL DEFAULT 'pending',
            outcomes_json TEXT NOT NULL DEFAULT '{}',
            updated_at_ms INTEGER NOT NULL
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_market_signal_outcomes_status ON market_signal_outcomes(status, updated_at_ms)")
    conn.commit()
    return conn


def _now_ms():
    return int(time.time() * 1000)


def _analyze(symbol, ticker, rows, now_ms):
    # Binance kline rows: open time, OHLC, base volume, close time, quote volume, trades...
    candles = [r for r in rows if int(r[6]) < now_ms]
    if len(candles) < 25:
        return []
    c = candles[-1]
    history = candles[-21:-1]
    recent3 = candles[-3:]
    if len(history) != 20:
        return []
    close = float(c[4])
    opn = float(c[1])
    high = float(c[2])
    low = float(c[3])
    if min(close, opn, high, low) <= 0:
        return []
    prior_high = max(float(x[2]) for x in history)
    prior_low = min(float(x[3]) for x in history)
    mean_price = sum(float(x[4]) for x in history) / len(history)
    compression = ((prior_high - prior_low) / mean_price) * 100 if mean_price else 999
    base_vol = sum(float(x[7]) for x in history) / len(history)
    recent_vol = sum(float(x[7]) for x in recent3) / max(1, len(recent3))
    volume_ratio = recent_vol / base_vol if base_vol > 0 else 0
    move3 = (close / float(candles[-4][4]) - 1) * 100 if float(candles[-4][4]) > 0 else 0
    bid = float(ticker.get("bidPrice") or 0)
    ask = float(ticker.get("askPrice") or 0)
    mid = (bid + ask) / 2 if bid > 0 and ask > 0 else 0
    spread = ((ask - bid) / mid) * 100 if mid > 0 and ask >= bid else 999
    candle_time = int(c[0])
    breakout = close > prior_high * 1.001 and close > opn
    # A retest is only recognized if a prior candle broke resistance and the latest
    # closed candle revisited that level but closed back above it.
    prior_window = candles[-9:-1]
    retest_level = max(float(x[2]) for x in candles[-29:-9]) if len(candles) >= 29 else prior_high
    prior_break = any(float(x[4]) > retest_level * 1.001 for x in prior_window[:-2])
    retest = prior_break and low <= retest_level * 1.008 and close >= retest_level * 1.001 and close > opn
    avg20 = sum(float(x[4]) for x in candles[-20:]) / 20
    last3_green = sum(1 for x in recent3 if float(x[4]) > float(x[1]))
    momentum = move3 >= 2.5 and volume_ratio >= 1.5 and close > avg20 and last3_green >= 2
    # Reject very wide markets and extreme single-candle spikes.
    candle_move = (close / opn - 1) * 100 if opn else 999
    if spread > 0.40 or candle_move > 12 or float(ticker.get("quoteVolume") or 0) < MIN_QUOTE_VOLUME:
        return []
    found = []
    if breakout and compression <= 7.0 and volume_ratio >= 1.8 and move3 >= 0.8:
        score = min(100, 45 + max(0, 7-compression)*3 + min(volume_ratio, 5)*7 + min(move3, 8)*1.5 - spread*10)
        found.append(("CONSOLIDATION_BREAKOUT", score, prior_high))
    if retest and volume_ratio >= 1.05 and spread <= 0.30:
        score = min(100, 52 + min(volume_ratio, 4)*7 + min(max(move3, 0), 6)*2 - spread*10)
        found.append(("BREAKOUT_RETEST", score, retest_level))
    if momentum and spread <= 0.30 and candle_move <= 8:
        score = min(100, 40 + min(volume_ratio, 5)*8 + min(move3, 8)*2 - spread*10)
        found.append(("MOMENTUM_CONTINUATION", score, prior_high))
    result = []
    for strategy, score, resistance in found:
        result.append({
            "symbol": symbol, "strategy": strategy, "candle_time_ms": candle_time,
            "reference_price": close, "score": round(score, 2),
            "compression_pct": round(compression, 3), "volume_ratio": round(volume_ratio, 3),
            "move_3m_pct": round(move3, 3), "spread_pct": round(spread, 4),
            "resistance": resistance,
            "quote_volume_24h": float(ticker.get("quoteVolume") or 0),
            "candle_move_pct": round(candle_move, 3),
        })
    return result


async def market_scanner_tick(force=False):
    global LAST_SCAN_MONO
    if SCAN_GUARD.locked():
        return {"status": "busy"}
    async with SCAN_GUARD:
        now_mono = time.monotonic()
        if not force and now_mono - LAST_SCAN_MONO < 50:
            return {"status": "throttled"}
        LAST_SCAN_MONO = now_mono
        now_ms = _now_ms()
        analyzed = 0
        errors = 0
        signals = []
        headers = {"User-Agent": "MarketExplosionsScanner/1.0"}
        timeout = httpx.Timeout(12.0, connect=5.0)
        async with httpx.AsyncClient(headers=headers, timeout=timeout) as client:
            try:
                response = await client.get(f"{BASE_URL}/api/v3/ticker/24hr")
                response.raise_for_status()
                tickers = response.json()
            except Exception as exc:
                return {"status": "error", "message": str(exc)[:250]}
            eligible = []
            excluded_suffixes = ("UPUSDT", "DOWNUSDT", "BULLUSDT", "BEARUSDT")
            for t in tickers:
                symbol = t.get("symbol", "")
                if not symbol.endswith("USDT") or symbol.endswith(excluded_suffixes):
                    continue
                if float(t.get("quoteVolume") or 0) < MIN_QUOTE_VOLUME:
                    continue
                eligible.append(t)
            eligible.sort(key=lambda x: float(x.get("quoteVolume") or 0), reverse=True)
            universe = eligible[:UNIVERSE_LIMIT]
            semaphore = asyncio.Semaphore(8)

            async def get_one(ticker):
                async with semaphore:
                    try:
                        r = await client.get(f"{BASE_URL}/api/v3/klines",
                            params={"symbol": ticker["symbol"], "interval": "1m", "limit": 35})
                        r.raise_for_status()
                        return ticker, r.json(), None
                    except Exception as exc:
                        return ticker, [], str(exc)[:160]

            results = await asyncio.gather(*(get_one(t) for t in universe))
            for ticker, rows, error in results:
                if error:
                    errors += 1
                    continue
                try:
                    found = _analyze(ticker["symbol"], ticker, rows, now_ms)
                    analyzed += 1
                    signals.extend(found)
                except Exception:
                    errors += 1
        conn = _db()
        try:
            for s in signals:
                payload = json.dumps(s, separators=(",", ":"))
                cur = conn.execute("""
                    INSERT OR IGNORE INTO market_scanner_signals
                    (symbol,strategy,candle_time_ms,detected_at_ms,reference_price,score,
                     compression_pct,volume_ratio,move_3m_pct,spread_pct,resistance,payload_json)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                """, (s["symbol"], s["strategy"], s["candle_time_ms"], now_ms,
                      s["reference_price"], s["score"], s["compression_pct"],
                      s["volume_ratio"], s["move_3m_pct"], s["spread_pct"],
                      s["resistance"], payload))
                if cur.rowcount == 1:
                    conn.execute("""
                        INSERT OR IGNORE INTO market_signal_outcomes
                        (signal_id,symbol,strategy,signal_candle_ms,updated_at_ms)
                        VALUES(?,?,?,?,?)
                    """, (cur.lastrowid, s["symbol"], s["strategy"], s["candle_time_ms"], now_ms))
            conn.execute("""INSERT INTO market_scanner_runs
                (scanned_at_ms,markets_considered,markets_analyzed,signal_count,errors)
                VALUES(?,?,?,?,?)""", (now_ms, len(universe), analyzed, len(signals), errors))
            conn.commit()
        finally:
            conn.close()
        return {"status": "ok", "scanned_at_ms": now_ms, "markets_considered": len(universe),
                "markets_analyzed": analyzed, "signal_count": len(signals), "errors": errors}


TARGET_LEVELS_PCT = (10, 15, 20, 30, 40, 50, 60, 70, 80, 90, 100, 200, 300, 400, 500, 900, 1000, 1900, 2000)


HORIZONS_MINUTES = (1, 3, 5, 10, 30, 60, 240, 600, 1440)
HORIZON_LABELS = {1: "1m", 3: "3m", 5: "5m", 10: "10m", 30: "30m",
                  60: "1h", 240: "4h", 600: "10h", 1440: "24h"}


async def market_signal_outcomes_tick():
    """Incremental forward-only paper evaluation through 24h; no real orders."""
    conn = _db()
    try:
        pending = conn.execute("""
            SELECT signal_id,symbol,strategy,signal_candle_ms,entry_time_ms,entry_price,outcomes_json
            FROM market_signal_outcomes WHERE status='pending'
            ORDER BY signal_candle_ms ASC LIMIT 120
        """).fetchall()
    finally:
        conn.close()
    if not pending:
        return {"status": "ok", "checked": 0}
    checked = 0
    completed = 0
    errors = 0
    semaphore = asyncio.Semaphore(6)
    async with httpx.AsyncClient(headers={"User-Agent": "MarketSignalPaperAudit/2.0"},
                                timeout=httpx.Timeout(18.0, connect=5.0)) as client:
        async def fetch(row):
            async with semaphore:
                try:
                    saved = json.loads(row["outcomes_json"] or "{}")
                    saved_bars = saved.get("_bars", [])
                    if saved_bars:
                        start_ms = int(saved_bars[-1][0]) + 60000
                    else:
                        start_ms = int(row["signal_candle_ms"]) + 60000
                    r = await client.get(f"{BASE_URL}/api/v3/klines", params={
                        "symbol": row["symbol"], "interval": "1m",
                        "startTime": start_ms, "limit": 1000
                    })
                    r.raise_for_status()
                    now = _now_ms()
                    fresh = [[int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4]), int(x[6])]
                             for x in r.json() if int(x[6]) < now]
                    return row, saved, fresh, None
                except Exception as exc:
                    return row, {}, [], str(exc)[:160]
        results = await asyncio.gather(*(fetch(x) for x in pending))
    conn = _db()
    try:
        for row, saved, fresh, error in results:
            if error:
                errors += 1
                continue
            bars = saved.get("_bars", [])
            if fresh:
                known = {int(x[0]) for x in bars}
                bars.extend(x for x in fresh if int(x[0]) not in known)
                bars.sort(key=lambda x: int(x[0]))
            if not bars:
                continue
            entry_time = int(row["entry_time_ms"] or bars[0][0])
            entry_price = float(row["entry_price"] or 0)
            if entry_price <= 0:
                # Bars retain [open_time, open, high, low, close, close_time].
                # Use the first post-signal candle open as the paper entry.
                entry_price = float(saved.get("_entry_price") or bars[0][1])
            if entry_price <= 0:
                continue
            metrics = {}
            for horizon in HORIZONS_MINUTES:
                deadline = entry_time + horizon * 60000
                if _now_ms() < deadline:
                    continue
                window = [x for x in bars if int(x[0]) < deadline]
                if not window or int(window[-1][5]) < deadline - 5 * 60000:
                    # Do not publish a horizon until the downloaded candles cover its end.
                    continue
                peak = max(float(x[2]) for x in window)
                trough = min(float(x[3]) for x in window)
                final_close = float(window[-1][4])
                targets = {}
                for target_pct in TARGET_LEVELS_PCT:
                    target_price = entry_price * (1 + target_pct / 100)
                    first_hit_bar = next((bar for bar in window if float(bar[2]) >= target_price), None)
                    first_hit = (max(1, int((int(first_hit_bar[0]) - entry_time) / 60000) + 1)
                                 if first_hit_bar else None)
                    targets[str(target_pct)] = {
                        "hit_by_high": first_hit_bar is not None,
                        "hit_by_close": final_close >= target_price,
                        "first_hit_minute": first_hit,
                        "net_return_at_target_after_estimated_fees_pct":
                            round(((1 + target_pct / 100) * 0.998001 - 1) * 100, 4),
                        "estimated_net_pnl_usdt": {
                            str(budget): round(budget * ((1 + target_pct / 100) * 0.998001 - 1), 4)
                            for budget in (100, 500, 1000)
                        }
                    }
                metrics[str(horizon)] = {
                    "minutes": horizon,
                    "peak_return_pct_gross": round((peak / entry_price - 1) * 100, 4),
                    "close_return_pct_gross": round((final_close / entry_price - 1) * 100, 4),
                    "worst_adverse_pct_gross": round((trough / entry_price - 1) * 100, 4),
                    "close_return_pct_after_estimated_fees": round(((final_close / entry_price) * 0.998001 - 1) * 100, 4),
                    "targets": targets,
                    "candles_observed": len(window)
                }
            full_24h_deadline = entry_time + 1440 * 60000
            last_close_time = int(bars[-1][5]) if len(bars[-1]) > 5 else 0
            complete = (_now_ms() >= full_24h_deadline and
                        last_close_time >= full_24h_deadline - 5 * 60000 and
                        "1440" in metrics)
            saved.update(metrics)
            saved["_bars"] = bars[-1441:]
            saved["_entry_price"] = entry_price
            saved["_entry_time_ms"] = entry_time
            conn.execute("""
                UPDATE market_signal_outcomes SET entry_time_ms=?,entry_price=?,status=?,
                    outcomes_json=?,updated_at_ms=? WHERE signal_id=?
            """, (entry_time, entry_price, "complete" if complete else "pending",
                  json.dumps(saved, separators=(",", ":")), _now_ms(), row["signal_id"]))
            checked += 1
            completed += int(complete)
        conn.commit()
    finally:
        conn.close()
    return {"status": "ok", "checked": checked, "completed_24h": completed, "errors": errors}


@router.get("/market-scanner/performance")
async def market_scanner_performance(limit: int = Query(100, ge=1, le=500)):
    conn = _db()
    try:
        counts = conn.execute("""
            SELECT status,COUNT(*) AS n FROM market_signal_outcomes GROUP BY status
        """).fetchall()
        rows = conn.execute("""
            SELECT signal_id,symbol,strategy,signal_candle_ms,entry_time_ms,entry_price,status,outcomes_json
            FROM market_signal_outcomes ORDER BY signal_candle_ms DESC LIMIT ?
        """, (limit,)).fetchall()
        all_rows = conn.execute("""
            SELECT strategy,outcomes_json FROM market_signal_outcomes
            WHERE entry_price IS NOT NULL
        """).fetchall()
        target_summary = {}
        for horizon in HORIZONS_MINUTES:
            eligible = []
            for item in all_rows:
                outcome = json.loads(item["outcomes_json"] or "{}").get(str(horizon))
                if outcome:
                    eligible.append((item["strategy"], outcome))
            by_target = []
            for target_pct in TARGET_LEVELS_PCT:
                hit = sum(1 for _, o in eligible if o.get("peak_return_pct_gross", -999) >= target_pct)
                close_hit = sum(1 for _, o in eligible if o.get("close_return_pct_gross", -999) >= target_pct)
                strategies = {}
                for strategy in sorted({s for s, _ in eligible}):
                    group = [o for s, o in eligible if s == strategy]
                    strategies[strategy] = {
                        "sample_size": len(group),
                        "peak_hits": sum(1 for o in group if o.get("peak_return_pct_gross", -999) >= target_pct),
                        "close_hits": sum(1 for o in group if o.get("close_return_pct_gross", -999) >= target_pct)
                    }
                by_target.append({
                    "target_pct": target_pct, "sample_size": len(eligible),
                    "peak_hits": hit, "peak_hit_rate_pct": round(hit / len(eligible) * 100, 2) if eligible else None,
                    "close_hits": close_hit,
                    "close_hit_rate_pct": round(close_hit / len(eligible) * 100, 2) if eligible else None,
                    "estimated_net_pnl_usdt_at_target": {
                        str(budget): round(budget * ((1 + target_pct / 100) * 0.998001 - 1), 4)
                        for budget in (100, 500, 1000)
                    },
                    "by_strategy": strategies
                })
            target_summary[str(horizon)] = {
                "label": HORIZON_LABELS[horizon], "sample_size": len(eligible), "targets": by_target
            }
        return {
            "status": "ok",
            "evaluation_method": "Forward-only paper entry at the open of the first 1m candle after the signal. Incremental 1m candles are retained through 24h. Target reach uses candle highs; close confirmation uses the final close of each horizon. Fee estimate 0.1% per side; slippage and executable depth are not included.",
            "horizons_minutes": list(HORIZONS_MINUTES),
            "target_levels_pct": list(TARGET_LEVELS_PCT),
            "counts": {r["status"]: r["n"] for r in counts},
            "target_summary_by_horizon": target_summary,
            "signals": [{**dict(r), "outcomes": json.loads(r["outcomes_json"])} for r in rows]
        }
    finally:
        conn.close()



@router.get("/market-scanner/4h-trade-simulation", response_class=HTMLResponse)
async def market_scanner_4h_trade_simulation():
    """Simple conservative 4h paper replay: +10% target, -4% stop, then time exit."""
    conn = _db()
    try:
        rows = conn.execute("""
            SELECT signal_id,symbol,strategy,entry_time_ms,entry_price,outcomes_json
            FROM market_signal_outcomes
            WHERE entry_price IS NOT NULL
            ORDER BY signal_candle_ms DESC
        """).fetchall()
    finally:
        conn.close()

    sample = []
    for row in rows:
        saved = json.loads(row["outcomes_json"] or "{}")
        bars = [b for b in saved.get("_bars", [])
                if int(b[0]) < int(row["entry_time_ms"] or 0) + 240 * 60000]
        if "240" not in saved or len(bars) < 240:
            continue
        entry = float(row["entry_price"] or 0)
        if entry <= 0:
            continue
        stop_price, target_price = entry * 0.96, entry * 1.10
        exit_price, result = None, None
        for bar in bars[:240]:
            low, high = float(bar[3]), float(bar[2])
            if low <= stop_price:
                exit_price, result = stop_price, "stop"
                break
            if high >= target_price:
                exit_price, result = target_price, "target"
                break
        if exit_price is None:
            exit_price, result = float(bars[239][4]), "time"
        sample.append({
            "symbol": row["symbol"], "strategy": row["strategy"],
            "result": result, "net_return_pct": ((exit_price / entry) * 0.998001 - 1) * 100
        })

    n = len(sample)
    targets = sum(1 for x in sample if x["result"] == "target")
    stops = sum(1 for x in sample if x["result"] == "stop")
    time_exits = n - targets - stops
    total_pnl_100 = sum(x["net_return_pct"] for x in sample)
    avg_return = total_pnl_100 / n if n else 0
    strategies = []
    for strategy in sorted({x["strategy"] for x in sample}):
        group = [x for x in sample if x["strategy"] == strategy]
        wins = sum(1 for x in group if x["net_return_pct"] > 0)
        strategies.append("<tr><td>{}</td><td>{}</td><td>{}</td><td>{:+.2f}%</td></tr>".format(
            strategy, len(group), wins, sum(x["net_return_pct"] for x in group) / len(group)))

    html = """<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="60">
<title>محاكاة تداول 4 ساعات</title><style>
body{margin:0;padding:20px;background:#0b1220;color:#edf3fb;font:14px/1.8 Arial,sans-serif}
main{max-width:1050px;margin:auto}.card{background:#121c2d;border:1px solid #24334a;border-radius:12px;padding:16px;margin:14px 0}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px}.n{font-size:25px;font-weight:bold}
.muted{color:#91a2bb;font-size:12px}.warn{background:#2b2417;border:1px solid #6a5428;padding:13px;border-radius:10px;margin:14px 0}
table{border-collapse:collapse;width:100%}th,td{padding:11px;border-bottom:1px solid #24334a;text-align:right}th{color:#91a2bb;background:#17263a}a{color:#7cb7ff}
</style></head><body><main><h1>محاكاة تداول الإشارات خلال 4 ساعات</h1>
<p class="muted">اختبار ورقي مبسط · دخول بعد الإشارة · لا توجد أوامر حقيقية</p>
<div class="warn"><b>قواعد المحاكاة:</b> دخول عند افتتاح أول شمعة دقيقة بعد الإشارة، هدف ربح +10%، وقف خسارة -4%، وإذا لم يتحقق أي منهما نخرج عند إغلاق الدقيقة 240. إذا لمس الهدف والوقف داخل الشمعة نفسها نحتسب الوقف أولاً كافتراض محافظ. الرسوم المقدرة 0.1% لكل جهة؛ الانزلاق والسيولة غير محتسبين.</div>
<div class="grid">
<div class="card"><div class="muted">الصفقات المكتملة</div><div class="n">"""+str(n)+"""</div></div>
<div class="card"><div class="muted">وصلت للهدف +10%</div><div class="n">"""+str(targets)+"""</div></div>
<div class="card"><div class="muted">ضربت وقف -4%</div><div class="n">"""+str(stops)+"""</div></div>
<div class="card"><div class="muted">خروج بعد 4 ساعات</div><div class="n">"""+str(time_exits)+"""</div></div>
<div class="card"><div class="muted">متوسط صافي العائد للصفقة</div><div class="n">"""+("{:+.2f}%".format(avg_return))+"""</div></div>
<div class="card"><div class="muted">مجموع الربح/الخسارة على صفقات 100 USDT</div><div class="n">"""+("{:+.2f} USDT".format(total_pnl_100))+"""</div></div>
</div>
<div class="card"><h2>النتائج حسب نوع الإشارة</h2><table><thead><tr><th>الاستراتيجية</th><th>العينة</th><th>صفقات بعائد موجب</th><th>متوسط صافي العائد</th></tr></thead><tbody>"""+("".join(strategies) or "<tr><td colspan='4'>لا توجد إشارات مكتملة لأربع ساعات بعد.</td></tr>")+"""</tbody></table></div>
<p class="muted"><a href="/market-scanner/performance-report">العودة إلى تقرير نتائج الاختبار الورقي</a></p>
</main></body></html>"""
    return HTMLResponse(html)



@router.get("/market-scanner/10h-trade-simulation", response_class=HTMLResponse)
async def market_scanner_10h_trade_simulation():
    """Conservative 10h paper replay: +10% target, -4% stop, then time exit."""
    conn = _db()
    try:
        rows = conn.execute("""
            SELECT symbol,strategy,entry_time_ms,entry_price,outcomes_json
            FROM market_signal_outcomes
            WHERE entry_price IS NOT NULL
            ORDER BY signal_candle_ms DESC
        """).fetchall()
    finally:
        conn.close()

    sample = []
    for row in rows:
        saved = json.loads(row["outcomes_json"] or "{}")
        bars = [b for b in saved.get("_bars", [])
                if int(b[0]) < int(row["entry_time_ms"] or 0) + 600 * 60000]
        if "600" not in saved or len(bars) < 600:
            continue
        entry = float(row["entry_price"] or 0)
        if entry <= 0:
            continue
        stop_price, target_price = entry * 0.96, entry * 1.10
        exit_price, result = None, None
        for bar in bars[:600]:
            low, high = float(bar[3]), float(bar[2])
            # Conservative tie-break if both levels are touched in one minute.
            if low <= stop_price:
                exit_price, result = stop_price, "stop"
                break
            if high >= target_price:
                exit_price, result = target_price, "target"
                break
        if exit_price is None:
            exit_price, result = float(bars[599][4]), "time"
        sample.append({
            "symbol": row["symbol"], "strategy": row["strategy"],
            "result": result, "net_return_pct": ((exit_price / entry) * 0.998001 - 1) * 100
        })

    n = len(sample)
    targets = sum(1 for x in sample if x["result"] == "target")
    stops = sum(1 for x in sample if x["result"] == "stop")
    time_exits = n - targets - stops
    total_pnl_100 = sum(x["net_return_pct"] for x in sample)
    avg_return = total_pnl_100 / n if n else 0
    strategies = []
    for strategy in sorted({x["strategy"] for x in sample}):
        group = [x for x in sample if x["strategy"] == strategy]
        wins = sum(1 for x in group if x["net_return_pct"] > 0)
        strategies.append("<tr><td>{}</td><td>{}</td><td>{}</td><td>{:+.2f}%</td></tr>".format(
            strategy, len(group), wins, sum(x["net_return_pct"] for x in group) / len(group)))

    html = """<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="60">
<title>محاكاة تداول 10 ساعات</title><style>
body{margin:0;padding:20px;background:#0b1220;color:#edf3fb;font:14px/1.8 Arial,sans-serif}
main{max-width:1050px;margin:auto}.card{background:#121c2d;border:1px solid #24334a;border-radius:12px;padding:16px;margin:14px 0}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px}.n{font-size:25px;font-weight:bold}
.muted{color:#91a2bb;font-size:12px}.warn{background:#2b2417;border:1px solid #6a5428;padding:13px;border-radius:10px;margin:14px 0}
table{border-collapse:collapse;width:100%}th,td{padding:11px;border-bottom:1px solid #24334a;text-align:right}th{color:#91a2bb;background:#17263a}a{color:#7cb7ff}
</style></head><body><main><h1>محاكاة تداول الإشارات خلال 10 ساعات</h1>
<p class="muted">اختبار ورقي مبسط · دخول بعد الإشارة · لا توجد أوامر حقيقية</p>
<div class="warn"><b>قواعد المحاكاة:</b> دخول عند افتتاح أول شمعة دقيقة بعد الإشارة، هدف ربح +10%، وقف خسارة -4%، وإذا لم يتحقق أي منهما نخرج عند إغلاق الدقيقة 600. إذا لمس الهدف والوقف داخل الشمعة نفسها نحتسب الوقف أولاً كافتراض محافظ. الرسوم المقدرة 0.1% لكل جهة؛ الانزلاق والسيولة غير محتسبين.</div>
<div class="grid">
<div class="card"><div class="muted">الصفقات المكتملة</div><div class="n">"""+str(n)+"""</div></div>
<div class="card"><div class="muted">وصلت للهدف +10%</div><div class="n">"""+str(targets)+"""</div></div>
<div class="card"><div class="muted">ضربت وقف -4%</div><div class="n">"""+str(stops)+"""</div></div>
<div class="card"><div class="muted">خروج بعد 10 ساعات</div><div class="n">"""+str(time_exits)+"""</div></div>
<div class="card"><div class="muted">متوسط صافي العائد للصفقة</div><div class="n">"""+("{:+.2f}%".format(avg_return))+"""</div></div>
<div class="card"><div class="muted">مجموع الربح/الخسارة على صفقات 100 USDT</div><div class="n">"""+("{:+.2f} USDT".format(total_pnl_100))+"""</div></div>
</div>
<div class="card"><h2>النتائج حسب نوع الإشارة</h2><table><thead><tr><th>الاستراتيجية</th><th>العينة</th><th>صفقات بعائد موجب</th><th>متوسط صافي العائد</th></tr></thead><tbody>"""+("".join(strategies) or "<tr><td colspan='4'>لا توجد إشارات مكتملة لعشر ساعات بعد.</td></tr>")+"""</tbody></table></div>
<p class="muted"><a href="/market-scanner/4h-trade-simulation">محاكاة 4 ساعات</a> · <a href="/market-scanner/performance-report">تقرير نتائج الإشارات</a></p>
</main></body></html>"""
    return HTMLResponse(html)


@router.get("/market-scanner/performance-report", response_class=HTMLResponse)
async def market_scanner_performance_report():
    data = await market_scanner_performance(limit=200)
    counts = data["counts"]
    pending = counts.get("pending", 0)
    complete = counts.get("complete", 0)
    horizon_headers = "".join("<th>{}</th>".format(HORIZON_LABELS[h]) for h in HORIZONS_MINUTES)
    target_tables = []
    for horizon in HORIZONS_MINUTES:
        summary = data["target_summary_by_horizon"][str(horizon)]
        target_rows = []
        for target in summary["targets"]:
            label = "{}%".format(target["target_pct"])
            multiple_labels = {100: "2x", 200: "3x", 300: "4x", 400: "5x", 900: "10x", 1900: "20x"}
            if target["target_pct"] in multiple_labels:
                label += " ({})".format(multiple_labels[target["target_pct"]])
            target_rows.append("<tr><td>{}</td><td>{}</td><td>{:.1f}%</td><td>{}</td><td>{:.1f}%</td><td>{:.2f} / {:.2f} / {:.2f}</td></tr>".format(
                label, target["peak_hits"], target["peak_hit_rate_pct"] or 0,
                target["close_hits"], target["close_hit_rate_pct"] or 0,
                target["estimated_net_pnl_usdt_at_target"]["100"],
                target["estimated_net_pnl_usdt_at_target"]["500"],
                target["estimated_net_pnl_usdt_at_target"]["1000"]))
        target_tables.append("<div class='card'><h2>أهداف الربح خلال {}</h2><p class='muted'>حجم العينة المكتملة لهذه الفترة: {} إشارة</p><div class='scroll'><table><thead><tr><th>الهدف</th><th>وصلت بالقمة</th><th>نسبة الوصول</th><th>إغلاق الفترة فوق الهدف</th><th>نسبة الإغلاق</th><th>صافي ربح تقديري ($100 / $500 / $1000)</th></tr></thead><tbody>{}</tbody></table></div></div>".format(
            HORIZON_LABELS[horizon], summary["sample_size"], "".join(target_rows)))
    signal_rows = []
    for x in data["signals"]:
        outcomes = x.get("outcomes") or {}
        cells = []
        for h in HORIZONS_MINUTES:
            v = outcomes.get(str(h))
            cells.append((f'{v["peak_return_pct_gross"]:+.2f}% / {v["close_return_pct_after_estimated_fees"]:+.2f}%'
                          if v else "بانتظار اكتمال الفترة"))
        entry = f'{x["entry_price"]:.8g}' if x.get("entry_price") else "بانتظار أول شمعة"
        signal_rows.append("<tr><td><b>{}</b></td><td>{}</td><td>{}</td>{}</tr>".format(
            x["symbol"], x["strategy"], entry,
            "".join("<td>{}</td>".format(v) for v in cells)))
    table = "".join(signal_rows) or "<tr><td colspan='12'>بانتظار أول إشارة جديدة لتقييمها.</td></tr>"
    html = """<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="60">
<title>نتائج الاختبار الورقي للإشارات</title><style>
body{margin:0;padding:20px;background:#0b1220;color:#edf3fb;font:14px/1.8 Arial,sans-serif}
main{max-width:1500px;margin:auto}.card{background:#121c2d;border:1px solid #24334a;border-radius:12px;padding:16px;margin:14px 0}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px}.n{font-size:26px;font-weight:bold}
.muted{color:#91a2bb;font-size:12px}.warn{background:#2b2417;border:1px solid #6a5428;padding:13px;border-radius:10px;margin:14px 0}
.scroll{overflow:auto}table{border-collapse:collapse;width:100%;min-width:950px}th,td{padding:11px;border-bottom:1px solid #24334a;text-align:right;white-space:nowrap}
th{color:#91a2bb;background:#17263a}a{color:#7cb7ff}
</style></head><body><main><h1>نتائج الاختبار الورقي للإشارات</h1>
<p class="muted">تقييم أمامي فقط · Binance Spot USDT · متابعة حتى 24 ساعة · لا توجد أوامر حقيقية</p>
<div class="grid">
<div class="card"><div class="muted">إشارات قيد المتابعة حتى 24 ساعة</div><div class="n">"""+str(pending)+"""</div></div>
<div class="card"><div class="muted">إشارات اكتملت نافذة 24 ساعة</div><div class="n">"""+str(complete)+"""</div></div>
</div>
<div class="warn"><b>طريقة الحساب:</b> الدخول الافتراضي عند افتتاح أول شمعة دقيقة بعد الإشارة. تُجمع شموع الدقيقة تدريجياً حتى 24 ساعة. لكل فترة نعرض أعلى ارتفاع، وإغلاق آخر شمعة ضمن الفترة، وأكبر هبوط. «وصلت بالقمة» لا يعني أن التنفيذ مضمون. «إغلاق الفترة فوق الهدف» يعني أن آخر إغلاق في تلك الفترة فوق الهدف. الرسوم المقدرة 0.1% لكل جهة؛ الانزلاق وعمق دفتر الأوامر غير محتسبين بعد. الإشارات القديمة قبل تفعيل التقييم لا تُحتسب بأثر رجعي.</div>
<div class="card"><h2>نتائج كل إشارة عبر جميع الفترات</h2><div class="scroll"><table><thead><tr><th>العملة</th><th>الاستراتيجية</th><th>الدخول</th>"""+horizon_headers+"""</tr></thead><tbody>"""+table+"""</tbody></table></div><p class="muted">كل خلية تعرض أعلى ارتفاع إجمالي / عائد الإغلاق الصافي التقديري.</p></div>
"""+ "".join(target_tables)+"""
<p class="muted"><a href="/market-scanner/4h-trade-simulation">محاكاة تداول 4 ساعات</a> · <a href="/market-scanner/10h-trade-simulation">محاكاة تداول 10 ساعات</a> · <a href="/market-scanner/report">العودة إلى ماسح الفرص</a></p>
</main></body></html>"""
    return HTMLResponse(html)


@router.get("/market-scanner/status")
async def market_scanner_status():
    conn = _db()
    try:
        run = conn.execute("SELECT * FROM market_scanner_runs ORDER BY id DESC LIMIT 1").fetchone()
        counts = conn.execute("""SELECT strategy,COUNT(*) AS n FROM market_scanner_signals
            WHERE detected_at_ms >= ? GROUP BY strategy""", (_now_ms()-86400000,)).fetchall()
        total = conn.execute("SELECT COUNT(*) FROM market_scanner_signals").fetchone()[0]
        return {"status": "ok", "universe_limit": UNIVERSE_LIMIT, "minimum_24h_quote_volume": MIN_QUOTE_VOLUME,
                "signals_total": total, "signals_24h_by_strategy": {r["strategy"]: r["n"] for r in counts},
                "last_run": dict(run) if run else None}
    finally:
        conn.close()


@router.get("/market-scanner/signals")
async def market_scanner_signals(limit: int = Query(50, ge=1, le=200), hours: int = Query(24, ge=1, le=720)):
    conn = _db()
    try:
        rows = conn.execute("""SELECT * FROM market_scanner_signals
            WHERE detected_at_ms >= ? ORDER BY score DESC, detected_at_ms DESC LIMIT ?""",
            (_now_ms()-hours*3600000, limit)).fetchall()
        return {"status": "ok", "count": len(rows), "hours": hours,
                "signals": [dict(r) | {"payload": json.loads(r["payload_json"])} for r in rows]}
    finally:
        conn.close()


@router.get("/market-scanner/report", response_class=HTMLResponse)
async def market_scanner_report():
    status = await market_scanner_status()
    rows = await market_scanner_signals(limit=60, hours=24)
    html = """<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="45">
<title>ماسح فرص الانفجار السعري</title><style>
body{margin:0;padding:20px;background:#0b1220;color:#edf3fb;font:14px/1.8 Arial,sans-serif}
main{max-width:1250px;margin:auto}.card{background:#121c2d;border:1px solid #24334a;border-radius:12px;padding:16px;margin:14px 0}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px}.n{font-size:26px;font-weight:bold}
.muted{color:#91a2bb;font-size:12px}.warn{background:#2b2417;border:1px solid #6a5428;padding:13px;border-radius:10px;margin:14px 0}
.scroll{overflow:auto}table{border-collapse:collapse;width:100%;min-width:950px}th,td{padding:11px;border-bottom:1px solid #24334a;text-align:right;white-space:nowrap}
th{color:#91a2bb;background:#17263a}a{color:#7cb7ff}.tag{border:1px solid #344154;border-radius:20px;padding:3px 8px}
</style></head><body><main><h1>ماسح فرص الانفجار السعري</h1>
<p class="muted">Binance Spot USDT · رصد آلي · محاكاة ومراقبة فقط</p>
<div class="grid">
<div class="card"><div class="muted">الأسواق المفحوصة بكل دورة</div><div class="n">"""+str(status["universe_limit"])+"""</div></div>
<div class="card"><div class="muted">إشارات محفوظة خلال 24 ساعة</div><div class="n">"""+str(sum(status["signals_24h_by_strategy"].values()))+"""</div></div>
<div class="card"><div class="muted">إجمالي الإشارات المسجلة</div><div class="n">"""+str(status["signals_total"])+"""</div></div>
<div class="card"><div class="muted">آخر دورة فحص</div><div class="n" style="font-size:15px">"""+(datetime.fromtimestamp(status["last_run"]["scanned_at_ms"]/1000,timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") if status["last_run"] else "لم تبدأ بعد")+"""</div></div>
</div>
<div class="warn"><b>مهم:</b> هذه إشارات مراقبة أولية وليست توصيات شراء أو نتائج ربحية. يفحص النظام أعلى الأسواق سيولةً، ولا يغطي كل أزواج Binance في هذه المرحلة. لا توجد أوامر حقيقية ولا تداول تلقائي. يجب اختبار الإشارات وقياس نتائجها بعد الرسوم والانزلاق قبل اعتمادها.</div>
<div class="card"><h2>أنواع الإشارات</h2>
<p><b>الانفجار بعد التجميع:</b> نطاق سعري ضيق نسبياً، اختراق بإغلاق شمعة، وارتفاع حجم التداول.</p>
<p><b>الاختراق وإعادة الاختبار:</b> اختراق سابق ثم عودة لاختبار المقاومة مع إغلاق فوقها.</p>
<p><b>استمرار الزخم:</b> صعود متتابع مدعوم بحجم تداول أعلى من المعتاد.</p>
<p class="muted">درجة الإشارة ترتيب داخلي للمقارنة وليست احتمال نجاح أو نسبة ربح.</p></div>
<div class="card"><h2>أحدث الإشارات الأعلى تقييماً خلال 24 ساعة</h2><div class="scroll"><table><thead><tr>
<th>العملة</th><th>الاستراتيجية</th><th>درجة الرصد</th><th>السعر المرجعي</th><th>حجم التداول / المعتاد</th><th>تغير 3 دقائق</th><th>نطاق التجميع</th><th>السبريد</th><th>وقت الإشارة UTC</th>
</tr></thead><tbody>"""+("".join(
"<tr><td><b>"+str(x["symbol"])+"</b></td><td><span class='tag'>"+str(x["strategy"])+"</span></td><td>"+str(round(x["score"],1))+"</td><td>"+format(x["reference_price"],".8g")+"</td><td>"+str(x["volume_ratio"])+"x</td><td>"+str(x["move_3m_pct"])+"%</td><td>"+str(x["compression_pct"])+"%</td><td>"+str(x["spread_pct"])+"%</td><td>"+datetime.fromtimestamp(x["detected_at_ms"]/1000,timezone.utc).strftime("%m-%d %H:%M:%S")+"</td></tr>"
for x in rows["signals"]) or "<tr><td colspan='9'>لم تظهر إشارات مطابقة للشروط بعد. هذا طبيعي؛ لا نريد إجبار النظام على إصدار فرص ضعيفة.</td></tr>")+"""</tbody></table></div></div>
<p class="muted"><a href="/market-scanner/status">بيانات الحالة</a> · <a href="/market-scanner/signals">سجل الإشارات</a> · <a href="/">الداشبورد الرئيسي</a></p>
</main></body></html>"""
    return HTMLResponse(html)


@router.get("/market-scanner/target-trade-replay")
async def market_scanner_target_trade_replay():
    """Conservative OHLC paper replay for 4h/10h exits and +10/+15/+20 targets."""
    conn = _db()
    try:
        rows = conn.execute("""
            SELECT signal_id,symbol,strategy,signal_candle_ms,entry_time_ms,entry_price,outcomes_json
            FROM market_signal_outcomes
            WHERE entry_price IS NOT NULL
            ORDER BY signal_candle_ms ASC
        """).fetchall()
    finally:
        conn.close()

    fee = 0.001
    slippage = 0.001
    stop_pct = 4.0
    targets = (10, 15, 20)
    horizons = (240, 600)
    strategies = ("CONSOLIDATION_BREAKOUT", "BREAKOUT_RETEST", "MOMENTUM_CONTINUATION")

    def summarize(trades):
        n = len(trades)
        if not n:
            return {"sample_size": 0, "target_hits": 0, "stop_hits": 0, "time_exits": 0,
                    "net_positive": 0, "win_rate_pct": None, "average_net_return_pct": None,
                    "expectancy_usdt_per_100": None, "profit_factor": None,
                    "net_pnl_usdt": {"100": 0, "500": 0, "1000": 0}}
        returns = [x["net_return_pct"] for x in trades]
        wins = [x for x in returns if x > 0]
        losses = [x for x in returns if x < 0]
        gross_profit = sum(wins)
        gross_loss = abs(sum(losses))
        total_pct = sum(returns)
        return {
            "sample_size": n,
            "target_hits": sum(1 for x in trades if x["exit_type"] == "target"),
            "stop_hits": sum(1 for x in trades if x["exit_type"] == "stop"),
            "time_exits": sum(1 for x in trades if x["exit_type"] == "time"),
            "net_positive": len(wins),
            "win_rate_pct": round(len(wins) / n * 100, 2),
            "average_net_return_pct": round(total_pct / n, 3),
            "expectancy_usdt_per_100": round(total_pct, 2),
            "profit_factor": round(gross_profit / gross_loss, 3) if gross_loss else (None if not gross_profit else "infinite"),
            "net_pnl_usdt": {str(b): round(sum(returns) * b / 100, 2) for b in (100, 500, 1000)}
        }

    result = {"status": "ok",
              "method": "Entry at first post-signal 1m open; target +10/+15/+20; stop -4%; stop-first if target and stop occur in the same candle; otherwise exit at target/stop or final close at 4h/10h. Fee 0.1% and slippage 0.1% on each side.",
              "fee_per_side_pct": 0.1, "slippage_per_side_pct": 0.1, "stop_loss_pct": -4,
              "horizons": {}, "source_signals_with_entry": len(rows)}
    for horizon in horizons:
        result["horizons"][str(horizon)] = {"label": "4h" if horizon == 240 else "10h", "targets": {}}
        for target in targets:
            grouped = {s: [] for s in strategies}
            all_trades = []
            skipped = 0
            for row in rows:
                saved = json.loads(row["outcomes_json"] or "{}")
                bars = saved.get("_bars") or []
                entry_time = int(row["entry_time_ms"] or saved.get("_entry_time_ms") or 0)
                entry = float(row["entry_price"] or saved.get("_entry_price") or 0)
                if not entry_time or entry <= 0:
                    skipped += 1
                    continue
                deadline = entry_time + horizon * 60000
                window = [b for b in bars if int(b[0]) >= entry_time and int(b[0]) < deadline]
                if len(window) < horizon or int(window[-1][5]) < deadline - 5 * 60000:
                    skipped += 1
                    continue
                stop_price = entry * (1 - stop_pct / 100)
                target_price = entry * (1 + target / 100)
                exit_price = float(window[-1][4])
                exit_type = "time"
                for bar in window[:horizon]:
                    low, high = float(bar[3]), float(bar[2])
                    if low <= stop_price:
                        exit_price, exit_type = stop_price, "stop"
                        break
                    if high >= target_price:
                        exit_price, exit_type = target_price, "target"
                        break
                # Buy: 0.1% adverse slippage and 0.1% fee; sell: same.
                net_factor = (exit_price / entry) * (1 - slippage) * (1 - fee) * (1 - fee) / (1 + slippage)
                trade = {"exit_type": exit_type, "net_return_pct": (net_factor - 1) * 100}
                all_trades.append(trade)
                if row["strategy"] in grouped:
                    grouped[row["strategy"]].append(trade)
            result["horizons"][str(horizon)]["targets"][str(target)] = {
                "skipped_incomplete": skipped,
                "all_strategies": summarize(all_trades),
                "by_strategy": {s: summarize(grouped[s]) for s in strategies}
            }
    return result



NO_STOP_REPLAY_FEE = 0.001
NO_STOP_REPLAY_SLIPPAGE = 0.001
NO_STOP_REPLAY_TARGETS = (10, 30, 100)


def _build_no_stop_24h_replay(limit=500, lookback_hours=168):
    now = _now_ms()
    maturity_cutoff = now - 24 * 60 * 60 * 1000
    cohort_start = maturity_cutoff - lookback_hours * 60 * 60 * 1000
    conn = _db()
    try:
        rows = conn.execute("""
            SELECT o.signal_id,o.symbol,o.strategy,o.signal_candle_ms,o.entry_time_ms,
                   o.entry_price,o.status,o.outcomes_json,COALESCE(s.score,0) AS score
            FROM market_signal_outcomes o
            LEFT JOIN market_scanner_signals s ON s.id=o.signal_id
            WHERE o.signal_candle_ms >= ? AND o.signal_candle_ms < ?
            ORDER BY o.signal_candle_ms DESC LIMIT ?
        """, (cohort_start, maturity_cutoff, limit)).fetchall()
    finally:
        conn.close()

    selected = len(rows)
    candidates = []
    incomplete = 0
    for row in rows:
        if row["status"] != "complete" or not row["entry_time_ms"] or not row["entry_price"]:
            incomplete += 1
            continue
        saved = json.loads(row["outcomes_json"] or "{}")
        bars = saved.get("_bars", [])
        entry_time = int(row["entry_time_ms"])
        entry = float(row["entry_price"])
        deadline = entry_time + 1440 * 60000
        window = [b for b in bars if len(b) >= 6 and entry_time <= int(b[0]) < deadline]
        if (entry <= 0 or len(window) < 1435 or
                int(window[0][0]) > entry_time or
                int(window[-1][5]) < deadline - 60000):
            incomplete += 1
            continue
        candidates.append({
            "signal_id": int(row["signal_id"]), "symbol": row["symbol"],
            "strategy": row["strategy"], "score": float(row["score"] or 0),
            "signal_time_ms": int(row["signal_candle_ms"]),
            "entry_time_ms": entry_time, "entry_price": entry, "bars": window
        })

    # Collapse simultaneous signals on the same symbol to one candidate,
    # retaining the highest-scored strategy. Chronological overlap is handled
    # separately for each target after its actual simulated exit time is known.
    simultaneous = {}
    for item in candidates:
        key = (item["symbol"], item["entry_time_ms"])
        old = simultaneous.get(key)
        if old is None or item["score"] > old["score"]:
            simultaneous[key] = item
    candidates = sorted(simultaneous.values(),
                        key=lambda x: (x["entry_time_ms"], x["symbol"], -x["score"]))

    buy_factor = (1 + NO_STOP_REPLAY_SLIPPAGE) * (1 + NO_STOP_REPLAY_FEE)
    sell_factor = (1 - NO_STOP_REPLAY_SLIPPAGE) * (1 - NO_STOP_REPLAY_FEE)

    def simulate_target(target_pct):
        accepted = []
        busy_until = {}
        skipped_overlap = 0
        for item in candidates:
            symbol = item["symbol"]
            entry_time = item["entry_time_ms"]
            if entry_time < busy_until.get(symbol, 0):
                skipped_overlap += 1
                continue
            entry = item["entry_price"]
            target_price = entry * (1 + target_pct / 100)
            exit_price = float(item["bars"][-1][4])
            exit_time = entry_time + 1440 * 60000
            reason = "time_24h"
            held = 1440
            exit_index = len(item["bars"]) - 1
            for index, bar in enumerate(item["bars"]):
                opn, high = float(bar[1]), float(bar[2])
                if opn >= target_price:
                    exit_price, reason = opn, "target_gap"
                    exit_time = int(bar[0]) + 60000
                    held, exit_index = index + 1, index
                    break
                if high >= target_price:
                    exit_price, reason = target_price, "target"
                    exit_time = int(bar[0]) + 60000
                    held, exit_index = index + 1, index
                    break
            observed = item["bars"][:exit_index + 1]
            lowest = min(float(b[3]) for b in observed)
            mae_pct = (lowest / entry - 1) * 100
            net_return = (exit_price / entry) * sell_factor / buy_factor - 1
            trade = {
                "signal_id": item["signal_id"], "symbol": symbol,
                "strategy": item["strategy"], "score": item["score"],
                "entry_time_ms": entry_time, "exit_time_ms": exit_time,
                "entry_price": entry, "exit_price": exit_price,
                "exit_reason": reason, "held_minutes": held,
                "net_return_pct": net_return * 100,
                "max_adverse_excursion_pct": mae_pct
            }
            accepted.append(trade)
            busy_until[symbol] = exit_time

        wins = [x for x in accepted if x["net_return_pct"] > 0]
        losses = [x for x in accepted if x["net_return_pct"] < 0]
        n = len(accepted)
        avg_net = sum(x["net_return_pct"] for x in accepted) / n if n else None
        avg_win = sum(x["net_return_pct"] for x in wins) / len(wins) if wins else None
        avg_loss = sum(x["net_return_pct"] for x in losses) / len(losses) if losses else None
        equity = 1000.0
        peak = equity
        max_dd = 0.0
        for trade in sorted(accepted, key=lambda x: (x["exit_time_ms"], x["entry_time_ms"])):
            equity *= 1 + trade["net_return_pct"] / 100
            peak = max(peak, equity)
            if peak > 0:
                max_dd = max(max_dd, (peak - equity) / peak * 100)
        per_symbol = {}
        for trade in accepted:
            group = per_symbol.setdefault(trade["symbol"], [])
            group.append(trade["net_return_pct"])
        symbol_summary = [
            {"symbol": symbol, "trades": len(values),
             "wins": sum(1 for v in values if v > 0),
             "net_return_sum_pct": round(sum(values), 3),
             "average_net_pct": round(sum(values) / len(values), 3)}
            for symbol, values in sorted(per_symbol.items())
        ]
        return {
            "target_pct": target_pct, "sample_size": n,
            "target_hits": sum(1 for x in accepted if x["exit_reason"].startswith("target")),
            "winners": len(wins), "losers": len(losses), "breakeven": n-len(wins)-len(losses),
            "win_rate_pct": round(len(wins)/n*100, 2) if n else None,
            "average_winner_net_pct": round(avg_win, 3) if avg_win is not None else None,
            "average_loser_net_pct": round(avg_loss, 3) if avg_loss is not None else None,
            "average_net_pct": round(avg_net, 3) if avg_net is not None else None,
            "worst_trade_net_pct": round(min((x["net_return_pct"] for x in accepted), default=0), 3) if n else None,
            "worst_adverse_excursion_pct": round(min((x["max_adverse_excursion_pct"] for x in accepted), default=0), 3) if n else None,
            "average_adverse_excursion_pct": round(sum(x["max_adverse_excursion_pct"] for x in accepted)/n, 3) if n else None,
            "average_holding_minutes": round(sum(x["held_minutes"] for x in accepted)/n, 1) if n else None,
            "max_drawdown_compounded_equal_weight_pct": round(max_dd, 3),
            "skipped_overlapping_same_symbol": skipped_overlap,
            "unique_symbols": len(per_symbol),
            "net_pnl_usdt": {
                str(budget): round(budget * (avg_net/100) * n, 2) if n and avg_net is not None else 0
                for budget in (100, 500, 1000)
            },
            "per_symbol": symbol_summary,
            "trades": accepted
        }

    target_results = [simulate_target(t) for t in NO_STOP_REPLAY_TARGETS]

    # Capital-constrained replay: 1,000 USDT, ten 100-USDT slots, no leverage.
    # Same-symbol positions cannot overlap; available cash and occupied slots
    # are respected. This is separate from the equal-size statistical table.
    portfolio_results = []
    for result in target_results:
        equity = 1000.0
        cash = equity
        open_positions = []
        closed = []
        max_open_positions = 0
        peak_equity = equity
        max_dd = 0.0
        skipped_full = 0
        skipped_cash = 0
        for trade in sorted(result["trades"], key=lambda x: (x["entry_time_ms"], x["signal_id"])):
            due = [p for p in open_positions if p["exit_time_ms"] <= trade["entry_time_ms"]]
            for pos in due:
                cash += pos["stake"] * (1 + pos["net_return_pct"]/100)
                closed.append(pos)
                open_positions.remove(pos)
            current_equity = cash + sum(p["stake"] for p in open_positions)
            peak_equity = max(peak_equity, current_equity)
            if peak_equity:
                max_dd = max(max_dd, (peak_equity-current_equity)/peak_equity*100)
            if len(open_positions) >= 10:
                skipped_full += 1
                continue
            if any(p["symbol"] == trade["symbol"] for p in open_positions):
                continue
            stake = min(100.0, cash)
            if stake < 1:
                skipped_cash += 1
                continue
            cash -= stake
            open_positions.append({**trade, "stake": stake})
            max_open_positions = max(max_open_positions, len(open_positions))
        for pos in sorted(open_positions, key=lambda x: x["exit_time_ms"]):
            cash += pos["stake"] * (1 + pos["net_return_pct"]/100)
            closed.append(pos)
        final_equity = cash
        peak_equity = max(peak_equity, final_equity)
        if peak_equity:
            max_dd = max(max_dd, (peak_equity-final_equity)/peak_equity*100)
        wins = sum(1 for x in closed if x["net_return_pct"] > 0)
        portfolio_results.append({
            "target_pct": result["target_pct"], "initial_capital_usdt": 1000,
            "final_equity_usdt": round(final_equity, 2),
            "net_pnl_usdt": round(final_equity-1000, 2),
            "net_return_pct": round((final_equity/1000-1)*100, 2),
            "closed_trades": len(closed), "wins": wins, "losses": len(closed)-wins,
            "win_rate_pct": round(wins/len(closed)*100, 2) if closed else None,
            "max_concurrent_positions": max_open_positions,
            "skipped_full_slots": skipped_full, "skipped_insufficient_cash": skipped_cash,
            "max_drawdown_realized_pct": round(max_dd, 2)
        })

    return {
        "status": "ok",
        "method": {
            "cohort": "Mature signals from the 24-hour maturity boundary back through the requested lookback window.",
            "lookback_hours": lookback_hours, "selection_limit": limit,
            "entry": "Stored forward-only paper entry at the open of the first 1m candle after the signal.",
            "exit": "For each target independently, exit at first target touch; otherwise exit at final close of the 24h window.",
            "stop_loss": "Disabled; no stop-loss.",
            "deduplication": "Simultaneous signals on the same symbol and entry time are reduced to the highest-scored signal; later signals on the same symbol are skipped until the prior simulated trade exits.",
            "costs": "0.1% fee and 0.1% slippage per side on entry and exit.",
            "portfolio": "Separate replay with 1,000 USDT initial capital, 100 USDT maximum per position, at most 10 simultaneous positions, no leverage, and no overlapping position in the same symbol.",
            "coverage": "At least 1,435 of 1,440 one-minute candles, including coverage through the end of the 24h window."
        },
        "signals_selected": selected, "completed_eligible_before_dedup": len(candidates),
        "excluded_incomplete": incomplete, "simultaneous_duplicates_removed": selected - incomplete - len(candidates),
        "targets": target_results, "capital_constrained_portfolio": portfolio_results,
        "note": "Paper replay from 1m OHLC candles; target fills, spread, queue priority and market impact cannot be proven. No live execution."
    }


@router.get("/market-scanner/no-stop-24h-replay")
async def market_scanner_no_stop_24h_replay(
    limit: int = Query(500, ge=1, le=1000),
    lookback_hours: int = Query(168, ge=1, le=720)
):
    return _build_no_stop_24h_replay(limit, lookback_hours)


@router.get("/market-scanner/no-stop-24h-replay-report", response_class=HTMLResponse)
async def market_scanner_no_stop_24h_replay_report(
    limit: int = Query(500, ge=1, le=1000),
    lookback_hours: int = Query(168, ge=1, le=720)
):
    data = _build_no_stop_24h_replay(limit, lookback_hours)
    rows = []
    for item in data["targets"]:
        rows.append(
            "<tr><td>{}%</td><td>{}</td><td>{}</td><td>{}</td><td>{:.1f}%</td><td>{}</td><td>{:+.3f}%</td><td>{:+.3f}%</td><td>{:+.3f}%</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
                item["target_pct"], item["sample_size"], item["target_hits"],
                item["winners"], item["win_rate_pct"] or 0, item["losers"],
                item["average_winner_net_pct"] or 0, item["average_loser_net_pct"] or 0,
                item["average_net_pct"] or 0, item["worst_trade_net_pct"] or 0,
                item["worst_adverse_excursion_pct"] or 0, item["average_holding_minutes"] or 0
            )
        )
    portfolio_rows = []
    for item in data["capital_constrained_portfolio"]:
        portfolio_rows.append(
            "<tr><td>{}%</td><td>{}</td><td>{:+.2f}</td><td>{:+.2f}%</td><td>{}</td><td>{:.1f}%</td><td>{:.2f}%</td></tr>".format(
                item["target_pct"], item["closed_trades"], item["net_pnl_usdt"],
                item["net_return_pct"], item["wins"], item["win_rate_pct"] or 0,
                item["max_drawdown_realized_pct"]
            )
        )
    html = """<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>محاكاة 24 ساعة دون وقف خسارة</title>
<style>body{margin:0;padding:20px;background:#0b1220;color:#edf3fb;font:14px/1.8 Arial}main{max-width:1500px;margin:auto}
.card{background:#121c2d;border:1px solid #293a52;border-radius:12px;padding:16px;margin:14px 0}
.warn{background:#30291e;border:1px solid #765b2c;padding:14px;border-radius:10px;margin:14px 0}
table{border-collapse:collapse;width:100%;min-width:1050px}th,td{padding:10px;border-bottom:1px solid #293a52;text-align:center;white-space:nowrap}
th{background:#17263a;color:#aebbd0}.scroll{overflow:auto}.muted{color:#9fb0c7;font-size:12px}
</style></head><body><main><h1>محاكاة الصفقات خلال 24 ساعة — دون وقف خسارة</h1>
<div class="warn"><b>القواعد:</b> لا يوجد وقف خسارة. كل هدف يُختبر مستقلاً؛ الخروج عند أول وصول للهدف أو عند إغلاق 24 ساعة. الرسوم 0.1% والانزلاق 0.1% لكل جهة. تمت إزالة الإشارات المتزامنة المكررة على العملة نفسها، ومنع تداخل صفقات العملة نفسها حتى خروج الصفقة السابقة.</div>
<div class="card">الإشارات ضمن النافذة: <b>""" + str(data["signals_selected"]) + """</b> · المكتملة والمؤهلة قبل إزالة التكرار: <b>""" + str(data["completed_eligible_before_dedup"]) + """</b> · المستبعدة لعدم اكتمال البيانات: <b>""" + str(data["excluded_incomplete"]) + """</b> · التكرارات المتزامنة المحذوفة: <b>""" + str(data["simultaneous_duplicates_removed"]) + """</b> · فترة جمع الإشارات: <b>""" + str(data["method"]["lookback_hours"]) + """ ساعة</b>.</div>
<div class="card"><h2>نتائج الأهداف — إحصائيات كل صفقة</h2><div class="scroll"><table><thead><tr><th>الهدف</th><th>العينة</th><th>وصلت للهدف</th><th>رابحة صافياً</th><th>نسبة الربح</th><th>خاسرة</th><th>متوسط الرابحة</th><th>متوسط الخاسرة</th><th>متوسط صافي الصفقة</th><th>أسوأ صفقة</th><th>أكبر هبوط ضد الدخول</th><th>متوسط مدة الصفقة (دقيقة)</th></tr></thead><tbody>""" + ("".join(rows) or "<tr><td colspan='12'>لا توجد صفقات مكتملة كفاية بعد.</td></tr>") + """</tbody></table></div></div>
<div class="card"><h2>محاكاة محفظة فعلية برأس مال 1,000 USDT</h2><p>حد أقصى 10 مراكز، 100 USDT لكل مركز، لا رافعة، ولا تداخل على العملة نفسها. الصفقات التي لا تتوفر لها سيولة نقدية أو خانة تبقى متروكة.</p><div class="scroll"><table><thead><tr><th>الهدف</th><th>الصفقات المغلقة</th><th>صافي الربح</th><th>العائد</th><th>الرابحة</th><th>نسبة الفوز</th><th>السحب الأقصى المحقق</th></tr></thead><tbody>""" + ("".join(portfolio_rows) or "<tr><td colspan='7'>لا توجد بيانات.</td></tr>") + """</tbody></table></div></div>
<div class="warn">حدود الاختبار: بيانات شموع الدقيقة لا تثبت تنفيذ الأمر عند لمس الهدف، ولا تتضمن إعادة بناء دفتر الأوامر أو أثر حجم الصفقة على السعر. السحب المعروض في المحفظة محسوب عند إغلاق الصفقات فقط وليس لحظياً أثناء بقائها مفتوحة. هذه نتائج ورقية وليست أداءً حقيقياً.</div>
<p class="muted">واجهة JSON: /market-scanner/no-stop-24h-replay</p></main></body></html>"""
    return HTMLResponse(html)


@router.get("/market-scanner/portfolio-replay")
async def market_scanner_portfolio_replay():
    """Single-account chronological replay; independent scenarios for 1/3/5 concurrent positions."""
    conn = _db()
    try:
        rows = conn.execute("""
            SELECT o.signal_id,o.symbol,o.strategy,o.signal_candle_ms,o.entry_time_ms,o.entry_price,
                   o.outcomes_json,COALESCE(s.score,0) AS score
            FROM market_signal_outcomes o
            LEFT JOIN market_scanner_signals s ON s.id=o.signal_id
            WHERE o.entry_price IS NOT NULL
            ORDER BY o.signal_candle_ms ASC,o.signal_id ASC
        """).fetchall()
    finally:
        conn.close()

    fee = 0.001
    slip = 0.001
    allocation_pct = 0.10
    initial_cash = 1000.0
    horizons = (240, 600)
    targets = (10, 15, 20)
    slot_options = (1, 3, 5)
    scenarios = {}
    source_count = len(rows)

    # Prepare one candidate per symbol/entry minute. If several strategies fire
    # together on the same pair, retain the highest-scored signal only.
    prepared = {}
    incomplete = 0
    for row in rows:
        saved = json.loads(row["outcomes_json"] or "{}")
        bars = saved.get("_bars") or []
        entry_time = int(row["entry_time_ms"] or saved.get("_entry_time_ms") or 0)
        entry = float(row["entry_price"] or saved.get("_entry_price") or 0)
        if not entry_time or entry <= 0:
            incomplete += 1
            continue
        for horizon in horizons:
            deadline = entry_time + horizon * 60000
            window = [b for b in bars if int(b[0]) >= entry_time and int(b[0]) < deadline]
            if len(window) < horizon or int(window[-1][5]) < deadline - 5000:
                continue
            for target in targets:
                stop_price = entry * 0.96
                target_price = entry * (1 + target / 100)
                exit_price = float(window[-1][4])
                exit_type = "time"
                exit_ms = int(window[-1][5])
                for bar in window[:horizon]:
                    opn, high, low = float(bar[1]), float(bar[2]), float(bar[3])
                    close_ms = int(bar[5])
                    if opn <= stop_price:
                        exit_price, exit_type, exit_ms = opn, "stop_gap", close_ms
                        break
                    if opn >= target_price:
                        exit_price, exit_type, exit_ms = target_price, "target", close_ms
                        break
                    # Conservative OHLC rule: if both levels trade in one minute,
                    # assume the stop was hit first.
                    if low <= stop_price and high >= target_price:
                        exit_price, exit_type, exit_ms = stop_price, "stop_both", close_ms
                        break
                    if low <= stop_price:
                        exit_price, exit_type, exit_ms = stop_price, "stop", close_ms
                        break
                    if high >= target_price:
                        exit_price, exit_type, exit_ms = target_price, "target", close_ms
                        break
                buy_cost_factor = (1 + slip) * (1 + fee)
                sell_proceeds_factor = (1 - slip) * (1 - fee)
                net_factor = (exit_price / entry) * sell_proceeds_factor / buy_cost_factor
                key = (horizon, target)
                item = {
                    "signal_id": int(row["signal_id"]), "symbol": row["symbol"],
                    "strategy": row["strategy"], "score": float(row["score"] or 0),
                    "entry_ms": entry_time, "exit_ms": exit_ms,
                    "net_factor": net_factor, "net_return_pct": (net_factor - 1) * 100,
                    "exit_type": exit_type
                }
                pkey = (key, row["symbol"], entry_time)
                old = prepared.get(pkey)
                if old is None or item["score"] > old["score"]:
                    prepared[pkey] = item

    def run_portfolio(candidates, max_slots):
        cash = initial_cash
        open_positions = []
        trades = []
        peak_equity = initial_cash
        max_dd = 0.0
        skipped_slots = 0
        skipped_cash = 0
        skipped_same_symbol = 0
        events = sorted(candidates, key=lambda x: (x["entry_ms"], x["signal_id"]))

        def close_due_positions(cutoff_ms):
            nonlocal cash, open_positions, trades, peak_equity, max_dd
            due = [p for p in open_positions if p["exit_ms"] <= cutoff_ms]
            if not due:
                return
            open_positions = [p for p in open_positions if p["exit_ms"] > cutoff_ms]
            for pos in due:
                cash += pos["stake"] * pos["net_factor"]
                trades.append(pos)
            equity_now = cash + sum(p["stake"] for p in open_positions)
            peak_equity = max(peak_equity, equity_now)
            if peak_equity > 0:
                max_dd = max(max_dd, (peak_equity - equity_now) / peak_equity * 100)

        for candidate in events:
            close_due_positions(candidate["entry_ms"])
            if any(p["symbol"] == candidate["symbol"] for p in open_positions):
                skipped_same_symbol += 1
                continue
            if len(open_positions) >= max_slots:
                skipped_slots += 1
                continue
            equity = cash + sum(p["stake"] for p in open_positions)
            stake = equity * allocation_pct
            if stake <= 0 or cash + 1e-9 < stake:
                skipped_cash += 1
                continue
            open_positions.append({**candidate, "stake": stake})
            cash -= stake

        # Settle all remaining positions in exit-time groups. Mark open positions
        # at cost until their simulated exit; this avoids overstating drawdown
        # by temporarily omitting positions that have not yet been processed.
        while open_positions:
            next_exit = min(p["exit_ms"] for p in open_positions)
            close_due_positions(next_exit)

        final_equity = cash
        wins = [t for t in trades if t["net_return_pct"] > 0]
        losses = [t for t in trades if t["net_return_pct"] < 0]
        gross_win = sum(t["stake"] * (t["net_factor"] - 1) for t in wins)
        gross_loss = abs(sum(t["stake"] * (t["net_factor"] - 1) for t in losses))
        return {
            "starting_equity_usdt": initial_cash,
            "final_equity_usdt": round(final_equity, 2),
            "net_profit_usdt": round(final_equity - initial_cash, 2),
            "return_pct": round((final_equity / initial_cash - 1) * 100, 2),
            "max_drawdown_pct_realized": round(max_dd, 2),
            "trades": len(trades),
            "winning_trades": len(wins),
            "losing_trades": len(losses),
            "win_rate_pct": round(len(wins) / len(trades) * 100, 2) if trades else None,
            "profit_factor": round(gross_win / gross_loss, 3) if gross_loss else ("infinite" if gross_win else None),
            "target_exits": sum(t["exit_type"] == "target" for t in trades),
            "stop_exits": sum(t["exit_type"].startswith("stop") for t in trades),
            "time_exits": sum(t["exit_type"] == "time" for t in trades),
            "skipped_max_positions": skipped_slots,
            "skipped_same_symbol_already_open": skipped_same_symbol,
            "skipped_insufficient_cash": skipped_cash,
            "allocation_per_trade_pct_of_equity": 10,
            "max_simultaneous_positions": max_slots
        }

    for horizon in horizons:
        scenarios[str(horizon)] = {"label": "4h" if horizon == 240 else "10h", "targets": {}}
        for target in targets:
            candidates = [v for (k, _, _), v in prepared.items() if k == (horizon, target)]
            # Collapse same-symbol/same-minute duplicates already done above.
            scenarios[str(horizon)]["targets"][str(target)] = {
                "sample_signals": len(candidates),
                "by_max_concurrent_positions": {
                    str(slots): run_portfolio(candidates, slots) for slots in slot_options
                }
            }
    return {
        "status": "ok",
        "method": "One chronological 1000 USDT account. Each entry uses 10% of current equity; proceeds return to cash after exit. Separate scenarios for 1, 3 and 5 concurrent positions. Same-symbol overlapping positions are blocked. Signals at same symbol and entry minute are deduplicated by highest score. Target +10/+15/+20; stop -4%; stop-first if both levels occur in one 1m candle; position slot released only at candle close. Entry and exit each include 0.1% slippage and 0.1% fee.",
        "source_signals_with_entry": source_count,
        "signals_without_entry": incomplete,
        "unique_symbol_entry_candidates": len(prepared),
        "horizons": scenarios,
        "limitations": [
            "OHLC one-minute candles cannot reveal the exact order of trades inside a candle; ambiguous target/stop bars are conservatively counted as stop.",
            "Exit prices are simulated at stop/target levels (or candle close for time exit); live order-book depth and market impact are not reconstructed.",
            "Drawdown is realized-equity drawdown at trade exits, not tick-by-tick mark-to-market drawdown.",
            "10% of equity is allocated per position, not 100% of account; unallocated cash remains idle."
        ]
    }


@router.get("/market-scanner/portfolio-replay-report", response_class=HTMLResponse)
async def market_scanner_portfolio_replay_report():
    data = await market_scanner_portfolio_replay()
    sections = []
    for horizon, hdata in data["horizons"].items():
        rows_html = []
        for target, tdata in hdata["targets"].items():
            for slots, r in tdata["by_max_concurrent_positions"].items():
                rows_html.append(
                    "<tr><td>+{}%</td><td>{}</td><td>{}</td><td>{:.2f}</td><td>{:+.2f}</td><td>{:+.2f}%</td><td>{:.2f}%</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
                        target, slots, r["trades"], r["final_equity_usdt"], r["net_profit_usdt"],
                        r["return_pct"], r["max_drawdown_pct_realized"],
                        r["win_rate_pct"] if r["win_rate_pct"] is not None else "—",
                        r["target_exits"], r["stop_exits"]))
        sections.append(
            "<div class='card'><h2>نتائج نافذة {}</h2><div class='scroll'><table><thead><tr><th>الهدف</th><th>أقصى صفقات متزامنة</th><th>عدد الصفقات</th><th>الرصيد النهائي</th><th>صافي الربح</th><th>العائد</th><th>التراجع الأقصى</th><th>نسبة الصفقات الرابحة</th><th>أهداف</th><th>وقف خسارة</th></tr></thead><tbody>{}</tbody></table></div></div>".format(hdata["label"], "".join(rows_html)))
    html = """<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="60">
<title>محاكاة المحفظة الواحدة</title><style>
body{margin:0;padding:20px;background:#0b1220;color:#edf3fb;font:14px/1.8 Arial,sans-serif}
main{max-width:1450px;margin:auto}.card{background:#121c2d;border:1px solid #24334a;border-radius:12px;padding:16px;margin:14px 0}
.muted{color:#91a2bb;font-size:12px}.warn{background:#2b2417;border:1px solid #6a5428;padding:13px;border-radius:10px;margin:14px 0}
.scroll{overflow:auto}table{border-collapse:collapse;width:100%;min-width:950px}th,td{padding:10px;border-bottom:1px solid #24334a;text-align:right;white-space:nowrap}th{color:#91a2bb;background:#17263a}
</style></head><body><main><h1>محاكاة المحفظة الواحدة</h1>
<p class="muted">رصيد ابتدائي 1,000 USDT · حجم الصفقة 10% من equity الحالي · إعادة استثمار الرصيد · اختبار ورقي فقط</p>
<div class="warn"><b>قواعد المحاكاة:</b> نقارن السماح بصفقة واحدة أو 3 أو 5 صفقات متزامنة. الهدف +10% أو +15% أو +20%، وقف الخسارة -4%، والخروج عند نهاية 4 أو 10 ساعات إذا لم يتحقق الهدف أو الوقف. الرسوم 0.1% والانزلاق 0.1% لكل جهة. إذا لمس الهدف والوقف في شمعة الدقيقة نفسها نحتسب وقف الخسارة أولاً. لا نفتح صفقتين متزامنتين على العملة نفسها.</div>
<div class="muted">الإشارات ذات وقت الدخول والبيانات المكتملة فقط: """+str(data["unique_symbol_entry_candidates"])+""" مرشحاً فريداً عبر جميع النوافذ والأهداف. إجمالي الإشارات ذات دخول: """+str(data["source_signals_with_entry"])+""".</div>
"""+ "".join(sections)+"""
<div class="warn"><b>حدود الدقة:</b> هذه محاكاة تاريخية على شموع الدقيقة وليست سجلاً لتنفيذ أوامر حقيقية. لا تتوفر هنا إعادة بناء كاملة لدفتر الأوامر أو أثر حجم الصفقة على السعر. التراجع المعروض محسوب عند إغلاق الصفقات (وليس لحظياً أثناء بقائها مفتوحة). الأرقام ليست ضماناً للربح ولا تكفي وحدها لاعتماد الاستراتيجية.</div>
<p><a href="/market-scanner/performance-report">العودة إلى تقرير الإشارات</a> · <a href="/market-scanner/report">ماسح الفرص</a></p>
</main></body></html>"""
    return HTMLResponse(html)


# --- Ten-slot portfolio laboratory (paper-only, separate from existing simulator) ---

def _portfolio_lab_candidates():
    conn = _db()
    try:
        rows = conn.execute("""
            SELECT o.signal_id,o.symbol,o.strategy,o.signal_candle_ms,o.entry_time_ms,
                   o.entry_price,o.outcomes_json,COALESCE(s.score,0)
            FROM market_signal_outcomes o
            LEFT JOIN market_scanner_signals s ON s.id=o.signal_id
            WHERE o.entry_price IS NOT NULL AND o.status='complete'
            ORDER BY o.signal_candle_ms ASC
        """).fetchall()
    finally:
        conn.close()
    candidates = []
    seen = set()
    for r in rows:
        saved = json.loads(r[6] or "{}")
        bars = saved.get("_bars", [])
        entry_time = int(r[4] or saved.get("_entry_time_ms") or 0)
        entry = float(r[5] or saved.get("_entry_price") or 0)
        if not entry_time or entry <= 0:
            continue
        # Require an actual full 24-hour observation window; no partial-window backfill.
        window = [b for b in bars if len(b) >= 6 and entry_time <= int(b[0]) < entry_time + 1440*60000]
        if len(window) < 1435:
            continue
        key = (r[1], entry_time)
        if key in seen:
            continue
        seen.add(key)
        candidates.append({
            "signal_id": int(r[0]), "symbol": r[1], "strategy": r[2],
            "signal_time": int(r[3]), "entry_time": entry_time, "entry": entry,
            "score": float(r[7] or 0), "bars": window[:1440]
        })
    return candidates


def _portfolio_lab_trade(candidate, exit_mode):
    entry = candidate["entry"]
    # 0.1% fee + 0.1% slippage on each side; entry cost and exit proceeds are both charged.
    entry_cost = entry * 1.002
    peak = entry
    active_trailing = False
    stop_pct = 0.03
    hard_stop = entry * (1-stop_pct)
    exit_price = None
    exit_reason = "time_24h"
    exit_time = candidate["entry_time"] + 1440*60000
    for bar in candidate["bars"]:
        ts, opn, high, low, close = int(bar[0]), float(bar[1]), float(bar[2]), float(bar[3]), float(bar[4])
        if exit_mode == "adaptive_trail":
            peak = max(peak, high)
            if peak >= entry * 1.04:
                active_trailing = True
            trail = peak * 0.975 if active_trailing else hard_stop
            stop = max(hard_stop, trail) if active_trailing else hard_stop
        elif exit_mode == "wide_stop":
            stop = entry * 0.95
        else:
            stop = hard_stop
        # Conservative intrabar rule: if stop and target/trailing are both touched,
        # assume the adverse stop was hit first. A gap below the stop fills at open.
        if low <= stop:
            exit_price = min(opn, stop)
            exit_reason = "stop_or_trail"
            exit_time = ts + 59999
            break
    if exit_price is None:
        last = candidate["bars"][-1]
        exit_price = float(last[4])
        exit_time = int(last[5])
    net_return = (exit_price * 0.998 / entry_cost) - 1
    return {
        "signal_id": candidate["signal_id"], "symbol": candidate["symbol"],
        "strategy": candidate["strategy"], "score": candidate["score"],
        "entry_time": candidate["entry_time"], "exit_time": exit_time,
        "entry_price": entry, "exit_price": exit_price, "exit_reason": exit_reason,
        "net_return_pct": net_return*100
    }


def _portfolio_lab_run(candidates, mode, exit_mode):
    # Chronological event replay: 10 independently recycled slots, 10% of current
    # account equity allocated to each new position. No leverage and no duplicate symbol.
    prepared = []
    for c in candidates:
        if mode == "selective" and c["score"] < 70:
            continue
        prepared.append(_portfolio_lab_trade(c, exit_mode))
    prepared.sort(key=lambda x: (x["entry_time"], -x["score"], x["symbol"]))
    equity = 1000.0
    peak_equity = equity
    max_dd = 0.0
    open_positions = {}
    realized = []
    skipped_full = 0
    skipped_duplicate = 0
    max_open = 0
    for trade in prepared:
        # Settle all positions whose exits occur at or before this signal's entry.
        due = sorted([p for p in open_positions.values() if p["exit_time"] <= trade["entry_time"]],
                     key=lambda x: x["exit_time"])
        for p in due:
            equity += p["stake"] * p["net_return_pct"] / 100
            realized.append(p)
            del open_positions[p["symbol"]]
            peak_equity = max(peak_equity, equity)
            if peak_equity > 0:
                max_dd = max(max_dd, (peak_equity-equity)/peak_equity*100)
        if trade["symbol"] in open_positions:
            skipped_duplicate += 1
            continue
        if len(open_positions) >= 10:
            skipped_full += 1
            continue
        stake = equity / 10.0
        if stake <= 0:
            continue
        open_positions[trade["symbol"]] = {**trade, "stake": stake}
        max_open = max(max_open, len(open_positions))
    for p in sorted(open_positions.values(), key=lambda x: x["exit_time"]):
        equity += p["stake"] * p["net_return_pct"] / 100
        realized.append(p)
        peak_equity = max(peak_equity, equity)
        if peak_equity > 0:
            max_dd = max(max_dd, (peak_equity-equity)/peak_equity*100)
    wins = sum(1 for x in realized if x["net_return_pct"] > 0)
    losses = len(realized)-wins
    gross_profit = sum(x["stake"]*x["net_return_pct"]/100 for x in realized if x["net_return_pct"] > 0)
    gross_loss = -sum(x["stake"]*x["net_return_pct"]/100 for x in realized if x["net_return_pct"] < 0)
    daily = {}
    for x in realized:
        day = datetime.fromtimestamp(x["exit_time"]/1000, timezone.utc).strftime("%Y-%m-%d")
        daily[day] = daily.get(day, 0.0) + x["stake"]*x["net_return_pct"]/100
    daily_values = list(daily.values())
    return {
        "mode": mode, "exit_mode": exit_mode, "initial_equity": 1000.0,
        "final_equity": round(equity, 4), "net_pnl_usdt": round(equity-1000, 4),
        "net_return_pct": round((equity/1000-1)*100, 4),
        "max_drawdown_realized_pct": round(max_dd, 4),
        "closed_trades": len(realized), "wins": wins, "losses": losses,
        "win_rate_pct": round(wins/len(realized)*100, 2) if realized else None,
        "profit_factor": round(gross_profit/gross_loss, 3) if gross_loss else (None if not gross_profit else "infinite"),
        "max_concurrent_positions": max_open, "slots": 10,
        "skipped_because_all_slots_full": skipped_full,
        "skipped_duplicate_symbol": skipped_duplicate,
        "days_with_closed_trades": len(daily),
        "profitable_days": sum(1 for x in daily_values if x > 0),
        "losing_days": sum(1 for x in daily_values if x < 0),
        "profitable_day_rate_pct": round(sum(1 for x in daily_values if x > 0)/len(daily_values)*100, 2) if daily_values else None,
        "daily_net_pnl": [{"utc_date":k,"net_pnl_usdt":round(v,4)} for k,v in sorted(daily.items())],
        "trades": [{k:v for k,v in x.items() if k not in ("stake",)} for x in realized[-200:]],
        "methodology": "Forward signal time; entry at next 1m candle open; max 10 positions; each new position uses 10% of current equity; same symbol cannot overlap; 24h max hold; 0.1% fee + 0.1% slippage per side; stop-first on ambiguous candles. Drawdown is realized-only in this initial replay."
    }


@router.get("/market-scanner/ten-slot-lab")
async def ten_slot_lab_api():
    candidates = _portfolio_lab_candidates()
    runs = []
    for mode in ("fully_invested", "selective"):
        for exit_mode in ("fixed_3pct", "wide_stop", "adaptive_trail"):
            runs.append(_portfolio_lab_run(candidates, mode, exit_mode))
    return {
        "status": "ok", "initial_capital_usdt": 1000, "slots": 10,
        "eligible_complete_24h_signals": len(candidates),
        "signals_by_strategy": {s:sum(1 for c in candidates if c["strategy"]==s)
                                for s in sorted({c["strategy"] for c in candidates})},
        "selection_modes": {
            "fully_invested": "Use every eligible signal in chronological order until 10 slots are occupied; if fewer than 10 opportunities exist, slots remain empty rather than inventing trades.",
            "selective": "Only signals with score >= 70; cash may remain unused."
        },
        "exit_modes": {
            "fixed_3pct": "Hard stop -3%, otherwise exit at 24h.",
            "wide_stop": "Hard stop -5%, otherwise exit at 24h.",
            "adaptive_trail": "Hard stop -3%; after price reaches +4%, trail peak by 2.5%; otherwise exit at 24h."
        },
        "results": runs
    }


@router.get("/market-scanner/ten-slot-lab-report", response_class=HTMLResponse)
async def ten_slot_lab_report():
    data = await ten_slot_lab_api()
    cards = []
    for r in data["results"]:
        cards.append(
            "<tr><td>{}</td><td>{}</td><td>{}</td><td>{:+.2f} USDT</td><td>{:+.2f}%</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
                r["mode"], r["exit_mode"], r["closed_trades"], r["net_pnl_usdt"],
                r["net_return_pct"], r["max_drawdown_realized_pct"],
                r["win_rate_pct"] if r["win_rate_pct"] is not None else "—",
                r["profitable_day_rate_pct"] if r["profitable_day_rate_pct"] is not None else "—"))
    sample = data["eligible_complete_24h_signals"]
    html = """<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta http-equiv="refresh" content="60">
<title>مختبر المحفظة ذات 10 مراكز</title><style>
body{margin:0;padding:20px;background:#0b1220;color:#edf3fb;font:14px/1.9 Arial,sans-serif}
main{max-width:1200px;margin:auto}.card{background:#121c2d;border:1px solid #24334a;border-radius:12px;padding:16px;margin:14px 0}
.muted{color:#91a2bb;font-size:12px}.warn{background:#2b2417;border:1px solid #6a5428;padding:14px;border-radius:10px;margin:14px 0}
table{border-collapse:collapse;width:100%;min-width:850px}th,td{padding:11px;border-bottom:1px solid #24334a;text-align:right}th{background:#17263a;color:#91a2bb}.scroll{overflow:auto}a{color:#7cb7ff}
</style></head><body><main><h1>مختبر المحفظة ذات 10 مراكز</h1>
<p>رأس المال الابتدائي 1,000 USDT · 10 مراكز كحد أقصى · إعادة تدوير المبلغ بعد إغلاق المركز · الاحتفاظ حتى 24 ساعة.</p>
<div class="warn"><b>تنبيه منهجي:</b> هذا أول اختبار محفظة باستخدام الإشارات الموجودة حالياً فقط، وليس استراتيجية جديدة مثبتة. لا يفتح النظام صفقات وهمية لمجرد ملء الخانات: إذا لم تتوفر 10 فرص صالحة، ستبقى بعض الخانات غير مشغولة. جميع النتائج ورقية، مع رسوم وانزلاق مقدارهما 0.1% لكل جهة. السحب الأقصى هنا محسوب من الصفقات المغلقة فقط، وليس السحب اللحظي للمراكز المفتوحة.</div>
<div class="card"><b>الإشارات المكتملة والمتاحة لاختبار 24 ساعة:</b> """+str(sample)+"""</div>
<div class="card"><h2>مقارنة أوضاع الدخول وطرق الخروج</h2><div class="scroll"><table><thead><tr><th>وضع الدخول</th><th>طريقة الخروج</th><th>الصفقات</th><th>صافي الربح</th><th>العائد</th><th>السحب الأقصى المحقق</th><th>نسبة الفوز</th><th>الأيام الرابحة</th></tr></thead><tbody>"""+("".join(cards) or "<tr><td colspan='8'>لا توجد بيانات مكتملة كافية بعد.</td></tr>")+"""</tbody></table></div></div>
<div class="card"><h2>كيف نقرأ النتائج؟</h2><p>«ممتلئ قدر الإمكان» يعني استخدام كل إشارة صالحة مع وجود خانة فارغة، وليس الدخول العشوائي. وضع «انتقائي» لا يقبل إلا الإشارات ذات التقييم 70 فأعلى. يتم احتساب حجم كل صفقة عند فتحها على أساس 10% من قيمة المحفظة حينها.</p><p>الاختبار الحالي يستخدم فقط العملات والإشارات التي جمعها الماسح السابق، وعينة 24 ساعة المكتملة. لا يشمل كل عملات Binance ولا يثبت وجود ربح يومي. نحتاج عينة أكبر واختباراً زمنياً خارج العينة قبل اعتماد أي طريقة.</p></div>
<p class="muted"><a href="/market-scanner/performance-report">نتائج الإشارات</a> · <a href="/market-scanner/report">الماسح المباشر</a> · <a href="/">الداشبورد</a></p>
</main></body></html>"""
    return HTMLResponse(html)
