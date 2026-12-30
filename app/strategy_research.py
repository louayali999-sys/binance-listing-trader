import asyncio
import csv
import io
import json
import os
import sqlite3
import time
import zipfile
from datetime import datetime, timezone, date, timedelta

import httpx
from fastapi import APIRouter
from fastapi.responses import HTMLResponse

router = APIRouter()
BASE_URL = os.getenv("BINANCE_BASE_URL", "https://data-api.binance.vision")
DB_PATH = os.getenv("DB_PATH", "/data/listings.db")
LOOKBACK_DAYS = 180
UNIVERSE_SIZE = 20
MIN_QUOTE_VOLUME = 5_000_000
FEE = 0.001
SLIPPAGE = 0.001
TARGET_GROSS = 0.105
STOP_LEVELS = (0.035, 0.05, 0.07)
MAX_HOLD_BARS = 96
CACHE_SECONDS = 6 * 60 * 60
LAB_LOCK = asyncio.Lock()


def _conn():
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.execute("PRAGMA busy_timeout=30000")
    c.execute("""CREATE TABLE IF NOT EXISTS strategy_research_cache (
        cache_key TEXT PRIMARY KEY, created_at_ms INTEGER NOT NULL, payload_json TEXT NOT NULL
    )""")
    c.commit()
    return c


def _ema(values, period):
    out = [None] * len(values)
    if len(values) < period:
        return out
    alpha = 2.0 / (period + 1)
    current = sum(values[:period]) / period
    out[period - 1] = current
    for i in range(period, len(values)):
        current = values[i] * alpha + current * (1 - alpha)
        out[i] = current
    return out


def _rsi(closes, period=14):
    out = [None] * len(closes)
    if len(closes) <= period:
        return out
    gains = []
    losses = []
    for i in range(1, len(closes)):
        d = closes[i] - closes[i - 1]
        gains.append(max(d, 0.0))
        losses.append(max(-d, 0.0))
        if i >= period:
            avg_gain = sum(gains[i-period:i]) / period
            avg_loss = sum(losses[i-period:i]) / period
            out[i] = 100.0 if avg_loss == 0 else 100 - 100 / (1 + avg_gain / avg_loss)
    return out


def _build_hourly(rows):
    grouped = {}
    for r in rows:
        hour = int(r[0]) // 3_600_000
        if hour not in grouped:
            grouped[hour] = [int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[7])]
        else:
            x = grouped[hour]
            x[2] = max(x[2], float(r[2]))
            x[3] = min(x[3], float(r[3]))
            x[4] = float(r[4])
            x[5] += float(r[7])
    keys = sorted(grouped)
    return keys, [grouped[k] for k in keys]


def _indicators(rows):
    closes = [float(r[4]) for r in rows]
    opens = [float(r[1]) for r in rows]
    highs = [float(r[2]) for r in rows]
    lows = [float(r[3]) for r in rows]
    volumes = [float(r[7]) for r in rows]
    ema20 = _ema(closes, 20)
    ema50 = _ema(closes, 50)
    rsi14 = _rsi(closes, 14)
    hour_keys, hourly = _build_hourly(rows)
    hclose = [x[4] for x in hourly]
    h_ema50 = _ema(hclose, 50)
    h_ema200 = _ema(hclose, 200)
    hour_map = {k: i for i, k in enumerate(hour_keys)}
    htrend = []
    for r in rows:
        hi = hour_map.get(int(r[0]) // 3_600_000, -1)
        # Use only the last fully closed hourly candle, never the current hour.
        if hi > 0:
            hi -= 1
        if hi >= 0 and h_ema50[hi] is not None and h_ema200[hi] is not None:
            strength = (h_ema50[hi] / h_ema200[hi] - 1) * 100 if h_ema200[hi] else 0
            htrend.append((h_ema50[hi] > h_ema200[hi], hclose[hi] > h_ema50[hi], strength))
        else:
            htrend.append((False, False, 0.0))
    vol_ratio = [None] * len(rows)
    for i in range(20, len(rows)):
        avg = sum(volumes[i-20:i]) / 20
        vol_ratio[i] = volumes[i] / avg if avg > 0 else 0
    prior_high20 = [None] * len(rows)
    prior_high10 = [None] * len(rows)
    for i in range(20, len(rows)):
        prior_high20[i] = max(highs[i-20:i])
        prior_high10[i] = max(highs[i-10:i])
    return closes, opens, highs, lows, ema20, ema50, rsi14, htrend, vol_ratio, prior_high20, prior_high10


def _strategy_flags(i, data):
    closes, opens, highs, lows, ema20, ema50, rsi, htrend, vr, high20, high10 = data
    if i < 220 or any(x[i] is None for x in (ema20, ema50, rsi, vr, high20, high10)):
        return []
    trend_up = htrend[i][0] and htrend[i][1]
    trend_strength = htrend[i][2]
    green = closes[i] > opens[i]
    ret4 = (closes[i] / closes[i-4] - 1) * 100 if closes[i-4] else 0
    candle_move = (closes[i] / opens[i] - 1) * 100 if opens[i] else 999
    compression = ((max(highs[i-20:i]) - min(lows[i-20:i])) /
                   (sum(closes[i-20:i]) / 20)) * 100 if sum(closes[i-20:i]) else 999
    flags = []

    # A: higher-timeframe trend + orderly 15m pullback and bullish reclaim.
    if (trend_up and ema20[i] > ema50[i] and lows[i] <= ema20[i] * 1.006
            and closes[i] > ema20[i] and 42 <= rsi[i] <= 62
            and green and vr[i] >= 1.15):
        flags.append("TREND_PULLBACK")

    # B: range expansion with volume, only in an established hourly uptrend.
    if (trend_up and closes[i] > high20[i] * 1.001 and closes[i] > ema20[i]
            and vr[i] >= 1.8 and green):
        flags.append("VOLUME_BREAKOUT")

    # C: measured momentum continuation, avoiding very extended single candles.
    candle_move = (closes[i] / opens[i] - 1) * 100 if opens[i] else 999
    if (trend_up and closes[i] > high10[i] and closes[i] > ema20[i]
            and 1.0 <= ret4 <= 5.0 and vr[i] >= 1.5 and green
            and candle_move <= 4.0):
        flags.append("MOMENTUM_CONTINUATION")

    # D: stricter trend pullback, requiring a clearly separated hourly trend.
    ema_spread = (ema20[i] / ema50[i] - 1) * 100 if ema50[i] else 0
    if (trend_up and trend_strength >= 1.5 and ema_spread >= 0.25
            and lows[i] <= ema20[i] * 1.004 and closes[i] > ema20[i]
            and 45 <= rsi[i] <= 60 and vr[i] >= 1.2
            and 0.2 <= ret4 <= 2.5 and green):
        flags.append("STRONG_TREND_PULLBACK")

    # E: low-volatility compression followed by a high-volume range break.
    if (trend_up and trend_strength >= 1.0 and compression <= 5.0
            and closes[i] > high20[i] * 1.001 and vr[i] >= 2.2
            and 55 <= rsi[i] <= 75 and 0.3 <= candle_move <= 3.5):
        flags.append("COMPRESSION_BREAKOUT")

    # F: oversold momentum reset within an established hourly uptrend.
    if (trend_up and trend_strength >= 0.5 and rsi[i-1] is not None
            and rsi[i-1] < 35 and 35 <= rsi[i] <= 48
            and closes[i] > highs[i-1] and closes[i] > ema20[i]
            and vr[i] >= 1.3 and green):
        flags.append("RSI_REBOUND")
    return flags


def _simulate_trade(rows, entry_index, stop_gross):
    entry = float(rows[entry_index][1])
    if entry <= 0:
        return None
    target = entry * (1 + TARGET_GROSS)
    stop = entry * (1 - stop_gross)
    end = min(len(rows), entry_index + MAX_HOLD_BARS)
    exit_price = float(rows[end-1][4])
    exit_reason = "time_24h"
    exit_index = end - 1
    for j in range(entry_index, end):
        opn, high, low = float(rows[j][1]), float(rows[j][2]), float(rows[j][3])
        if opn <= stop:
            exit_price, exit_reason, exit_index = opn, "stop_gap", j
            break
        if opn >= target:
            exit_price, exit_reason, exit_index = target, "target_gap", j
            break
        if low <= stop and high >= target:
            exit_price, exit_reason, exit_index = stop, "stop_both", j
            break
        if low <= stop:
            exit_price, exit_reason, exit_index = stop, "stop", j
            break
        if high >= target:
            exit_price, exit_reason, exit_index = target, "target", j
            break
    buy_factor = (1 + SLIPPAGE) * (1 + FEE)
    sell_factor = (1 - SLIPPAGE) * (1 - FEE)
    net_return = (exit_price / entry) * sell_factor / buy_factor - 1
    return {
        "entry_time_ms": int(rows[entry_index][0]),
        "exit_time_ms": int(rows[exit_index][6]),
        "entry_price": entry,
        "exit_price": exit_price,
        "exit_reason": exit_reason,
        "net_return_pct": net_return * 100,
        "held_bars": exit_index - entry_index + 1,
    }


def _summarize(trades):
    n = len(trades)
    if not n:
        return {"trades": 0, "positive_win_rate_pct": None, "target_10pct_net_rate_pct": None}
    wins = [x for x in trades if x["net_return_pct"] > 0]
    qualifying = [x for x in trades if x["net_return_pct"] >= 10]
    losses = [x for x in trades if x["net_return_pct"] < 0]
    gross_wins = sum(x["net_return_pct"] for x in wins)
    gross_losses = abs(sum(x["net_return_pct"] for x in losses))
    return {
        "trades": n,
        "positive_wins": len(wins),
        "positive_win_rate_pct": round(len(wins) / n * 100, 2),
        "trades_net_10pct_or_more": len(qualifying),
        "target_10pct_net_rate_pct": round(len(qualifying) / n * 100, 2),
        "stop_exits": sum(x["exit_reason"].startswith("stop") for x in trades),
        "target_exits": sum("target" in x["exit_reason"] for x in trades),
        "time_exits": sum(x["exit_reason"] == "time_24h" for x in trades),
        "average_net_return_pct": round(sum(x["net_return_pct"] for x in trades) / n, 3),
        "average_winning_return_pct": round(sum(x["net_return_pct"] for x in wins) / len(wins), 3) if wins else None,
        "average_losing_return_pct": round(sum(x["net_return_pct"] for x in losses) / len(losses), 3) if losses else None,
        "median_net_return_pct": round(sorted(x["net_return_pct"] for x in trades)[n//2], 3),
        "profit_factor": round(gross_wins / gross_losses, 3) if gross_losses else ("infinite" if gross_wins else None),
        "average_holding_hours": round(sum(x["held_bars"] for x in trades) * 0.25 / n, 2),
        "max_loss_pct": round(min(x["net_return_pct"] for x in trades), 3),
        "max_win_pct": round(max(x["net_return_pct"] for x in trades), 3),
    }


def _parse_kline_archive(content):
    result = []
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        names = [n for n in archive.namelist() if n.lower().endswith(".csv")]
        if not names:
            return result
        with archive.open(names[0]) as raw:
            reader = csv.reader(io.TextIOWrapper(raw, encoding="utf-8"))
            for row in reader:
                if len(row) < 8:
                    continue
                try:
                    open_ts = int(row[0])
                    close_ts = int(row[6])
                    # Binance Vision archive timestamps switched to microseconds;
                    # the REST API still returns milliseconds.
                    if open_ts > 10**14:
                        open_ts //= 1000
                    if close_ts > 10**14:
                        close_ts //= 1000
                    row[0] = str(open_ts)
                    row[6] = str(close_ts)
                    result.append(row)
                except (ValueError, TypeError):
                    continue
    return result


async def _fetch_symbol(client, symbol, start_ms):
    start_day = datetime.fromtimestamp(start_ms / 1000, timezone.utc).date()
    now_dt = datetime.now(timezone.utc)
    today = now_dt.date()
    first_current_month = date(today.year, today.month, 1)
    months = []
    cursor = date(start_day.year, start_day.month, 1)
    while cursor < first_current_month:
        months.append(cursor)
        cursor = date(cursor.year + (cursor.month == 12), 1 if cursor.month == 12 else cursor.month + 1, 1)

    semaphore = asyncio.Semaphore(2)

    async def fetch_zip(url):
        async with semaphore:
            response = await client.get(url)
            if response.status_code == 404:
                return []
            response.raise_for_status()
            return _parse_kline_archive(response.content)

    tasks = []
    for month in months:
        ym = f"{month.year}-{month.month:02d}"
        url = f"https://data.binance.vision/data/spot/monthly/klines/{symbol}/15m/{symbol}-15m-{ym}.zip"
        tasks.append(fetch_zip(url))

    # The current month is not yet published as a monthly archive. Use its
    # completed daily archives, then append today's still-forming data from REST.
    day = first_current_month
    while day < today:
        ds = day.isoformat()
        url = f"https://data.binance.vision/data/spot/daily/klines/{symbol}/15m/{symbol}-15m-{ds}.zip"
        tasks.append(fetch_zip(url))
        day += timedelta(days=1)

    batches = await asyncio.gather(*tasks, return_exceptions=True)
    rows = []
    for batch in batches:
        if isinstance(batch, Exception):
            continue
        rows.extend(batch)

    # REST supplies the current UTC day, which is not yet in the daily archive.
    today_start = int(datetime(today.year, today.month, today.day, tzinfo=timezone.utc).timestamp() * 1000)
    async with semaphore:
        recent = await client.get(f"{BASE_URL}/api/v3/klines", params={
            "symbol": symbol, "interval": "15m", "startTime": today_start, "limit": 200
        })
        recent.raise_for_status()
        rows.extend(x for x in recent.json() if int(x[6]) < int(time.time() * 1000))

    dedup = {}
    for row in rows:
        try:
            ts = int(row[0])
            if ts >= start_ms and int(row[6]) < int(time.time() * 1000):
                dedup[ts] = row
        except (ValueError, TypeError, IndexError):
            continue
    result = [dedup[k] for k in sorted(dedup)]
    if len(result) < 500:
        raise RuntimeError(f"only {len(result)} archived 15m candles were available")
    return result


async def _run_research():
    now = int(time.time() * 1000)
    start = now - LOOKBACK_DAYS * 86_400_000
    async with httpx.AsyncClient(headers={"User-Agent": "BinanceStrategyResearch/1.0"},
                                 timeout=httpx.Timeout(25, connect=8)) as client:
        t = await client.get(f"{BASE_URL}/api/v3/ticker/24hr")
        t.raise_for_status()
        tickers = t.json()
        excluded = ("UPUSDT", "DOWNUSDT", "BULLUSDT", "BEARUSDT")
        stable_bases = {"USDC", "USD1", "RLUSD", "USDT", "BUSD", "FDUSD", "TUSD", "USDP",
                        "DAI", "USDE", "USDS", "EURI", "EURC", "EUR", "USDD", "PYUSD", "USDG", "EURT"}
        eligible = [x for x in tickers if x.get("symbol", "").endswith("USDT")
                    and x.get("symbol", "")[:-4] not in stable_bases
                    and not x.get("symbol", "").endswith(excluded)
                    and float(x.get("quoteVolume") or 0) >= MIN_QUOTE_VOLUME]
        eligible.sort(key=lambda x: float(x.get("quoteVolume") or 0), reverse=True)
        universe = eligible[:UNIVERSE_SIZE]
        sem = asyncio.Semaphore(2)

        async def one(ticker):
            async with sem:
                try:
                    rows = await _fetch_symbol(client, ticker["symbol"], start)
                    return ticker["symbol"], rows, None
                except Exception as exc:
                    return ticker["symbol"], [], str(exc)[:180]

        fetched = await asyncio.gather(*(one(x) for x in universe))
    symbols = []
    errors = []
    raw_trades = {f"{k}|SL{stop*100:.1f}": []
                  for k in ("TREND_PULLBACK", "VOLUME_BREAKOUT", "MOMENTUM_CONTINUATION", "STRONG_TREND_PULLBACK", "COMPRESSION_BREAKOUT", "RSI_REBOUND")
                  for stop in STOP_LEVELS}
    start_times = []
    end_times = []
    for symbol, rows, error in fetched:
        if error:
            errors.append({"symbol": symbol, "error": error})
            continue
        if len(rows) < 500:
            errors.append({"symbol": symbol, "error": f"insufficient candles: {len(rows)}"})
            continue
        symbols.append({"symbol": symbol, "candles": len(rows)})
        data = _indicators(rows)
        start_times.append(int(rows[0][0]))
        end_times.append(int(rows[-1][0]))
        for strategy_key in raw_trades:
            strategy, stop_label = strategy_key.split("|")
            stop_pct = float(stop_label[2:]) / 100.0
            next_available = 800
            for i in range(800, len(rows) - MAX_HOLD_BARS):
                if i < next_available:
                    continue
                flags = _strategy_flags(i, data)
                if strategy not in flags:
                    continue
                trade = _simulate_trade(rows, i + 1, stop_pct)
                if trade is None:
                    continue
                trade.update({"symbol": symbol, "strategy": strategy,
                              "stop_pct": stop_pct * 100,
                              "signal_time_ms": int(rows[i][0])})
                raw_trades[strategy_key].append(trade)
                next_available = i + 1 + trade["held_bars"]
    split_ms = (min(start_times) + (max(end_times) - min(start_times)) // 2) if start_times and end_times else now
    results = {}
    for strategy, trades in raw_trades.items():
        trades.sort(key=lambda x: x["entry_time_ms"])
        in_sample = [x for x in trades if x["entry_time_ms"] < split_ms]
        out_sample = [x for x in trades if x["entry_time_ms"] >= split_ms]
        results[strategy] = {
            "all_period": _summarize(trades),
            "out_of_sample": _summarize(out_sample),
            "development_period": _summarize(in_sample),
            "sample_requirement_met": len(out_sample) >= 30,
            "passes_user_rule": (
                len(out_sample) >= 30
                and (_summarize(out_sample).get("positive_win_rate_pct") or 0) >= 80
                and (_summarize(out_sample).get("average_winning_return_pct") or 0) >= 10
            ),
            "sample_trades": trades[-100:],
        }
    return {
        "status": "ok",
        "research_method": "Binance Spot 15m candles; 180 calendar days; current top 40 non-stablecoin USDT pairs by 24h quote volume (minimum 5m USDT); entries at next 15m candle open; exits at +10.5% gross target, one of -3.5%/-5%/-7% stops or 24h; stop-first when both levels occur in one candle; 0.1% fee and 0.1% slippage per side; chronological 50/50 development and out-of-sample split.",
        "success_definition": "Acceptance requires at least 80% profitable trades in the out-of-sample period AND average net return of winning trades of at least +10.00%. The share of all trades that individually net +10.00% is also reported separately.",
        "universe": {"requested": UNIVERSE_SIZE, "downloaded": len(symbols), "symbols": symbols,
                     "min_quote_volume_24h_usdt": MIN_QUOTE_VOLUME},
        "data": {"interval": "15m", "lookback_days": LOOKBACK_DAYS,
                 "split_time_utc": datetime.fromtimestamp(split_ms/1000, timezone.utc).isoformat(),
                 "fetch_errors": errors},
        "costs": {"fee_per_side_pct": FEE*100, "slippage_per_side_pct": SLIPPAGE*100,
                  "gross_target_pct": TARGET_GROSS*100, "tested_gross_stop_levels_pct": [x*100 for x in STOP_LEVELS],
                  "estimated_net_at_target_pct": round(((1+TARGET_GROSS)*(1-SLIPPAGE)*(1-FEE)/((1+SLIPPAGE)*(1+FEE))-1)*100, 3)},
        "rules": {"minimum_oos_trades": 30, "minimum_positive_win_rate_pct": 80,
                  "minimum_average_winning_return_pct": 10},
        "strategies": results,
        "limitations": [
            "This first study covers currently active high-volume pairs only; delisted assets and survivorship bias are not included.",
            "15-minute OHLC candles cannot reveal the exact order of trades within a candle; ambiguous stop/target bars are counted as stop.",
            "Fixed fee and slippage estimates are not live order-book fills; market impact for large orders is not modelled.",
            "A strategy passing this historical screen still requires forward paper trading and a larger sample before live use."
        ]
    }


@router.get("/strategy-research/run")
async def strategy_research_run(refresh: bool = False):
    if LAB_LOCK.locked():
        return {"status": "running", "message": "The historical strategy study is already running. Retry shortly."}
    async with LAB_LOCK:
        if not refresh:
            c = _conn()
            try:
                row = c.execute("SELECT created_at_ms,payload_json FROM strategy_research_cache WHERE cache_key='v8'").fetchone()
                if row and int(time.time()*1000)-row[0] < CACHE_SECONDS:
                    payload = json.loads(row[1])
                    payload["cached"] = True
                    return payload
            finally:
                c.close()
        payload = await _run_research()
        c = _conn()
        try:
            c.execute("INSERT INTO strategy_research_cache(cache_key,created_at_ms,payload_json) VALUES('v8',?,?) "
                      "ON CONFLICT(cache_key) DO UPDATE SET created_at_ms=excluded.created_at_ms,payload_json=excluded.payload_json",
                      (int(time.time()*1000), json.dumps(payload, separators=(",", ":"))))
            c.commit()
        finally:
            c.close()
        payload["cached"] = False
        return payload


@router.get("/strategy-research/report", response_class=HTMLResponse)
async def strategy_research_report():
    conn = _conn()
    try:
        cached = conn.execute("SELECT payload_json FROM strategy_research_cache WHERE cache_key='v8'").fetchone()
    finally:
        conn.close()
    if not cached:
        return HTMLResponse("<html lang='ar' dir='rtl'><meta charset='utf-8'><h2>لا توجد نتائج محفوظة بعد</h2><p>عرض التقرير لا يشغّل الاختبار تلقائياً حفاظاً على استقرار التطبيق.</p></html>")
    data = json.loads(cached[0])
    rows = []
    for key, item in data.get("strategies", {}).items():
        allp = item["all_period"]
        oos = item["out_of_sample"]
        rows.append("<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
            key, allp.get("trades", 0), oos.get("trades", 0),
            oos.get("target_10pct_net_rate_pct", "—"),
            oos.get("positive_win_rate_pct", "—"),
            oos.get("average_winning_return_pct", "—"),
            oos.get("average_net_return_pct", "—"),
            "مستوفية مبدئياً" if item.get("passes_user_rule") else "لم تجتز الشروط"
        ))
    table = "".join(rows) or "<tr><td colspan='8'>لا توجد نتائج بعد.</td></tr>"
    html = """<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>مختبر الاستراتيجيات</title>
<style>body{margin:0;padding:20px;background:#0b1220;color:#edf3fb;font:14px/1.9 Arial}
main{max-width:1250px;margin:auto}.card{background:#121c2d;border:1px solid #293a52;border-radius:12px;padding:16px;margin:14px 0}
.warn{background:#30291e;border:1px solid #765b2c;padding:14px;border-radius:10px;margin:14px 0}
table{border-collapse:collapse;width:100%;min-width:900px}th,td{padding:11px;border-bottom:1px solid #293a52;text-align:right}th{background:#17263a}
.scroll{overflow:auto}.muted{color:#9fb0c7;font-size:12px}</style></head><body><main>
<h1>مختبر اختبار الاستراتيجيات</h1>
<div class="warn"><b>شرط الاعتماد:</b> يجب أن تكون 80% على الأقل من الصفقات رابحة في الاختبار المستقل، وأن يبلغ متوسط ربح الصفقات الرابحة +10% أو أكثر، مع 30 صفقة مكتملة على الأقل.</div>
<div class="card"><b>البيانات:</b> """ + str(data.get("universe", {}).get("downloaded", 0)) + """ زوجاً · """ + str(data.get("data", {}).get("lookback_days", 0)) + """ يوماً · شموع 15 دقيقة · دخول عند افتتاح الشمعة التالية · أقصى احتفاظ 24 ساعة.</div>
<div class="card"><div class="scroll"><table><thead><tr><th>الاستراتيجية</th><th>كل الصفقات</th><th>صفقات الاختبار المستقل</th><th>صافي +10% أو أكثر</th><th>الصفقات الإيجابية</th><th>متوسط ربح الصفقات الرابحة %</th><th>متوسط الصافي %</th><th>النتيجة</th></tr></thead><tbody>""" + table + """</tbody></table></div></div>
<div class="warn"><b>ملاحظات:</b> الاختبار لا يشمل العملات المشطوبة، ولا يعيد بناء دفتر الأوامر. لذلك لا يجوز استخدام نتيجة تاريخية وحدها للتداول الحقيقي. الاستراتيجية التي لا تجتاز الشرط لا نعتمدها، حتى لو أظهرت أرباحاً متفرقة.</div>
<p class="muted">تحديث الدراسة: أضف ?refresh=true إلى /strategy-research/run لإجبار إعادة التحميل من Binance. لا يتم تنفيذ أي أوامر حقيقية.</p>
</main></body></html>"""
    return HTMLResponse(html)


# EARLY_RECOVERY_RESEARCH_V1
# Isolated research route: does not place orders or alter the live scanner/paper engine.
EARLY_RECOVERY_LOCK = asyncio.Lock()
EARLY_RECOVERY_CACHE_KEY = "early_recovery_v1"
EARLY_RECOVERY_CACHE_SECONDS = 6 * 60 * 60
EARLY_RECOVERY_LOOKBACK_DAYS = 90
EARLY_RECOVERY_UNIVERSE_SIZE = 20
EARLY_RECOVERY_MIN_QUOTE_VOLUME = 1_000_000
EARLY_RECOVERY_FEE = 0.001
EARLY_RECOVERY_SLIPPAGE = 0.001
EARLY_RECOVERY_STOP = 0.05
EARLY_RECOVERY_HOLD_BARS = 40  # 10 hours on 15m candles
EARLY_RECOVERY_TARGETS = (0.10, 0.15, 0.20, 0.30, 0.50, 0.70, 1.0, 2.0, 3.0, 5.0)
EARLY_RECOVERY_STABLES = {
    "USDC", "USD1", "RLUSD", "USDT", "BUSD", "FDUSD", "TUSD", "USDP",
    "DAI", "USDE", "USDS", "EURI", "EURC", "EUR", "USDD", "PYUSD", "USDG", "EURT"
}


async def _early_fetch_completed_months(client, symbol, start_ms, end_ms):
    """Fetch only complete Binance Vision monthly Spot archives; avoids partial current-month data."""
    start_day = datetime.fromtimestamp(start_ms / 1000, timezone.utc).date()
    end_day = datetime.fromtimestamp(end_ms / 1000, timezone.utc).date()
    cursor = date(start_day.year, start_day.month, 1)
    months = []
    while cursor < end_day:
        months.append(cursor)
        cursor = date(cursor.year + (cursor.month == 12),
                      1 if cursor.month == 12 else cursor.month + 1, 1)
    sem = asyncio.Semaphore(2)

    async def get_month(month):
        ym = f"{month.year}-{month.month:02d}"
        url = f"https://data.binance.vision/data/spot/monthly/klines/{symbol}/15m/{symbol}-15m-{ym}.zip"
        async with sem:
            response = await client.get(url)
            if response.status_code == 404:
                return []
            response.raise_for_status()
            return _parse_kline_archive(response.content)

    batches = await asyncio.gather(*(get_month(m) for m in months), return_exceptions=True)
    dedup = {}
    for batch in batches:
        if isinstance(batch, Exception):
            continue
        for row in batch:
            try:
                ts = int(row[0])
                close_ts = int(row[6])
                if start_ms <= ts < end_ms and close_ts < end_ms:
                    dedup[ts] = row
            except (ValueError, TypeError, IndexError):
                continue
    rows = [dedup[k] for k in sorted(dedup)]
    if len(rows) < 500:
        raise RuntimeError(f"only {len(rows)} complete monthly candles were available")
    return rows


def _early_recovery_signal(rows, i):
    """Signal uses only completed bars up to i; execution is next bar open."""
    if i < 40 or i + 1 >= len(rows):
        return False, {}
    prior = rows[i-32:i]
    base = rows[i-8:i]
    breakout = rows[i]
    try:
        closes = [float(x[4]) for x in rows]
        highs = [float(x[2]) for x in rows]
        lows = [float(x[3]) for x in rows]
        opens = [float(x[1]) for x in rows]
        qvol = [float(x[7]) for x in rows]
        base_mean = sum(closes[i-8:i]) / 8
        base_range_pct = (max(highs[i-8:i]) - min(lows[i-8:i])) / base_mean * 100
        recent_volume = sum(qvol[i-8:i]) / 8
        prior_volume = sum(qvol[i-32:i-8]) / 24
        contraction_ratio = recent_volume / prior_volume if prior_volume > 0 else 999
        recent_decline_pct = (closes[i-8] / closes[i-32] - 1) * 100
        no_fresh_low = min(lows[i-4:i]) >= min(lows[i-8:i-4]) * 0.995
        prior_range_high = max(highs[i-8:i])
        current_open = opens[i]
        current_high = highs[i]
        current_low = lows[i]
        current_close = closes[i]
        candle_range = current_high - current_low
        close_location = ((current_close - current_low) / candle_range) if candle_range > 0 else 0
        breakout_volume_avg = sum(qvol[i-20:i]) / 20
        breakout_volume_ratio = qvol[i] / breakout_volume_avg if breakout_volume_avg > 0 else 0
        candle_change_pct = (current_close / current_open - 1) * 100 if current_open > 0 else 999
        signal = (
            -18.0 <= recent_decline_pct <= 3.0
            and contraction_ratio <= 0.75
            and base_range_pct <= 5.5
            and no_fresh_low
            and current_close > prior_range_high * 1.001
            and breakout_volume_ratio >= 1.5
            and current_close > current_open
            and close_location >= 0.70
            and 0.15 <= candle_change_pct <= 4.0
        )
        diagnostics = {
            "base_range_pct": round(base_range_pct, 3),
            "volume_contraction_ratio": round(contraction_ratio, 3),
            "breakout_volume_ratio": round(breakout_volume_ratio, 3),
            "prior_decline_pct": round(recent_decline_pct, 3),
            "close_location": round(close_location, 3),
        }
        return signal, diagnostics
    except (ValueError, TypeError, ZeroDivisionError, IndexError):
        return False, {}


def _early_simulate_target(rows, entry_index, target_multiple):
    entry = float(rows[entry_index][1])
    if entry <= 0:
        return None
    target_price = entry * (1 + target_multiple)
    stop_price = entry * (1 - EARLY_RECOVERY_STOP)
    end = min(len(rows), entry_index + EARLY_RECOVERY_HOLD_BARS)
    exit_price = float(rows[end - 1][4])
    exit_index = end - 1
    reason = "time_10h"
    for j in range(entry_index, end):
        opn, high, low = float(rows[j][1]), float(rows[j][2]), float(rows[j][3])
        if opn <= stop_price:
            exit_price, exit_index, reason = opn, j, "stop_gap"
            break
        if opn >= target_price:
            exit_price, exit_index, reason = target_price, j, "target_gap"
            break
        # Conservative OHLC assumption: if stop and target are both touched,
        # count the stop first because intrabar order is unknown.
        if low <= stop_price and high >= target_price:
            exit_price, exit_index, reason = stop_price, j, "stop_both"
            break
        if low <= stop_price:
            exit_price, exit_index, reason = stop_price, j, "stop"
            break
        if high >= target_price:
            exit_price, exit_index, reason = target_price, j, "target"
            break
    buy_factor = (1 + EARLY_RECOVERY_SLIPPAGE) * (1 + EARLY_RECOVERY_FEE)
    sell_factor = (1 - EARLY_RECOVERY_SLIPPAGE) * (1 - EARLY_RECOVERY_FEE)
    net_return = (exit_price / entry) * sell_factor / buy_factor - 1
    return {
        "entry_time_ms": int(rows[entry_index][0]),
        "exit_time_ms": int(rows[exit_index][6]),
        "entry_price": entry,
        "exit_price": exit_price,
        "exit_reason": reason,
        "net_return_pct": net_return * 100,
        "target_hit": reason.startswith("target"),
        "held_bars": exit_index - entry_index + 1,
    }


def _early_summary(trades):
    n = len(trades)
    if not n:
        return {
            "trades": 0, "positive_win_rate_pct": None,
            "average_winning_return_pct": None, "target_hit_rate_pct": None,
            "average_net_return_pct": None, "profit_factor": None
        }
    wins = [x for x in trades if x["net_return_pct"] > 0]
    losses = [x for x in trades if x["net_return_pct"] < 0]
    gross_wins = sum(x["net_return_pct"] for x in wins)
    gross_losses = abs(sum(x["net_return_pct"] for x in losses))
    return {
        "trades": n,
        "positive_wins": len(wins),
        "positive_win_rate_pct": round(len(wins) / n * 100, 2),
        "target_hits": sum(x["target_hit"] for x in trades),
        "target_hit_rate_pct": round(sum(x["target_hit"] for x in trades) / n * 100, 2),
        "average_winning_return_pct": round(gross_wins / len(wins), 3) if wins else None,
        "average_losing_return_pct": round(sum(x["net_return_pct"] for x in losses) / len(losses), 3) if losses else None,
        "average_net_return_pct": round(sum(x["net_return_pct"] for x in trades) / n, 3),
        "median_net_return_pct": round(sorted(x["net_return_pct"] for x in trades)[n // 2], 3),
        "profit_factor": round(gross_wins / gross_losses, 3) if gross_losses else ("infinite" if gross_wins else None),
        "stop_exits": sum(x["exit_reason"].startswith("stop") for x in trades),
        "time_exits": sum(x["exit_reason"] == "time_10h" for x in trades),
    }


async def _run_early_recovery_research():
    now = datetime.now(timezone.utc)
    # Use 90 days ending at the last completed UTC month. This avoids mixing
    # partial current-month files with complete monthly archives.
    month_start = datetime(now.year, now.month, 1, tzinfo=timezone.utc)
    end_ms = int(month_start.timestamp() * 1000)
    start_ms = end_ms - EARLY_RECOVERY_LOOKBACK_DAYS * 86_400_000
    async with httpx.AsyncClient(
        headers={"User-Agent": "BinanceEarlyRecoveryResearch/1.0"},
        timeout=httpx.Timeout(40, connect=10)
    ) as client:
        info_response, ticker_response = await asyncio.gather(
            client.get(f"{BASE_URL}/api/v3/exchangeInfo"),
            client.get(f"{BASE_URL}/api/v3/ticker/24hr")
        )
        info_response.raise_for_status()
        ticker_response.raise_for_status()
        ticker_map = {x.get("symbol"): float(x.get("quoteVolume") or 0) for x in ticker_response.json()}
        eligible = []
        for item in info_response.json().get("symbols", []):
            symbol = item.get("symbol", "")
            base = item.get("baseAsset", "")
            if (item.get("quoteAsset") == "USDT" and item.get("status") == "TRADING"
                    and item.get("isSpotTradingAllowed", False)
                    and base not in EARLY_RECOVERY_STABLES
                    and not symbol.endswith(("UPUSDT", "DOWNUSDT", "BULLUSDT", "BEARUSDT"))):
                quote_volume = ticker_map.get(symbol, 0)
                if quote_volume >= EARLY_RECOVERY_MIN_QUOTE_VOLUME:
                    eligible.append((symbol, quote_volume))
        eligible.sort(key=lambda x: x[1], reverse=True)
        universe = eligible[:EARLY_RECOVERY_UNIVERSE_SIZE]
        sem = asyncio.Semaphore(2)

        async def fetch_one(symbol):
            async with sem:
                try:
                    return symbol, await _early_fetch_completed_months(client, symbol, start_ms, end_ms), None
                except Exception as exc:
                    return symbol, [], str(exc)[:200]

        fetched = await asyncio.gather(*(fetch_one(x[0]) for x in universe))

    downloaded, errors = [], []
    all_signals = []
    for symbol, rows, error in fetched:
        if error:
            errors.append({"symbol": symbol, "error": error})
            continue
        downloaded.append({"symbol": symbol, "candles": len(rows)})
        next_available = 40
        for i in range(40, len(rows) - EARLY_RECOVERY_HOLD_BARS - 1):
            if i < next_available:
                continue
            is_signal, diagnostics = _early_recovery_signal(rows, i)
            if not is_signal:
                continue
            entry_index = i + 1
            entry = float(rows[entry_index][1])
            if entry <= 0:
                continue
            signal = {
                "symbol": symbol,
                "signal_time_ms": int(rows[i][0]),
                "entry_time_ms": int(rows[entry_index][0]),
                "entry_price": entry,
                "diagnostics": diagnostics,
                "outcomes": {}
            }
            for target in EARLY_RECOVERY_TARGETS:
                result = _early_simulate_target(rows, entry_index, target)
                if result:
                    signal["outcomes"][str(int(target * 100)) + "pct" if target < 1 else str(int(target)) + "x"] = result
            all_signals.append(signal)
            # Prevent overlapping entries in the same symbol while the 10h trade is open.
            next_available = entry_index + EARLY_RECOVERY_HOLD_BARS

    split_ms = start_ms + int((end_ms - start_ms) * 0.70)
    target_results = {}
    for target in EARLY_RECOVERY_TARGETS:
        key = str(int(target * 100)) + "pct" if target < 1 else str(int(target)) + "x"
        dev, oos = [], []
        for signal in all_signals:
            outcome = signal["outcomes"].get(key)
            if not outcome:
                continue
            item = {**outcome, "symbol": signal["symbol"], "signal_time_ms": signal["signal_time_ms"]}
            (dev if item["entry_time_ms"] < split_ms else oos).append(item)
        summary = _early_summary(oos)
        target_results[key] = {
            "development": _early_summary(dev),
            "out_of_sample": summary,
            "minimum_oos_sample_met": len(oos) >= 30,
            "passes_user_rule": (
                len(oos) >= 30
                and (summary.get("positive_win_rate_pct") or 0) >= 80
                and (summary.get("average_winning_return_pct") or 0) >= 10
            ),
            "sample_trades": oos[:50]
        }

    return {
        "status": "ok",
        "strategy": "EARLY_RECOVERY_VOLUME_CONFIRMATION",
        "description": "Volume contraction and price stabilization, followed by a confirmed range breakout on rising Spot quote volume.",
        "method": {
            "data_source": "Binance Spot monthly klines archive",
            "interval": "15m",
            "lookback_days": EARLY_RECOVERY_LOOKBACK_DAYS,
            "data_end_utc": month_start.isoformat(),
            "universe_requested": EARLY_RECOVERY_UNIVERSE_SIZE,
            "universe_downloaded": len(downloaded),
            "minimum_24h_quote_volume_usdt_at_run": EARLY_RECOVERY_MIN_QUOTE_VOLUME,
            "entry": "Next 15m candle open after a fully closed signal candle",
            "stop_loss_gross_pct": -EARLY_RECOVERY_STOP * 100,
            "maximum_holding_hours": 10,
            "fee_per_side_pct": EARLY_RECOVERY_FEE * 100,
            "slippage_per_side_pct": EARLY_RECOVERY_SLIPPAGE * 100,
            "out_of_sample_split": "Chronological 70% development / 30% out-of-sample",
            "signal_rules": {
                "prior_8_bar_volume_vs_previous_24_bar_average_max": 0.75,
                "base_8_bar_range_max_pct": 5.5,
                "prior_8_bar_return_vs_24_bars_ago_min_pct": -18,
                "prior_8_bar_return_vs_24_bars_ago_max_pct": 3,
                "breakout_volume_vs_previous_20_bar_average_min": 1.5,
                "breakout_close_above_prior_8_bar_high_pct": 0.1,
                "breakout_candle_return_min_pct": 0.15,
                "breakout_candle_return_max_pct": 4,
                "close_location_in_candle_min": 0.70
            }
        },
        "universe": {"requested": len(universe), "downloaded": downloaded, "fetch_errors": errors},
        "data": {
            "start_utc": datetime.fromtimestamp(start_ms / 1000, timezone.utc).isoformat(),
            "end_utc": month_start.isoformat(),
            "split_utc": datetime.fromtimestamp(split_ms / 1000, timezone.utc).isoformat(),
            "signals_total": len(all_signals),
            "signals_development": sum(1 for x in all_signals if x["entry_time_ms"] < split_ms),
            "signals_out_of_sample": sum(1 for x in all_signals if x["entry_time_ms"] >= split_ms)
        },
        "costs": {
            "fee_per_side_pct": EARLY_RECOVERY_FEE * 100,
            "slippage_per_side_pct": EARLY_RECOVERY_SLIPPAGE * 100,
            "stop_gross_pct": -EARLY_RECOVERY_STOP * 100
        },
        "targets": target_results,
        "limitations": [
            "The universe is selected from pairs trading now; delisted pairs are not represented, so survivorship bias remains.",
            "Monthly archives provide completed candles only; the tested window ends at the last completed UTC month.",
            "15m OHLC cannot reveal intrabar order; if stop and target are both touched in one candle, the stop is assumed first.",
            "Fee and slippage are fixed estimates, not reconstructed historical order-book fills or market impact.",
            "This is a historical research screen only; it does not submit orders and requires forward paper trading."
        ]
    }


@router.get("/strategy-research/early-recovery/run")
async def early_recovery_research_run(refresh: bool = False):
    if EARLY_RECOVERY_LOCK.locked():
        return {"status": "running", "message": "Early-recovery historical test is already running. Retry shortly."}
    async with EARLY_RECOVERY_LOCK:
        conn = _conn()
        try:
            row = conn.execute(
                "SELECT created_at_ms,payload_json FROM strategy_research_cache WHERE cache_key=?",
                (EARLY_RECOVERY_CACHE_KEY,)
            ).fetchone()
            if row and not refresh and int(time.time() * 1000) - row[0] < EARLY_RECOVERY_CACHE_SECONDS:
                payload = json.loads(row[1])
                payload["cached"] = True
                return payload
        finally:
            conn.close()
        payload = await _run_early_recovery_research()
        conn = _conn()
        try:
            conn.execute(
                "INSERT INTO strategy_research_cache(cache_key,created_at_ms,payload_json) VALUES(?,?,?) "
                "ON CONFLICT(cache_key) DO UPDATE SET created_at_ms=excluded.created_at_ms,payload_json=excluded.payload_json",
                (EARLY_RECOVERY_CACHE_KEY, int(time.time() * 1000), json.dumps(payload, separators=(",", ":")))
            )
            conn.commit()
        finally:
            conn.close()
        payload["cached"] = False
        return payload


@router.get("/strategy-research/early-recovery/report", response_class=HTMLResponse)
async def early_recovery_research_report():
    conn = _conn()
    try:
        cached = conn.execute(
            "SELECT payload_json FROM strategy_research_cache WHERE cache_key=?",
            (EARLY_RECOVERY_CACHE_KEY,)
        ).fetchone()
    finally:
        conn.close()
    if not cached:
        return HTMLResponse("<html lang='ar' dir='rtl'><meta charset='utf-8'><h2>لا توجد نتائج محفوظة بعد</h2><p>عرض التقرير لا يشغّل الاختبار تلقائياً حفاظاً على استقرار التطبيق.</p></html>")
    data = json.loads(cached[0])
    if data.get("status") != "ok":
        return HTMLResponse("<html lang='ar' dir='rtl'><meta charset='utf-8'><h2>الاختبار قيد التنفيذ أو تعذر إكماله</h2><p>أعد فتح الصفحة بعد قليل.</p></html>")
    rows = []
    for target, item in data.get("targets", {}).items():
        oos = item.get("out_of_sample", {})
        passed = "اجتاز الشرط مبدئياً" if item.get("passes_user_rule") else "لم يجتز الشروط"
        rows.append(
            "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
                target, oos.get("trades", 0), oos.get("positive_win_rate_pct", "—"),
                oos.get("target_hit_rate_pct", "—"), oos.get("average_winning_return_pct", "—"),
                oos.get("average_net_return_pct", "—"), passed
            )
        )
    html = """<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>اختبار التعافي المبكر</title>
<style>body{margin:0;padding:20px;background:#0b1220;color:#edf3fb;font:14px/1.9 Arial}
main{max-width:1200px;margin:auto}.card{background:#121c2d;border:1px solid #293a52;border-radius:12px;padding:16px;margin:14px 0}
.warn{background:#30291e;border:1px solid #765b2c;padding:14px;border-radius:10px;margin:14px 0}
table{border-collapse:collapse;width:100%;min-width:850px}th,td{padding:11px;border-bottom:1px solid #293a52;text-align:right}th{background:#17263a}
.scroll{overflow:auto}.muted{color:#9fb0c7;font-size:12px}</style></head><body><main>
<h1>اختبار خوارزمية التعافي المبكر</h1>
<div class="warn"><b>شرط النجاح المطلوب:</b> 80% صفقات رابحة على الأقل، ومتوسط صافي ربح الصفقات الرابحة 10% على الأقل، و30 صفقة مستقلة على الأقل. لا يوجد تداول حقيقي من هذه الصفحة.</div>
<div class="card">البيانات: """ + str(data.get("universe", {}).get("downloaded", 0)) + """ من """ + str(data.get("universe", {}).get("requested", 0)) + """ زوجاً · شموع 15 دقيقة · نهاية البيانات: """ + str(data.get("method", {}).get("data_end_utc", "—")) + """ · الإشارات: """ + str(data.get("data", {}).get("signals_total", 0)) + """</div>
<div class="card"><div class="scroll"><table><thead><tr><th>الهدف السعري</th><th>صفقات الاختبار المستقل</th><th>نسبة الصفقات الرابحة %</th><th>تحقق الهدف %</th><th>متوسط ربح الصفقات الرابحة %</th><th>متوسط صافي العائد %</th><th>النتيجة</th></tr></thead><tbody>""" + "".join(rows) + """</tbody></table></div></div>
<div class="warn"><b>قيود الاختبار:</b> الاختيار الحالي للأزواج يسبب تحيز بقاء؛ لا تشمل البيانات العملات المشطوبة. شموع OHLC لا تكشف ترتيب الحركة داخل الشمعة، والانزلاق تقديري. أي نتيجة إيجابية تحتاج اختباراً ورقياً مستقلاً قبل التداول.</div>
<p class="muted">إعادة الفحص من Binance: أضف ?refresh=true إلى /strategy-research/early-recovery/run .</p>
<p><a href="/">العودة إلى الداشبورد الرئيسي</a></p></main></body></html>"""
    return HTMLResponse(html)
