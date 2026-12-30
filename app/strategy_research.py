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
UNIVERSE_SIZE = 40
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

    semaphore = asyncio.Semaphore(8)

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
        sem = asyncio.Semaphore(6)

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
    data = await strategy_research_run()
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
