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

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("listing-monitor")

# Binance public market-data-only endpoint; supports /api/v3/exchangeInfo without account credentials.
# Keep BINANCE_BASE_URL configurable for a future approved endpoint change.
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
        # First run establishes a baseline; it does not label all existing markets as new.
        for item in symbols:
            symbol = item["symbol"]
            if symbol not in existing:
                conn.execute(
                    "INSERT INTO symbols(symbol, base_asset, quote_asset, status, first_seen, last_seen) VALUES(?,?,?,?,?,?)",
                    (symbol, item["baseAsset"], item["quoteAsset"], item["status"], now, now)
                )
                if existing:
                    added.append(symbol)
            else:
                conn.execute("UPDATE symbols SET last_seen=?, status=? WHERE symbol=?", (now, item["status"], symbol))
        conn.commit()
    finally:
        conn.close()
    if added:
        log.warning("NEW_SPOT_USDT_SYMBOLS %s", json.dumps(added))
    else:
        log.info("Scan complete: %d active Spot USDT symbols; new=%d", len(symbols), len(added))
    return {"scanned": len(symbols), "new_symbols": added, "checked_at": now}

async def monitor():
    await asyncio.sleep(2)
    async with httpx.AsyncClient(headers={"User-Agent": "BinanceListingMonitor/0.1"}) as client:
        while True:
            try:
                await scan_once(client)
            except Exception:
                log.exception("Binance scan failed; will retry")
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

app = FastAPI(title="Binance Listing Monitor", version="0.1.0", lifespan=lifespan)

@app.get("/")
async def root():
    return {"service": "binance-listing-monitor", "status": "running", "mode": "monitor-only"}

@app.get("/health")
async def health():
    conn = db()
    try:
        count = conn.execute("SELECT COUNT(*) FROM symbols").fetchone()[0]
    finally:
        conn.close()
    return {"status": "ok", "tracked_symbols": count, "poll_seconds": POLL_SECONDS}

@app.get("/symbols")
async def list_symbols(limit: int = 100):
    limit = min(max(limit, 1), 500)
    conn = db()
    try:
        rows = conn.execute(
            "SELECT symbol, base_asset, quote_asset, status, first_seen, last_seen FROM symbols ORDER BY first_seen DESC LIMIT ?",
            (limit,)
        ).fetchall()
    finally:
        conn.close()
    return {"count": len(rows), "symbols": [
        {"symbol": r[0], "base_asset": r[1], "quote_asset": r[2], "status": r[3], "first_seen": r[4], "last_seen": r[5]}
        for r in rows
    ]}
