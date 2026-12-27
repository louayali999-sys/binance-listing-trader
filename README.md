# Binance Listing Monitor

Initial monitor-only service for Binance Spot USDT markets.

## What it does
- Polls Binance public Spot exchange information every 60 seconds by default.
- Tracks active Spot-tradable USDT symbols in SQLite.
- Establishes a baseline on first run, so existing markets are not incorrectly reported as new.
- Logs symbols first observed after the baseline.
- Exposes `/health` and `/symbols` endpoints.

## Railway
Deploy using the included Dockerfile. Add a persistent Railway Volume mounted at `/data` so SQLite history survives restarts. The default database path is `/data/listings.db`. No Binance API keys are required.

## Limitations
This detects symbols newly observed by the monitor, not the exact exchange announcement timestamp. Persistent storage is required for history across restarts. It does not place orders or access private account data.
