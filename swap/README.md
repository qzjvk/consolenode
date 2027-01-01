# consoleswap — modular swap coordinator

A dependency-isolated Python service that exposes quote/status APIs for the
CONSOLE hub routes: `BTC <-> CONSOLE <-> XMR`.

- `consoleswapd.py` — HTTP API, SQLite persistence, independent CONSOLE, Bitcoin
  Core and Monero daemon adapters. Each backend is polled in its own thread with
  its own timeout; a failed/syncing backend never stops the service or routes
  that do not depend on it.
- `/health` — process health plus per-component status.
- `/v1/status` — component snapshots and route availability.
- `/v1/rates` — configured USD prices and spread.
- `POST /v1/quote` — compute route quote for `{from,to,amount}`.
- `/v1/quotes`, `/v1/swaps` — persisted history.

Deployment on pve: `/opt/consoleswap/consoleswapd.py`, env in
`/etc/consoleswap/consoleswap.env`, DB in `/var/lib/consoleswap/swapd.db`,
systemd unit `consoleswap.service` on port 8088.

Swap execution stays gated behind `CONSOLESWAP_EXECUTION_ENABLED=1` until
reserve wallets and the swap execution module are configured; /v1/quote and
route status remain available even when a chain backend is offline.
