#!/usr/bin/env python3
"""CONSOLE modular swap coordinator.

Each chain backend (CONSOLE RPC, Bitcoin Core RPC, Monero daemon RPC) is an
independent adapter with its own timeout, background poller and cached health
state. A failed backend never stops the service or routes that do not need it.

This service is the coordination/quote/order layer. It never holds user keys
and does not broadcast chain transactions unless an execution module for the
required route is enabled and both wallets are configured.
"""
from __future__ import annotations

import base64
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST = os.environ.get("CONSOLESWAP_HOST", "0.0.0.0")
PORT = int(os.environ.get("CONSOLESWAP_PORT", "8088"))
DB_PATH = os.environ.get("CONSOLESWAP_DB", "/var/lib/consoleswap/swapd.db")
CONSOLE_RPC = os.environ.get("CONSOLE_RPC_URL", "http://127.0.0.1:18081").rstrip("/")
BTC_RPC = os.environ.get("BTC_RPC_URL", "").strip().rstrip("/")
BTC_USER = os.environ.get("BTC_RPC_USER", "")
BTC_PASS = os.environ.get("BTC_RPC_PASS", "")
XMR_RPC = os.environ.get("XMR_RPC_URL", "").strip().rstrip("/")
POLL_SECS = float(os.environ.get("CONSOLESWAP_POLL_SECS", "10"))
TIMEOUT_SECS = float(os.environ.get("CONSOLESWAP_TIMEOUT_SECS", "3"))
SPREAD_BPS = float(os.environ.get("CONSOLESWAP_SPREAD_BPS", "50"))
ASSETS = ("BTC", "CONSOLE", "XMR")
ROUTE_BACKENDS = {
    ("BTC", "CONSOLE"): ("bitcoin", "console"),
    ("CONSOLE", "BTC"): ("bitcoin", "console"),
    ("CONSOLE", "XMR"): ("monero", "console"),
    ("XMR", "CONSOLE"): ("monero", "console"),
    ("BTC", "XMR"): ("bitcoin", "console", "monero"),
    ("XMR", "BTC"): ("bitcoin", "console", "monero"),
}


def utcnow() -> float:
    return time.time()


def http_json(url: str, method: str = "GET", payload=None, headers=None, timeout: float = TIMEOUT_SECS):
    data = None
    hdrs = {"Accept": "application/json", "User-Agent": "consoleswap/1.0"}
    if headers:
        hdrs.update(headers)
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    return json.loads(raw.decode("utf-8")) if raw else {}


class Adapter:
    """Independent backend monitor with cached state and isolated failures."""

    def __init__(self, name: str):
        self.name = name
        self._lock = threading.Lock()
        self._state = {
            "name": name,
            "ok": False,
            "synced": False,
            "detail": "not checked yet",
            "updated_at": None,
            "latency_ms": None,
            "failures": 0,
            "last_error": None,
        }
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name=f"adapter-{name}", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def _run(self) -> None:
        while not self._stop.is_set():
            self.refresh()
            self._stop.wait(POLL_SECS)

    def refresh(self) -> None:
        t0 = time.time()
        try:
            result = self.check()
            now = utcnow()
            with self._lock:
                prev = self._state
                self._state = {
                    "name": self.name,
                    "ok": bool(result.get("ok")),
                    "synced": bool(result.get("synced", result.get("ok"))),
                    "detail": result.get("detail", ""),
                    "updated_at": now,
                    "latency_ms": round((time.time() - t0) * 1000.0, 1),
                    "failures": 0 if result.get("ok") else prev.get("failures", 0) + 1,
                    "last_error": None if result.get("ok") else result.get("detail", "unavailable"),
                    "extra": result.get("extra", {}),
                }
        except Exception as exc:  # noqa: BLE001 - one backend must never break others
            now = utcnow()
            with self._lock:
                prev = self._state
                self._state = {
                    "name": self.name,
                    "ok": False,
                    "synced": False,
                    "detail": f"{type(exc).__name__}: {exc}",
                    "updated_at": now,
                    "latency_ms": round((time.time() - t0) * 1000.0, 1),
                    "failures": prev.get("failures", 0) + 1,
                    "last_error": f"{type(exc).__name__}: {exc}",
                }

    def snapshot(self) -> dict:
        with self._lock:
            return json.loads(json.dumps(self._state))

    def check(self) -> dict:
        raise NotImplementedError


class ConsoleAdapter(Adapter):
    def check(self) -> dict:
        st = http_json(f"{CONSOLE_RPC}/health")
        if not st.get("ok"):
            return {"ok": False, "detail": "node reported not ok"}
        return {
            "ok": True,
            "synced": True,
            "detail": f"height {st.get('height')} · supply atomic {st.get('total_supply')}",
            "extra": {"height": st.get("height"), "tip_hash": st.get("tip_hash"),
                      "total_supply": st.get("total_supply"), "mempool": st.get("mempool")},
        }


def _btc_rpc(method: str, params=None):
    if not BTC_RPC:
        raise RuntimeError("BTC_RPC_URL not configured")
    auth = base64.b64encode(f"{BTC_USER}:{BTC_PASS}".encode()).decode()
    return http_json(
        BTC_RPC,
        method="POST",
        payload={"jsonrpc": "1.0", "id": "consoleswap", "method": method, "params": params or []},
        headers={"Authorization": f"Basic {auth}"},
    ).get("result")


class BitcoinAdapter(Adapter):
    def check(self) -> dict:
        info = _btc_rpc("getblockchaininfo")
        progress = float(info.get("verificationprogress", 0.0))
        ibd = bool(info.get("initialblockdownload", True))
        synced = (not ibd) and progress >= 0.999
        return {
            "ok": True,
            "synced": synced,
            "detail": f"blocks {info.get('blocks')} · headers {info.get('headers')} · progress {progress * 100:.2f}% · IBD={ibd}",
            "extra": {"blocks": info.get("blocks"), "headers": info.get("headers"),
                      "verificationprogress": progress, "initialblockdownload": ibd,
                      "chain": info.get("chain")},
        }


class MoneroAdapter(Adapter):
    def check(self) -> dict:
        if not XMR_RPC:
            raise RuntimeError("XMR_RPC_URL not configured")
        res = http_json(
            f"{XMR_RPC}/json_rpc",
            method="POST",
            payload={"jsonrpc": "2.0", "id": "consoleswap", "method": "get_info"},
        )
        info = res.get("result") or {}
        height = int(info.get("height", 0))
        target = int(info.get("target_height", 0))
        synchronized = bool(info.get("synchronized", False)) or (target == 0 and height > 0)
        return {
            "ok": True,
            "synced": synchronized,
            "detail": f"height {height} · target {target} · synchronized={synchronized} · status {info.get('status')}",
            "extra": {"height": height, "target_height": target, "synchronized": synchronized,
                      "incoming_connections": info.get("incoming_connections_count"),
                      "outgoing_connections": info.get("outgoing_connections_count")},
        }


class DB:
    def __init__(self, path: str):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS quotes (
                id TEXT PRIMARY KEY, created_at REAL, from_asset TEXT, to_asset TEXT,
                amount REAL, rate REAL, output REAL, spread_bps REAL, payload TEXT
            )"""
        )
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS swaps (
                id TEXT PRIMARY KEY, created_at REAL, status TEXT, from_asset TEXT,
                to_asset TEXT, amount REAL, quote_output REAL, payload TEXT
            )"""
        )
        self._conn.commit()

    def record_quote(self, quote: dict) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO quotes (id,created_at,from_asset,to_asset,amount,rate,output,spread_bps,payload) VALUES (?,?,?,?,?,?,?,?,?)",
                (quote["id"], quote["created_at"], quote["from_asset"], quote["to_asset"],
                 quote["amount"], quote["rate"], quote["output"], quote["spread_bps"],
                 json.dumps(quote)),
            )
            self._conn.commit()

    def list_quotes(self, limit: int = 20) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT payload FROM quotes ORDER BY created_at DESC LIMIT ?", (limit,)
            ).fetchall()
            return [json.loads(r["payload"]) for r in rows]

    def create_swap(self, swap: dict) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO swaps (id,created_at,status,from_asset,to_asset,amount,quote_output,payload) VALUES (?,?,?,?,?,?,?,?)",
                (swap["id"], swap["created_at"], swap["status"], swap["from_asset"],
                 swap["to_asset"], swap["amount"], swap["quote_output"], json.dumps(swap)),
            )
            self._conn.commit()

    def list_swaps(self, limit: int = 50) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT payload FROM swaps ORDER BY created_at DESC LIMIT ?", (limit,)
            ).fetchall()
            return [json.loads(r["payload"]) for r in rows]


def load_prices() -> dict:
    prices = {}
    for asset in ASSETS:
        raw = os.environ.get(f"PRICE_{asset}_USD", "").strip()
        if raw:
            try:
                prices[asset] = float(raw)
            except ValueError:
                pass
    return prices


def parse_rate_price(asset: str) -> float | None:
    raw = os.environ.get(f"PRICE_{asset}_USD", "").strip()
    if not raw:
        return None
    try:
        v = float(raw)
        return v if v > 0 else None
    except ValueError:
        return None


PRICES = {a: parse_rate_price(a) for a in ASSETS}
ADAPTERS = {
    "console": ConsoleAdapter("console"),
    "bitcoin": BitcoinAdapter("bitcoin"),
    "monero": MoneroAdapter("monero"),
}
DB_INSTANCE: DB | None = None
STARTED_AT = utcnow()


def route_status(from_asset: str, to_asset: str) -> dict:
    needed = ROUTE_BACKENDS.get((from_asset, to_asset))
    if needed is None:
        return {"route": f"{from_asset}->{to_asset}", "supported": False,
                "available": False, "reason": "unsupported route"}
    snaps = {name: ADAPTERS[name].snapshot() for name in needed}
    reason = "ok"
    for name in needed:
        if not snaps[name]["ok"]:
            reason = f"{name} unavailable"
            break
        if not snaps[name]["synced"]:
            reason = f"{name} syncing"
            break
    return {
        "route": f"{from_asset}->{to_asset}",
        "supported": True,
        "available": reason == "ok" and all(PRICES.get(a) is not None for a in (from_asset, to_asset)),
        "reason": reason if reason != "ok" else ("price unavailable" if any(PRICES.get(a) is None for a in (from_asset, to_asset)) else "ok"),
        "backends": {k: {"ok": v["ok"], "synced": v["synced"], "detail": v["detail"]} for k, v in snaps.items()},
    }


def make_quote(from_asset: str, to_asset: str, amount: float, spread_bps: float | None = None) -> dict:
    if (from_asset, to_asset) not in ROUTE_BACKENDS:
        raise ValueError("unsupported route")
    if from_asset == to_asset or amount <= 0:
        raise ValueError("invalid from/to/amount")
    pf = PRICES.get(from_asset)
    pt = PRICES.get(to_asset)
    if pf is None or pt is None:
        raise ValueError("price unavailable for route")
    spread = SPREAD_BPS if spread_bps is None else float(spread_bps)
    if not (0 <= spread < 10000):
        raise ValueError("invalid spread_bps")
    rate = pf / pt
    output = amount * rate * (1.0 - spread / 10000.0)
    quote = {
        "id": f"q-{int(utcnow() * 1000)}-{os.urandom(4).hex()}",
        "created_at": utcnow(),
        "from_asset": from_asset,
        "to_asset": to_asset,
        "path": [from_asset, "CONSOLE", to_asset] if from_asset != "CONSOLE" and to_asset != "CONSOLE" else [from_asset, to_asset],
        "amount": amount,
        "rate": rate,
        "spread_bps": spread,
        "output": output,
        "prices_usd": {from_asset: pf, to_asset: pt},
    }
    DB_INSTANCE.record_quote(quote)
    return quote


class Handler(BaseHTTPRequestHandler):
    server_version = "consoleswap/1.0"

    def log_message(self, fmt, *args):
        print(f"[{time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())}] {fmt % args}", flush=True)

    def _send(self, status: int, body: dict) -> None:
        data = (json.dumps(body, separators=(",", ":")) + "\n").encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(data)

    def _read_body(self) -> dict:
        n = int(self.headers.get("Content-Length") or "0")
        if n <= 0 or n > 65536:
            return {}
        raw = self.rfile.read(n)
        try:
            obj = json.loads(raw.decode("utf-8"))
            return obj if isinstance(obj, dict) else {}
        except Exception:
            return {}

    def do_GET(self):
        path = urllib.parse.urlsplit(self.path).path.rstrip("/") or "/"
        if path == "/":
            self._send(200, {
                "ok": True, "service": "consoleswap", "version": "0.1.0",
                "usage": "GET /health, GET /v1/status, GET /v1/rates, GET /v1/quotes, GET /v1/swaps, POST /v1/quote",
                "assets": list(ASSETS),
                "routes": ["BTC->CONSOLE", "CONSOLE->BTC", "BTC->XMR", "XMR->BTC",
                           "CONSOLE->XMR", "XMR->CONSOLE"],
            })
            return
        if path == "/health":
            # Always healthy if this process is serving; backend failures are reported independently.
            snaps = {k: v.snapshot() for k, v in ADAPTERS.items()}
            self._send(200, {
                "ok": True, "service": "consoleswap", "version": "0.1.0",
                "uptime_sec": round(utcnow() - STARTED_AT, 1),
                "components": {k: {"ok": v["ok"], "synced": v["synced"], "detail": v["detail"]} for k, v in snaps.items()},
                "degraded": [k for k, v in snaps.items() if not v["ok"]],
            })
            return
        if path == "/v1/status":
            snaps = {k: v.snapshot() for k, v in ADAPTERS.items()}
            routes = [route_status(a, b) for a, b in ROUTE_BACKENDS]
            self._send(200, {"ok": True, "components": snaps, "prices_usd": PRICES,
                             "spread_bps": SPREAD_BPS, "routes": routes})
            return
        if path == "/v1/rates":
            self._send(200, {"ok": True, "prices_usd": PRICES, "spread_bps": SPREAD_BPS,
                             "note": "Prices are configured by the operator; CONSOLE has no external market feed here."})
            return
        if path == "/v1/quotes":
            self._send(200, {"ok": True, "quotes": DB_INSTANCE.list_quotes()})
            return
        if path == "/v1/swaps":
            self._send(200, {"ok": True, "swaps": DB_INSTANCE.list_swaps()})
            return
        self._send(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        path = urllib.parse.urlsplit(self.path).path.rstrip("/") or "/"
        body = self._read_body()
        if path == "/v1/quote":
            try:
                from_asset = str(body.get("from", "")).upper()
                to_asset = str(body.get("to", "")).upper()
                amount = float(body.get("amount", 0))
                quote = make_quote(from_asset, to_asset, amount)
                self._send(200, {"ok": True, "quote": quote})
            except Exception as exc:  # noqa: BLE001
                self._send(400, {"ok": False, "error": str(exc)})
            return
        if path == "/v1/swap":
            try:
                from_asset = str(body.get("from", "")).upper()
                to_asset = str(body.get("to", "")).upper()
                amount = float(body.get("amount", 0))
                quote = make_quote(from_asset, to_asset, amount)
                status = route_status(from_asset, to_asset)
                if not status["available"]:
                    self._send(503, {"ok": False, "error": f"route unavailable: {status['reason']}", "route": status})
                    return
                # Execution is intentionally disabled until reserve wallets/swap modules are configured.
                if os.environ.get("CONSOLESWAP_EXECUTION_ENABLED", "0").strip().lower() not in ("1", "true", "yes"):
                    self._send(503, {"ok": False, "error": "swap execution not enabled yet (reserve wallets/swap module not configured)",
                                     "quote": quote, "route": status})
                    return
            except Exception as exc:  # noqa: BLE001
                self._send(400, {"ok": False, "error": str(exc)})
            return
        self._send(404, {"ok": False, "error": "not found"})


def main() -> None:
    global DB_INSTANCE
    DB_INSTANCE = DB(DB_PATH)
    for adapter in ADAPTERS.values():
        adapter.refresh()
        adapter.start()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"consoleswap listening on {HOST}:{PORT} db={DB_PATH}", flush=True)
    try:
        server.serve_forever()
    finally:
        for adapter in ADAPTERS.values():
            adapter.stop()


if __name__ == "__main__":
    main()
