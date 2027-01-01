#!/usr/bin/env python3
"""Tiny stdlib-only static server for miner.qzjvk.link and docs.qzjvk.link.

Routes by HTTP Host header so both hostnames can share one loopback origin
behind Cloudflare Tunnel:
  miner.qzjvk.link -> MINER_ROOT (browser miner: HTML/JS + RandomX WASM)
  docs.qzjvk.link  -> DOCS_ROOT  (plain HTML documentation, no CSS)
"""

from __future__ import annotations

import email.utils
import json
import mimetypes
import os
import posixpath
import sys
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST = os.environ.get("SITES_HOST", "127.0.0.1")
PORT = int(os.environ.get("SITES_PORT", "3335"))
MINER_ROOT = os.environ.get("MINER_ROOT", "/home/ff/consoleminer/web")
DOCS_ROOT = os.environ.get("DOCS_ROOT", "/home/ff/consolenode/docs-site")
HASH_ROOT = os.environ.get("HASH_ROOT", "/home/ff/consolenode/hash-site")
NODE_RPC_URL = os.environ.get("NODE_RPC_URL", "http://127.0.0.1:18081").rstrip("/")
BRIDGE_URL = os.environ.get("BRIDGE_URL", "http://127.0.0.1:3334").rstrip("/")
HASH_CACHE_TTL = float(os.environ.get("HASH_CACHE_TTL", "4"))

_hash_cache_lock = threading.Lock()
_hash_cache = {"ts": 0.0, "data": None}

MIME_EXTRA = {
    ".html": "text/html; charset=utf-8",
    ".htm": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".wasm": "application/wasm",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
    ".txt": "text/plain; charset=utf-8",
    ".md": "text/plain; charset=utf-8",
}


def _node_get(path: str) -> dict:
    req = urllib.request.Request(NODE_RPC_URL + path, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=4) as resp:
        return json.loads(resp.read().decode("utf-8"))


def network_hashrate_stats(window_sizes=(10, 20, 30, 60)) -> dict:
    """Compute network hashrate from recent block targets and timestamps."""
    now = time.time()
    with _hash_cache_lock:
        cached = _hash_cache["data"]
        if cached is not None and now - float(_hash_cache["ts"]) < HASH_CACHE_TTL:
            return cached
    status = _node_get("/v1/status")
    height = int(status.get("height", 0))
    max_blocks = max(window_sizes)
    start = max(1, height - max_blocks)
    blocks = []
    for h in range(start, height + 1):
        try:
            b = _node_get(f"/v1/block/{h}")
        except Exception:
            continue
        blocks.append({
            "height": int(b.get("height", h)),
            "timestamp": int(b.get("timestamp", 0)),
            "target": int(b.get("target", 1)),
        })
    blocks.sort(key=lambda x: x["height"])
    windows = {}
    for n in window_sizes:
        if len(blocks) < n + 1:
            continue
        seg = blocks[-(n + 1):]
        elapsed = seg[-1]["timestamp"] - seg[0]["timestamp"]
        if elapsed <= 0:
            continue
        work = 0.0
        for b in seg[1:]:
            tgt = max(1, b["target"])
            work += (2.0 ** 64) / float(tgt)
        windows[str(n)] = {
            "blocks": n,
            "seconds": elapsed,
            "avg_block_time": elapsed / n,
            "hashrate": work / elapsed,
        }
    head = windows.get("30") or windows.get("20") or windows.get("10") or windows.get("60")
    clients = None
    try:
        with urllib.request.urlopen(BRIDGE_URL + "/", timeout=2) as resp:
            clients = int(json.loads(resp.read().decode("utf-8")).get("clients", 0))
    except Exception:
        pass
    last_target = int(blocks[-1]["target"]) if blocks else int(status.get("target", 1))
    data = {
        "ok": True,
        "service": "hash.qzjvk.link",
        "updated_at": now,
        "height": height,
        "tip_hash": status.get("tip_hash"),
        "target": last_target,
        "difficulty": (2.0 ** 64) / float(max(1, last_target)),
        "total_supply_atomic": int(status.get("total_supply", 0)),
        "mempool": int(status.get("mempool", 0)),
        "peers": int(status.get("peers", 0)),
        "stratum_clients": clients,
        "hashrate": head["hashrate"] if head else None,
        "window": head,
        "windows": windows,
        "last_block_time": blocks[-1]["timestamp"] if blocks else None,
        "last_block_age": (int(time.time()) - blocks[-1]["timestamp"]) if blocks else None,
    }
    with _hash_cache_lock:
        _hash_cache["ts"] = now
        _hash_cache["data"] = data
    return data


def log(msg: str) -> None:
    ts = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
    print(f"[{ts}] {msg}", file=sys.stderr, flush=True)


class Handler(BaseHTTPRequestHandler):
    server_version = "console-sites/1.0"

    def log_message(self, fmt: str, *args) -> None:
        # Keep logs compact and avoid leaking query strings by accident.
        log("%s %s" % (self.address_string(), fmt % args))

    def _host(self) -> str:
        return (self.headers.get("Host") or "").split(":", 1)[0].lower()

    def _root(self) -> tuple[str | None, str]:
        host = self._host()
        if host.startswith("miner."):
            return MINER_ROOT, "miner"
        if host.startswith("docs."):
            return DOCS_ROOT, "docs"
        if host.startswith("hash."):
            return HASH_ROOT, "hash"
        return None, "unknown"

    def _serve(self, send_body: bool) -> None:
        root, _kind = self._root()
        if root is None:
            self._plain(404, "unknown host\n")
            return
        parsed = urllib.parse.urlsplit(self.path)
        raw_path = urllib.parse.unquote(parsed.path)
        _, kind = self._root()
        if kind == "hash" and raw_path == "/api/network":
            try:
                payload = network_hashrate_stats()
                data = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(data)
            except Exception as exc:  # noqa: BLE001
                self._plain(502, f"hashrate unavailable: {exc}\n")
            return
        if "\x00" in raw_path:
            self._plain(400, "bad path\n")
            return
        clean = posixpath.normpath(raw_path)
        if not clean.startswith("/"):
            clean = "/" + clean
        rel = clean.lstrip("/")
        root_real = os.path.realpath(root)
        target = os.path.realpath(os.path.join(root_real, rel))
        if target != root_real and not target.startswith(root_real + os.sep):
            self._plain(403, "forbidden\n")
            return
        if os.path.isdir(target):
            target = os.path.join(target, "index.html")
        if not os.path.isfile(target):
            self._plain(404, "not found\n")
            return
        try:
            stat = os.stat(target)
            with open(target, "rb") as fh:
                data = fh.read() if send_body else b""
        except OSError:
            self._plain(404, "not found\n")
            return
        ext = posixpath.splitext(target)[1].lower()
        ctype = MIME_EXTRA.get(ext) or mimetypes.guess_type(target)[0] or "application/octet-stream"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Last-Modified", email.utils.formatdate(stat.st_mtime, usegmt=True))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Cache-Control", "no-store" if ext in (".html", ".htm") else "public, max-age=300")
        self.end_headers()
        if send_body and data:
            self.wfile.write(data)

    def _plain(self, status: int, text: str) -> None:
        data = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def do_GET(self) -> None:
        self._serve(True)

    def do_HEAD(self) -> None:
        self._serve(False)

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self.send_header("Allow", "GET, HEAD, OPTIONS")
        self.send_header("Content-Length", "0")
        self.end_headers()


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True
    log(f"sites server listening on {HOST}:{PORT} (miner={MINER_ROOT}, docs={DOCS_ROOT})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
