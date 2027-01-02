#!/usr/bin/env python3
"""Tiny stdlib-only static server for miner.qzjvk.link and docs.qzjvk.link.

Routes by HTTP Host header so both hostnames can share one loopback origin
behind Cloudflare Tunnel:
  miner.qzjvk.link -> MINER_ROOT (browser miner: HTML/JS + RandomX WASM)
  docs.qzjvk.link  -> DOCS_ROOT  (plain HTML documentation, no CSS)
"""

from __future__ import annotations

import concurrent.futures
import email.utils
import hashlib
import html
import json
import mimetypes
import os
import posixpath
import socket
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
EXPLORER_ROOT = os.environ.get("EXPLORER_ROOT", "/home/ff/consolenode/explorer-site")
EXPLORER_NODES = [
    u.strip().rstrip("/")
    for u in os.environ.get(
        "EXPLORER_NODES", "https://console.qzjvk.link,https://console2.qzjvk.link,https://console3.qzjvk.link"
    ).split(",")
    if u.strip()
]
EXPLORER_BLOCKS_DIR = os.environ.get("EXPLORER_BLOCKS_DIR", "/var/lib/consolenode/data/blocks")
EXPLORER_LOCAL_NODES = {}
for _pair in os.environ.get(
    "EXPLORER_LOCAL_NODES",
    "https://console.qzjvk.link=http://127.0.0.1:18081,"
    "https://console2.qzjvk.link=http://127.0.0.1:18083,"
    "https://console3.qzjvk.link=http://127.0.0.1:18085",
).split(","):
    if "=" in _pair:
        _k, _v = _pair.split("=", 1)
        EXPLORER_LOCAL_NODES[_k.strip().rstrip("/")] = _v.strip().rstrip("/")
NODE_RPC_URL = os.environ.get("NODE_RPC_URL", "http://127.0.0.1:18081").rstrip("/")
BRIDGE_URL = os.environ.get("BRIDGE_URL", "http://127.0.0.1:3334").rstrip("/")
# Count Stratum clients across all node bridges.
BRIDGE_URLS = [
    u.strip().rstrip("/")
    for u in os.environ.get(
        "BRIDGE_URLS", f"{BRIDGE_URL},http://127.0.0.1:3336,http://127.0.0.1:3339"
    ).split(",")
    if u.strip()
]
HASH_CACHE_TTL = float(os.environ.get("HASH_CACHE_TTL", "4"))
# Recency half-life for the page-only hashrate estimate; the /api/network
# endpoint keeps its existing fixed-window payload untouched.
HASH_RECENT_HALF_LIFE = float(os.environ.get("HASH_RECENT_HALF_LIFE", "300"))
BLOCK_TARGET_TIME = 120
RETARGET_INTERVAL = 60

_hash_cache_lock = threading.Lock()
_hash_cache = {"ts": 0.0, "data": None}
_page_cache_lock = threading.Lock()
_page_cache = {"ts": 0.0, "data": None}
_tip_lock = threading.Lock()
_tip_tracker = {"height": None, "observed": {}}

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
    ".mp4": "video/mp4",
    ".webm": "video/webm",
}


def _node_get(path: str) -> dict:
    req = urllib.request.Request(NODE_RPC_URL + path, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=4) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _stratum_client_count():
    """Sum connected WebSocket Stratum clients across all configured node bridges."""
    total = 0
    any_ok = False
    for url in BRIDGE_URLS:
        try:
            with urllib.request.urlopen(url + "/", timeout=2) as resp:
                total += int(json.loads(resp.read().decode("utf-8")).get("clients", 0))
                any_ok = True
        except Exception:
            pass
    return total if any_ok else None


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
    clients = _stratum_client_count()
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


def tip_monitor_loop() -> None:
    """Track when new chain tips are first observed (wall-clock block times)."""
    while True:
        try:
            status = _node_get("/v1/status")
            h = int(status.get("height", 0))
            now = time.time()
            with _tip_lock:
                prev = _tip_tracker["height"]
                if prev is not None and h > prev:
                    _tip_tracker["observed"][h] = now
                    cutoff = h - 120
                    for key in list(_tip_tracker["observed"].keys()):
                        if key < cutoff:
                            del _tip_tracker["observed"][key]
                _tip_tracker["height"] = h
        except Exception:
            pass
        time.sleep(1.0)


def network_hashrate_page_stats() -> dict:
    """Page-only stats with extra short windows.

    The public /api/network payload is intentionally unchanged; this data is
    computed separately for hash.qzjvk.link. Block timestamps on CONSOLE are
    job-creation times (one block behind the actual find time), so the latest
    block's duration is measured from the live tip monitor and earlier
    intervals are paired with the target of the block they mined.
    """
    now = time.time()
    with _page_cache_lock:
        cached = _page_cache["data"]
        if cached is not None and now - float(_page_cache["ts"]) < HASH_CACHE_TTL:
            return cached
    status = _node_get("/v1/status")
    height = int(status.get("height", 0))
    max_blocks = 60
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
    # Completed intervals: interval between block timestamps t(h+1)-t(h)
    # is the mining duration of block h; pair it with block h's target.
    samples = []
    for i in range(len(blocks) - 1):
        b = blocks[i]
        nxt = blocks[i + 1]
        dt = nxt["timestamp"] - b["timestamp"]
        if dt > 0:
            samples.append({
                "height": b["height"],
                "work": (2.0 ** 64) / float(max(1, b["target"])),
                "seconds": dt,
                "completed": nxt["timestamp"],
            })
    with _tip_lock:
        observed = dict(_tip_tracker["observed"])
    if blocks and blocks[-1]["height"] in observed:
        b = blocks[-1]
        dt = observed[b["height"]] - b["timestamp"]
        if dt > 0:
            samples.append({
                "height": b["height"],
                "work": (2.0 ** 64) / float(max(1, b["target"])),
                "seconds": dt,
                "completed": observed[b["height"]],
            })
    windows = {}
    for n in (5, 10, 20, 30, 60):
        if len(samples) < n:
            continue
        seg = samples[-n:]
        elapsed = sum(float(x["seconds"]) for x in seg)
        if elapsed <= 0:
            continue
        work = sum(float(x["work"]) for x in seg)
        windows[str(n)] = {
            "blocks": n,
            "seconds": elapsed,
            "avg_block_time": elapsed / n,
            "hashrate": work / elapsed,
        }
    # 10-block MLE is the best balance of variance and responsiveness for
    # current solo-mining block rates; shorter windows are noisy, longer ones
    # lag hashrate changes.
    head = windows.get("5") or windows.get("10") or windows.get("20") or windows.get("30") or windows.get("60")
    clients = _stratum_client_count()
    last_target = int(blocks[-1]["target"]) if blocks else int(status.get("target", 1))
    next_retarget = ((height // RETARGET_INTERVAL) + 1) * RETARGET_INTERVAL if height >= 0 else None
    last_age = None
    if blocks:
        if blocks[-1]["height"] in observed:
            last_age = max(0, int(now - observed[blocks[-1]["height"]]))
        else:
            last_age = max(0, int(now - blocks[-1]["timestamp"]))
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
        "last_block_age": last_age,
        "target_block_time": BLOCK_TARGET_TIME,
        "next_retarget": next_retarget,
    }
    with _page_cache_lock:
        _page_cache["ts"] = now
        _page_cache["data"] = data
    return data

def _fmt_rate(value) -> str:
    if value is None:
        return "—"
    v = float(value)
    if v >= 1e9:
        return f"{v / 1e9:.2f} GH/s"
    if v >= 1e6:
        return f"{v / 1e6:.2f} MH/s"
    if v >= 1e3:
        return f"{v / 1e3:.2f} kH/s"
    return f"{v:.1f} H/s"


def _fmt_dur(seconds) -> str:
    if seconds is None:
        return "—"
    s = int(round(float(seconds)))
    if s < 60:
        return f"{s}s"
    m, r = divmod(s, 60)
    if m < 60:
        return f"{m}m {r}s" if r else f"{m}m"
    h, m = divmod(m, 60)
    return f"{h}h {m}m" if m else f"{h}h"


def _fmt_amount(atomic) -> str:
    if atomic is None:
        return "—"
    return f"{int(atomic) / 1e8:,.4f}".rstrip("0").rstrip(".") + " CONSOLE"


def render_hash_html(d: dict) -> str:
    """Render a plain HTML network hashrate page (no CSS, no JavaScript)."""
    e = html.escape
    window = d.get("window") or {}
    rows = []
    for key in ("5", "10", "20", "30", "60"):
        w = (d.get("windows") or {}).get(key)
        if not w:
            continue
        rows.append(
            "<tr>"
            f"<td>{e(str(key))} blocks</td>"
            f"<td>{e(str(w['blocks']))}</td>"
            f"<td>{e(_fmt_dur(w['seconds']))}</td>"
            f"<td>{e(_fmt_dur(w['avg_block_time']))}</td>"
            f"<td>{e(_fmt_rate(w['hashrate']))}</td>"
            "</tr>"
        )
    windows_html = (
        "<table><thead><tr><th>Window</th><th>Blocks</th><th>Elapsed</th>"
        "<th>Avg block time</th><th>Estimated hashrate</th></tr></thead><tbody>"
        + "".join(rows)
        + "</tbody></table>"
        if rows else "<p>Waiting for more blocks.</p>"
    )
    if window:
        note = (
            f"Last {window.get('blocks')}-block estimate · {_fmt_dur(window.get('seconds'))} elapsed · "
            f"avg {_fmt_dur(window.get('avg_block_time'))}/block"
        )
    else:
        note = "Not enough blocks yet"
    last_age = d.get("last_block_age")
    last_age_text = _fmt_dur(last_age) if last_age is not None else "—"
    clients = d.get("stratum_clients")
    clients_text = "—" if clients is None else str(clients)
    updated = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(float(d.get("updated_at", time.time()))))
    hashrate_text = _fmt_rate(d.get("hashrate"))
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="refresh" content="5">
<title>CONSOLE Network Hashrate</title>
</head>
<body>
<header>
<h1>CONSOLE Network Hashrate</h1>
<p>Live estimate from recent CONSOLE blocks. This page refreshes every 5 seconds. Plain HTML, no CSS, no JavaScript.</p>
<nav>
<p><a href="https://miner.qzjvk.link">Mine in browser</a> · <a href="https://docs.qzjvk.link">Docs</a> · <a href="https://console.qzjvk.link">Node RPC</a> · <a href="https://github.com/qzjvk/consolenode">consolenode</a> · <a href="https://github.com/qzjvk/consoleminer">consoleminer</a></p>
</nav>
</header>
<main>
<section>
<h2>Estimated network hashrate</h2>
<p><strong>{e(hashrate_text)}</strong></p>
<p>{e(note)}</p>
</section>

<section>
<h2>Network status</h2>
<table>
<tbody>
<tr><th>Chain height</th><td>{e(str(d.get('height', '—')))}</td></tr>
<tr><th>Target</th><td><code>{e(str(d.get('target', '—')))}</code></td></tr>
<tr><th>Difficulty (hashes per block)</th><td>{e(f"{float(d.get('difficulty', 0)):.2f}")}</td></tr>
<tr><th>Observed avg block time (10 blocks)</th><td>{e(_fmt_dur(window.get('avg_block_time')) if window else '—')}</td></tr>
<tr><th>Target block time</th><td>{e(_fmt_dur(d.get('target_block_time')))}</td></tr>
<tr><th>Next difficulty retarget</th><td>{e(str(d.get('next_retarget', '—')))}</td></tr>
<tr><th>Stratum WS connections</th><td>{e(clients_text)}</td></tr>
<tr><th>Total supply</th><td>{e(_fmt_amount(d.get('total_supply_atomic')))}</td></tr>
<tr><th>Peers</th><td>{e(str(d.get('peers', '—')))}</td></tr>
<tr><th>Mempool</th><td>{e(str(d.get('mempool', '—')))}</td></tr>
<tr><th>Last block age</th><td>{e(last_age_text)}</td></tr>
<tr><th>Updated</th><td>{e(updated)}</td></tr>
</tbody>
</table>
</section>

<section>
<h2>Hashrate windows</h2>
{windows_html}
</section>

<section>
<h2>About</h2>
<p>The headline estimate uses the most recent 5 completed blocks so hashrate changes show up quickly: hashrate = sum of (2^64 / target) divided by elapsed block time, with the latest block timed from the live tip monitor. Longer windows are shown below to smooth solo-mining variance; difficulty retargets every 60 blocks. Machine-readable fixed-window JSON: <a href="/api/network"><code>/api/network</code></a>.</p>
</section>
</main>
<footer>
<hr>
<p>CONSOLE documentation: <a href="https://docs.qzjvk.link">docs.qzjvk.link</a> · Browser miner: <a href="https://miner.qzjvk.link">miner.qzjvk.link</a> · Node: <a href="https://console.qzjvk.link">console.qzjvk.link</a></p>
</footer>
</body>
</html>
"""



# ---------------------------------------------------------------------------
# consoleexplorer.qzjvk.link: live node map + chain explorer APIs
# ---------------------------------------------------------------------------

_geo_lock = threading.Lock()
_geo_cache: dict[str, dict] = {}
_GEO_TTL = 6 * 3600.0
_stratum_cache_lock = threading.Lock()
_stratum_cache: dict[str, dict] = {}
_STRATUM_CACHE_TTL = 5.0
_PROBE_PK = "00" * 32
_PROBE_ADDR = "console1" + _PROBE_PK + hashlib.sha256(
    f"CONSOLE-ADDR-v1\n{_PROBE_PK}".encode()
).hexdigest()[:8]
_index_lock = threading.RLock()
_explorer_index_state: dict = {"tip": -1, "tip_hash": "", "blocks": [], "txs": [], "tx_by_id": {}}
_explorer_ready = {"loaded_at": 0.0}


def _fetch_json_url(url: str, timeout: float = 4.0, headers: dict | None = None) -> dict:
    req = urllib.request.Request(url, headers=headers or {"Accept": "application/json", "User-Agent": "console-explorer/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _ip_location(ip: str) -> dict:
    now = time.time()
    with _geo_lock:
        cached = _geo_cache.get(ip)
        if cached and now - float(cached.get("_ts", 0)) < _GEO_TTL:
            return {k: v for k, v in cached.items() if k != "_ts"}
    loc = {"ip": ip, "city": "", "region": "", "country": "", "org": "", "lat": None, "lon": None}
    try:
        data = _fetch_json_url(f"https://ipinfo.io/{urllib.parse.quote(ip)}/json", 5)
        loc.update({
            "city": data.get("city") or "",
            "region": data.get("region") or "",
            "country": data.get("country") or "",
            "org": data.get("org") or "",
        })
        coord = str(data.get("loc") or "")
        if "," in coord:
            lat_s, lon_s = coord.split(",", 1)
            loc["lat"] = float(lat_s)
            loc["lon"] = float(lon_s)
    except Exception:
        try:
            data = _fetch_json_url(f"https://ipapi.co/{urllib.parse.quote(ip)}/json/", 5)
            loc.update({
                "city": data.get("city") or "",
                "region": data.get("region") or "",
                "country": data.get("country_code") or data.get("country_name") or "",
                "org": data.get("org") or data.get("asn") or "",
            })
            if data.get("latitude") is not None and data.get("longitude") is not None:
                loc["lat"] = float(data["latitude"])
                loc["lon"] = float(data["longitude"])
        except Exception as exc:  # noqa: BLE001
            loc["error"] = str(exc)[:120]
    with _geo_lock:
        saved = dict(loc)
        saved["_ts"] = now
        _geo_cache[ip] = saved
    return loc


def _resolve_public_ip(host: str) -> str | None:
    try:
        infos = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        v4 = [i[4][0] for i in infos if i[0] == socket.AF_INET]
        if v4:
            return v4[0]
        if infos:
            return infos[0][4][0]
    except Exception:
        pass
    return None


def _node_label(url: str) -> str:
    host = urllib.parse.urlsplit(url).hostname or url
    return host.split(".", 1)[0] if host.startswith("console") else host


def _probe_stratum(host: str, port: int) -> dict:
    key = f"{host}:{port}"
    now = time.time()
    with _stratum_cache_lock:
        cached = _stratum_cache.get(key)
        if cached and now - float(cached.get("_ts", 0)) < _STRATUM_CACHE_TTL:
            return {k: v for k, v in cached.items() if k != "_ts"}
    result = {"ok": False, "error": ""}
    try:
        with socket.create_connection((host, port), timeout=4.0) as sock:
            sock.settimeout(5.0)
            msg = json.dumps({
                "id": 1,
                "jsonrpc": "2.0",
                "method": "login",
                "params": {
                    "login": _PROBE_ADDR,
                    "pass": "x",
                    "rigid": "explorer-probe",
                    "agent": "console-explorer/1.0",
                },
            }) + "\n"
            sock.sendall(msg.encode("utf-8"))
            buf = b""
            while b"\n" not in buf and len(buf) < 65536:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                buf += chunk
        line = buf.split(b"\n", 1)[0].strip()
        data = json.loads(line.decode("utf-8"))
        job = ((data.get("result") or {}).get("job")) or None
        if not job:
            result["error"] = str((data.get("error") or {}).get("message") or "no job in stratum login")[:160]
        else:
            blob = str(job.get("blob") or "")
            tip_hash = blob[10:74] if len(blob) >= 74 else ""
            job_height = int(job.get("height") or 0)
            target_hex = str(job.get("target") or "")
            try:
                target = int.from_bytes(bytes.fromhex(target_hex), "little") if target_hex else 0
            except ValueError:
                target = 0
            result = {
                "ok": True,
                "error": "",
                "height": max(0, job_height - 1),
                "job_height": job_height,
                "tip_hash": tip_hash,
                "target": target,
                "seed_hash": str(job.get("seed_hash") or ""),
                "job_id": str(job.get("job_id") or ""),
            }
    except Exception as exc:  # noqa: BLE001
        result["error"] = str(exc)[:160]
    saved = dict(result)
    saved["_ts"] = now
    with _stratum_cache_lock:
        _stratum_cache[key] = saved
    return result


def _explorer_node(node_url: str) -> dict:
    if node_url.startswith("stratum://"):
        target = node_url[len("stratum://"):].strip().rstrip("/")
        if ":" in target:
            host, port_s = target.rsplit(":", 1)
            try:
                port = int(port_s)
            except ValueError:
                port = 3333
        else:
            host, port = target, 3333
        ip = _resolve_public_ip(host)
        location = _ip_location(ip) if ip else {
            "ip": None, "city": "", "region": "", "country": "", "lat": None, "lon": None
        }
        probe = _probe_stratum(host, port)
        online = bool(probe.get("ok"))
        health = {
            "ok": online,
            "service": "consolenode-stratum",
            "version": "stratum-pool" if online else "",
            "height": probe.get("height", 0) if online else None,
            "tip_hash": probe.get("tip_hash", "") if online else "",
            "target": probe.get("target", 0) if online else 0,
            "mempool": None,
            "peers": None,
            "seed_hash": probe.get("seed_hash", ""),
            "job_id": probe.get("job_id", ""),
        }
        return {
            "url": node_url,
            "label": f"{host}:{port}",
            "host": host,
            "ip": ip,
            "kind": "stratum",
            "location": location,
            "online": online,
            "error": "" if online else str(probe.get("error") or "stratum login failed")[:160],
            "health": health,
            "peers": None,
            "peers_count": 0,
        }
    return _explorer_node_http(node_url)


def _explorer_node_http(node_url: str) -> dict:
    parsed = urllib.parse.urlsplit(node_url)
    host = parsed.hostname or node_url
    ip = _resolve_public_ip(host)
    health = None
    error = ""
    try:
        health = _fetch_json_url(node_url + "/health", 4)
    except Exception as exc:  # noqa: BLE001
        error = str(exc)[:160]
    peers = None
    local = EXPLORER_LOCAL_NODES.get(node_url)
    if local:
        try:
            peers_data = _fetch_json_url(local + "/v1/peers", 2)
            peers = peers_data.get("peers") or []
        except Exception:
            peers = None
    location = _ip_location(ip) if ip else {"ip": None, "city": "", "region": "", "country": "", "lat": None, "lon": None}
    return {
        "url": node_url,
        "label": _node_label(node_url),
        "host": host,
        "ip": ip,
        "location": location,
        "online": bool(health and health.get("ok")),
        "error": error,
        "health": health or {},
        "peers": peers,
        "peers_count": (health or {}).get("peers", len(peers) if peers is not None else 0),
    }


def _explorer_node_urls() -> list[str]:
    urls = list(EXPLORER_NODES)
    # Also include public https peers listed by our local nodes, so newly
    # peered nodes controlled by other operators show up automatically.
    for local in EXPLORER_LOCAL_NODES.values():
        try:
            peers_data = _fetch_json_url(local + "/v1/peers", 2)
        except Exception:
            continue
        for raw in peers_data.get("peers") or []:
            peer = str(raw).strip().rstrip("/")
            if not peer.startswith("https://"):
                continue
            host = (urllib.parse.urlsplit(peer).hostname or "").lower()
            if not host or host in ("localhost", "127.0.0.1", "::1") or host.startswith(("10.", "192.168.", "169.254.")):
                continue
            if host.startswith("172."):
                try:
                    second = int(host.split(".")[1])
                    if 16 <= second <= 31:
                        continue
                except (ValueError, IndexError):
                    continue
            if peer not in urls:
                urls.append(peer)
            if len(urls) >= 32:
                return urls
    return urls


def explorer_nodes() -> dict:
    nodes = []
    node_urls = _explorer_node_urls()
    workers = max(1, min(8, len(node_urls)))
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(_explorer_node, u) for u in node_urls]
        for f in futs:
            try:
                nodes.append(f.result())
            except Exception as exc:  # noqa: BLE001
                nodes.append({"url": "", "label": "node", "host": "", "ip": None,
                              "online": False, "error": str(exc)[:160], "health": {}, "location": {}})
    return {
        "ok": True,
        "service": "consoleexplorer.qzjvk.link",
        "updated_at": time.time(),
        "node_count": len(nodes),
        "online_count": sum(1 for n in nodes if n.get("online")),
        "nodes": nodes,
    }


def _tx_body(tx: dict) -> str:
    parts = [f"CONSOLE-TX-v1\nversion={tx.get('version')}\nlocktime={tx.get('locktime')}\n"]
    for inp in tx.get("inputs") or []:
        parts.append(f"in {inp.get('prev_txid')}:{inp.get('prev_index')}\n")
    for out in tx.get("outputs") or []:
        parts.append(f"out {out.get('address')}:{out.get('amount')}\n")
    return "".join(parts)


def _txid(tx: dict) -> str:
    return hashlib.sha256(_tx_body(tx).encode()).hexdigest()


def _coinbase_id(cb: dict) -> str:
    body = (
        "CONSOLE-CB-v1\n"
        f"height={int(cb.get('height', 0))}\n"
        f"address={cb.get('address', '')}\n"
        f"amount={int(cb.get('amount', 0))}\n"
        f"extra={cb.get('extra', '')}\n"
    )
    return hashlib.sha256(body.encode()).hexdigest()


def _explorer_load_block(height: int) -> dict:
    if EXPLORER_BLOCKS_DIR:
        path = os.path.join(EXPLORER_BLOCKS_DIR, f"{int(height)}.json")
        try:
            with open(path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        except Exception:
            pass
    return _node_get(f"/v1/block/{int(height)}")


def _index_add_block(idx: dict, block: dict) -> None:
    h = int(block.get("height", 0))
    ts = int(block.get("timestamp", 0))
    bh = str(block.get("hash", ""))
    cb = block.get("coinbase") or {}
    txs = block.get("transactions") or []
    idx["blocks"].append({
        "height": h,
        "hash": bh,
        "prev_hash": block.get("prev_hash", ""),
        "timestamp": ts,
        "target": int(block.get("target", 0)),
        "tx_count": 1 + len(txs),
        "coinbase": {
            "txid": _coinbase_id(cb) if cb else "",
            "address": cb.get("address", ""),
            "amount": int(cb.get("amount", 0)),
        } if cb else None,
    })
    if cb:
        cbid = _coinbase_id(cb)
        amount = int(cb.get("amount", 0))
        rec = {
            "txid": cbid, "height": h, "timestamp": ts, "coinbase": True,
            "input_count": 0, "output_count": 1,
            "inputs": [],
            "outputs": [{"address": cb.get("address", ""), "amount": amount}],
            "total_out_atomic": amount,
        }
        idx["txs"].append(rec)
        idx["tx_by_id"][cbid] = rec
    for tx in txs:
        tid = _txid(tx)
        ins = tx.get("inputs") or []
        outs = tx.get("outputs") or []
        rec = {
            "txid": tid, "height": h, "timestamp": ts, "coinbase": False,
            "input_count": len(ins), "output_count": len(outs),
            "inputs": [{"prev_txid": i.get("prev_txid", ""), "prev_index": int(i.get("prev_index", 0))} for i in ins],
            "outputs": [{"address": o.get("address", ""), "amount": int(o.get("amount", 0))} for o in outs],
            "total_out_atomic": sum(int(o.get("amount", 0)) for o in outs),
        }
        idx["txs"].append(rec)
        idx["tx_by_id"][tid] = rec
    idx["tip"] = h
    idx["tip_hash"] = bh


def _explorer_reset_index() -> dict:
    idx = {"tip": -1, "tip_hash": "", "blocks": [], "txs": [], "tx_by_id": {}}
    return idx


def explorer_index() -> dict:
    global _explorer_index_state
    with _index_lock:
        try:
            status = _node_get("/v1/status")
            tip = int(status.get("height", 0))
            tip_hash = str(status.get("tip_hash", ""))
        except Exception:
            tip, tip_hash = -1, ""
        idx = _explorer_index_state
        if tip < 0:
            return idx
        if idx["tip"] >= 0 and idx["tip"] == tip and idx["tip_hash"] == tip_hash:
            return idx
        rebuild = idx["tip"] < 0 or tip < idx["tip"]
        if not rebuild and idx["tip"] >= 0:
            if idx["tip"] == tip and idx["tip_hash"] != tip_hash:
                rebuild = True
        if rebuild:
            idx = _explorer_reset_index()
            _explorer_index_state = idx
        start = idx["tip"] + 1
        if not rebuild and start <= tip:
            try:
                nxt = _explorer_load_block(start)
                if str(nxt.get("prev_hash", "")) != idx["tip_hash"] and idx["tip"] >= 0:
                    idx = _explorer_reset_index()
                    _explorer_index_state = idx
                    start = 0
            except Exception:
                pass
        for h in range(start, tip + 1):
            try:
                block = _explorer_load_block(h)
                _index_add_block(idx, block)
            except Exception as exc:  # noqa: BLE001
                log(f"explorer index block {h} failed: {exc}")
                break
        idx["loaded_at"] = time.time()
        _explorer_index_state = idx
        return idx


def explorer_overview() -> dict:
    idx = explorer_index()
    try:
        status = _node_get("/v1/status")
    except Exception:
        status = {}
    height = int(status.get("height", idx.get("tip", 0)))
    tx_total = len(idx.get("txs") or [])
    recent_txs = list(reversed(idx.get("txs") or []))[:40]
    recent_blocks = list(reversed(idx.get("blocks") or []))[:20]
    return {
        "ok": True,
        "updated_at": time.time(),
        "height": height,
        "tip_hash": status.get("tip_hash", idx.get("tip_hash", "")),
        "target": status.get("target", 0),
        "total_supply_atomic": status.get("total_supply", 0),
        "mempool": status.get("mempool", 0),
        "peers": status.get("peers", 0),
        "blocks_indexed": len(idx.get("blocks") or []),
        "tx_count": tx_total,
        "recent_blocks": recent_blocks,
        "recent_txs": recent_txs,
        "indexed_tip": idx.get("tip", -1),
    }


def explorer_transactions(query: dict) -> dict:
    idx = explorer_index()
    txs = list(reversed(idx.get("txs") or []))
    q = (query.get("q") or [""])[0].strip()
    address = (query.get("address") or [""])[0].strip()
    if q:
        ql = q.lower()
        filtered = []
        for tx in txs:
            if ql in tx["txid"].lower() or ql == str(tx["height"]) or any(
                ql in str(o.get("address", "")).lower() for o in tx.get("outputs") or []
            ):
                filtered.append(tx)
        txs = filtered
    if address:
        txs = [tx for tx in txs if any(o.get("address") == address for o in tx.get("outputs") or [])]
    try:
        offset = max(0, int((query.get("offset") or ["0"])[0]))
    except ValueError:
        offset = 0
    try:
        limit = max(1, min(200, int((query.get("limit") or ["50"])[0])))
    except ValueError:
        limit = 50
    return {
        "ok": True,
        "total": len(txs),
        "offset": offset,
        "limit": limit,
        "txs": txs[offset:offset + limit],
    }


def explorer_wallets() -> dict:
    idx = explorer_index()
    seen: list[str] = []
    for tx in reversed(idx.get("txs") or []):
        for out in tx.get("outputs") or []:
            addr = str(out.get("address") or "")
            if addr.startswith("console1") and addr not in seen:
                seen.append(addr)
            if len(seen) >= 12:
                break
        if len(seen) >= 12:
            break

    def _bal(addr: str):
        try:
            b = _node_get(f"/v1/balance/{addr}")
            return {"address": addr,
                    "confirmed_atomic": int(b.get("confirmed", 0)),
                    "spendable_atomic": int(b.get("spendable", 0)),
                    "pending_atomic": int(b.get("pending", 0)),
                    "height": int(b.get("height", 0))}
        except Exception as exc:  # noqa: BLE001
            return {"address": addr, "error": str(exc)[:100]}

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, max(1, len(seen)))) as ex:
        wallets = list(ex.map(_bal, seen))
    return {"ok": True, "updated_at": time.time(), "wallets": wallets}


def explorer_block(height: int) -> dict:
    idx = explorer_index()
    block = _explorer_load_block(height)
    txs = []
    for tx in block.get("transactions") or []:
        tid = _txid(tx)
        txs.append({
            "txid": tid, "coinbase": False,
            "input_count": len(tx.get("inputs") or []),
            "output_count": len(tx.get("outputs") or []),
            "total_out_atomic": sum(int(o.get("amount", 0)) for o in tx.get("outputs") or []),
        })
    cb = block.get("coinbase") or {}
    if cb:
        txs.insert(0, {
            "txid": _coinbase_id(cb), "coinbase": True,
            "input_count": 0, "output_count": 1,
            "total_out_atomic": int(cb.get("amount", 0)),
        })
    return {"ok": True, "block": block, "txs": txs}


def explorer_tx(txid: str) -> dict:
    idx = explorer_index()
    rec = idx.get("tx_by_id", {}).get(txid)
    if rec is not None:
        return {"ok": True, "tx": rec}
    try:
        data = _node_get(f"/v1/tx/{urllib.parse.quote(txid)}")
        return {"ok": True, "tx": data}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": str(exc)[:160]}


def explorer_address(address: str) -> dict:
    if not (address.startswith("console1") and len(address) == 80):
        return {"ok": False, "error": "invalid CONSOLE address"}
    out = {"ok": True, "address": address}
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
        fbal = ex.submit(_node_get, f"/v1/balance/{address}")
        futx = ex.submit(_node_get, f"/v1/utxos/{address}")
        fhis = ex.submit(_node_get, f"/v1/address/{address}/history")
        for key, fut in (("balance", fbal), ("utxos", futx), ("history", fhis)):
            try:
                out[key] = fut.result()
            except Exception as exc:  # noqa: BLE001
                out[key] = {"error": str(exc)[:140]} if key != "history" else {"txs": [], "error": str(exc)[:140]}
    return out


def explorer_api_dispatch(raw_path: str, query: dict) -> tuple[int, dict]:
    try:
        if raw_path == "/api/explorer/nodes":
            return 200, explorer_nodes()
        if raw_path == "/api/explorer/overview":
            return 200, explorer_overview()
        if raw_path == "/api/explorer/transactions":
            return 200, explorer_transactions(query)
        if raw_path == "/api/explorer/wallets":
            return 200, explorer_wallets()
        if raw_path.startswith("/api/explorer/block/"):
            h = int(raw_path.rsplit("/", 1)[1])
            return 200, explorer_block(h)
        if raw_path.startswith("/api/explorer/tx/"):
            return 200, explorer_tx(raw_path.rsplit("/", 1)[1])
        if raw_path.startswith("/api/explorer/address/"):
            return 200, explorer_address(raw_path.rsplit("/", 1)[1])
        return 404, {"ok": False, "error": "not found"}
    except ValueError:
        return 400, {"ok": False, "error": "invalid parameter"}
    except Exception as exc:  # noqa: BLE001
        return 502, {"ok": False, "error": str(exc)[:200]}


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
        if host.startswith("consoleexplorer."):
            return EXPLORER_ROOT, "explorer"
        return None, "unknown"

    def _serve(self, send_body: bool) -> None:
        root, _kind = self._root()
        if root is None:
            self._plain(404, "unknown host\n")
            return
        parsed = urllib.parse.urlsplit(self.path)
        raw_path = urllib.parse.unquote(parsed.path)
        _, kind = self._root()
        if kind == "explorer" and raw_path.startswith("/api/explorer/"):
            query = urllib.parse.parse_qs(parsed.query)
            status, payload = explorer_api_dispatch(raw_path, query)
            self._json(status, payload)
            return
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
        if kind == "hash" and raw_path in ("/", "/index.html"):
            try:
                page = render_hash_html(network_hashrate_page_stats()).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(page)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(page)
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

    def _json(self, status: int, payload: dict) -> None:
        data = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        if self.command != "HEAD":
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
    threading.Thread(target=tip_monitor_loop, name="tip-monitor", daemon=True).start()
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
