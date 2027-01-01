#!/usr/bin/env python3
"""Tiny stdlib-only static server for miner.qzjvk.link and docs.qzjvk.link.

Routes by HTTP Host header so both hostnames can share one loopback origin
behind Cloudflare Tunnel:
  miner.qzjvk.link -> MINER_ROOT (browser miner: HTML/JS + RandomX WASM)
  docs.qzjvk.link  -> DOCS_ROOT  (plain HTML documentation, no CSS)
"""

from __future__ import annotations

import email.utils
import mimetypes
import os
import posixpath
import sys
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST = os.environ.get("SITES_HOST", "127.0.0.1")
PORT = int(os.environ.get("SITES_PORT", "3335"))
MINER_ROOT = os.environ.get("MINER_ROOT", "/home/ff/consoleminer/web")
DOCS_ROOT = os.environ.get("DOCS_ROOT", "/home/ff/consolenode/docs-site")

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
        return None, "unknown"

    def _serve(self, send_body: bool) -> None:
        root, _kind = self._root()
        if root is None:
            self._plain(404, "unknown host\n")
            return
        parsed = urllib.parse.urlsplit(self.path)
        raw_path = urllib.parse.unquote(parsed.path)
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
