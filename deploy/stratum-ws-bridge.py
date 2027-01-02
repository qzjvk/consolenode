#!/usr/bin/env python3
"""WebSocket-to-Stratum bridge for consolenode's built-in pool.

Cloudflare Tunnel proxies HTTP/WebSocket on 443 but not arbitrary public TCP
ports on the free plan. This small stdlib-only bridge accepts RFC 6455
WebSocket connections on loopback (normally via cloudflared) and relays each
one to the node's plain TCP Stratum listener, so remote miners can use:

    consoleminer -o wss://console.qzjvk.link -u console1... -t 4 --light

It also serves a small JSON health/info response for ordinary HTTP requests.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import signal
import struct
import sys
import time

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
HOST = os.environ.get("STRATUM_WS_HOST", "127.0.0.1")
PORT = int(os.environ.get("STRATUM_WS_PORT", "3334"))
UPSTREAM_HOST = os.environ.get("STRATUM_UPSTREAM_HOST", "127.0.0.1")
UPSTREAM_PORT = int(os.environ.get("STRATUM_UPSTREAM_PORT", "3333"))
MAX_FRAME_BYTES = int(os.environ.get("STRATUM_WS_MAX_FRAME", str(1 << 20)))
MAX_MESSAGE_BYTES = int(os.environ.get("STRATUM_WS_MAX_MESSAGE", str(4 << 20)))
MAX_CLIENTS = int(os.environ.get("STRATUM_WS_MAX_CLIENTS", "256"))
PING_INTERVAL = float(os.environ.get("STRATUM_WS_PING_INTERVAL", "20"))
PUBLIC_ENDPOINT = os.environ.get("STRATUM_WS_PUBLIC_ENDPOINT", "wss://console.qzjvk.link")
PUBLIC_PEERS = [
    u.strip().rstrip("/")
    for u in os.environ.get("PUBLIC_PEERS", "https://console.qzjvk.link,https://console2.qzjvk.link,https://console3.qzjvk.link").split(",")
    if u.strip()
]
NODE_RPC_HOST = os.environ.get("CONSOLE_RPC_HOST", "127.0.0.1")
NODE_RPC_PORT = int(os.environ.get("CONSOLE_RPC_PORT", "18081"))
REPOS = {
    "node": "https://github.com/qzjvk/consolenode",
    "miner": "https://github.com/qzjvk/consoleminer",
    "wallet": "https://github.com/qzjvk/consolewallet",
    "bot": "https://github.com/qzjvk/discordbot",
}
SITES = {
    "console": "https://console.qzjvk.link",
    "miner": "https://miner.qzjvk.link",
    "docs": "https://docs.qzjvk.link",
}

OP_CONT = 0x0
OP_TEXT = 0x1
OP_BINARY = 0x2
OP_CLOSE = 0x8
OP_PING = 0x9
OP_PONG = 0xA

clients: set[asyncio.Task] = set()
client_count = 0


def log(msg: str) -> None:
    ts = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
    print(f"[{ts}] {msg}", file=sys.stderr, flush=True)


def ws_accept(key: str) -> str:
    digest = hashlib.sha1((key + WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def encode_frame(opcode: int, payload: bytes) -> bytes:
    """Encode one unmasked server-to-client WebSocket frame."""
    n = len(payload)
    head = bytearray([0x80 | (opcode & 0x0F)])
    if n < 126:
        head.append(n)
    elif n <= 0xFFFF:
        head.append(126)
        head.extend(struct.pack("!H", n))
    else:
        head.append(127)
        head.extend(struct.pack("!Q", n))
    return bytes(head) + payload


class ProtocolError(Exception):
    pass


class WsState:
    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        self.lock = asyncio.Lock()
        self.closed = False

    async def send_frame(self, opcode: int, payload: bytes = b"") -> None:
        if self.closed:
            return
        async with self.lock:
            if self.closed:
                return
            try:
                self.writer.write(encode_frame(opcode, payload))
                await self.writer.drain()
            except (ConnectionError, BrokenPipeError, OSError):
                self.closed = True

    async def close(self, code: int = 1000, reason: str = "") -> None:
        if not self.closed:
            payload = struct.pack("!H", code) + reason.encode("utf-8")[:123]
            await self.send_frame(OP_CLOSE, payload)
        self.closed = True


async def read_client_msg(reader: asyncio.StreamReader, state: WsState) -> tuple[int, bytes] | None:
    """Read one complete data message, handling control frames inline.

    Returns (opcode, payload), or None when the client closed the connection.
    """
    fragments = bytearray()
    msg_opcode: int | None = None
    while True:
        try:
            head = await reader.readexactly(2)
        except (asyncio.IncompleteReadError, ConnectionError):
            return None
        b0, b1 = head
        fin = bool(b0 & 0x80)
        rsv = b0 & 0x70
        opcode = b0 & 0x0F
        masked = bool(b1 & 0x80)
        length = b1 & 0x7F
        if rsv:
            await state.close(1002, "reserved bits set")
            raise ProtocolError("reserved bits set")
        if not masked:
            await state.close(1002, "client frames must be masked")
            raise ProtocolError("unmasked client frame")
        if length == 126:
            length = struct.unpack("!H", await reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", await reader.readexactly(8))[0]
        if opcode >= 0x8:
            if not fin or length > 125:
                await state.close(1002, "invalid control frame")
                raise ProtocolError("invalid control frame")
        elif length > MAX_FRAME_BYTES:
            await state.close(1009, "frame too large")
            raise ProtocolError("frame too large")
        mask = await reader.readexactly(4) if length else b""
        raw = await reader.readexactly(length) if length else b""
        if length:
            data = bytes(b ^ mask[i & 3] for i, b in enumerate(raw))
        else:
            data = b""

        if opcode == OP_PING:
            await state.send_frame(OP_PONG, data)
            continue
        if opcode == OP_PONG:
            continue
        if opcode == OP_CLOSE:
            code = 1000
            if len(data) >= 2:
                code = struct.unpack("!H", data[:2])[0]
            await state.close(code)
            return None

        if opcode in (OP_TEXT, OP_BINARY):
            if msg_opcode is not None:
                await state.close(1002, "interleaved data message")
                raise ProtocolError("interleaved data")
            msg_opcode = opcode
            fragments = bytearray(data)
        elif opcode == OP_CONT:
            if msg_opcode is None:
                await state.close(1002, "unexpected continuation")
                raise ProtocolError("unexpected continuation")
            fragments.extend(data)
        else:
            await state.close(1002, "unknown opcode")
            raise ProtocolError("unknown opcode")

        if len(fragments) > MAX_MESSAGE_BYTES:
            await state.close(1009, "message too large")
            raise ProtocolError("message too large")

        if fin:
            out_opcode = msg_opcode if msg_opcode is not None else OP_TEXT
            return out_opcode, bytes(fragments)


async def relay_ws(reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                   up_reader: asyncio.StreamReader, up_writer: asyncio.StreamWriter) -> None:
    state = WsState(writer)

    async def client_to_upstream() -> None:
        while True:
            msg = await read_client_msg(reader, state)
            if msg is None:
                break
            _, payload = msg
            if not payload:
                continue
            # Stratum is newline-delimited JSON. Add a newline if the message
            # did not include one (a WebSocket message may carry a whole line).
            if not payload.endswith(b"\n"):
                payload += b"\n"
            up_writer.write(payload)
            await up_writer.drain()

    async def upstream_to_client() -> None:
        while True:
            data = await up_reader.read(8192)
            if not data:
                break
            try:
                text = data.decode("utf-8")
            except UnicodeDecodeError:
                await state.send_frame(OP_BINARY, data)
            else:
                await state.send_frame(OP_TEXT, text.encode("utf-8"))
        await state.close(1000, "pool closed")

    async def keepalive() -> None:
        while not state.closed:
            await asyncio.sleep(PING_INTERVAL)
            if state.closed:
                break
            await state.send_frame(OP_PING, b"console")

    tasks = [
        asyncio.create_task(client_to_upstream()),
        asyncio.create_task(upstream_to_client()),
        asyncio.create_task(keepalive()),
    ]
    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        for t in done:
            exc = t.exception()
            if exc and not isinstance(exc, (ConnectionError, asyncio.IncompleteReadError)):
                log(f"relay ended: {type(exc).__name__}: {exc}")
    finally:
        state.closed = True


async def connect_upstream() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    return await asyncio.wait_for(
        asyncio.open_connection(UPSTREAM_HOST, UPSTREAM_PORT), timeout=5.0
    )


async def proxy_rpc(method: str, path: str, headers: dict[str, str], body: bytes,
                    writer: asyncio.StreamWriter) -> None:
    """Forward a wallet whitelist RPC request to the local consolenode JSON-RPC server."""
    path_only = path.split("?", 1)[0]
    allowed = False
    if method == "GET":
        allowed = (
            path_only in ("/health", "/v1/status", "/v1/mempool")
            or path_only.startswith("/v1/balance/")
            or path_only.startswith("/v1/utxos/")
            or path_only.startswith("/v1/address/")
            or path_only.startswith("/v1/tx/")
            or path_only.startswith("/v1/block/")
            or path_only in ("/p2p/status",)
            or path_only.startswith("/p2p/block/")
        )
    elif method == "POST":
        allowed = path_only in ("/v1/tx", "/p2p/tx", "/p2p/block")
    if not allowed:
        await send_http(writer, 404, {"ok": False, "error": "not found"})
        return
    try:
        up_reader, up_writer = await asyncio.wait_for(
            asyncio.open_connection(NODE_RPC_HOST, NODE_RPC_PORT), timeout=5.0
        )
    except Exception as exc:  # noqa: BLE001
        log(f"rpc upstream failed: {exc}")
        await send_http(writer, 502, {"ok": False, "error": "node RPC unavailable"})
        return
    try:
        ctype = headers.get("content-type", "application/json")
        head = (
            f"{method} {path} HTTP/1.1\r\n"
            f"Host: {NODE_RPC_HOST}:{NODE_RPC_PORT}\r\n"
            "Connection: close\r\n"
            f"Content-Type: {ctype}\r\n"
            f"Content-Length: {len(body)}\r\n\r\n"
        ).encode("latin-1")
        up_writer.write(head + body)
        await up_writer.drain()
        chunks = []
        while True:
            chunk = await asyncio.wait_for(up_reader.read(65536), timeout=45.0)
            if not chunk:
                break
            chunks.append(chunk)
        raw = b"".join(chunks)
    except Exception as exc:  # noqa: BLE001
        log(f"rpc proxy error: {exc}")
        await send_http(writer, 502, {"ok": False, "error": "node RPC request failed"})
        return
    finally:
        up_writer.close()
        try:
            await up_writer.wait_closed()
        except Exception:  # noqa: BLE001
            pass
    try:
        head_raw, resp_body = raw.split(b"\r\n\r\n", 1)
        lines = head_raw.decode("latin-1").split("\r\n")
        status_line = lines[0]
        status_parts = status_line.split(" ", 2)
        status = int(status_parts[1]) if len(status_parts) > 1 else 502
        reason = status_parts[2] if len(status_parts) > 2 else "OK"
        out_headers = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                out_headers[k.strip().lower()] = v.strip()
        forward = ["content-type", "x-content-type-options", "referrer-policy",
                   "x-frame-options", "cache-control"]
        resp = [f"HTTP/1.1 {status} {reason}"]
        for name in forward:
            if name in out_headers:
                resp.append(f"{name}: {out_headers[name]}")
        resp.append(f"Content-Length: {len(resp_body)}")
        resp.append("Access-Control-Allow-Origin: *")
        resp.append("Connection: close")
        writer.write(("\r\n".join(resp) + "\r\n\r\n").encode("latin-1") + resp_body)
        await writer.drain()
    except Exception as exc:  # noqa: BLE001
        log(f"rpc response parse error: {exc}")
        await send_http(writer, 502, {"ok": False, "error": "bad node RPC response"})


async def handle_http(req_line: str, headers: dict[str, str], body: bytes,
                      reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> bool:
    """Handle an HTTP request. Returns True if the connection was upgraded."""
    parts = req_line.split()
    method = parts[0] if parts else ""
    path = parts[1] if len(parts) > 1 else "/"
    path_only = path.split("?", 1)[0]
    upgrade = headers.get("upgrade", "").lower() == "websocket"
    connection = headers.get("connection", "").lower()

    if method == "GET" and upgrade and "upgrade" in connection:
        key = headers.get("sec-websocket-key", "").strip()
        if not key:
            await send_http(writer, 400, {"ok": False, "error": "missing Sec-WebSocket-Key"})
            return False
        global client_count
        if client_count >= MAX_CLIENTS:
            await send_http(writer, 503, {"ok": False, "error": "bridge is at capacity"})
            return False
        try:
            up_reader, up_writer = await connect_upstream()
        except Exception as exc:  # noqa: BLE001
            log(f"upstream connect failed: {exc}")
            await send_http(writer, 502, {"ok": False, "error": "stratum upstream unavailable"})
            return False
        accept = ws_accept(key)
        writer.write(
            (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
            ).encode("ascii")
        )
        await writer.drain()
        client_count += 1
        log(f"miner connected via ws (path={path}, clients={client_count})")
        try:
            await relay_ws(reader, writer, up_reader, up_writer)
        finally:
            up_writer.close()
            try:
                await up_writer.wait_closed()
            except Exception:  # noqa: BLE001
                pass
            client_count -= 1
            log(f"miner disconnected (clients={client_count})")
        return True

    is_p2p_read = method == "GET" and (path_only == "/p2p/status" or path_only.startswith("/p2p/block/"))
    is_p2p_write = method == "POST" and path_only in ("/p2p/block", "/p2p/tx")
    if method in ("GET", "POST") and (
        path_only == "/health"
        or path_only.startswith("/v1/")
        or is_p2p_read
        or is_p2p_write
    ) and path_only != "/v1/peers":
        await proxy_rpc(method, path, headers, body, writer)
        return False

    if method == "GET" and path_only in ("/", "/bridge", "/status"):
        public_http = PUBLIC_ENDPOINT.replace("wss://", "https://", 1).replace("ws://", "http://", 1)
        body_obj = {
            "ok": True,
            "service": public_http.replace("https://", "", 1).replace("http://", "", 1),
            "stratum_ws": PUBLIC_ENDPOINT + "/stratum",
            "node_rpc": public_http,
            "miner": SITES["miner"],
            "docs": SITES["docs"],
            "websites": SITES,
            "p2p_peers": PUBLIC_PEERS,
            "repos": REPOS,
            "clients": client_count,
            "usage": f"consoleminer -o {PUBLIC_ENDPOINT}/stratum -u console1... -t 4 --light",
        }
        await send_http(writer, 200, body_obj)
        return False

    if method == "GET" and path_only == "/stratum":
        body_obj = {
            "ok": True,
            "service": "consolenode-stratum-ws",
            "endpoint": PUBLIC_ENDPOINT + "/stratum",
            "clients": client_count,
            "error": "WebSocket upgrade required",
        }
        await send_http(writer, 426, body_obj, extra_headers={
            "Upgrade": "websocket",
            "Connection": "Upgrade",
        })
        return False

    await send_http(writer, 404, {"ok": False, "error": "not found"})
    return False


async def send_http(writer: asyncio.StreamWriter, status: int, body: dict,
                    extra_headers: dict[str, str] | None = None) -> None:
    reasons = {200: "OK", 400: "Bad Request", 404: "Not Found", 405: "Method Not Allowed",
               426: "Upgrade Required", 502: "Bad Gateway", 503: "Service Unavailable"}
    data = (json.dumps(body, separators=(",", ":")) + "\n").encode("utf-8")
    head = [
        f"HTTP/1.1 {status} {reasons.get(status, 'OK')}",
        "Content-Type: application/json",
        f"Content-Length: {len(data)}",
        "Cache-Control: no-store",
        "Access-Control-Allow-Origin: *",
        "Connection: close",
    ]
    for k, v in (extra_headers or {}).items():
        head.append(f"{k}: {v}")
    writer.write(("\r\n".join(head) + "\r\n\r\n").encode("utf-8") + data)
    await writer.drain()


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        try:
            raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10.0)
        except (asyncio.TimeoutError, asyncio.LimitOverrunError, asyncio.IncompleteReadError):
            writer.close()
            return
        if len(raw) > 32768:
            await send_http(writer, 400, {"ok": False, "error": "request too large"})
            return
        try:
            text = raw.decode("latin-1")
        except UnicodeDecodeError:
            await send_http(writer, 400, {"ok": False, "error": "bad request"})
            return
        lines = text.split("\r\n")
        req_line = lines[0] if lines else ""
        headers: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        body = b""
        if "content-length" in headers:
            try:
                length = int(headers["content-length"])
            except ValueError:
                await send_http(writer, 400, {"ok": False, "error": "invalid content-length"})
                return
            parts = req_line.split()
            req_path = parts[1].split("?", 1)[0] if len(parts) > 1 else ""
            body_limit = 4_194_304 if req_path == "/p2p/block" else 1_048_576
            if length < 0 or length > body_limit:
                await send_http(writer, 413, {"ok": False, "error": "body too large"})
                return
            if length:
                body = await asyncio.wait_for(reader.readexactly(length), timeout=10.0)
        upgraded = await handle_http(req_line, headers, body, reader, writer)
        if upgraded:
            return
    except Exception as exc:  # noqa: BLE001
        if not isinstance(exc, (ConnectionError, BrokenPipeError, asyncio.CancelledError)):
            log(f"client error: {type(exc).__name__}: {exc}")
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:  # noqa: BLE001
            pass


async def main() -> None:
    server = await asyncio.start_server(handle_client, HOST, PORT, reuse_address=True)
    addrs = ", ".join(str(sock.getsockname()) for sock in (server.sockets or []))
    log(f"stratum-ws bridge listening on {addrs}; upstream {UPSTREAM_HOST}:{UPSTREAM_PORT}; public {PUBLIC_ENDPOINT}")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    async with server:
        await stop.wait()
        try:
            server.close_clients()
        except (AttributeError, NotImplementedError):
            pass


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
