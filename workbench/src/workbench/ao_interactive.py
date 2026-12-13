"""Authentik OIDC login (PKCE & Device Flow), credential store, and stdio-to-WebSocket ACP shim for ``ao``."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import secrets
import ssl
import struct
import time
from collections.abc import Awaitable, Callable, Mapping
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Protocol, TextIO
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx

from .oidc import OIDCClient, OIDCError, pkce_pair

_WS_MAGIC_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def default_credentials_path(env: Mapping[str, str] | None = None) -> Path:
    active = os.environ if env is None else env
    override = (active.get("AO_CREDENTIALS_FILE") or "").strip()
    if override:
        return Path(override).expanduser()
    xdg = (active.get("XDG_CONFIG_HOME") or "").strip()
    base = Path(xdg).expanduser() if xdg else Path.home() / ".config"
    return base / "ao" / "credentials.json"


def save_credentials(path: Path, data: Mapping[str, Any]) -> None:
    """Persist OIDC tokens with owner-only 0600 permissions under the ``ao`` config dir."""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        path.parent.chmod(0o700)
    except OSError:
        pass
    tmp = path.with_suffix(".tmp")
    raw = json.dumps(dict(data), indent=2, sort_keys=True) + "\n"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, raw.encode("utf-8"))
    finally:
        os.close(fd)
    os.replace(tmp, path)
    try:
        path.chmod(0o600)
    except OSError:
        pass


def load_credentials(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        parsed = json.loads(path.read_text(encoding="utf-8"))
        return parsed if isinstance(parsed, dict) else {}
    except (OSError, ValueError):
        return {}


def load_stored_token(
    env: Mapping[str, str],
    *,
    credentials_file: str | None = None,
    now: float | None = None,
) -> str:
    """Return a non-expired OIDC bearer token from ``ao`` credentials storage, if present."""
    path = Path(credentials_file).expanduser() if credentials_file else default_credentials_path(env)
    creds = load_credentials(path)
    if not creds:
        return ""
    exp = float(creds.get("expires_at") or 0.0)
    check = time.time() if now is None else float(now)
    if exp > 0 and exp <= check:
        return ""
    return str(creds.get("id_token") or creds.get("access_token") or "").strip()


async def run_oidc_pkce_login(
    *,
    issuer: str,
    client_id: str,
    client_secret: str = "",
    scopes: str = "openid profile email groups",
    redirect_uri: str = "",
    credentials_path: Path,
    transport: httpx.AsyncBaseTransport | None = None,
    authorize_callback: Callable[[str], Awaitable[tuple[str, str]]] | None = None,
    manual_code: str = "",
    manual_state: str = "",
    stdout: TextIO,
    stderr: TextIO,
    now: Callable[[], float] = time.time,
) -> dict[str, Any]:
    """Authenticate an operator via Authentik OIDC Authorization Code + PKCE."""
    state = secrets.token_urlsafe(24)
    nonce = secrets.token_urlsafe(24)
    verifier, challenge = pkce_pair()

    server: HTTPServer | None = None
    received: dict[str, str] = {}

    if not redirect_uri and authorize_callback is None and not manual_code:
        class _CallbackHandler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                q = parse_qs(urlsplit(self.path).query)
                received["code"] = (q.get("code") or [""])[0]
                received["state"] = (q.get("state") or [""])[0]
                received["error"] = (q.get("error") or [""])[0]
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.end_headers()
                self.wfile.write(b"ao login complete. You may close this window.\n")

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

        server = HTTPServer(("127.0.0.1", 0), _CallbackHandler)
        port = server.server_address[1]
        redirect_uri = f"http://127.0.0.1:{port}/callback"
    elif not redirect_uri:
        redirect_uri = "http://127.0.0.1:8799/callback"

    oidc = OIDCClient(
        issuer,
        client_id,
        client_secret,
        redirect_uri,
        transport=transport,
        now=now,
        scopes=scopes,
    )
    try:
        auth_url = await oidc.authorize_url(state, nonce, challenge)
        print(f"Open this URL to sign in with Authentik:\n  {auth_url}", file=stderr)

        if authorize_callback is not None:
            code, got_state = await authorize_callback(auth_url)
        elif manual_code:
            code = manual_code.strip()
            got_state = manual_state.strip() or state
        else:
            assert server is not None
            server.timeout = 180.0
            await asyncio.to_thread(server.handle_request)
            if received.get("error"):
                raise OIDCError(f"identity provider refused login: {received['error']}")
            code = received.get("code", "")
            got_state = received.get("state", "")
    finally:
        if server is not None:
            server.server_close()

    if not code or not secrets.compare_digest(got_state, state):
        await oidc.aclose()
        raise OIDCError("OIDC PKCE state mismatch or missing authorization code")

    try:
        doc = await oidc.discovery()
        form = {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect_uri,
            "client_id": client_id,
            "code_verifier": verifier,
        }
        if client_secret:
            form["client_secret"] = client_secret
        r = await oidc._http.post(doc["token_endpoint"], data=form, headers={"Accept": "application/json"})
        if r.status_code != 200:
            raise OIDCError(f"token exchange failed ({r.status_code})")
        tok_body = r.json()
        id_token = str(tok_body.get("id_token") or "")
        access_token = str(tok_body.get("access_token") or "")
        if not id_token and not access_token:
            raise OIDCError("identity provider returned neither id_token nor access_token")
        claims: dict[str, Any] = {}
        if id_token:
            claims = await oidc.validate(id_token, nonce)
        expires_in = int(tok_body.get("expires_in") or 3600)
        expires_at = float(claims.get("exp") or (now() + expires_in))
        record = {
            "flow": "pkce",
            "issuer": issuer.rstrip("/"),
            "client_id": client_id,
            "id_token": id_token,
            "access_token": access_token,
            "refresh_token": str(tok_body.get("refresh_token") or ""),
            "token_type": str(tok_body.get("token_type") or "Bearer"),
            "sub": str(claims.get("sub") or ""),
            "username": str(claims.get("preferred_username") or claims.get("sub") or ""),
            "email": str(claims.get("email") or ""),
            "groups": list(claims.get("groups") or []) if isinstance(claims.get("groups"), list) else [],
            "expires_at": expires_at,
            "saved_at": now(),
        }
        save_credentials(credentials_path, record)
        return record
    finally:
        await oidc.aclose()


async def run_oidc_device_login(
    *,
    issuer: str,
    client_id: str,
    client_secret: str = "",
    scopes: str = "openid profile email groups",
    credentials_path: Path,
    transport: httpx.AsyncBaseTransport | None = None,
    poll_sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    stdout: TextIO,
    stderr: TextIO,
    now: Callable[[], float] = time.time,
) -> dict[str, Any]:
    """Authenticate an operator via Authentik OIDC Device Authorization Flow (RFC 8628)."""
    oidc = OIDCClient(
        issuer,
        client_id,
        client_secret,
        "",
        transport=transport,
        now=now,
        scopes=scopes,
    )
    try:
        dev = await oidc.start_device_authorization(scope=scopes)
        device_code = str(dev["device_code"])
        user_code = str(dev.get("user_code") or "")
        verify_uri = str(dev.get("verification_uri_complete") or dev.get("verification_uri") or "")
        interval = max(0.01, float(dev.get("interval") or 5))
        expires_in = max(1.0, float(dev.get("expires_in") or 600))
        deadline = now() + expires_in

        print(f"Authorize this device at: {verify_uri}", file=stderr)
        if user_code:
            print(f"Enter user code:          {user_code}", file=stderr)

        tok_body: dict[str, Any] = {}
        while True:
            status, body = await oidc.poll_device_token(device_code)
            if status == "ok":
                tok_body = body
                break
            if status == "slow_down":
                interval += 5.0
            if now() >= deadline:
                raise OIDCError("device authorization code expired before approval")
            await poll_sleep(interval)

        id_token = str(tok_body.get("id_token") or "")
        access_token = str(tok_body.get("access_token") or "")
        if not id_token and not access_token:
            raise OIDCError("device token response contained no token")
        claims: dict[str, Any] = {}
        if id_token:
            claims = await oidc.validate_bearer_token(id_token)
        tok_expires_in = int(tok_body.get("expires_in") or 3600)
        expires_at = float(claims.get("exp") or (now() + tok_expires_in))
        record = {
            "flow": "device",
            "issuer": issuer.rstrip("/"),
            "client_id": client_id,
            "id_token": id_token,
            "access_token": access_token,
            "refresh_token": str(tok_body.get("refresh_token") or ""),
            "token_type": str(tok_body.get("token_type") or "Bearer"),
            "sub": str(claims.get("sub") or ""),
            "username": str(claims.get("preferred_username") or claims.get("sub") or ""),
            "email": str(claims.get("email") or ""),
            "groups": list(claims.get("groups") or []) if isinstance(claims.get("groups"), list) else [],
            "expires_at": expires_at,
            "saved_at": now(),
        }
        save_credentials(credentials_path, record)
        return record
    finally:
        await oidc.aclose()


# ---------------------------------------------------------------------------
# Pure-Python RFC 6455 asyncio WebSocket client + stdio-to-WS ACP shim
# ---------------------------------------------------------------------------


class AsyncWSConnection(Protocol):
    async def send_text(self, text: str) -> None: ...

    async def recv_text(self) -> str | None: ...

    async def close(self) -> None: ...


class WebSocketClientError(Exception):
    """Handshake or framing error from the RFC 6455 WebSocket client."""


class SimpleWebSocketClient:
    """Minimal RFC 6455 client over ``asyncio.open_connection`` with TLS support."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self._closed = False
        self._write_lock = asyncio.Lock()

    @classmethod
    async def connect(
        cls,
        ws_url: str,
        *,
        headers: Mapping[str, str] | None = None,
        timeout: float = 15.0,
    ) -> "SimpleWebSocketClient":
        parts = urlsplit(ws_url)
        if parts.scheme not in ("ws", "wss"):
            raise WebSocketClientError(f"expected ws:// or wss:// URL, got {ws_url!r}")
        host = parts.hostname
        if not host:
            raise WebSocketClientError(f"missing host in {ws_url!r}")
        use_tls = parts.scheme == "wss"
        port = parts.port or (443 if use_tls else 80)
        path = parts.path or "/"
        if parts.query:
            path = f"{path}?{parts.query}"

        ssl_ctx = ssl.create_default_context() if use_tls else None
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ssl_ctx, server_hostname=host if use_tls else None),
            timeout=timeout,
        )

        key_raw = secrets.token_bytes(16)
        sec_key = base64.b64encode(key_raw).decode("ascii")
        expected_accept = base64.b64encode(hashlib.sha1((sec_key + _WS_MAGIC_GUID).encode("ascii")).digest()).decode("ascii")

        host_hdr = f"{host}:{port}" if parts.port else host
        req_lines = [
            f"GET {path} HTTP/1.1",
            f"Host: {host_hdr}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {sec_key}",
            "Sec-WebSocket-Version: 13",
        ]
        for k, v in (headers or {}).items():
            req_lines.append(f"{k}: {v}")
        req_lines.append("")
        req_lines.append("")

        writer.write("\r\n".join(req_lines).encode("utf-8"))
        await asyncio.wait_for(writer.drain(), timeout=timeout)

        status_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
        if not status_line.startswith(b"HTTP/1.1 101"):
            writer.close()
            await writer.wait_closed()
            raise WebSocketClientError(f"WebSocket upgrade rejected: {status_line.decode('utf-8', 'replace').strip()}")

        resp_headers: dict[str, str] = {}
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=timeout)
            if line in (b"\r\n", b"\n", b""):
                break
            decoded = line.decode("utf-8", "replace").strip()
            name, sep, val = decoded.partition(":")
            if sep:
                resp_headers[name.strip().lower()] = val.strip()

        if resp_headers.get("sec-websocket-accept") != expected_accept:
            writer.close()
            await writer.wait_closed()
            raise WebSocketClientError("invalid Sec-WebSocket-Accept header")

        return cls(reader, writer)

    async def _send_frame(self, opcode: int, payload: bytes) -> None:
        async with self._write_lock:
            if self._closed:
                return
            mask_key = secrets.token_bytes(4)
            length = len(payload)
            header = bytearray([0x80 | (opcode & 0x0F)])
            if length < 126:
                header.append(0x80 | length)
            elif length < 65536:
                header.append(0x80 | 126)
                header.extend(struct.pack("!H", length))
            else:
                header.append(0x80 | 127)
                header.extend(struct.pack("!Q", length))
            header.extend(mask_key)
            masked = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
            self._writer.write(bytes(header) + masked)
            await self._writer.drain()

    async def send_text(self, text: str) -> None:
        await self._send_frame(0x1, text.encode("utf-8"))

    async def recv_text(self) -> str | None:
        fragments: list[bytes] = []
        while True:
            try:
                head = await self._reader.readexactly(2)
            except (asyncio.IncompleteReadError, ConnectionError):
                return None
            fin = bool(head[0] & 0x80)
            opcode = head[0] & 0x0F
            masked = bool(head[1] & 0x80)
            length = head[1] & 0x7F
            if length == 126:
                length = struct.unpack("!H", await self._reader.readexactly(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", await self._reader.readexactly(8))[0]
            mask_key = await self._reader.readexactly(4) if masked else b""
            data = await self._reader.readexactly(length) if length else b""
            if masked:
                data = bytes(b ^ mask_key[i % 4] for i, b in enumerate(data))

            if opcode == 0x8:  # close
                await self.close()
                return None
            if opcode == 0x9:  # ping -> pong
                await self._send_frame(0xA, data)
                continue
            if opcode == 0xA:  # pong
                continue
            if opcode in (0x1, 0x0):  # text or continuation
                fragments.append(data)
                if fin:
                    return b"".join(fragments).decode("utf-8", "replace")
            elif opcode == 0x2:  # binary -> decode utf-8
                fragments.append(data)
                if fin:
                    return b"".join(fragments).decode("utf-8", "replace")

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._writer.close()
            await self._writer.wait_closed()
        except OSError:
            pass


def derive_acp_ws_url(raw_url: str) -> str:
    """Convert an HTTP(S) control-plane base URL or direct WS(S) URL into the ``/api/v1/acp`` WebSocket URL."""
    cleaned = raw_url.strip().rstrip("/")
    if cleaned.startswith("http://"):
        cleaned = "ws://" + cleaned[len("http://") :]
    elif cleaned.startswith("https://"):
        cleaned = "wss://" + cleaned[len("https://") :]
    if not cleaned.startswith(("ws://", "wss://")):
        raise ValueError(f"invalid ACP URL {raw_url!r}: expected ws://, wss://, http://, or https://")
    parts = urlsplit(cleaned)
    if parts.path in ("", "/"):
        return cleaned + "/api/v1/acp"
    return cleaned


async def run_acp_proxy(
    ws_url: str,
    *,
    headers: Mapping[str, str],
    stdin: TextIO,
    stdout: TextIO,
    ws_factory: Callable[[str, Mapping[str, str]], Awaitable[AsyncWSConnection]] | None = None,
    drain_timeout: float = 2.0,
) -> int:
    """Bidirectional line-delimited JSON-RPC stdio-to-WebSocket ACP proxy shim."""
    if ws_factory is not None:
        ws = await ws_factory(ws_url, headers)
    else:
        ws = await SimpleWebSocketClient.connect(ws_url, headers=headers)

    stdin_eof = asyncio.Event()
    ws_closed = asyncio.Event()
    all_drained = asyncio.Event()
    pending_ids: set[str] = set()

    def _id_key(val: Any) -> str:
        return json.dumps(val, sort_keys=True, separators=(",", ":"))

    async def pump_stdin() -> None:
        try:
            while not ws_closed.is_set():
                line = await asyncio.to_thread(stdin.readline)
                if not line:
                    break
                text = line.strip()
                if not text:
                    continue
                try:
                    parsed = json.loads(text)
                    if isinstance(parsed, dict) and "id" in parsed and parsed["id"] is not None and "method" in parsed:
                        pending_ids.add(_id_key(parsed["id"]))
                except ValueError:
                    pass
                await ws.send_text(text)
        finally:
            stdin_eof.set()
            if not pending_ids:
                all_drained.set()

    async def pump_ws() -> None:
        try:
            while not ws_closed.is_set():
                msg = await ws.recv_text()
                if msg is None:
                    break
                cleaned = msg.rstrip("\r\n")
                print(cleaned, file=stdout, flush=True)
                try:
                    parsed = json.loads(cleaned)
                    if isinstance(parsed, dict) and "id" in parsed and parsed["id"] is not None and (
                        "result" in parsed or "error" in parsed
                    ):
                        pending_ids.discard(_id_key(parsed["id"]))
                except ValueError:
                    pass
                if stdin_eof.is_set() and not pending_ids:
                    all_drained.set()
                    break
        finally:
            ws_closed.set()
            all_drained.set()

    t_in = asyncio.create_task(pump_stdin())
    t_ws = asyncio.create_task(pump_ws())
    try:
        await asyncio.wait({t_in, t_ws}, return_when=asyncio.FIRST_COMPLETED)
        if t_in.done() and not t_ws.done():
            try:
                await asyncio.wait_for(all_drained.wait(), timeout=drain_timeout)
            except asyncio.TimeoutError:
                pass
    finally:
        ws_closed.set()
        for task in (t_in, t_ws):
            if not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        await ws.close()
    return 0
