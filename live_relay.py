"""
Zero-Vercel-Cost Live Device Preview Relay (`live_relay.py`)
Runs inside the ReLife Discord Bot process on Bot-Hosting.net:
- Starts an aiohttp WebSocket server locally (default port 8765, or auto-picks a free port).
- Starts a free Cloudflare Quick Tunnel (`cloudflared tunnel --url ...`) and auto-registers
  the resulting `wss://*.trycloudflare.com` URL on the ReLife website via `/api/bot-bridge`.
- Strict 1-to-1 room isolation by `room = sha256(licenseKey)`:
  * Every Device socket (`/ws/device?token=...`) and Viewer socket (`/ws/view?token=...`)
    must present a valid HMAC-SHA256 token signed with the shared bridge secret.
  * No public room listing, no cross-key access, no unauthenticated viewing.
- True On-Demand Auto-Sleep:
  * Cloud phone sends 0 image frames when 0 viewers are connected.
  * When a viewer joins `room`, relay tells the device `{"cmd":"start"}`.
  * When the last viewer leaves `room`, relay tells the device `{"cmd":"stop"}`.
"""

import asyncio
import base64
import hashlib
import hmac
import json
import os
import platform
import re
import stat
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set

import aiohttp
from aiohttp import web

MAX_VIEWERS_PER_ROOM = 3
MAX_WEBHOOK_VIEWERS_PER_DEAL = 10
MAX_FRAME_BYTES = 512 * 1024  # 512 KB hard cap per JPEG frame
TRYCLOUDFLARE_RE = re.compile(r"https://[a-z0-9-]+\.trycloudflare\.com", re.IGNORECASE)
DEAL_ID_RE = re.compile(r"^[a-f0-9]{32}$")


def _b64url_decode(data: str) -> bytes:
    pad = "=" * ((4 - len(data) % 4) % 4)
    return base64.urlsafe_b64decode(data + pad)


def verify_live_token(token: str, secret: str, expected_role: str) -> Optional[Dict[str, Any]]:
    """Verify HMAC-SHA256 stateless token `v1.<b64url_payload>.<hex_sig>`."""
    if not token or not secret:
        return None
    parts = token.strip().split(".")
    if len(parts) != 3 or parts[0] != "v1":
        return None
    body_b64, sig_hex = parts[1], parts[2]
    expected_sig = hmac.new(secret.encode("utf-8"), f"v1.{body_b64}".encode("utf-8"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected_sig, sig_hex):
        return None
    try:
        payload = json.loads(_b64url_decode(body_b64).decode("utf-8"))
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    if payload.get("role") != expected_role:
        return None
    room = str(payload.get("room") or "").strip().lower()
    if not re.fullmatch(r"[a-f0-9]{64}", room):
        return None
    exp = float(payload.get("exp") or 0)
    if exp <= time.time():
        return None
    return payload


def verify_deal_webhook_token(token: str, secret: str) -> Optional[Dict[str, Any]]:
    """Verify HMAC-SHA256 stateless token strictly scoped to ONE transaction `dealId`."""
    if not token or not secret:
        return None
    parts = token.strip().split(".")
    if len(parts) != 3 or parts[0] != "v1":
        return None
    body_b64, sig_hex = parts[1], parts[2]
    expected_sig = hmac.new(secret.encode("utf-8"), f"v1.{body_b64}".encode("utf-8"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected_sig, sig_hex):
        return None
    try:
        payload = json.loads(_b64url_decode(body_b64).decode("utf-8"))
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    if payload.get("role") != "deal_webhook":
        return None
    deal_id = str(payload.get("dealId") or "").strip().lower()
    if not DEAL_ID_RE.fullmatch(deal_id):
        return None
    exp = float(payload.get("exp") or 0)
    if exp <= time.time():
        return None
    return {
        "role": "deal_webhook",
        "dealId": deal_id,
        "uid": str(payload.get("uid") or "")[:64],
        "canManage": bool(payload.get("canManage")),
        "dealName": str(payload.get("dealName") or "")[:100],
        "exp": exp,
    }


def _cors_headers() -> Dict[str, str]:
    return {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type, X-Webhook-Token",
        "Cache-Control": "no-store",
    }


@dataclass
class DeviceRoom:
    room_id: str
    device_ws: Optional[web.WebSocketResponse] = None
    device_label: str = ""
    device_connected_at: float = 0.0
    last_clones: List[Dict[str, Any]] = field(default_factory=list)
    viewers: Set[web.WebSocketResponse] = field(default_factory=set)
    focus_pkg: str = ""


class LiveRelayServer:
    def __init__(
        self,
        get_secret: Callable[[], str],
        publish_relay_url: Callable[[str], Awaitable[bool]],
        on_create_deal_webhook: Optional[Callable[[str, str, str], Awaitable[Dict[str, Any]]]] = None,
        on_delete_deal_webhook: Optional[Callable[[str], Awaitable[Dict[str, Any]]]] = None,
        on_get_deal_webhook: Optional[Callable[[str, bool], Awaitable[Dict[str, Any]]]] = None,
    ) -> None:
        self._get_secret = get_secret
        self._publish_relay_url = publish_relay_url
        self._on_create_deal_webhook = on_create_deal_webhook
        self._on_delete_deal_webhook = on_delete_deal_webhook
        self._on_get_deal_webhook = on_get_deal_webhook
        self._rooms: Dict[str, DeviceRoom] = {}
        self._webhook_viewers: Dict[str, Set[web.WebSocketResponse]] = {}
        self._runner: Optional[web.AppRunner] = None
        self._site: Optional[web.TCPSite] = None
        self._port: int = 0
        self._public_url: str = ""
        self._tunnel_task: Optional[asyncio.Task] = None
        self._tunnel_proc: Optional[asyncio.subprocess.Process] = None
        self._started = False

    @property
    def public_url(self) -> str:
        return self._public_url

    def _get_room(self, room_id: str) -> DeviceRoom:
        room = self._rooms.get(room_id)
        if room is None:
            room = DeviceRoom(room_id=room_id)
            self._rooms[room_id] = room
        return room

    def _cleanup_room_if_empty(self, room_id: str) -> None:
        room = self._rooms.get(room_id)
        if room and room.device_ws is None and not room.viewers:
            self._rooms.pop(room_id, None)

    async def _send_device_cmd(self, room: DeviceRoom, payload: Dict[str, Any]) -> None:
        ws = room.device_ws
        if ws is None or ws.closed:
            return
        try:
            await ws.send_json(payload)
        except Exception:
            pass

    async def _broadcast_json(self, room: DeviceRoom, payload: Dict[str, Any]) -> None:
        if not room.viewers:
            return
        dead: List[web.WebSocketResponse] = []
        raw = json.dumps(payload, separators=(",", ":"))
        for vw in list(room.viewers):
            if vw.closed:
                dead.append(vw)
                continue
            try:
                await asyncio.wait_for(vw.send_str(raw), timeout=2.0)
            except Exception:
                dead.append(vw)
        for d in dead:
            room.viewers.discard(d)

    async def _broadcast_frame(self, room: DeviceRoom, data: bytes) -> None:
        if not room.viewers or not data or len(data) > MAX_FRAME_BYTES:
            return
        dead: List[web.WebSocketResponse] = []
        for vw in list(room.viewers):
            if vw.closed:
                dead.append(vw)
                continue
            try:
                await asyncio.wait_for(vw.send_bytes(data), timeout=1.5)
            except Exception:
                dead.append(vw)
        for d in dead:
            room.viewers.discard(d)
        if not room.viewers:
            await self._send_device_cmd(room, {"cmd": "stop"})

    async def handle_health(self, _request: web.Request) -> web.Response:
        # Deliberately exposes zero room/device info.
        return web.json_response({"ok": True, "service": "relife-live-relay"}, headers=_cors_headers())

    async def push_deal_webhook_message(self, deal_id: str, message: Dict[str, Any]) -> None:
        viewers = self._webhook_viewers.get(deal_id)
        if not viewers:
            return
        raw = json.dumps({"type": "message", "dealId": deal_id, "message": message}, separators=(",", ":"))
        dead: List[web.WebSocketResponse] = []
        for vw in list(viewers):
            if vw.closed:
                dead.append(vw)
                continue
            try:
                await asyncio.wait_for(vw.send_str(raw), timeout=2.0)
            except Exception:
                dead.append(vw)
        for d in dead:
            viewers.discard(d)
        if not viewers:
            self._webhook_viewers.pop(deal_id, None)

    async def push_deal_webhook_status(self, deal_id: str, payload: Dict[str, Any]) -> None:
        viewers = self._webhook_viewers.get(deal_id)
        if not viewers:
            return
        raw = json.dumps({"dealId": deal_id, **payload}, separators=(",", ":"))
        dead: List[web.WebSocketResponse] = []
        for vw in list(viewers):
            if vw.closed:
                dead.append(vw)
                continue
            try:
                await asyncio.wait_for(vw.send_str(raw), timeout=2.0)
            except Exception:
                dead.append(vw)
        for d in dead:
            viewers.discard(d)
        if not viewers:
            self._webhook_viewers.pop(deal_id, None)

    async def handle_webhook_options(self, _request: web.Request) -> web.Response:
        return web.Response(status=204, headers=_cors_headers())

    def _extract_webhook_claims(self, request: web.Request) -> Optional[Dict[str, Any]]:
        token = (
            request.headers.get("X-Webhook-Token", "")
            or request.query.get("token", "")
        ).strip()
        return verify_deal_webhook_token(token, self._get_secret())

    async def handle_webhook_info(self, request: web.Request) -> web.Response:
        claims = self._extract_webhook_claims(request)
        if not claims:
            return web.json_response({"ok": False, "error": "Unauthorized webhook token."}, status=401, headers=_cors_headers())
        if self._on_get_deal_webhook is None:
            return web.json_response({"ok": False, "error": "Webhook service unavailable."}, status=503, headers=_cors_headers())
        data = await self._on_get_deal_webhook(claims["dealId"], claims["canManage"])
        return web.json_response(data, headers=_cors_headers())

    async def handle_webhook_create(self, request: web.Request) -> web.Response:
        claims = self._extract_webhook_claims(request)
        if not claims or not claims.get("canManage"):
            return web.json_response({"ok": False, "error": "Only Staff/Midman can create a deal webhook."}, status=403, headers=_cors_headers())
        if self._on_create_deal_webhook is None:
            return web.json_response({"ok": False, "error": "Webhook service unavailable."}, status=503, headers=_cors_headers())
        data = await self._on_create_deal_webhook(claims["dealId"], claims.get("dealName", ""), claims.get("uid", ""))
        status = 200 if data.get("ok") else int(data.get("status") or 500)
        return web.json_response(data, status=status, headers=_cors_headers())

    async def handle_webhook_delete(self, request: web.Request) -> web.Response:
        claims = self._extract_webhook_claims(request)
        if not claims or not claims.get("canManage"):
            return web.json_response({"ok": False, "error": "Only Staff/Midman can close a deal webhook."}, status=403, headers=_cors_headers())
        if self._on_delete_deal_webhook is None:
            return web.json_response({"ok": False, "error": "Webhook service unavailable."}, status=503, headers=_cors_headers())
        data = await self._on_delete_deal_webhook(claims["dealId"])
        return web.json_response(data, headers=_cors_headers())

    async def handle_webhook_ws(self, request: web.Request) -> web.WebSocketResponse:
        claims = self._extract_webhook_claims(request)
        if not claims:
            ws_reject = web.WebSocketResponse()
            await ws_reject.prepare(request)
            await ws_reject.close(code=4001, message=b"Unauthorized webhook token")
            return ws_reject

        deal_id = claims["dealId"]
        can_manage = bool(claims.get("canManage"))
        exp_ts = float(claims.get("exp") or 0)

        ws = web.WebSocketResponse(heartbeat=25.0, max_msg_size=16 * 1024)
        await ws.prepare(request)

        viewers = self._webhook_viewers.setdefault(deal_id, set())
        while len(viewers) >= MAX_WEBHOOK_VIEWERS_PER_DEAL:
            oldest = next(iter(viewers))
            viewers.discard(oldest)
            try:
                await oldest.close(code=4003, message=b"Replaced by newer session")
            except Exception:
                pass
        viewers.add(ws)

        try:
            init_data = (
                await self._on_get_deal_webhook(deal_id, can_manage)
                if self._on_get_deal_webhook is not None
                else {"ok": True, "exists": False, "messages": []}
            )
            await ws.send_json({"type": "init", **init_data})
            async for msg in ws:
                if time.time() >= exp_ts:
                    await ws.close(code=4004, message=b"Webhook session expired")
                    break
                if msg.type == aiohttp.WSMsgType.TEXT:
                    try:
                        data = json.loads(msg.data)
                    except Exception:
                        continue
                    if isinstance(data, dict) and data.get("cmd") == "ping":
                        await ws.send_json({"type": "pong"})
                elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE):
                    break
        finally:
            viewers.discard(ws)
            if not viewers:
                self._webhook_viewers.pop(deal_id, None)
        return ws

    async def handle_device_ws(self, request: web.Request) -> web.WebSocketResponse:
        secret = self._get_secret()
        token = request.query.get("token", "") or request.headers.get("X-Live-Token", "")
        claims = verify_live_token(token, secret, "device")
        if not claims:
            ws_reject = web.WebSocketResponse()
            await ws_reject.prepare(request)
            await ws_reject.close(code=4001, message=b"Unauthorized device token")
            return ws_reject

        room_id = claims["room"]
        ws = web.WebSocketResponse(heartbeat=25.0, max_msg_size=MAX_FRAME_BYTES + 4096)
        await ws.prepare(request)

        room = self._get_room(room_id)
        old_ws = room.device_ws
        room.device_ws = ws
        room.device_label = str(claims.get("label") or room.device_label or "Cloud Phone")[:80]
        room.device_connected_at = time.time()

        if old_ws is not None and not old_ws.closed and old_ws is not ws:
            try:
                await old_ws.close(code=4002, message=b"Replaced by newer device session")
            except Exception:
                pass

        # Notify any waiting viewers in THIS dedicated room only
        await self._broadcast_json(
            room,
            {
                "type": "status",
                "online": True,
                "deviceLabel": room.device_label,
                "clones": room.last_clones,
            },
        )
        # Immediately start or keep sleeping depending on active viewers
        if room.viewers:
            await self._send_device_cmd(
                room,
                {"cmd": "start", "focusPkg": room.focus_pkg, "viewers": len(room.viewers)},
            )
        else:
            await self._send_device_cmd(room, {"cmd": "stop"})

        try:
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.BINARY:
                    if room.viewers:
                        await self._broadcast_frame(room, msg.data)
                elif msg.type == aiohttp.WSMsgType.TEXT:
                    try:
                        data = json.loads(msg.data)
                    except Exception:
                        continue
                    if not isinstance(data, dict):
                        continue
                    mtype = data.get("type")
                    if mtype == "clones":
                        clones = data.get("clones")
                        if isinstance(clones, list):
                            room.last_clones = clones[:12]
                        if data.get("deviceLabel"):
                            room.device_label = str(data.get("deviceLabel"))[:80]
                        await self._broadcast_json(
                            room,
                            {
                                "type": "clones",
                                "online": True,
                                "deviceLabel": room.device_label,
                                "clones": room.last_clones,
                            },
                        )
                    elif mtype == "ping":
                        await ws.send_json({"type": "pong", "viewers": len(room.viewers)})
                elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE):
                    break
        finally:
            if room.device_ws is ws:
                room.device_ws = None
                await self._broadcast_json(
                    room,
                    {"type": "status", "online": False, "deviceLabel": room.device_label, "clones": []},
                )
            self._cleanup_room_if_empty(room_id)
        return ws

    async def handle_viewer_ws(self, request: web.Request) -> web.WebSocketResponse:
        secret = self._get_secret()
        token = request.query.get("token", "")
        claims = verify_live_token(token, secret, "viewer")
        if not claims:
            ws_reject = web.WebSocketResponse()
            await ws_reject.prepare(request)
            await ws_reject.close(code=4001, message=b"Unauthorized or expired viewer token")
            return ws_reject

        room_id = claims["room"]
        exp_ts = float(claims.get("exp") or 0)
        room = self._get_room(room_id)

        ws = web.WebSocketResponse(heartbeat=25.0, max_msg_size=16 * 1024)
        await ws.prepare(request)

        # Enforce max concurrent viewers per dedicated key
        while len(room.viewers) >= MAX_VIEWERS_PER_ROOM:
            oldest = next(iter(room.viewers))
            room.viewers.discard(oldest)
            try:
                await oldest.close(code=4003, message=b"Session replaced by newer viewer")
            except Exception:
                pass

        was_empty = len(room.viewers) == 0
        room.viewers.add(ws)

        try:
            await ws.send_json(
                {
                    "type": "status",
                    "online": room.device_ws is not None and not room.device_ws.closed,
                    "deviceLabel": room.device_label,
                    "clones": room.last_clones,
                }
            )
            if was_empty and room.device_ws is not None and not room.device_ws.closed:
                await self._send_device_cmd(
                    room,
                    {"cmd": "start", "focusPkg": room.focus_pkg, "viewers": len(room.viewers)},
                )

            async for msg in ws:
                if time.time() >= exp_ts:
                    await ws.close(code=4004, message=b"Viewer session expired")
                    break
                if msg.type == aiohttp.WSMsgType.TEXT:
                    try:
                        data = json.loads(msg.data)
                    except Exception:
                        continue
                    if not isinstance(data, dict):
                        continue
                    cmd = data.get("cmd")
                    if cmd == "focus":
                        pkg = str(data.get("pkg") or "").strip()[:80]
                        room.focus_pkg = pkg
                        await self._send_device_cmd(
                            room,
                            {"cmd": "focus", "focusPkg": pkg, "viewers": len(room.viewers)},
                        )
                    elif cmd == "ping":
                        await ws.send_json(
                            {
                                "type": "pong",
                                "online": room.device_ws is not None and not room.device_ws.closed,
                            }
                        )
                elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE):
                    break
        finally:
            room.viewers.discard(ws)
            if not room.viewers:
                room.focus_pkg = ""
                await self._send_device_cmd(room, {"cmd": "stop"})
            self._cleanup_room_if_empty(room_id)
        return ws

    async def start(self) -> None:
        if self._started:
            return
        self._started = True

        app = web.Application()
        app.router.add_get("/health", self.handle_health)
        app.router.add_get("/ws/device", self.handle_device_ws)
        app.router.add_get("/ws/view", self.handle_viewer_ws)
        app.router.add_get("/ws/webhook", self.handle_webhook_ws)
        app.router.add_route("OPTIONS", "/webhook/{tail:.*}", self.handle_webhook_options)
        app.router.add_get("/webhook/info", self.handle_webhook_info)
        app.router.add_post("/webhook/create", self.handle_webhook_create)
        app.router.add_post("/webhook/delete", self.handle_webhook_delete)

        self._runner = web.AppRunner(app)
        await self._runner.setup()

        preferred_port = int(os.getenv("LIVE_RELAY_PORT") or "8765")
        bind_host = os.getenv("LIVE_RELAY_HOST") or "127.0.0.1"
        try:
            self._site = web.TCPSite(self._runner, bind_host, preferred_port)
            await self._site.start()
            self._port = preferred_port
        except OSError:
            # Fallback to any free ephemeral port
            self._site = web.TCPSite(self._runner, bind_host, 0)
            await self._site.start()
            sockets = self._site._server.sockets if self._site._server else []
            self._port = sockets[0].getsockname()[1] if sockets else preferred_port

        print(f"📡 [live_relay] Local WebSocket relay listening on {bind_host}:{self._port}")

        override_url = (os.getenv("LIVE_RELAY_PUBLIC_URL") or "").strip().rstrip("/")
        if override_url:
            wss_url = re.sub(r"^https://", "wss://", override_url, flags=re.IGNORECASE)
            self._public_url = wss_url
            await self._publish_relay_url(wss_url)
            print(f"📡 [live_relay] Using configured public URL: {wss_url}")
        else:
            self._tunnel_task = asyncio.create_task(self._run_cloudflared_loop())

    async def _ensure_cloudflared_binary(self) -> Optional[str]:
        import shutil

        found = shutil.which("cloudflared")
        if found:
            return found

        bin_dir = os.path.join(os.getcwd(), ".bin")
        os.makedirs(bin_dir, exist_ok=True)
        sys_name = platform.system().lower()
        arch = platform.machine().lower()

        if sys_name == "windows":
            out_path = os.path.join(bin_dir, "cloudflared.exe")
            dl_url = "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-windows-amd64.exe"
        elif sys_name == "linux":
            out_path = os.path.join(bin_dir, "cloudflared")
            if "aarch64" in arch or "arm64" in arch:
                dl_url = "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-arm64"
            else:
                dl_url = "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64"
        else:
            return None

        if os.path.exists(out_path) and os.path.getsize(out_path) > 1_000_000:
            return out_path

        print(f"📡 [live_relay] Downloading cloudflared binary for {sys_name}/{arch}...")
        try:
            timeout = aiohttp.ClientTimeout(total=120)
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.get(dl_url) as resp:
                    if resp.status != 200:
                        print(f"[live_relay] Failed to download cloudflared (HTTP {resp.status})")
                        return None
                    tmp_path = out_path + ".tmp"
                    with open(tmp_path, "wb") as f:
                        async for chunk in resp.content.iter_chunked(65536):
                            f.write(chunk)
                    os.replace(tmp_path, out_path)
            if sys_name != "windows":
                os.chmod(out_path, os.stat(out_path).st_mode | stat.S_IEXEC)
            print(f"📡 [live_relay] cloudflared ready at {out_path}")
            return out_path
        except Exception as e:
            print(f"[live_relay] cloudflared download error: {e}")
            return None

    async def _run_cloudflared_loop(self) -> None:
        while True:
            try:
                binary = await self._ensure_cloudflared_binary()
                if not binary:
                    print("[live_relay] cloudflared unavailable; retrying in 120s.")
                    await asyncio.sleep(120)
                    continue

                cmd = [
                    binary,
                    "tunnel",
                    "--no-autoupdate",
                    "--url",
                    f"http://127.0.0.1:{self._port}",
                ]
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.STDOUT,
                )
                self._tunnel_proc = proc
                published = False

                assert proc.stdout is not None
                while True:
                    line_bytes = await proc.stdout.readline()
                    if not line_bytes:
                        break
                    line = line_bytes.decode("utf-8", errors="ignore").strip()
                    m = TRYCLOUDFLARE_RE.search(line)
                    if m and not published:
                        https_url = m.group(0).rstrip("/")
                        wss_url = "wss://" + https_url[len("https://"):]
                        self._public_url = wss_url
                        published = True
                        ok = await self._publish_relay_url(wss_url)
                        print(f"📡 [live_relay] Cloudflare tunnel live -> {wss_url} (synced={ok})")

                code = await proc.wait()
                print(f"[live_relay] cloudflared exited (code={code}); restarting in 10s...")
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"[live_relay] tunnel error: {e}; retrying in 20s...")
            await asyncio.sleep(15)
