import asyncio
import base64
import hashlib
import io
import json
import os
import re
import socket
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
from aiohttp import web
import discord
from discord import app_commands

BRIDGE_CONFIG_PATH = os.environ.get("PILOT_BRIDGE_CONFIG", "bridge_config.json")
DEFAULT_HUB_SECRET = os.environ.get("PILOT_HUB_SECRET", "pilot-hub-2026")
SERVER_PORT = int(os.environ.get("SERVER_PORT", os.environ.get("PORT", "25086")))

_bot: Optional[discord.Client] = None
_runner: Optional[web.AppRunner] = None
_start_lock = asyncio.Lock()
_delta_send_lock = asyncio.Lock()
_alert_send_lock = asyncio.Lock()
_alert_recent_ts: List[float] = []
_alert_dedupe: Dict[str, float] = {}
_delta_dedupe: Dict[str, float] = {}
_delta_submitting: Dict[str, float] = {}

FAMOUS_GAMES: List[tuple[str, str]] = [
    ("Anime Adventures", "8304191830"),
    ("Anime Pixel Legends", "127888232241302"),
    ("Anime Crusaders", "107573139811370"),
    ("Anime Vanguards", "16146832113"),
    ("Anime Defenders", "17017769292"),
    ("Anime Last Stand", "12886143095"),
    ("Arise Crossover", "87039211657390"),
    ("Blox Fruits", "2753915549"),
    ("Fisch", "16732694052"),
    ("Grow a Garden", "126884695634066"),
    ("Steal a Brainrot", "109983668079237"),
    ("Pet Simulator 99", "8737899170"),
    ("Bubble Gum Simulator INFINITY", "85896571713843"),
    ("Jujutsu Infinite", "10450270085"),
    ("Dead Rails", "116495829188952"),
    ("Blue Lock: Rivals", "18668065416"),
    ("99 Nights in the Forest", "79546208627805"),
    ("Sol's RNG", "15532962292"),
    ("Bee Swarm Simulator", "1537690962"),
    ("Auto (Last Place ID)", ""),
]

FAMOUS_GAME_BY_ID: Dict[str, str] = {pid: name for name, pid in FAMOUS_GAMES if pid}


def _resolve_game_input(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return ""
    if s.lower() in ("clear", "none", "default", "auto"):
        return s.lower()
    if s.startswith("http://") or s.startswith("https://") or s.isdigit():
        return s
    sl = s.lower()
    for name, pid in FAMOUS_GAMES:
        if pid and name.lower() == sl:
            return pid
    for name, pid in FAMOUS_GAMES:
        if pid and (sl in name.lower() or name.lower() in sl):
            return pid
    return s

# Connected devices: device_name -> DeviceSession
_devices: Dict[str, "DeviceSession"] = {}
# Pending RPC calls: req_id -> asyncio.Future
_pending: Dict[str, asyncio.Future] = {}
# Dedupe noisy connect/disconnect logs per device (seconds)
_last_conn_log: Dict[str, float] = {}
_last_disc_log: Dict[str, float] = {}
DEFAULT_DELTA_PING_ROLE = "1381256734403854436"

# Config state persisted in bridge_config.json
_config: Dict[str, Any] = {
    "channel_id": 0,
    "webhook_url": "",
    "delta_channel_id": 0,
    "delta_webhook_url": "",
    "delta_ping_role_id": DEFAULT_DELTA_PING_ROLE,
    "auto_ss_5m": False,
    "allowed_role_ids": [],
    "hub_secret": DEFAULT_HUB_SECRET,
}


class DeviceSession:
    def __init__(self, name: str, ws: web.WebSocketResponse, device_id: str = "") -> None:
        self.name = name
        self.ws = ws
        self.device_id = device_id
        self.connected_at = time.time()
        self.last_seen = time.time()
        self.version = ""
        self.place_id = ""
        self.rejoin_enabled = False
        self.rejoin_running = False
        self.rejoin_paused = False
        self.auto_ss = False
        self.ss_channel = ""
        self.webhook_url = ""
        self.allowed_roles: List[str] = []
        self.slots: List[Dict[str, Any]] = []
        self.replaced: bool = False


def _load_config() -> None:
    global _config
    try:
        if os.path.exists(BRIDGE_CONFIG_PATH):
            with open(BRIDGE_CONFIG_PATH, "r", encoding="utf-8") as f:
                raw = json.load(f)
            if isinstance(raw, dict):
                _config["channel_id"] = int(raw.get("channel_id") or 0)
                _config["webhook_url"] = str(raw.get("webhook_url") or "")
                _config["delta_channel_id"] = int(raw.get("delta_channel_id") or 0)
                _config["delta_webhook_url"] = str(raw.get("delta_webhook_url") or "")
                ping_role = str(raw.get("delta_ping_role_id") or "").strip()
                _config["delta_ping_role_id"] = ping_role if ping_role else DEFAULT_DELTA_PING_ROLE
                _config["auto_ss_5m"] = bool(raw.get("auto_ss_5m", False))
                roles = raw.get("allowed_role_ids") or []
                _config["allowed_role_ids"] = [str(r).strip() for r in roles if str(r).strip()]
                sec = str(raw.get("hub_secret") or "").strip()
                if sec:
                    _config["hub_secret"] = sec
    except Exception as e:
        print(f"[PILOT_BRIDGE] Config load error: {e}")


def _save_config() -> None:
    try:
        with open(BRIDGE_CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(_config, f, indent=2)
    except Exception as e:
        print(f"[PILOT_BRIDGE] Config save error: {e}")


STALE_DEVICE_SECS = 75.0


def _is_session_alive(sess: DeviceSession, now: Optional[float] = None) -> bool:
    if sess.ws.closed:
        return False
    ts = now if now is not None else time.time()
    return (ts - sess.last_seen) < STALE_DEVICE_SECS


def _prune_stale_devices() -> None:
    now = time.time()
    for name, sess in list(_devices.items()):
        if not _is_session_alive(sess, now):
            _devices.pop(name, None)
            if not sess.ws.closed:
                asyncio.create_task(sess.ws.close(code=4002, message=b"Stale heartbeat"))


def _device_names() -> List[str]:
    now = time.time()
    return sorted(
        name for name, sess in _devices.items()
        if _is_session_alive(sess, now)
    )


def _find_device(query: str) -> Optional[DeviceSession]:
    q = (query or "").strip()
    if not q:
        return None
    now = time.time()
    if q in _devices and _is_session_alive(_devices[q], now):
        return _devices[q]
    ql = q.lower()
    for name, sess in _devices.items():
        if name.lower() == ql and _is_session_alive(sess, now):
            return sess
    for name, sess in _devices.items():
        if ql in name.lower() and _is_session_alive(sess, now):
            return sess
    return None


def _is_authorized(interaction: discord.Interaction) -> Optional[str]:
    if interaction.guild is None or not isinstance(interaction.user, discord.Member):
        return "DM commands are disabled. Use slash commands inside the server."
    member = interaction.user
    if member.guild_permissions.administrator:
        return None
    allowed = [str(r) for r in _config.get("allowed_role_ids", []) if str(r).strip()]
    if not allowed:
        # Collect fallback roles reported by connected phones if hub hasn't overridden them yet
        phone_roles = set()
        for sess in _devices.values():
            for r in sess.allowed_roles:
                if r.strip():
                    phone_roles.add(r.strip())
        allowed = list(phone_roles)
    if not allowed:
        return None  # Open to server members if no role lock is configured yet
    member_roles = {str(r.id) for r in member.roles}
    if any(r in member_roles for r in allowed):
        return None
    return "You do not have the required Pilot role to use this command."


async def _safe_defer(interaction: discord.Interaction, ephemeral: bool = False) -> bool:
    if interaction.response.is_done():
        return True
    try:
        await interaction.response.defer(thinking=True, ephemeral=ephemeral)
        return True
    except discord.NotFound:
        return False
    except discord.HTTPException:
        return interaction.response.is_done()


async def _safe_followup(interaction: discord.Interaction, *args: Any, **kwargs: Any) -> None:
    try:
        await interaction.followup.send(*args, **kwargs)
    except discord.NotFound:
        pass
    except discord.HTTPException as e:
        print(f"[PILOT_BRIDGE] Discord followup warning: {e}")


async def _guard(interaction: discord.Interaction) -> bool:
    err = _is_authorized(interaction)
    if err:
        try:
            if interaction.response.is_done():
                await interaction.followup.send(f"Denied: {err}", ephemeral=True)
            else:
                await interaction.response.send_message(f"Denied: {err}", ephemeral=True)
        except (discord.NotFound, discord.HTTPException):
            pass
        return False
    return True


async def _send_setup_sync(sess: DeviceSession) -> None:
    if sess.ws.closed:
        return
    payload = {
        "type": "setup_sync",
        "channel_id": str(_config.get("channel_id") or ""),
        "webhook_url": str(_config.get("webhook_url") or ""),
        "auto_ss": bool(_config.get("auto_ss_5m", False)),
        "allowed_roles": list(_config.get("allowed_role_ids") or []),
    }
    try:
        await sess.ws.send_json(payload)
    except Exception as e:
        print(f"[PILOT_BRIDGE] setup_sync error ({sess.name}): {e}")


async def _broadcast_setup_sync() -> int:
    count = 0
    for sess in list(_devices.values()):
        if not sess.ws.closed:
            await _send_setup_sync(sess)
            count += 1
    return count


async def _rpc(device_name: str, cmd: str, args: Optional[Dict[str, Any]] = None, timeout: float = 35.0) -> Dict[str, Any]:
    _prune_stale_devices()
    sess = _find_device(device_name)
    if sess is None:
        online = _device_names()
        hint = f" Online ({len(online)}): {', '.join(online[:15])}" if online else " No devices online."
        return {
            "ok": False,
            "device": device_name,
            "title": f"🔴 {device_name} — Offline",
            "description": f"Device `{device_name}` is currently **OFFLINE** (not connected to Bot-Hosting Hub).{hint}",
            "color": 0xEF4444,
        }
    req_id = uuid.uuid4().hex[:12]
    loop = asyncio.get_running_loop()
    fut: asyncio.Future = loop.create_future()
    _pending[req_id] = fut
    try:
        await sess.ws.send_json({
            "type": "cmd",
            "req_id": req_id,
            "cmd": cmd,
            "args": args or {},
        })
        return await asyncio.wait_for(fut, timeout=timeout)
    except asyncio.TimeoutError:
        if not _is_session_alive(sess):
            _devices.pop(sess.name, None)
            return {
                "ok": False,
                "device": sess.name,
                "title": f"🔴 {sess.name} — Went Offline",
                "description": f"Device `{sess.name}` disconnected before responding to `{cmd}`.",
                "color": 0xEF4444,
            }
        return {
            "ok": False,
            "device": sess.name,
            "title": f"⏱️ {sess.name} Timed Out",
            "description": f"Command `{cmd}` did not respond within {int(timeout)}s (phone busy or slow network).",
            "color": 0xF59E0B,
        }
    except Exception as e:
        _devices.pop(sess.name, None)
        return {
            "ok": False,
            "device": sess.name,
            "title": f"🔴 {sess.name} — Offline",
            "description": f"Connection to `{sess.name}` closed while sending `{cmd}` ({e}).",
            "color": 0xEF4444,
        }
    finally:
        _pending.pop(req_id, None)


def _build_embed_and_file(resp: Dict[str, Any], default_title: str = "Tae ni Tmaryz") -> tuple[discord.Embed, Optional[discord.File]]:
    title = str(resp.get("title") or default_title)[:256]
    desc = str(resp.get("description") or "")[:4096]
    color_val = int(resp.get("color") or (0x22C55E if resp.get("ok", True) else 0xEF4444))
    embed = discord.Embed(title=title, description=desc, color=discord.Color(color_val))
    for f in (resp.get("fields") or [])[:25]:
        name = str(f.get("name") or "\u200b")[:256]
        val = str(f.get("value") or "\u200b")[:1024]
        inline = bool(f.get("inline", False))
        embed.add_field(name=name, value=val, inline=inline)

    file_obj: Optional[discord.File] = None
    img_b64 = str(resp.get("image_b64") or "").strip()
    if img_b64:
        try:
            raw = base64.b64decode(img_b64)
            fname = str(resp.get("image_name") or "screen.jpg").strip() or "screen.jpg"
            file_obj = discord.File(io.BytesIO(raw), filename=fname)
            embed.set_image(url=f"attachment://{fname}")
        except Exception as e:
            print(f"[PILOT_BRIDGE] image decode failed: {e}")

    dev = str(resp.get("device") or "").strip()
    if dev:
        embed.set_footer(text=f"Tae ni Tmaryz Hub  •  {dev}")
    return embed, file_obj


def _device_action_view(device_name: str) -> discord.ui.View:
    view = discord.ui.View(timeout=None)
    buttons = [
        ("Rejoin", discord.ButtonStyle.primary, f"pilot_act:rejoin:{device_name}"),
        ("Screenshot", discord.ButtonStyle.secondary, f"pilot_act:ss:{device_name}"),
        ("Status", discord.ButtonStyle.secondary, f"pilot_act:checkstatus:{device_name}"),
        ("Pause", discord.ButtonStyle.danger, f"pilot_act:pause:{device_name}"),
        ("Resume", discord.ButtonStyle.success, f"pilot_act:resume:{device_name}"),
        ("Arrange", discord.ButtonStyle.secondary, f"pilot_act:arrange:{device_name}"),
        ("Delta Link", discord.ButtonStyle.primary, f"pilot_act:deltalink:{device_name}"),
        ("Put Delta Key", discord.ButtonStyle.success, f"pilot_delta_key_btn:{device_name}"),
    ]
    for label, style, cid in buttons:
        view.add_item(discord.ui.Button(label=label, style=style, custom_id=cid[:100]))
    return view


def _checkstatus_view(device_name: str, account: str = "") -> discord.ui.View:
    view = discord.ui.View(timeout=None)
    safe_acct = (account or "").strip()
    view.add_item(discord.ui.Button(
        label="Screenshot",
        style=discord.ButtonStyle.primary,
        emoji="📸",
        custom_id=f"pilot_acct_ss:{device_name}:{safe_acct}"[:100],
    ))
    return view


def _ticket_checkstatus_view(device_name: str, account: str) -> discord.ui.View:
    view = discord.ui.View(timeout=None)
    safe_acct = (account or "").strip()
    view.add_item(discord.ui.Button(
        label="Screenshot",
        style=discord.ButtonStyle.primary,
        emoji="📸",
        custom_id=f"pilot_ticket_ss:{device_name}:{safe_acct}"[:100],
    ))
    return view


async def _find_device_exact_account(username: str) -> Optional[str]:
    """Strict exact case-insensitive match across connected UGPhones (for customer ticket checks — never leaks other accounts)."""
    target = (username or "").strip().lower()
    if not target:
        return None
    for dev in _device_names():
        sess = _devices.get(dev)
        slots = (sess.slots if sess is not None else None) or []
        for slot in slots:
            if not isinstance(slot, dict):
                continue
            u = str(slot.get("user") or "").strip().lower()
            if u and u == target:
                return dev
    return None


async def handle_ticket_account_status(interaction: discord.Interaction, username: str) -> bool:
    """
    Called by OngoingTicketPanelView -> AccountStatusModal (`main.py`).
    Matches ONLY the customer's exact typed Roblox username across all connected UGPhones,
    replies with live instant status + a customer-accessible `Screenshot` button below.
    """
    acct = (username or "").strip().lstrip("@")
    if not acct:
        return False
    target_dev = await _find_device_exact_account(acct)
    if not target_dev:
        return False
    resp = await _rpc(target_dev, "checkstatus", {"account": acct, "with_screenshot": False}, timeout=35.0)
    if not resp.get("ok"):
        return False
    embed, fobj = _build_embed_and_file(resp, f"Account Status • {acct}")
    resolved_user = str((resp.get("data") or {}).get("user") or acct)
    view = _ticket_checkstatus_view(resp.get("device") or target_dev, resolved_user)
    await _safe_followup(
        interaction,
        embed=embed,
        file=fobj if fobj else discord.utils.MISSING,
        view=view,
    )
    return True


def _delta_key_view(device_name: str, key_url: str = "") -> discord.ui.View:
    view = discord.ui.View(timeout=None)
    view.add_item(discord.ui.Button(
        label="Put Delta Key",
        style=discord.ButtonStyle.success,
        emoji="🔑",
        custom_id=f"pilot_delta_key_btn:{device_name}"[:100],
    ))
    view.add_item(discord.ui.Button(
        label="Redo Get Delta Key Link",
        style=discord.ButtonStyle.primary,
        emoji="🔄",
        custom_id=f"pilot_redo_delta:{device_name}"[:100],
    ))
    return view


def _nousigi_view(device_name: str, state: Dict[str, Any]) -> discord.ui.View:
    view = discord.ui.View(timeout=None)
    if not isinstance(state, dict):
        return view
    user = str(state.get("user") or "").strip()
    settings = state.get("settings") or []
    toggles_shown = 0
    if isinstance(settings, list) and user:
        for entry in settings:
            if not isinstance(entry, dict):
                continue
            k = str(entry.get("key") or "").strip()
            t = str(entry.get("type") or "").strip().lower()
            v_str = str(entry.get("value") or "")
            if not k:
                continue
            if t == "bool" and toggles_shown < 20:
                is_on = v_str.lower() == "true"
                style = discord.ButtonStyle.success if is_on else discord.ButtonStyle.secondary
                prefix = "ON: " if is_on else "OFF: "
                view.add_item(discord.ui.Button(
                    label=f"{prefix}{k}"[:80],
                    style=style,
                    custom_id=f"pilot_nousigi_tog:{device_name}:{user}:{k}"[:100],
                ))
                toggles_shown += 1
            elif t != "bool" and toggles_shown < 23:
                view.add_item(discord.ui.Button(
                    label=f"Set {k}"[:80],
                    style=discord.ButtonStyle.primary,
                    custom_id=f"pilot_nousigi_edit:{device_name}:{user}:{k}"[:100],
                ))
                toggles_shown += 1
    view.add_item(discord.ui.Button(
        label="Change Key",
        style=discord.ButtonStyle.danger,
        custom_id=f"pilot_nousigi_key:{device_name}"[:100],
    ))
    return view


class DeltaKeyModal(discord.ui.Modal):
    def __init__(self, device_name: str, source_message: Optional[discord.Message] = None) -> None:
        super().__init__(title=f"Activate Delta Key ({device_name})"[:45])
        self.device_name = device_name
        self.source_message = source_message
        self.key_input = discord.ui.TextInput(
            label="Delta Key",
            placeholder="Paste Delta key here (e.g. FREE_... or key text)",
            required=True,
            max_length=200,
        )
        self.add_item(self.key_input)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not await _guard(interaction):
            return
        dev_key = self.device_name.lower()
        now = time.time()
        last_sub = _delta_submitting.get(dev_key, 0.0)
        if (now - last_sub) < 25.0:
            try:
                await interaction.response.send_message(
                    f"⚠️ Someone already submitted a Delta key for **{self.device_name}** a few seconds ago — skipping duplicate!",
                    ephemeral=True,
                )
            except (discord.NotFound, discord.HTTPException):
                pass
            return
        _delta_submitting[dev_key] = now

        if not await _safe_defer(interaction):
            _delta_submitting.pop(dev_key, None)
            return

        # Delete the original Delta Key Link message immediately so no other staff can double-click it!
        if self.source_message is not None:
            try:
                await self.source_message.delete()
            except Exception:
                try:
                    await self.source_message.edit(content=f"✅ Delta key submitted for **{self.device_name}** by {interaction.user.mention}", embed=None, view=None)
                except Exception:
                    pass

        try:
            resp = await _rpc(
                self.device_name,
                "activate_delta_key",
                {"key": str(self.key_input.value).strip()},
                timeout=90.0,
            )
            embed, fobj = _build_embed_and_file(resp, f"✅ Delta Key Activated • {self.device_name}")
            desc = embed.description or ""
            embed.description = f"**Submitted by:** {interaction.user.mention}\n{desc}"[:4096]
            retry_view = _delta_key_view(self.device_name, "") if not resp.get("ok", True) else discord.utils.MISSING
            await _safe_followup(
                interaction,
                embed=embed,
                file=fobj if fobj else discord.utils.MISSING,
                view=retry_view,
            )
        finally:
            if not resp.get("ok", True) if "resp" in locals() else True:
                _delta_submitting.pop(dev_key, None)


def _configure_view(target: str, state: Optional[Dict[str, Any]] = None) -> discord.ui.View:
    view = discord.ui.View(timeout=None)
    st = state if isinstance(state, dict) else {}
    cur_pid = str(st.get("target_place_id") or "")
    anti_afk = bool(st.get("anti_afk", True))
    fps_opt = bool(st.get("fps_opt", True))
    r3d_off = bool(st.get("render_3d_off", False))
    auto_delta = bool(st.get("auto_delta", True))
    rj_en = bool(st.get("enabled", False))

    # Row 0: Famous Games Select Dropdown (20 curated games + Auto)
    opts = []
    for g_name, g_pid in FAMOUS_GAMES[:25]:
        val = g_pid if g_pid else "__AUTO__"
        desc = f"Place ID: {g_pid}" if g_pid else "Use each slot's last played game"
        opts.append(discord.SelectOption(
            label=g_name[:100],
            value=val,
            description=desc[:100],
            default=(bool(st) and g_pid == cur_pid),
        ))
    sel = discord.ui.Select(
        placeholder=f"🎮 Select Default Game ({FAMOUS_GAME_BY_ID.get(cur_pid, cur_pid or 'Auto')})"[:100],
        min_values=1,
        max_values=1,
        options=opts,
        custom_id=f"pilot_cfg_game:{target}"[:100],
        row=0,
    )
    view.add_item(sel)

    # Row 1: Core Toggles
    def _tog_btn(label: str, field: str, is_on: bool) -> discord.ui.Button:
        nxt = "0" if is_on else "1"
        return discord.ui.Button(
            label=f"{label}: {'ON' if is_on else 'OFF'}"[:80],
            style=discord.ButtonStyle.success if is_on else discord.ButtonStyle.secondary,
            custom_id=f"pilot_cfg_tog:{field}:{nxt}:{target}"[:100],
            row=1,
        )

    view.add_item(_tog_btn("Anti-AFK", "anti_afk", anti_afk))
    view.add_item(_tog_btn("FPS Boost", "fps_opt", fps_opt))
    view.add_item(_tog_btn("3D Off", "render_3d_off", r3d_off))
    view.add_item(_tog_btn("Delta Alert", "auto_delta", auto_delta))
    view.add_item(_tog_btn("Auto-Rejoin", "enabled", rj_en))

    # Row 2: Per-Account Place, Custom Place/VIP, Advanced Timeouts, Apply & Rejoin, Refresh
    view.add_item(discord.ui.Button(
        label="Per-Account Place",
        emoji="🎯",
        style=discord.ButtonStyle.primary,
        custom_id=f"pilot_cfg_modal:acct_place:{target}"[:100],
        row=2,
    ))
    view.add_item(discord.ui.Button(
        label="Custom Place / VIP",
        emoji="🔗",
        style=discord.ButtonStyle.primary,
        custom_id=f"pilot_cfg_modal:custom_vip:{target}"[:100],
        row=2,
    ))
    view.add_item(discord.ui.Button(
        label="Timeouts & Key",
        emoji="⏱️",
        style=discord.ButtonStyle.secondary,
        custom_id=f"pilot_cfg_modal:advanced:{target}"[:100],
        row=2,
    ))
    view.add_item(discord.ui.Button(
        label="Apply & Rejoin",
        emoji="🔁",
        style=discord.ButtonStyle.danger,
        custom_id=f"pilot_cfg_rejoin:{target}"[:100],
        row=2,
    ))
    view.add_item(discord.ui.Button(
        label="Refresh",
        emoji="🔄",
        style=discord.ButtonStyle.secondary,
        custom_id=f"pilot_cfg_refresh:{target}"[:100],
        row=2,
    ))
    return view


async def _apply_config_and_render(target: str, set_args: Optional[Dict[str, Any]] = None) -> tuple[discord.Embed, discord.ui.View]:
    is_all = target.lower() == "all"
    targets = _device_names() if is_all else [target]
    if not targets:
        em = discord.Embed(
            title="⚙️ Configure (No Devices Online)",
            description="No cloud phones are currently connected to Bot-Hosting Hub.",
            color=discord.Color.red(),
        )
        return em, _configure_view(target, {})

    cmd = "set_config" if set_args is not None else "get_config"
    if len(targets) == 1 and not is_all:
        dev = targets[0]
        resp = await _rpc(dev, cmd, set_args or {}, timeout=45.0)
        state = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        em, _ = _build_embed_and_file(resp, f"⚙️ Configuration ({dev})")
        return em, _configure_view(dev, state)

    results = await asyncio.gather(*(_rpc(dev, cmd, set_args or {}, timeout=45.0) for dev in targets))
    first_state: Dict[str, Any] = {}
    lines: List[str] = []
    ok_cnt = 0
    for dev, resp in zip(targets, results):
        st = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        if resp.get("ok") and st:
            ok_cnt += 1
            if not first_state:
                first_state = st
            pid = str(st.get("target_place_id") or "")
            g_label = FAMOUS_GAME_BY_ID.get(pid, pid or "Auto")
            accts = st.get("account_targets") or {}
            acct_tag = f" · 🎯 `{len(accts)}` per-acct" if isinstance(accts, dict) and accts else ""
            afk_tag = "AFK✅" if st.get("anti_afk", True) else "AFK❌"
            rj_tag = "RJ✅" if st.get("enabled", False) else "RJ⏸️"
            lines.append(f"• **{dev}**: `{g_label}` · {afk_tag} · {rj_tag}{acct_tag}")
        else:
            lines.append(f"• **{dev}**: ⚠️ {resp.get('description') or 'Update failed (old app version?)'}")

    em = discord.Embed(
        title=f"⚙️ Fleet Configuration — ALL ({ok_cnt}/{len(targets)} synced)",
        description="\n".join(lines)[:4000] or "No devices responded.",
        color=discord.Color.from_rgb(56, 189, 248) if ok_cnt else discord.Color.orange(),
    )
    em.set_footer(text="Tae ni Tmaryz Hub  •  Changes below apply to ALL connected devices")
    return em, _configure_view("all", first_state)


class AccountPlaceModal(discord.ui.Modal):
    def __init__(self, target: str) -> None:
        super().__init__(title=f"Per-Account Game ({target})"[:45])
        self.target = target
        self.acct_input = discord.ui.TextInput(
            label="Account Username or Clone Slot",
            placeholder="e.g. chokis_mingming  OR  client / clienb / clienc",
            required=True,
            max_length=80,
        )
        self.place_input = discord.ui.TextInput(
            label="Game Name, Place ID, VIP URL (or 'clear')",
            placeholder="e.g. Anime Pixel Legends  OR  107573139811370  OR  https://...",
            required=True,
            max_length=300,
        )
        self.add_item(self.acct_input)
        self.add_item(self.place_input)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not await _guard(interaction):
            return
        if not await _safe_defer(interaction):
            return
        acct = str(self.acct_input.value).strip()
        raw_target = _resolve_game_input(str(self.place_input.value).strip())
        args = {"set_account_target": {"account": acct, "target": raw_target}}
        em, view = await _apply_config_and_render(self.target, args)
        await _safe_followup(interaction, embed=em, view=view)


class CustomPlaceVipModal(discord.ui.Modal):
    def __init__(self, target: str) -> None:
        super().__init__(title=f"Custom Place / VIP ({target})"[:45])
        self.target = target
        self.place_input = discord.ui.TextInput(
            label="Default Place ID or Game Name (blank=keep)",
            placeholder="e.g. 8304191830 or Anime Crusaders (blank = no change)",
            required=False,
            max_length=120,
        )
        self.vip_input = discord.ui.TextInput(
            label="Private Server VIP Links (or 'clear')",
            placeholder="Comma-separated https://www.roblox.com/share?... links",
            required=False,
            style=discord.TextStyle.paragraph,
            max_length=800,
        )
        self.add_item(self.place_input)
        self.add_item(self.vip_input)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not await _guard(interaction):
            return
        if not await _safe_defer(interaction):
            return
        args: Dict[str, Any] = {}
        p_val = str(self.place_input.value or "").strip()
        v_val = str(self.vip_input.value or "").strip()
        if p_val:
            resolved = _resolve_game_input(p_val)
            args["target_place_id"] = "" if resolved == "auto" else resolved
        if v_val:
            args["private_server_links"] = v_val
        em, view = await _apply_config_and_render(self.target, args if args else None)
        await _safe_followup(interaction, embed=em, view=view)


class AdvancedConfigModal(discord.ui.Modal):
    def __init__(self, target: str) -> None:
        super().__init__(title=f"Timeouts & Nousigi Path ({target})"[:45])
        self.target = target
        self.grace_input = discord.ui.TextInput(
            label="Startup Grace Seconds (150-360, blank=keep)",
            placeholder="Default: 180",
            required=False,
            max_length=10,
        )
        self.ping_input = discord.ui.TextInput(
            label="Ping Timeout Seconds (120-360, blank=keep)",
            placeholder="Default: 150",
            required=False,
            max_length=10,
        )
        self.nkp_input = discord.ui.TextInput(
            label="Nousigi Key Path (or 'auto', blank=keep)",
            placeholder="Auto-detected if blank",
            required=False,
            max_length=200,
        )
        self.add_item(self.grace_input)
        self.add_item(self.ping_input)
        self.add_item(self.nkp_input)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not await _guard(interaction):
            return
        if not await _safe_defer(interaction):
            return
        args: Dict[str, Any] = {}
        g_val = str(self.grace_input.value or "").strip()
        p_val = str(self.ping_input.value or "").strip()
        n_val = str(self.nkp_input.value or "").strip()
        if g_val.isdigit():
            args["startup_grace_sec"] = int(g_val)
        if p_val.isdigit():
            args["ping_timeout_sec"] = int(p_val)
        if n_val:
            args["nousigi_key_path"] = n_val
        em, view = await _apply_config_and_render(self.target, args if args else None)
        await _safe_followup(interaction, embed=em, view=view)


class NousigiSetModal(discord.ui.Modal):
    def __init__(self, device_name: str, account: str, key_name: str) -> None:
        super().__init__(title=f"Set {key_name}"[:45])
        self.device_name = device_name
        self.account = account
        self.key_name = key_name
        self.val_input = discord.ui.TextInput(
            label=f"Value for {key_name}"[:45],
            placeholder="Enter text or number",
            required=True,
            max_length=200,
        )
        self.add_item(self.val_input)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not await _guard(interaction):
            return
        await interaction.response.defer(thinking=True)
        resp = await _rpc(
            self.device_name,
            "nousigi_set",
            {"account": self.account, "setting_key": self.key_name, "value": str(self.val_input.value).strip()},
        )
        state = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        embed, _ = _build_embed_and_file(resp, f"Nousigi • {self.device_name}")
        await interaction.followup.send(embed=embed, view=_nousigi_view(self.device_name, state))


class NousigiKeyModal(discord.ui.Modal):
    def __init__(self, device_name: str) -> None:
        super().__init__(title=f"Change Nousigi Key ({device_name})"[:45])
        self.device_name = device_name
        self.key_input = discord.ui.TextInput(
            label="Nousigi Key",
            placeholder="Paste Nousigi key",
            required=True,
            max_length=200,
        )
        self.add_item(self.key_input)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not await _guard(interaction):
            return
        await interaction.response.defer(thinking=True)
        resp = await _rpc(self.device_name, "change_nousigi_key", {"key": str(self.key_input.value).strip()})
        embed, _ = _build_embed_and_file(resp, f"Nousigi Key • {self.device_name}")
        await interaction.followup.send(embed=embed)


async def _resolve_channel_by_id(cid: int) -> Optional[discord.TextChannel]:
    if _bot is None or cid <= 0:
        return None
    ch = _bot.get_channel(cid)
    if ch is None:
        try:
            ch = await _bot.fetch_channel(cid)
        except Exception:
            return None
    return ch if isinstance(ch, discord.TextChannel) else None


async def _resolve_alert_channel() -> Optional[discord.TextChannel]:
    return await _resolve_channel_by_id(int(_config.get("channel_id") or 0))


async def _resolve_delta_channel() -> Optional[discord.TextChannel]:
    dcid = int(_config.get("delta_channel_id") or 0)
    if dcid > 0:
        ch = await _resolve_channel_by_id(dcid)
        if ch is not None:
            return ch
    return await _resolve_alert_channel()


async def _handle_phone_event(sess: DeviceSession, msg: Dict[str, Any]) -> None:
    ev_type = str(msg.get("event") or "alert")
    extra = msg.get("extra") if isinstance(msg.get("extra"), dict) else {}
    title_raw = str(msg.get("title") or "").strip()
    now_ts = time.time()

    # Anti-rate-limit shield:
    # 1) Legacy v2.0.0 phones suffered false cookie-401 logout storms across 35+ devices — suppress their
    #    logout alert spam at the hub so Discord NEVER rate-limits the bot before they OTA to v2.0.2!
    if ev_type != "delta_key":
        if sess.version.strip() == "v2.0.0" and "logged out" in title_raw.lower():
            print(f"[PILOT_BRIDGE] Suppressed v2.0.0 logout alert storm from {sess.name}: {title_raw}")
            return
        dedupe_key = f"{sess.name.lower()}|{ev_type}|{title_raw.lower()}"
        prev_ts = _alert_dedupe.get(dedupe_key, 0.0)
        if (now_ts - prev_ts) < 900.0:
            return
        _alert_dedupe[dedupe_key] = now_ts
        if len(_alert_dedupe) > 1000:
            cutoff = now_ts - 900.0
            for k in [k for k, v in _alert_dedupe.items() if v < cutoff]:
                _alert_dedupe.pop(k, None)
    else:
        key_url_dedupe = str(extra.get("key_url") or "").strip()
        dkey = f"{sess.name.lower()}|{key_url_dedupe}"
        if (now_ts - _delta_dedupe.get(dkey, 0.0)) < 90.0:
            return
        _delta_dedupe[dkey] = now_ts

    target_cid = 0
    try:
        target_cid = int(str(msg.get("channel_id") or "0") or "0")
    except Exception:
        target_cid = 0

    ch: Optional[discord.TextChannel] = None
    if ev_type == "delta_key":
        # Always route Delta Key links to the dedicated Delta Key channel from /pilot_setup (or /setup)
        ch = await _resolve_delta_channel()
        if ch is None and target_cid > 0:
            ch = await _resolve_channel_by_id(target_cid)
    else:
        if target_cid > 0:
            ch = await _resolve_channel_by_id(target_cid)
        if ch is None:
            ch = await _resolve_alert_channel()

    embed, fobj = _build_embed_and_file(msg, f"{sess.name} • {ev_type}")
    view: Optional[discord.ui.View] = None
    content: Optional[str] = None
    if ev_type == "delta_key":
        key_url = str(extra.get("key_url") or "")
        view = _delta_key_view(sess.name, key_url)
        ping_role = str(_config.get("delta_ping_role_id") or DEFAULT_DELTA_PING_ROLE).strip()
        if ping_role and ping_role.lower() not in ("none", "off", "0", "clear"):
            content = f"<@&{ping_role}>"

    if ch is not None:
        try:
            if ev_type == "delta_key":
                # Serialize concurrent Delta key alerts from 10-50 phones with safe pacing so Discord never 429s
                async with _delta_send_lock:
                    await ch.send(
                        content=content,
                        embed=embed,
                        file=fobj if fobj else discord.utils.MISSING,
                        view=view if view else discord.utils.MISSING,
                        allowed_mentions=discord.AllowedMentions(roles=True),
                    )
                    await asyncio.sleep(0.60)
            else:
                # Hard global rate-limit cap for non-Delta alerts: max 8 messages per 60s + 2.0s spacing
                async with _alert_send_lock:
                    t_now = time.time()
                    _alert_recent_ts[:] = [t for t in _alert_recent_ts if (t_now - t) < 60.0]
                    if len(_alert_recent_ts) >= 8:
                        print(f"[PILOT_BRIDGE] Rate-limit shield dropped excess alert ({sess.name}): {title_raw}")
                        return
                    _alert_recent_ts.append(t_now)
                    await ch.send(
                        content=content,
                        embed=embed,
                        file=fobj if fobj else discord.utils.MISSING,
                        view=view if view else discord.utils.MISSING,
                        allowed_mentions=discord.AllowedMentions(roles=True),
                    )
                    await asyncio.sleep(2.0)
            return
        except Exception as e:
            print(f"[PILOT_BRIDGE] Channel send error for {ev_type}: {e}")

    # Fallback: post to configured webhook_url if channel object unavailable
    wh = str(
        (_config.get("delta_webhook_url") if ev_type == "delta_key" else "")
        or _config.get("webhook_url")
        or sess.webhook_url
        or ""
    ).strip()
    if wh.startswith("https://discord.com/api/webhooks/"):
        try:
            body: Dict[str, Any] = {"embeds": [embed.to_dict()]}
            if content:
                body["content"] = content
            async with aiohttp.ClientSession() as http:
                async with http.post(wh, json=body, timeout=15) as _:
                    pass
        except Exception as e:
            print(f"[PILOT_BRIDGE] Webhook fallback error: {e}")


async def _ws_handler(request: web.Request) -> web.StreamResponse:
    ws = web.WebSocketResponse(heartbeat=60.0, max_msg_size=16 * 1024 * 1024)
    await ws.prepare(request)
    sess: Optional[DeviceSession] = None
    try:
        async for ws_msg in ws:
            if ws_msg.type != aiohttp.WSMsgType.TEXT:
                continue
            try:
                data = json.loads(ws_msg.data)
            except Exception:
                continue
            mtype = str(data.get("type") or "")
            if mtype in ("hello", "ping"):
                secret = str(data.get("secret") or "").strip()
                expected = str(_config.get("hub_secret") or DEFAULT_HUB_SECRET).strip()
                if expected and secret != expected:
                    await ws.send_json({"type": "error", "error": "invalid_secret"})
                    await ws.close(code=4001, message=b"Invalid secret")
                    break
                dev_name = str(data.get("device") or "").strip() or f"Device-{uuid.uuid4().hex[:6]}"
                dev_id = str(data.get("device_id") or "").strip()

                if sess is None:
                    # Only replace an existing session when BOTH device_id AND base name match
                    # (prevents cloned UGPhone VMs with identical ANDROID_ID from kicking each other!)
                    if dev_id:
                        for existing_name, existing_sess in list(_devices.items()):
                            same_name = existing_name.lower() == dev_name.lower() or existing_name.lower().startswith(f"{dev_name.lower()} #")
                            if existing_sess.device_id == dev_id and same_name and existing_sess.ws is not ws:
                                existing_sess.replaced = True
                                if not existing_sess.ws.closed:
                                    try:
                                        await existing_sess.ws.close(code=4000, message=b"Reconnected same device")
                                    except Exception:
                                        pass
                                _devices.pop(existing_name, None)
                    assigned_name = dev_name
                    prev = _devices.get(assigned_name)
                    if prev is not None and prev.ws is not ws and not prev.ws.closed:
                        # Different physical device with same default name: do NOT kick Phone 1 off!
                        if not dev_id or not prev.device_id or prev.device_id != dev_id:
                            suffix = 2
                            while f"{dev_name} #{suffix}" in _devices and not _devices[f"{dev_name} #{suffix}"].ws.closed:
                                suffix += 1
                            assigned_name = f"{dev_name} #{suffix}"
                        else:
                            prev.replaced = True
                            try:
                                await prev.ws.close(code=4000, message=b"Replaced by new connection")
                            except Exception:
                                pass
                    sess = DeviceSession(assigned_name, ws, dev_id)
                    _devices[assigned_name] = sess
                elif dev_id:
                    sess.device_id = dev_id

                sess.last_seen = time.time()
                sess.version = str(data.get("version") or "")
                sess.place_id = str(data.get("place_id") or "")
                sess.rejoin_enabled = bool(data.get("rejoin_enabled", False))
                sess.rejoin_running = bool(data.get("rejoin_running", False))
                sess.rejoin_paused = bool(data.get("rejoin_paused", False))
                sess.auto_ss = bool(data.get("auto_ss", False))
                sess.ss_channel = str(data.get("ss_channel") or "")
                sess.webhook_url = str(data.get("webhook_url") or "")
                roles = data.get("allowed_roles")
                if isinstance(roles, list):
                    sess.allowed_roles = [str(r).strip() for r in roles if str(r).strip()]
                slots = data.get("slots")
                if isinstance(slots, list):
                    sess.slots = [s for s in slots if isinstance(s, dict)]
                if mtype == "hello":
                    now_ts = time.time()
                    if (now_ts - _last_conn_log.get(sess.name, 0.0)) >= 90.0:
                        _last_conn_log[sess.name] = now_ts
                        print(f"[PILOT_BRIDGE] Phone connected: {sess.name} (id={dev_id or 'legacy'}, {sess.version}, {len(sess.slots)} slots)")
                    if _config.get("channel_id") or _config.get("webhook_url") or _config.get("allowed_role_ids"):
                        await _send_setup_sync(sess)
            elif mtype == "resp":
                req_id = str(data.get("req_id") or "")
                fut = _pending.get(req_id)
                if fut is not None and not fut.done():
                    fut.set_result(data)
            elif mtype == "event":
                if sess is not None:
                    sess.last_seen = time.time()
                    asyncio.create_task(_handle_phone_event(sess, data))
    except Exception as e:
        print(f"[PILOT_BRIDGE] WS handler exception: {e}")
    finally:
        if sess is not None and _devices.get(sess.name) is sess:
            _devices.pop(sess.name, None)
            if not sess.replaced:
                now_ts = time.time()
                if (now_ts - _last_disc_log.get(sess.name, 0.0)) >= 90.0:
                    _last_disc_log[sess.name] = now_ts
                    print(f"[PILOT_BRIDGE] Phone disconnected: {sess.name}")
    return ws


async def _health_http(_: web.Request) -> web.Response:
    return web.json_response({
        "ok": True,
        "service": "Tae ni Tmaryz Hub",
        "connected_devices": len(_device_names()),
        "devices": _device_names(),
    })


async def _device_autocomplete(interaction: discord.Interaction, current: str) -> List[app_commands.Choice[str]]:
    cur = (current or "").lower()
    names = _device_names()
    choices = [app_commands.Choice(name=n, value=n) for n in names if cur in n.lower()]
    if "all".startswith(cur) or cur == "":
        choices.insert(0, app_commands.Choice(name="all (All Connected Devices)", value="all"))
    return choices[:25]


async def _single_device_autocomplete(interaction: discord.Interaction, current: str) -> List[app_commands.Choice[str]]:
    cur = (current or "").lower()
    return [app_commands.Choice(name=n, value=n) for n in _device_names() if cur in n.lower()][:25]


async def _account_autocomplete(interaction: discord.Interaction, current: str) -> List[app_commands.Choice[str]]:
    cur = (current or "").lower()
    seen = set()
    choices: List[app_commands.Choice[str]] = []
    for dev_name in _device_names():
        sess = _devices.get(dev_name)
        if not sess:
            continue
        for s in sess.slots:
            user = str(s.get("user") or s.get("username") or "").strip()
            if not user or user.lower() in ("empty", "logged out"):
                continue
            key = user.lower()
            if key in seen:
                continue
            if cur in key or cur in dev_name.lower():
                seen.add(key)
                choices.append(app_commands.Choice(name=f"{user} ({dev_name})"[:100], value=user[:100]))
                if len(choices) >= 25:
                    return choices
    return choices


async def _slot_autocomplete(interaction: discord.Interaction, current: str) -> List[app_commands.Choice[str]]:
    """Lists exact slots for the chosen device (when picked) so clicking `slot` targets ONLY that 1 clone."""
    cur = (current or "").strip().lower()
    picked_dev = ""
    try:
        ns = getattr(interaction, "namespace", None)
        picked_dev = str(getattr(ns, "device", "") or "").strip()
    except Exception:
        picked_dev = ""

    choices: List[app_commands.Choice[str]] = []
    sess = _find_device(picked_dev) if (picked_dev and picked_dev.lower() != "all") else None
    if sess is not None and sess.slots:
        sorted_slots = sorted(
            [s for s in sess.slots if isinstance(s, dict)],
            key=lambda s: str(s.get("pkg") or "").lower(),
        )
        for idx, s in enumerate(sorted_slots, start=1):
            pkg = str(s.get("pkg") or "").strip()
            short_pkg = pkg.replace("com.roblox.", "") if pkg else f"slot{idx}"
            user = str(s.get("user") or s.get("username") or "Empty").strip() or "Empty"
            status = str(s.get("status") or "").strip()
            label = f"[{idx}] {user} ({short_pkg})"
            if status and status.upper() not in ("ACTIVE", "ONLINE", "RUNNING"):
                label = f"{label} • {status}"
            hay = f"{idx} slot {idx} {user} {short_pkg} {pkg}".lower()
            if not cur or cur in hay:
                val = pkg if pkg else str(idx)
                choices.append(app_commands.Choice(name=label[:100], value=val[:100]))
        if not cur or cur in "all":
            choices.append(app_commands.Choice(name=f"all (All Slots on {sess.name})"[:100], value="all"))
        return choices[:25]

    # Device not picked yet or 'all': show generic slot 1..4 + matching accounts
    generic = [
        ("Slot 1 (clienv)", "1"),
        ("Slot 2 (clienw)", "2"),
        ("Slot 3 (clienx)", "3"),
        ("Slot 4 (clieny)", "4"),
        ("all (All Slots)", "all"),
    ]
    for lbl, val in generic:
        if not cur or cur in lbl.lower() or cur == val:
            choices.append(app_commands.Choice(name=lbl, value=val))
    seen = set()
    for dev_name in _device_names():
        s_dev = _devices.get(dev_name)
        if not s_dev:
            continue
        for s in s_dev.slots:
            if not isinstance(s, dict):
                continue
            user = str(s.get("user") or s.get("username") or "").strip()
            if not user or user.lower() in ("empty", "logged out"):
                continue
            if user.lower() in seen:
                continue
            if not cur or cur in user.lower() or cur in dev_name.lower():
                seen.add(user.lower())
                choices.append(app_commands.Choice(name=f"{user} ({dev_name})"[:100], value=user[:100]))
                if len(choices) >= 25:
                    return choices
    return choices[:25]


def _build_slot_target_args(device: str, slot: Optional[str]) -> Dict[str, Any]:
    """Resolves a chosen slot (1-4, clienv-clieny, pkg, or username) into an unambiguous single-slot payload."""
    clean = (slot or "").strip()
    if not clean or clean.lower() == "all":
        return {}
    m = re.match(r"^(?:slot|clone|roblox|#)?\s*(\d{1,2})$", clean, re.IGNORECASE)
    args: Dict[str, Any] = {"target": clean, "slot_only": True}
    if m:
        idx = int(m.group(1))
        args["slot_index"] = idx
        if device.lower() != "all":
            sess = _find_device(device)
            if sess is not None and sess.slots:
                sorted_slots = sorted(
                    [s for s in sess.slots if isinstance(s, dict)],
                    key=lambda s: str(s.get("pkg") or "").lower(),
                )
                if 1 <= idx <= len(sorted_slots):
                    pkg = str(sorted_slots[idx - 1].get("pkg") or "").strip()
                    if pkg:
                        args["target"] = pkg
    return args


def _match_account_in_slots(slots: List[Dict[str, Any]], query: str) -> int:
    """Returns match score: 3=exact, 2=substring, 1=pkg match, 0=none."""
    q = (query or "").strip().lower()
    if not q:
        return 0
    best = 0
    for s in slots:
        user = str(s.get("user") or s.get("username") or "").strip().lower()
        pkg = str(s.get("pkg") or "").strip().lower()
        if not user or user in ("empty", "logged out"):
            continue
        if user == q:
            return 3
        if q in user:
            best = max(best, 2)
        elif pkg and (pkg == q or pkg.endswith(f".{q}")):
            best = max(best, 1)
    return best


async def _find_devices_for_account(account_query: str) -> List[str]:
    names = _device_names()
    if not names:
        return []
    scored: List[tuple[int, str]] = []
    for dev_name in names:
        sess = _devices.get(dev_name)
        if not sess:
            continue
        sc = _match_account_in_slots(sess.slots, account_query)
        if sc > 0:
            scored.append((sc, dev_name))
    if scored:
        top_score = max(sc for sc, _ in scored)
        return [d for sc, d in scored if sc == top_score]

    # Fallback: scan all online devices in parallel in case a freshly logged-in account wasn't synced yet
    scan_results = await asyncio.gather(*(_rpc(d, "scan", {}, timeout=20.0) for d in names))
    for dev_name, resp in zip(names, scan_results):
        data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        slots = data.get("slots") if isinstance(data.get("slots"), list) else []
        if slots and dev_name in _devices:
            _devices[dev_name].slots = [s for s in slots if isinstance(s, dict)]
        sc = _match_account_in_slots(slots, account_query)
        if sc > 0:
            scored.append((sc, dev_name))
    if not scored:
        return []
    top_score = max(sc for sc, _ in scored)
    return [d for sc, d in scored if sc == top_score]


async def _on_interaction(interaction: discord.Interaction) -> None:
    if interaction.type != discord.InteractionType.component:
        return
    data = interaction.data or {}
    cid = str(data.get("custom_id") or "")
    if not cid.startswith("pilot_"):
        return

    if cid.startswith("pilot_delta_key_btn:"):
        if not await _guard(interaction):
            return
        dev = cid.split(":", 1)[1]
        if (time.time() - _delta_submitting.get(dev.lower(), 0.0)) < 25.0:
            try:
                await interaction.response.send_message(
                    f"⚠️ Another staff member is already activating a Delta key on **{dev}**!",
                    ephemeral=True,
                )
            except (discord.NotFound, discord.HTTPException):
                pass
            return
        try:
            await interaction.response.send_modal(DeltaKeyModal(dev, source_message=interaction.message))
        except (discord.NotFound, discord.HTTPException):
            pass
        return

    if cid.startswith("pilot_redo_delta:"):
        if not await _guard(interaction):
            return
        dev = cid.split(":", 1)[1]
        if not await _safe_defer(interaction):
            return
        resp = await _rpc(dev, "redo_deltalink", {}, timeout=90.0)
        embed, fobj = _build_embed_and_file(resp, f"Redo Delta Link • {dev}")
        await _safe_followup(
            interaction,
            embed=embed,
            file=fobj if fobj else discord.utils.MISSING,
            view=_delta_key_view(dev, ""),
        )
        return

    if cid.startswith("pilot_ticket_ss:"):
        # Customer ticket screenshot button (accessible inside tickets without requiring staff role,
        # strictly scoped to the exact account typed in that ticket's Check Account Status modal!)
        parts = cid.split(":", 2)
        if len(parts) < 3:
            return
        _, dev, acct = parts
        acct = acct.strip()
        if not acct:
            return
        if not await _safe_defer(interaction):
            return
        # Re-verify account location in case it moved devices, falling back to saved dev
        live_dev = await _find_device_exact_account(acct) or dev
        resp = await _rpc(live_dev, "checkstatus", {"account": acct, "with_screenshot": True}, timeout=75.0)
        embed, fobj = _build_embed_and_file(resp, f"Screenshot • {acct}")
        await _safe_followup(
            interaction,
            embed=embed,
            file=fobj if fobj else discord.utils.MISSING,
            view=_ticket_checkstatus_view(resp.get("device") or live_dev, acct),
        )
        return

    if cid.startswith("pilot_acct_ss:"):
        if not await _guard(interaction):
            return
        parts = cid.split(":", 2)
        if len(parts) < 3:
            return
        _, dev, acct = parts
        if not await _safe_defer(interaction):
            return
        args = {"with_screenshot": True}
        if acct.strip():
            args["account"] = acct.strip()
        resp = await _rpc(dev, "checkstatus", args, timeout=75.0)
        embed, fobj = _build_embed_and_file(resp, f"SCREENSHOT • {dev}")
        await _safe_followup(
            interaction,
            embed=embed,
            file=fobj if fobj else discord.utils.MISSING,
            view=_checkstatus_view(resp.get("device") or dev, acct),
        )
        return

    if cid.startswith("pilot_act:"):
        if not await _guard(interaction):
            return
        parts = cid.split(":", 2)
        if len(parts) < 3:
            return
        _, cmd, dev = parts
        if not await _safe_defer(interaction):
            return
        timeout = 90.0 if cmd in ("deltalink", "rejoin") else (75.0 if cmd in ("checkstatus", "ss", "arrange") else 45.0)
        resp = await _rpc(dev, cmd, {}, timeout=timeout)
        embed, fobj = _build_embed_and_file(resp, f"{cmd.upper()} • {dev}")
        view = None
        if cmd == "deltalink":
            key_url = str((resp.get("data") or {}).get("key_url") or "")
            view = _delta_key_view(dev, key_url)
        await _safe_followup(
            interaction,
            embed=embed,
            file=fobj if fobj else discord.utils.MISSING,
            view=view if view else discord.utils.MISSING,
        )
        return

    if cid.startswith("pilot_nousigi_tog:"):
        if not await _guard(interaction):
            return
        _, dev, account, key = cid.split(":", 3)
        if not await _safe_defer(interaction):
            return
        resp = await _rpc(dev, "nousigi_toggle", {"account": account, "setting_key": key})
        state = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        embed, _ = _build_embed_and_file(resp, f"Nousigi • {dev}")
        await _safe_followup(interaction, embed=embed, view=_nousigi_view(dev, state))
        return

    if cid.startswith("pilot_nousigi_edit:"):
        if not await _guard(interaction):
            return
        _, dev, account, key = cid.split(":", 3)
        try:
            await interaction.response.send_modal(NousigiSetModal(dev, account, key))
        except (discord.NotFound, discord.HTTPException):
            pass
        return

    if cid.startswith("pilot_cfg_game:"):
        if not await _guard(interaction):
            return
        target = cid.split(":", 1)[1]
        vals = data.get("values") or []
        picked = str(vals[0]) if vals else ""
        pid = "" if picked == "__AUTO__" else picked
        try:
            await interaction.response.defer()
        except (discord.NotFound, discord.HTTPException):
            return
        em, view = await _apply_config_and_render(target, {"target_place_id": pid})
        try:
            await interaction.edit_original_response(embed=em, view=view)
        except Exception:
            await _safe_followup(interaction, embed=em, view=view)
        return

    if cid.startswith("pilot_cfg_tog:"):
        if not await _guard(interaction):
            return
        parts = cid.split(":", 3)
        if len(parts) < 4:
            return
        _, field, nxt, target = parts
        try:
            await interaction.response.defer()
        except (discord.NotFound, discord.HTTPException):
            return
        em, view = await _apply_config_and_render(target, {field: (nxt == "1")})
        try:
            await interaction.edit_original_response(embed=em, view=view)
        except Exception:
            await _safe_followup(interaction, embed=em, view=view)
        return

    if cid.startswith("pilot_cfg_modal:"):
        if not await _guard(interaction):
            return
        parts = cid.split(":", 2)
        if len(parts) < 3:
            return
        _, kind, target = parts
        modal: Optional[discord.ui.Modal] = None
        if kind == "acct_place":
            modal = AccountPlaceModal(target)
        elif kind == "custom_vip":
            modal = CustomPlaceVipModal(target)
        elif kind == "advanced":
            modal = AdvancedConfigModal(target)
        if modal is not None:
            try:
                await interaction.response.send_modal(modal)
            except (discord.NotFound, discord.HTTPException):
                pass
        return

    if cid.startswith("pilot_cfg_rejoin:"):
        if not await _guard(interaction):
            return
        target = cid.split(":", 1)[1]
        if not await _safe_defer(interaction):
            return
        em, view = await _apply_config_and_render(target, {"rejoin_now": True})
        await _safe_followup(interaction, content="🔁 Applied configuration and triggered Rejoin!", embed=em, view=view)
        return

    if cid.startswith("pilot_cfg_refresh:"):
        if not await _guard(interaction):
            return
        target = cid.split(":", 1)[1]
        try:
            await interaction.response.defer()
        except (discord.NotFound, discord.HTTPException):
            return
        em, view = await _apply_config_and_render(target, None)
        try:
            await interaction.edit_original_response(embed=em, view=view)
        except Exception:
            await _safe_followup(interaction, embed=em, view=view)
        return

    if cid.startswith("pilot_nousigi_key:"):
        if not await _guard(interaction):
            return
        dev = cid.split(":", 1)[1]
        try:
            await interaction.response.send_modal(NousigiKeyModal(dev))
        except (discord.NotFound, discord.HTTPException):
            pass
        return


async def _run_single_or_all(
    interaction: discord.Interaction,
    device: str,
    cmd: str,
    args: Optional[Dict[str, Any]] = None,
    timeout: float = 40.0,
    attach_actions: bool = False,
) -> None:
    if not await _guard(interaction):
        return
    if not await _safe_defer(interaction):
        return
    targets = _device_names() if device.lower() == "all" else [device]
    if not targets:
        await _safe_followup(interaction, "No devices are currently connected to Bot-Hosting Hub.")
        return
    if len(targets) == 1:
        dev = targets[0]
        resp = await _rpc(dev, cmd, args, timeout=timeout)
        embed, fobj = _build_embed_and_file(resp, f"{cmd.upper()} • {dev}")
        view = _device_action_view(resp.get("device") or dev) if attach_actions else None
        if cmd == "deltalink":
            key_url = str((resp.get("data") or {}).get("key_url") or "")
            view = _delta_key_view(resp.get("device") or dev, key_url)
        await _safe_followup(
            interaction,
            embed=embed,
            file=fobj if fobj else discord.utils.MISSING,
            view=view if view else discord.utils.MISSING,
        )
        return

    results = await asyncio.gather(*(_rpc(dev, cmd, args, timeout=timeout) for dev in targets))
    embeds = []
    files: List[discord.File] = []
    for dev, resp in zip(targets, results):
        em, fobj = _build_embed_and_file(resp, f"{cmd.upper()} • {dev}")
        embeds.append(em)
        if fobj is not None:
            files.append(fobj)
    for idx in range(0, len(embeds), 10):
        chunk_embeds = embeds[idx:idx + 10]
        chunk_files = files[idx:idx + 10]
        await _safe_followup(interaction, embeds=chunk_embeds, files=chunk_files if chunk_files else discord.utils.MISSING)


def register(bot: discord.Client) -> None:
    global _bot
    _bot = bot
    _load_config()
    bot.add_listener(_on_interaction, "on_interaction")
    tree = getattr(bot, "tree", None)
    if tree is None:
        print("[PILOT_BRIDGE] Bot has no app_commands tree!")
        return

    @tree.command(name="pilot_help", description="Show all Tae ni Tmaryz cloud phone slash commands")
    @app_commands.guild_only()
    async def cmd_pilot_help(interaction: discord.Interaction) -> None:
        if not await _guard(interaction):
            return
        if not await _safe_defer(interaction):
            return
        names = _device_names()
        dev_str = ", ".join(f"`{n}`" for n in names) if names else "_None connected yet_"
        em = discord.Embed(
            title="Tae ni Tmaryz • Bot-Hosting Slash Commands",
            description=(
                f"**Connected Devices ({len(names)}):** {dev_str}\n\n"
                "**Setup & Fleet**\n"
                "`/setup` • `/configure` • `/scan` • `/pilot_health` • `/logs` • `/rename` • `/sync_code` • `/pupdate` • `/reboot`\n\n"
                "**Roblox & Auto-Rejoin**\n"
                "`/checkstatus` • `/ss` • `/rejoin` • `/autorejoin` • `/pause` • `/resume` • `/arrange` • `/killall`\n\n"
                "**Delta & Nousigi**\n"
                "`/deltalink` • `/setkey` • `/check_delta` • `/nousigi` • `/check_nousigi` • `/changekey`\n\n"
                "**Accounts**\n"
                "`/login` • `/logout` • `/changeslot`"
            ),
            color=discord.Color.from_rgb(56, 189, 248),
        )
        await _safe_followup(interaction, embed=em)

    async def _do_pilot_setup(
        interaction: discord.Interaction,
        channel: Optional[discord.TextChannel] = None,
        delta_channel: Optional[discord.TextChannel] = None,
        delta_ping_role: Optional[str] = None,
        auto_ss_5m: Optional[bool] = None,
        allowed_roles: Optional[str] = None,
    ) -> None:
        if not await _guard(interaction):
            return
        if not await _safe_defer(interaction):
            return
        if channel is not None:
            _config["channel_id"] = channel.id
            try:
                hooks = await channel.webhooks()
                hook = next((h for h in hooks if h.name == "Tae ni Tmaryz"), None)
                if hook is None:
                    hook = await channel.create_webhook(name="Tae ni Tmaryz")
                _config["webhook_url"] = hook.url
            except Exception as e:
                print(f"[PILOT_BRIDGE] Webhook setup warning: {e}")
        if delta_channel is not None:
            _config["delta_channel_id"] = delta_channel.id
            try:
                hooks = await delta_channel.webhooks()
                hook = next((h for h in hooks if h.name == "Tae ni Tmaryz Delta"), None)
                if hook is None:
                    hook = await delta_channel.create_webhook(name="Tae ni Tmaryz Delta")
                _config["delta_webhook_url"] = hook.url
            except Exception as e:
                print(f"[PILOT_BRIDGE] Delta webhook setup warning: {e}")
        if delta_ping_role is not None:
            raw_ping = delta_ping_role.strip().replace("<@&", "").replace(">", "").strip()
            if raw_ping.lower() in ("clear", "none", "off", "0"):
                _config["delta_ping_role_id"] = ""
            elif raw_ping.isdigit():
                _config["delta_ping_role_id"] = raw_ping
        if auto_ss_5m is not None:
            _config["auto_ss_5m"] = bool(auto_ss_5m)
        if allowed_roles is not None:
            raw = allowed_roles.strip()
            if raw.lower() in ("clear", "none", "off", "0"):
                _config["allowed_role_ids"] = []
            else:
                _config["allowed_role_ids"] = [
                    r.strip().replace("<@&", "").replace(">", "")
                    for r in raw.replace(" ", ",").split(",")
                    if r.strip()
                ]
        _save_config()
        synced = await _broadcast_setup_sync()
        cid = int(_config.get("channel_id") or 0)
        dcid = int(_config.get("delta_channel_id") or 0)
        ping_role = str(_config.get("delta_ping_role_id") or "").strip()
        roles_disp = ", ".join(f"<@&{r}>" for r in _config.get("allowed_role_ids", [])) or "Admin / Server Default"
        em = discord.Embed(
            title="Tae ni Tmaryz Hub Setup Updated",
            description=f"Synced configuration to **{synced}** connected phone(s).",
            color=discord.Color.green(),
        )
        em.add_field(name="Alert / 5m SS Channel", value=f"<#{cid}>" if cid else "Not set", inline=True)
        em.add_field(name="Delta Key Link Channel", value=f"<#{dcid}>" if dcid else (f"<#{cid}> (fallback)" if cid else "Not set"), inline=True)
        em.add_field(name="Delta Key Ping Role", value=f"<@&{ping_role}>" if ping_role else "Disabled", inline=True)
        em.add_field(name="5-Min Auto-SS", value="Enabled" if _config.get("auto_ss_5m") else "Disabled", inline=True)
        em.add_field(name="Allowed Roles", value=roles_disp, inline=False)
        await _safe_followup(interaction, embed=em)

    @tree.command(name="pilot_setup", description="Configure 5m Auto-SS channel, Delta Key channel + role ping, and allowed Roles")
    @app_commands.guild_only()
    @app_commands.describe(
        channel="Channel where 5m Auto-SS & disconnect alerts will be sent",
        delta_channel="Channel where Delta Key Links + Put Delta Key button will be sent",
        delta_ping_role="Role ID to ping when sending Delta Key Link (default 1381256734403854436)",
        auto_ss_5m="Enable or disable 5-minute whole-device screenshots",
        allowed_roles="Comma-separated Role IDs (or 'clear' to remove role lock)",
    )
    async def cmd_pilot_setup(
        interaction: discord.Interaction,
        channel: Optional[discord.TextChannel] = None,
        delta_channel: Optional[discord.TextChannel] = None,
        delta_ping_role: Optional[str] = None,
        auto_ss_5m: Optional[bool] = None,
        allowed_roles: Optional[str] = None,
    ) -> None:
        await _do_pilot_setup(interaction, channel, delta_channel, delta_ping_role, auto_ss_5m, allowed_roles)

    if tree.get_command("setup") is None:
        @tree.command(name="setup", description="Configure 5m Auto-SS channel, Delta Key channel + Put Delta Key button, and Roles")
        @app_commands.guild_only()
        @app_commands.describe(
            channel="Channel where 5m Auto-SS & disconnect alerts will be sent",
            delta_channel="Channel where Delta Key Links + Put Delta Key button will be sent",
            delta_ping_role="Role ID to ping when sending Delta Key Link (default 1381256734403854436)",
            auto_ss_5m="Enable or disable 5-minute whole-device screenshots",
            allowed_roles="Comma-separated Role IDs (or 'clear' to remove role lock)",
        )
        async def cmd_setup_alias(
            interaction: discord.Interaction,
            channel: Optional[discord.TextChannel] = None,
            delta_channel: Optional[discord.TextChannel] = None,
            delta_ping_role: Optional[str] = None,
            auto_ss_5m: Optional[bool] = None,
            allowed_roles: Optional[str] = None,
        ) -> None:
            await _do_pilot_setup(interaction, channel, delta_channel, delta_ping_role, auto_ss_5m, allowed_roles)

    @tree.command(name="configure", description="Configure ALL devices or one phone (games, per-account places, Anti-AFK)")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    @app_commands.describe(device="Pick 'all' for all connected devices, or choose a specific device")
    async def cmd_configure(interaction: discord.Interaction, device: str = "all") -> None:
        if not await _guard(interaction):
            return
        if not await _safe_defer(interaction):
            return
        em, view = await _apply_config_and_render(device, None)
        await _safe_followup(interaction, embed=em, view=view)

    @tree.command(name="scan", description="Scan all connected phones or inspect a device's clones")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    async def cmd_scan(interaction: discord.Interaction, device: Optional[str] = None) -> None:
        if not await _guard(interaction):
            return
        if not device or device.lower() == "all":
            if not await _safe_defer(interaction):
                return
            names = _device_names()
            if not names:
                await _safe_followup(interaction, "No cloud phones are currently connected to Bot-Hosting Hub.")
                return
            em = discord.Embed(
                title=f"Connected Cloud Phones ({len(names)})",
                color=discord.Color.from_rgb(56, 189, 248),
            )
            for name in names[:25]:
                sess = _devices[name]
                rj_txt = "Paused" if sess.rejoin_paused else ("Running" if sess.rejoin_running else ("Armed" if sess.rejoin_enabled else "Idle"))
                age = int(max(0, time.time() - sess.last_seen))
                em.add_field(
                    name=f"📱 {name} ({sess.version or 'v?'})",
                    value=f"Slots: **{len(sess.slots)}** · Rejoin: **{rj_txt}** · Ping: **{age}s** ago",
                    inline=False,
                )
            view = _device_action_view(names[0]) if len(names) == 1 else discord.utils.MISSING
            await _safe_followup(interaction, embed=em, view=view)
            return
        await _run_single_or_all(interaction, device, "scan", attach_actions=True)

    @tree.command(name="pilot_health", description="Check hardware, memory, battery, and rejoiner health")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    async def cmd_health(interaction: discord.Interaction, device: str) -> None:
        await _run_single_or_all(interaction, device, "health")

    @tree.command(name="checkstatus", description="Check account status instantly (with Screenshot button below)")
    @app_commands.guild_only()
    @app_commands.autocomplete(account=_account_autocomplete, device=_device_autocomplete)
    @app_commands.describe(
        account="Roblox username — automatically searches ALL connected UGPhones!",
        device="Optional: specific device or 'all' (leave blank to auto-find account across all phones)",
    )
    async def cmd_checkstatus(
        interaction: discord.Interaction,
        account: Optional[str] = None,
        device: Optional[str] = None,
    ) -> None:
        if not await _guard(interaction):
            return
        acct = (account or "").strip()
        dev = (device or "").strip()

        # If account is given and device is omitted (or 'all'), auto-locate which UGPhone has that account!
        if acct and (not dev or dev.lower() == "all"):
            if not await _safe_defer(interaction):
                return
            matched_devs = await _find_devices_for_account(acct)
            if not matched_devs:
                online = _device_names()
                checked = ", ".join(f"`{d}`" for d in online) if online else "_none online_"
                em = discord.Embed(
                    title="⚠️ Account Not Found Across Fleet",
                    description=f"Could not find `{acct}` on any connected UGPhone.\n**Checked:** {checked}",
                    color=discord.Color.orange(),
                )
                await _safe_followup(interaction, embed=em)
                return
            target_dev = matched_devs[0]
            resp = await _rpc(target_dev, "checkstatus", {"account": acct, "with_screenshot": False}, timeout=35.0)
            embed, fobj = _build_embed_and_file(resp, f"CHECKSTATUS • {target_dev}")
            resolved_user = str((resp.get("data") or {}).get("user") or acct)
            view = _checkstatus_view(resp.get("device") or target_dev, resolved_user)
            await _safe_followup(
                interaction,
                embed=embed,
                file=fobj if fobj else discord.utils.MISSING,
                view=view,
            )
            return

        target = dev if dev else "all"
        if target.lower() != "all":
            if not await _safe_defer(interaction):
                return
            args = {"with_screenshot": False}
            if acct:
                args["account"] = acct
            resp = await _rpc(target, "checkstatus", args, timeout=35.0)
            embed, fobj = _build_embed_and_file(resp, f"CHECKSTATUS • {target}")
            resolved_user = str((resp.get("data") or {}).get("user") or acct)
            view = _checkstatus_view(resp.get("device") or target, resolved_user)
            await _safe_followup(
                interaction,
                embed=embed,
                file=fobj if fobj else discord.utils.MISSING,
                view=view,
            )
            return

        args = {"account": acct, "with_screenshot": False} if acct else {"with_screenshot": False}
        await _run_single_or_all(interaction, target, "checkstatus", args, timeout=45.0, attach_actions=False)

    @tree.command(name="ss", description="Take whole-device or specific slot screenshot")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete, slot=_slot_autocomplete)
    @app_commands.describe(
        device="Target UGPhone device or 'all'",
        slot="Optional: specific slot (1-4, clienv-clieny, or username) for maximized clone capture",
    )
    async def cmd_ss(interaction: discord.Interaction, device: str, slot: Optional[str] = None) -> None:
        args = _build_slot_target_args(device, slot)
        await _run_single_or_all(interaction, device, "ss", args, timeout=75.0)

    @tree.command(name="rejoin", description="Rejoin all Roblox clones or ONLY a specific slot")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete, slot=_slot_autocomplete)
    @app_commands.describe(
        device="Target UGPhone device or 'all'",
        slot="Specific slot (1-4, clienv-clieny, or username) — leave blank to rejoin all slots",
    )
    async def cmd_rejoin(interaction: discord.Interaction, device: str, slot: Optional[str] = None) -> None:
        args = _build_slot_target_args(device, slot)
        await _run_single_or_all(interaction, device, "rejoin", args, timeout=90.0)

    @tree.command(name="autorejoin", description="Start, stop, or check Auto-Rejoin status")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    @app_commands.choices(mode=[
        app_commands.Choice(name="on", value="on"),
        app_commands.Choice(name="off", value="off"),
        app_commands.Choice(name="status", value="status"),
    ])
    async def cmd_autorejoin(interaction: discord.Interaction, device: str, mode: str) -> None:
        await _run_single_or_all(interaction, device, "autorejoin", {"action": mode})

    @tree.command(name="pause", description="Pause Auto-Rejoin on device or account/slot")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    async def cmd_pause(interaction: discord.Interaction, device: str, account: Optional[str] = None) -> None:
        args = {"account": account} if account else {}
        await _run_single_or_all(interaction, device, "pause", args)

    @tree.command(name="resume", description="Resume Auto-Rejoin on device or account/slot")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    async def cmd_resume(interaction: discord.Interaction, device: str, account: Optional[str] = None) -> None:
        args = {"account": account} if account else {}
        await _run_single_or_all(interaction, device, "resume", args)

    @tree.command(name="arrange", description="Fix and re-tile Roblox clone window positions")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    async def cmd_arrange(interaction: discord.Interaction, device: str) -> None:
        await _run_single_or_all(interaction, device, "arrange", timeout=45.0)

    @tree.command(name="killall", description="Force-stop all Roblox instances on device")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    async def cmd_killall(interaction: discord.Interaction, device: str) -> None:
        await _run_single_or_all(interaction, device, "killall")

    @tree.command(name="logs", description="Read latest console logs from device")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_single_device_autocomplete)
    async def cmd_logs(interaction: discord.Interaction, device: str) -> None:
        await _run_single_or_all(interaction, device, "logs")

    @tree.command(name="deltalink", description="Capture Delta key link and post Put Delta Key button")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_single_device_autocomplete)
    async def cmd_deltalink(interaction: discord.Interaction, device: str) -> None:
        await _run_single_or_all(interaction, device, "deltalink", timeout=60.0)

    @tree.command(name="setkey", description="Write and activate a Delta key on device")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_single_device_autocomplete)
    async def cmd_setkey(interaction: discord.Interaction, device: str, key: str) -> None:
        await _run_single_or_all(interaction, device, "activate_delta_key", {"key": key}, timeout=90.0)

    @tree.command(name="check_delta", description="Inspect Delta executor & autoexecute status")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_single_device_autocomplete)
    async def cmd_check_delta(interaction: discord.Interaction, device: str) -> None:
        await _run_single_or_all(interaction, device, "check_delta")

    async def _nousigi_target_autocomplete(
        interaction: discord.Interaction,
        current: str,
    ) -> List[app_commands.Choice[str]]:
        cur = (current or "").strip().lower()
        choices: List[app_commands.Choice[str]] = []
        seen: set = set()
        if not cur or "all".startswith(cur):
            choices.append(app_commands.Choice(name="all (All Connected Devices)", value="all"))
            seen.add("all")
        for d in _device_names():
            if not cur or cur in d.lower():
                if d.lower() not in seen:
                    choices.append(app_commands.Choice(name=f"📱 {d}", value=d))
                    seen.add(d.lower())
        for d in _device_names():
            sess = _devices.get(d)
            if not sess:
                continue
            for s in (sess.slots or []):
                u = str(s.get("user") or "").strip()
                if u and u.lower() != "empty" and u.lower() not in seen:
                    if not cur or cur in u.lower() or cur in d.lower():
                        choices.append(app_commands.Choice(name=f"👤 {u} ({d})", value=u))
                        seen.add(u.lower())
                if len(choices) >= 25:
                    break
            if len(choices) >= 25:
                break
        return choices[:25]

    @tree.command(name="nousigi", description="Configure Nousigi Hub tabs/toggles or Import/Export getgenv().Config remotely")
    @app_commands.guild_only()
    @app_commands.autocomplete(target=_nousigi_target_autocomplete)
    @app_commands.describe(
        target="Account username (auto-finds UGPhone), Device name, or 'all' for all connected phones",
        config_file="Optional: attach a Nousigi exported .txt/.lua (getgenv().Config) or .json file to import",
        game="Optional game suffix (default: AnimeAdventures)",
    )
    async def cmd_nousigi(
        interaction: discord.Interaction,
        target: str,
        config_file: Optional[discord.Attachment] = None,
        game: Optional[str] = None,
    ) -> None:
        await _handle_cmd_nousigi(interaction, target, config_file=config_file, game=(game or "AnimeAdventures").strip() or "AnimeAdventures")

    @tree.command(name="check_nousigi", description="Check Nousigi configuration status on device")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_single_device_autocomplete)
    async def cmd_check_nousigi(interaction: discord.Interaction, device: str) -> None:
        await _run_single_or_all(interaction, device, "check_nousigi")

    @tree.command(name="changekey", description="Update Nousigi key across clones")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    async def cmd_changekey(interaction: discord.Interaction, device: str, key: str) -> None:
        await _run_single_or_all(interaction, device, "change_nousigi_key", {"key": key})

    @tree.command(name="login", description="Auto-login Roblox account into a clone slot")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_single_device_autocomplete)
    async def cmd_login(
        interaction: discord.Interaction,
        device: str,
        username: str,
        password: str,
        slot: Optional[str] = None,
        backup_code: Optional[str] = None,
    ) -> None:
        if not await _guard(interaction):
            return
        await interaction.response.defer(ephemeral=True, thinking=True)
        args: Dict[str, Any] = {
            "username": username,
            "password": password,
            "slot": slot or "",
            "backup_code": backup_code or "",
        }
        resp = await _rpc(device, "login", args, timeout=120.0)
        em, _ = _build_embed_and_file(resp, f"Login • {device}")
        await interaction.followup.send(embed=em, ephemeral=True)

    @tree.command(name="logout", description="Wipe Roblox session on all slots or one account/slot")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_single_device_autocomplete)
    async def cmd_logout(interaction: discord.Interaction, device: str, target: str = "all") -> None:
        await _run_single_or_all(interaction, device, "wipe", {"target": target, "delete": False}, timeout=45.0)

    @tree.command(name="changeslot", description="Transfer Roblox account & Nousigi configs between phones/slots")
    @app_commands.guild_only()
    @app_commands.autocomplete(source_device=_single_device_autocomplete, target_device=_single_device_autocomplete)
    async def cmd_changeslot(
        interaction: discord.Interaction,
        source_device: str,
        account: str,
        target_device: str,
        target_slot: Optional[str] = None,
    ) -> None:
        if not await _guard(interaction):
            return
        await interaction.response.defer(thinking=True)
        pack = await _rpc(source_device, "xfer_pack", {"account": account}, timeout=60.0)
        data = pack.get("data") if isinstance(pack.get("data"), dict) else {}
        bundle = str(data.get("bundle_b64") or "")
        user = str(data.get("user") or account)
        if not pack.get("ok") or not bundle:
            em, _ = _build_embed_and_file(pack, f"Transfer Pack Failed • {source_device}")
            await interaction.followup.send(embed=em)
            return
        uargs: Dict[str, Any] = {
            "user": user,
            "dst_slot": target_slot or "",
            "bundle_b64": bundle,
        }
        unpack = await _rpc(target_device, "xfer_unpack", uargs, timeout=60.0)
        em, _ = _build_embed_and_file(unpack, f"Slot Transfer: {source_device} -> {target_device}")
        await interaction.followup.send(embed=em)

    @tree.command(name="rename", description="Rename a connected cloud phone")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_single_device_autocomplete)
    async def cmd_rename(interaction: discord.Interaction, device: str, new_name: str) -> None:
        await _run_single_or_all(interaction, device, "rename", {"new_name": new_name})

    @tree.command(name="reboot", description="Reboot a connected cloud phone")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_single_device_autocomplete)
    async def cmd_reboot(interaction: discord.Interaction, device: str) -> None:
        await _run_single_or_all(interaction, device, "reboot")

    @tree.command(name="pupdate", description="Trigger OTA APK update on device")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    async def cmd_pupdate(interaction: discord.Interaction, device: str, url: Optional[str] = None) -> None:
        # Always default to direct GitHub CDN APK URL so even older app versions bypass api.github.com 60/hr IP rate limits!
        target_url = (url or "").strip() or "https://github.com/Zymart/pilotapp/releases/download/latest/app-debug.apk"
        args = {"url": target_url}
        await _run_single_or_all(interaction, device, "pupdate", args, timeout=90.0)

    @tree.command(name="sync_code", description="Push PILOT: config sync code to device")
    @app_commands.guild_only()
    @app_commands.autocomplete(device=_device_autocomplete)
    async def cmd_sync_code(interaction: discord.Interaction, device: str, code: str) -> None:
        await _run_single_or_all(interaction, device, "sync_code", {"code": code})

    @tree.command(name="dlgofile", description="Browse a GoFile link/folder, pick 1-25 APKs/files, and auto-install in-place")
    @app_commands.guild_only()
    @app_commands.describe(
        link="GoFile link or folder code (e.g. https://gofile.io/d/y5NcSS)",
        device="Target device or 'all' for all connected devices",
        password="Optional GoFile folder password (if locked)",
    )
    @app_commands.autocomplete(device=_device_autocomplete)
    async def cmd_dlgofile(
        interaction: discord.Interaction,
        link: str,
        device: str,
        password: Optional[str] = None,
    ) -> None:
        if not await _guard(interaction):
            return
        await interaction.response.defer(thinking=True)
        content_id = _gofile_parse_content_id(link)
        if not content_id:
            await interaction.followup.send(
                embed=discord.Embed(
                    title="❌ Invalid GoFile Link",
                    description="Please provide a valid GoFile link like `https://gofile.io/d/y5NcSS` or folder code.",
                    color=0xEF4444,
                )
            )
            return

        if device.strip().lower() != "all":
            matched_sess = _find_device(device)
            if not matched_sess:
                await interaction.followup.send(
                    embed=discord.Embed(
                        title="❌ Device Offline",
                        description=f"Device `{device}` is not currently connected.",
                        color=0xEF4444,
                    )
                )
                return
            target_dev = matched_sess.name
        else:
            if not _device_names():
                await interaction.followup.send(
                    embed=discord.Embed(
                        title="❌ No Devices Connected",
                        description="No cloud phones are connected right now.",
                        color=0xEF4444,
                    )
                )
                return
            target_dev = "all"

        ok, res, err = await _gofile_fetch_contents(content_id, password=password or "", preferred_device=target_dev)
        if not ok or res is None:
            await interaction.followup.send(
                embed=discord.Embed(
                    title="❌ GoFile Fetch Failed",
                    description=f"Could not read GoFile `{content_id}`:\n`{err}`",
                    color=0xEF4444,
                )
            )
            return

        view = GoFileBrowserView(
            owner_id=interaction.user.id,
            target_device=target_dev,
            root_id=content_id,
            password=password or "",
            initial_data=res,
        )
        await interaction.followup.send(embed=view.build_embed(), view=view)


# ==============================================================================
# GOFILE API CLIENT + INTERACTIVE MULTI-SELECT FOLDER/FILE BROWSER (/dlgofile)
# ==============================================================================
_GOFILE_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)
_GOFILE_LANG = "en-US"
_gofile_token_cache: Dict[str, Any] = {"token": "", "ts": 0.0}
_gofile_wt_mode_cache: Dict[str, Any] = {"mode": None, "ts": 0.0}  # ("dyn", salt) or ("static", wt)
_gofile_hub_blocked_until: float = 0.0
_gofile_folder_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
_gofile_fast_device: str = ""


def _gofile_parse_content_id(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return ""
    m = re.search(r"gofile\.io/d/([A-Za-z0-9_-]+)", s, re.IGNORECASE)
    if m:
        return m.group(1)
    m2 = re.search(r"/contents/([A-Za-z0-9_-]+)", s, re.IGNORECASE)
    if m2:
        return m2.group(1)
    if re.fullmatch(r"[A-Za-z0-9_-]{4,64}", s):
        return s
    return ""


def _gofile_natural_key(name: str) -> List[Any]:
    return [int(p) if p.isdigit() else p.lower() for p in re.split(r"(\d+)", name or "")]


def _gofile_fmt_size(size_bytes: int) -> str:
    if size_bytes <= 0:
        return "?"
    if size_bytes >= 1024 * 1024 * 1024:
        return f"{size_bytes / (1024 ** 3):.2f} GB"
    if size_bytes >= 1024 * 1024:
        return f"{size_bytes / (1024 ** 2):.1f} MB"
    if size_bytes >= 1024:
        return f"{size_bytes / 1024:.0f} KB"
    return f"{size_bytes} B"


def _gofile_calc_dynamic_wt(token: str, salt: str) -> str:
    slot = int(time.time()) // 14400
    raw = f"{_GOFILE_UA}::{_GOFILE_LANG}::{token}::{slot}::{salt}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


async def _gofile_get_guest_token(http: aiohttp.ClientSession, force_new: bool = False) -> str:
    now = time.time()
    env_tok = os.environ.get("GOFILE_API_TOKEN", "").strip()
    if env_tok:
        return env_tok
    cached_tok = str(_gofile_token_cache.get("token") or "").strip()
    if not force_new and cached_tok and (now - float(_gofile_token_cache.get("ts") or 0.0)) < 14400.0:
        return cached_tok

    headers = {
        "User-Agent": _GOFILE_UA,
        "Origin": "https://gofile.io",
        "Referer": "https://gofile.io/",
        "Accept": "application/json, */*",
        "Content-Type": "application/json",
    }
    last_reason = "no response"
    # Try POST /accounts (with json={}) twice, then fallback GET /createAccount
    attempts = [
        ("POST", "https://api.gofile.io/accounts"),
        ("POST", "https://api.gofile.io/accounts"),
        ("GET", "https://api.gofile.io/createAccount"),
    ]
    for idx, (method, url) in enumerate(attempts):
        if idx > 0:
            await asyncio.sleep(0.8)
        try:
            kwargs: Dict[str, Any] = {"headers": headers, "timeout": aiohttp.ClientTimeout(total=10)}
            if method == "POST":
                kwargs["json"] = {}
            async with http.request(method, url, **kwargs) as resp:
                txt = await resp.text(errors="ignore")
                try:
                    body = json.loads(txt)
                except Exception:
                    last_reason = f"HTTP {resp.status}: {txt[:80]}"
                    continue
                if body.get("status") == "ok" and isinstance(body.get("data"), dict):
                    tok = str(body["data"].get("token") or "").strip()
                    if tok:
                        _gofile_token_cache["token"] = tok
                        _gofile_token_cache["ts"] = time.time()
                        return tok
                last_reason = f"HTTP {resp.status} status={body.get('status')}"
        except Exception as e:
            last_reason = f"{type(e).__name__}: {e}".strip(": ")

    # If refresh failed (e.g. GoFile rate-limited new guest accounts) but we already had a working cached token, keep it!
    if cached_tok:
        return cached_tok
    raise RuntimeError(f"Failed to obtain GoFile guest account token ({last_reason})")


def _gofile_parse_payload_items(
    payload: Dict[str, Any],
    fallback_id: str,
    token: str,
) -> Dict[str, Any]:
    folders: List[Dict[str, Any]] = []
    files: List[Dict[str, Any]] = []
    if payload.get("type") == "file" and payload.get("link"):
        files.append({
            "id": str(payload.get("id") or fallback_id),
            "name": str(payload.get("name") or f"{fallback_id}.apk"),
            "size": int(payload.get("size") or 0),
            "link": str(payload.get("link") or ""),
        })
    else:
        raw_ch = payload.get("children") or payload.get("contents") or {}
        iter_items = raw_ch.values() if isinstance(raw_ch, dict) else (raw_ch if isinstance(raw_ch, list) else [])
        for it in iter_items:
            if not isinstance(it, dict):
                continue
            itype = str(it.get("type") or "").lower()
            if itype == "folder":
                fid = str(it.get("id") or it.get("code") or "")
                fcode = str(it.get("code") or it.get("id") or "")
                nested_ch = it.get("children") or it.get("contents")
                folders.append({
                    "id": fid,
                    "code": fcode,
                    "name": str(it.get("name") or "Folder"),
                    "child_count": int(it.get("childrenCount") or (len(nested_ch) if isinstance(nested_ch, (dict, list)) else 0) or 0),
                    "inline_payload": it if isinstance(nested_ch, (dict, list)) and len(nested_ch) > 0 else None,
                })
            elif itype == "file":
                link = str(it.get("link") or "").strip()
                if link:
                    files.append({
                        "id": str(it.get("id") or ""),
                        "name": str(it.get("name") or "file"),
                        "size": int(it.get("size") or 0),
                        "link": link,
                    })

    folders.sort(key=lambda x: _gofile_natural_key(x["name"]))
    files.sort(key=lambda x: _gofile_natural_key(x["name"]))
    return {
        "id": str(payload.get("id") or fallback_id),
        "code": str(payload.get("code") or fallback_id),
        "name": str(payload.get("name") or fallback_id),
        "folders": folders,
        "files": files,
        "token": token,
        "ua": _GOFILE_UA,
    }


async def _gofile_collect_wt_candidates(http: aiohttp.ClientSession, token: str) -> List[Tuple[Tuple[str, str], str]]:
    """Returns ordered [(mode_key, wt_value), ...] supporting dynamic SHA-256 wt.obf.js & static config.js wt."""
    modes: List[Tuple[str, str]] = []
    cached = _gofile_wt_mode_cache.get("mode")
    if cached and (time.time() - float(_gofile_wt_mode_cache.get("ts") or 0.0)) < 10800.0:
        modes.append(cached)

    env_salt = os.environ.get("GOFILE_WT_SALT", "").strip()
    if env_salt:
        modes.append(("dyn", env_salt))
    for s in ("5d4f7g8sd45fsd", "9844d94d963d30", "12af056dacea0b", "gf2026x"):
        modes.append(("dyn", s))

    # Live scrape GoFile config.js & wt.obf.js in case GoFile rotated salt or static wt
    static_wts: List[str] = []
    for js_url in ("https://gofile.io/dist/js/config.js", "https://gofile.io/dist/js/wt.obf.js"):
        try:
            async with http.get(js_url, headers={"User-Agent": _GOFILE_UA}, timeout=12) as r:
                if r.status == 200:
                    txt = await r.text(errors="ignore")
                    m_wt = re.search(r'wt["\']?\s*[:=]\s*["\']([A-Za-z0-9_-]{6,32})["\']', txt)
                    if m_wt:
                        static_wts.append(m_wt.group(1))
                    # Look for 10-16 char hex/alnum salt literals in wt.obf.js
                    for sm in re.findall(r'["\']([0-9a-f]{12,16})["\']', txt):
                        modes.append(("dyn", sm))
        except Exception:
            pass

    for swt in static_wts + ["4fd6sg89d7s6"]:
        modes.append(("static", swt))

    seen = set()
    out: List[Tuple[Tuple[str, str], str]] = []
    for m in modes:
        if m in seen:
            continue
        seen.add(m)
        wt_val = _gofile_calc_dynamic_wt(token, m[1]) if m[0] == "dyn" else m[1]
        out.append((m, wt_val))
    return out


async def _gofile_fetch_via_phone(
    content_id: str,
    password: str = "",
    fallback_id: str = "",
    preferred_device: str = "all",
) -> Tuple[bool, Optional[Dict[str, Any]], str]:
    """Races up to 3 connected UGPhones in parallel (preferring the sticky fastest v2.1.6+ phone) for <2s GoFile browse."""
    global _gofile_fast_device
    all_devs = _device_names()
    candidates: List[str] = []
    if _gofile_fast_device and _gofile_fast_device in _devices:
        candidates.append(_gofile_fast_device)
    if preferred_device and preferred_device.lower() != "all":
        s = _find_device(preferred_device)
        if s is not None and s.name not in candidates:
            candidates.append(s.name)
    # Prefer v2.1.6+ first (instant static-first wt), then v2.1.5+
    v216 = [d for d in all_devs if d not in candidates and _devices.get(d) and str(_devices[d].version or "") >= "v2.1.6"]
    v215 = [d for d in all_devs if d not in candidates and d not in v216 and _devices.get(d) and str(_devices[d].version or "") >= "v2.1.5"]
    candidates.extend(v216[:3])
    candidates.extend(v215[:3])
    if not candidates:
        return False, None, "No v2.1.5+ UGPhone connected to proxy GoFile"

    # Race top 3 phones in parallel — return the VERY FIRST one that succeeds!
    race_devs = candidates[:3]
    t0 = time.time()
    rpc_args = {"content_id": content_id, "fallback_id": fallback_id, "password": password}

    async def _one(dev_name: str) -> Tuple[str, Dict[str, Any]]:
        r = await _rpc(dev_name, "gofile_browse", rpc_args, timeout=18.0)
        return dev_name, r

    tasks = [asyncio.create_task(_one(d)) for d in race_devs]
    last_err = "GoFile phone proxy timed out"
    try:
        for fut in asyncio.as_completed(tasks):
            try:
                dev, resp = await fut
            except Exception as e:
                last_err = str(e)
                continue
            if resp.get("ok") and isinstance(resp.get("data"), dict):
                d = resp["data"]
                payload = d.get("payload")
                if isinstance(payload, dict):
                    _gofile_fast_device = dev
                    tok = str(d.get("token") or "")
                    cid = str(d.get("cid") or content_id)
                    if tok:
                        _gofile_token_cache["token"] = tok
                        _gofile_token_cache["ts"] = time.time()
                    dt = time.time() - t0
                    print(f"[GOFILE] Browsed {cid} via {dev} in {dt:.2f}s (mode={d.get('wt_mode', '?')})")
                    parsed = _gofile_parse_payload_items(payload, cid, tok)
                    # Background-prefetch up to 4 subfolders immediately so clicking a subfolder is INSTANT!
                    subfolders = parsed.get("folders") or []
                    if subfolders and len(subfolders) <= 4:
                        for sf in subfolders:
                            sf_code = str(sf.get("code") or sf.get("id") or "")
                            sf_id = str(sf.get("id") or "")
                            if sf_code and f"{sf_code}|{password.strip()}" not in _gofile_folder_cache:
                                asyncio.create_task(_gofile_prefetch_subfolder(dev, sf_code, sf_id, password))
                    return True, parsed, ""
            body = str(resp.get("body") or "").strip()
            if body and "Unsupported command" not in body:
                last_err = f"{dev}: {body}"
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()
    return False, None, last_err


async def _gofile_prefetch_subfolder(dev: str, sf_code: str, sf_id: str, password: str) -> None:
    try:
        cache_key = f"{sf_code}|{password.strip()}"
        if cache_key in _gofile_folder_cache:
            return
        resp = await _rpc(
            dev,
            "gofile_browse",
            {"content_id": sf_code, "fallback_id": sf_id, "password": password},
            timeout=15.0,
        )
        if resp.get("ok") and isinstance(resp.get("data"), dict):
            d = resp["data"]
            payload = d.get("payload")
            if isinstance(payload, dict):
                tok = str(d.get("token") or _gofile_token_cache.get("token") or "")
                cid = str(d.get("cid") or sf_code)
                parsed = _gofile_parse_payload_items(payload, cid, tok)
                _gofile_folder_cache[cache_key] = (time.time(), parsed)
                if sf_id and sf_id != sf_code:
                    _gofile_folder_cache[f"{sf_id}|{password.strip()}"] = (time.time(), parsed)
                print(f"[GOFILE] Prefetched subfolder {parsed.get('name')} ({len(parsed.get('files') or [])} files) via {dev}")
    except Exception:
        pass


async def _gofile_fetch_contents(
    content_id: str,
    password: str = "",
    fallback_id: str = "",
    preferred_device: str = "all",
) -> Tuple[bool, Optional[Dict[str, Any]], str]:
    global _gofile_hub_blocked_until
    cids: List[str] = []
    for raw_id in (content_id, fallback_id):
        parsed = _gofile_parse_content_id(raw_id)
        if parsed and parsed not in cids:
            cids.append(parsed)
    if not cids:
        return False, None, "Invalid GoFile content ID"

    # Instant 5-minute folder cache (so clicking Back / re-opening Delta Global is <100ms!)
    now = time.time()
    cache_key = f"{cids[0]}|{password.strip()}"
    cached_entry = _gofile_folder_cache.get(cache_key)
    if cached_entry and (now - cached_entry[0]) < 300.0:
        return True, cached_entry[1], ""

    # Fast path: if any v2.1.5+ UGPhone is connected (which can reach GoFile in ~1-2s directly
    # without hitting Bot-Hosting's blocked/slow datacenter IP!), use phone proxy FIRST!
    has_v215_phone = any(
        _devices.get(d) is not None and str(_devices[d].version or "") >= "v2.1.5"
        for d in _device_names()
    )
    if has_v215_phone or now < _gofile_hub_blocked_until:
        p_ok, p_data, p_err = await _gofile_fetch_via_phone(
            cids[0],
            password=password,
            fallback_id=(cids[1] if len(cids) > 1 else ""),
            preferred_device=preferred_device,
        )
        if p_ok and p_data is not None:
            _gofile_folder_cache[cache_key] = (time.time(), p_data)
            return True, p_data, ""
        if now < _gofile_hub_blocked_until:
            return False, None, f"Phone proxy: {p_err}"

    params: Dict[str, str] = {
        "cache": "true",
        "contentFilter": "",
        "page": "1",
        "pageSize": "1000",
        "sortField": "name",
        "sortDirection": "1",
    }
    if password.strip():
        params["password"] = hashlib.sha256(password.strip().encode("utf-8")).hexdigest()

    last_err = "Unknown GoFile API error"
    # Force IPv4 on Bot-Hosting with snappy 5s timeout so we never stall 30s on blocked datacenter IPs
    connector = aiohttp.TCPConnector(family=socket.AF_INET)
    async with aiohttp.ClientSession(connector=connector) as http:
        token = ""
        try:
            token = await _gofile_get_guest_token(http, force_new=False)
        except Exception as e:
            last_err = str(e)
            if "Timeout" in last_err:
                _gofile_hub_blocked_until = time.time() + 3600.0

        if token:
            for token_try in range(2):
                if token_try > 0:
                    try:
                        new_tok = await _gofile_get_guest_token(http, force_new=True)
                        if not new_tok or new_tok == token:
                            break
                        token = new_tok
                    except Exception:
                        break

                candidates = await _gofile_collect_wt_candidates(http, token)
                for cid in cids:
                    for mode_key, wt_val in candidates:
                        headers = {
                            "User-Agent": _GOFILE_UA,
                            "Accept": "*/*",
                            "Accept-Language": f"{_GOFILE_LANG},en;q=0.5",
                            "Authorization": f"Bearer {token}",
                            "X-Website-Token": wt_val,
                            "X-BL": _GOFILE_LANG,
                            "Origin": "https://gofile.io",
                            "Referer": "https://gofile.io/",
                        }
                        url = f"https://api.gofile.io/contents/{cid}"
                        try:
                            async with http.get(url, headers=headers, params=params, timeout=aiohttp.ClientTimeout(total=8)) as resp:
                                data = await resp.json(content_type=None)
                        except Exception as e:
                            last_err = f"Network error ({type(e).__name__}): {e}".strip(": ")
                            continue

                        status = str(data.get("status") or "")
                        if status == "ok" and isinstance(data.get("data"), dict):
                            _gofile_wt_mode_cache["mode"] = mode_key
                            _gofile_wt_mode_cache["ts"] = time.time()
                            parsed_res = _gofile_parse_payload_items(data["data"], cid, token)
                            _gofile_folder_cache[cache_key] = (time.time(), parsed_res)
                            return True, parsed_res, ""

                        last_err = f"{status or f'HTTP {resp.status}'} (id={cid})"
                        if status in ("error-passwordRequired", "error-passwordWrong"):
                            return False, None, f"GoFile returned `{status}`"
                        if status in ("error-notFound", "error-notPublic", "error-notOwner"):
                            break
                        if status in ("error-notPremium", "error-wt", "error-rateLimit"):
                            continue
                _gofile_wt_mode_cache["mode"] = None

    # Fallback: proxy GoFile folder listing through a connected UGPhone!
    p_ok, p_data, p_err = await _gofile_fetch_via_phone(
        cids[0],
        password=password,
        fallback_id=(cids[1] if len(cids) > 1 else ""),
        preferred_device=preferred_device,
    )
    if p_ok and p_data is not None:
        _gofile_folder_cache[cache_key] = (time.time(), p_data)
        return True, p_data, ""
    return False, None, f"Hub: {last_err} | Phone proxy: {p_err}"


class GoFileProgressView(discord.ui.View):
    def __init__(self, target_devices: List[str], file_names: List[str]) -> None:
        super().__init__(timeout=900.0)
        self.target_devices = target_devices
        self.file_names = file_names

    @discord.ui.button(label="Check Install Progress", style=discord.ButtonStyle.primary, emoji="📊")
    async def btn_progress(self, interaction: discord.Interaction, _: discord.ui.Button) -> None:
        if not await _guard(interaction):
            return
        await interaction.response.defer(thinking=True)
        devs = [d for d in self.target_devices if d in _devices]
        if not devs:
            await interaction.followup.send("No target devices are currently connected.", ephemeral=True)
            return
        results = await asyncio.gather(*[_rpc(d, "gofile_install_status", {}, timeout=10.0) for d in devs])
        lines: List[str] = []
        for d, r in zip(devs, results):
            if not r.get("ok"):
                lines.append(f"❌ **{d}** — `{r.get('body') or 'Offline / old app (update to v2.1.2+)'}`")
            else:
                body = str(r.get("body") or "").strip().replace("\n", " | ")
                lines.append(f"**{d}** — {body[:180]}")
        desc = "\n".join(lines)
        if len(desc) > 3900:
            desc = desc[:3880] + "\n... *(truncated)*"
        em = discord.Embed(
            title=f"📊 GoFile Install Progress ({len(devs)} device(s))",
            description=desc,
            color=0x38BDF8,
        )
        em.set_footer(text=f"Files: {', '.join(self.file_names[:5])}" + (f" +{len(self.file_names)-5} more" if len(self.file_names) > 5 else ""))
        await interaction.followup.send(embed=em, view=self)


class GoFileBrowserView(discord.ui.View):
    PAGE_SIZE = 25

    def __init__(
        self,
        owner_id: int,
        target_device: str,
        root_id: str,
        password: str,
        initial_data: Dict[str, Any],
    ) -> None:
        super().__init__(timeout=600.0)
        self.owner_id = owner_id
        self.target_device = target_device
        self.password = password
        self.stack: List[Tuple[str, str]] = [(initial_data.get("code") or initial_data["id"], initial_data["name"])]
        self.cur_data: Dict[str, Any] = initial_data
        self.page: int = 0
        # Map file_id -> file_dict so selections persist across pages and multi-pick works for 1..25+ files
        self.selected_files: Dict[str, Dict[str, Any]] = {}
        self._rebuild_components()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.owner_id and _is_authorized(interaction) is not None:
            await interaction.response.send_message("Only the command invoker or allowed staff can use this picker.", ephemeral=True)
            return False
        return True

    def _breadcrumb(self) -> str:
        return " / ".join(name for _, name in self.stack)

    def build_embed(self) -> discord.Embed:
        folders = self.cur_data.get("folders") or []
        files = self.cur_data.get("files") or []
        total_pages = max(1, (len(files) + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        start = self.page * self.PAGE_SIZE
        page_files = files[start:start + self.PAGE_SIZE]

        target_label = f"ALL ({len(_device_names())} connected)" if self.target_device == "all" else self.target_device
        lines = [
            f"**Target:** `{target_label}`",
            f"**Path:** `/{self._breadcrumb()}`",
            f"**Contents:** `{len(folders)}` folder(s) · `{len(files)}` file(s)"
            + (f" *(Page {self.page + 1}/{total_pages})*" if total_pages > 1 else ""),
            "",
        ]
        if folders:
            lines.append("**📁 Folders** *(pick from the Folder dropdown below to open)*:")
            for f in folders[:15]:
                cnt = f" ({f['child_count']} items)" if f.get("child_count") else ""
                lines.append(f"• 📁 `{f['name']}`{cnt}")
            if len(folders) > 15:
                lines.append(f"• *+{len(folders) - 15} more folder(s)*")
            lines.append("")
        if page_files:
            lines.append("**📦 Files** *(select 1 or many in the File dropdown below — then click Download & Install)*:")
            for f in page_files:
                mark = "✅" if f["id"] in self.selected_files else "⬜"
                lines.append(f"{mark} `{f['name']}` — `{_gofile_fmt_size(int(f.get('size') or 0))}`")
        elif not folders:
            lines.append("*This folder is empty.*")

        if self.selected_files:
            total_mb = sum(int(x.get("size") or 0) for x in self.selected_files.values())
            lines.append("")
            lines.append(f"**Selected ({len(self.selected_files)} file(s), {_gofile_fmt_size(total_mb)}):**")
            lines.append(", ".join(f"`{x['name']}`" for x in list(self.selected_files.values())[:10])
                         + (f" +{len(self.selected_files) - 10} more" if len(self.selected_files) > 10 else ""))

        desc = "\n".join(lines)
        if len(desc) > 4000:
            desc = desc[:3970] + "\n... *(truncated)*"

        em = discord.Embed(
            title=f"📦 GoFile Browser — {self.cur_data.get('name') or 'Folder'}",
            description=desc,
            color=0x22C55E if self.selected_files else 0x38BDF8,
        )
        em.set_footer(text="APKs install in-place (zero uninstall, accounts stay logged in) • Requires app v2.1.2+")
        return em

    def _rebuild_components(self) -> None:
        self.clear_items()
        folders = self.cur_data.get("folders") or []
        files = self.cur_data.get("files") or []
        total_pages = max(1, (len(files) + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        if self.page >= total_pages:
            self.page = 0
        start = self.page * self.PAGE_SIZE
        page_files = files[start:start + self.PAGE_SIZE]

        # Row 0: Folder selector (if any subfolders exist)
        if folders:
            f_opts = [
                discord.SelectOption(
                    label=f["name"][:100],
                    value=f["id"][:100],
                    description=(f"{f['child_count']} item(s)" if f.get("child_count") else "Open folder")[:100],
                    emoji="📁",
                )
                for f in folders[:25]
            ]
            folder_sel = discord.ui.Select(
                placeholder="📁 Pick a folder to open...",
                min_values=1,
                max_values=1,
                options=f_opts,
                row=0,
            )

            async def _on_folder(interaction: discord.Interaction) -> None:
                chosen_id = folder_sel.values[0]
                chosen = next((x for x in folders if x["id"] == chosen_id), None)
                await interaction.response.defer()
                inline = chosen.get("inline_payload") if isinstance(chosen, dict) else None
                if isinstance(inline, dict):
                    sub = _gofile_parse_payload_items(inline, chosen_id, str(self.cur_data.get("token") or ""))
                    ok, err = True, ""
                else:
                    pref_code = str((chosen.get("code") if isinstance(chosen, dict) else "") or chosen_id)
                    ok, sub, err = await _gofile_fetch_contents(
                        pref_code,
                        password=self.password,
                        fallback_id=chosen_id,
                        preferred_device=self.target_device,
                    )
                if not ok or sub is None:
                    await interaction.followup.send(f"❌ Failed to open folder: `{err}`", ephemeral=True)
                    return
                self.stack.append((sub.get("code") or sub["id"], (chosen["name"] if chosen else sub["name"])))
                self.cur_data = sub
                self.page = 0
                self._rebuild_components()
                await interaction.edit_original_response(embed=self.build_embed(), view=self)

            folder_sel.callback = _on_folder
            self.add_item(folder_sel)

        # Row 1: Multi-select file picker (pick 1, 3, 4, 5, 10, up to 25 files per page!)
        if page_files:
            file_row = 1 if folders else 0
            opts = [
                discord.SelectOption(
                    label=f["name"][:100],
                    value=f["id"][:100],
                    description=f"Size: {_gofile_fmt_size(int(f.get('size') or 0))}"[:100],
                    emoji="🤖" if f["name"].lower().endswith(".apk") else "📄",
                    default=(f["id"] in self.selected_files),
                )
                for f in page_files
            ]
            file_sel = discord.ui.Select(
                placeholder=f"📦 Pick files to download & install (1-{len(opts)} selectable)...",
                min_values=0,
                max_values=len(opts),
                options=opts,
                row=file_row,
            )

            async def _on_files(interaction: discord.Interaction) -> None:
                chosen_ids = set(file_sel.values)
                # Update only items on this page so multi-page selections remain intact
                for pf in page_files:
                    fid = pf["id"]
                    if fid in chosen_ids:
                        self.selected_files[fid] = pf
                    else:
                        self.selected_files.pop(fid, None)
                self._rebuild_components()
                await interaction.response.edit_message(embed=self.build_embed(), view=self)

            file_sel.callback = _on_files
            self.add_item(file_sel)

        btn_row = 2 if (folders and page_files) else (1 if (folders or page_files) else 0)

        if len(self.stack) > 1:
            back_btn = discord.ui.Button(label="Back", style=discord.ButtonStyle.secondary, emoji="⬅️", row=btn_row)

            async def _on_back(interaction: discord.Interaction) -> None:
                if len(self.stack) <= 1:
                    await interaction.response.defer()
                    return
                await interaction.response.defer()
                self.stack.pop()
                parent_id = self.stack[-1][0]
                ok, pdata, err = await _gofile_fetch_contents(
                    parent_id,
                    password=self.password,
                    preferred_device=self.target_device,
                )
                if not ok or pdata is None:
                    await interaction.followup.send(f"❌ Failed to load parent folder: `{err}`", ephemeral=True)
                    return
                self.cur_data = pdata
                self.page = 0
                self._rebuild_components()
                await interaction.edit_original_response(embed=self.build_embed(), view=self)

            back_btn.callback = _on_back
            self.add_item(back_btn)

        if files:
            apks_in_folder = [f for f in files if f["name"].lower().endswith(".apk")]
            pick_pool = apks_in_folder if apks_in_folder else files
            sel_all_label = f"Select All APKs ({len(pick_pool)})" if apks_in_folder else f"Select All ({len(pick_pool)})"
            sel_all_btn = discord.ui.Button(label=sel_all_label[:80], style=discord.ButtonStyle.primary, emoji="✅", row=btn_row)

            async def _on_sel_all(interaction: discord.Interaction) -> None:
                for pf in pick_pool:
                    self.selected_files[pf["id"]] = pf
                self._rebuild_components()
                await interaction.response.edit_message(embed=self.build_embed(), view=self)

            sel_all_btn.callback = _on_sel_all
            self.add_item(sel_all_btn)

        if self.selected_files:
            clr_btn = discord.ui.Button(label="Clear", style=discord.ButtonStyle.secondary, emoji="🗑️", row=btn_row)

            async def _on_clear(interaction: discord.Interaction) -> None:
                self.selected_files.clear()
                self._rebuild_components()
                await interaction.response.edit_message(embed=self.build_embed(), view=self)

            clr_btn.callback = _on_clear
            self.add_item(clr_btn)

        dl_btn = discord.ui.Button(
            label=f"Download & Install ({len(self.selected_files)})",
            style=discord.ButtonStyle.success,
            emoji="⬇️",
            disabled=(len(self.selected_files) == 0),
            row=btn_row,
        )

        async def _on_install(interaction: discord.Interaction) -> None:
            if not self.selected_files:
                await interaction.response.send_message("Pick at least 1 file first.", ephemeral=True)
                return
            await interaction.response.defer(thinking=True)
            chosen_list = list(self.selected_files.values())
            payload_files = [
                {"name": f["name"], "url": f["link"], "size": int(f.get("size") or 0)}
                for f in chosen_list
            ]
            token = str(self.cur_data.get("token") or _gofile_token_cache.get("token") or "")
            ua = str(self.cur_data.get("ua") or _GOFILE_UA)

            if self.target_device == "all":
                targets = _device_names()
            else:
                resolved_sess = _find_device(self.target_device)
                targets = [resolved_sess.name] if resolved_sess else []

            if not targets:
                await interaction.followup.send("❌ Target device(s) are offline.", ephemeral=True)
                return

            rpc_args = {"files": payload_files, "token": token, "ua": ua}
            resps = await asyncio.gather(*[_rpc(d, "install_gofile_apks", rpc_args, timeout=10.0) for d in targets])
            ok_devs = [d for d, r in zip(targets, resps) if r.get("ok")]
            fail_lines = [
                f"❌ **{d}**: `{r.get('body') or 'Failed / needs app v2.1.2+'}`"
                for d, r in zip(targets, resps)
                if not r.get("ok")
            ]

            file_summary = "\n".join(
                f"• `{f['name']}` ({_gofile_fmt_size(int(f.get('size') or 0))})"
                for f in chosen_list[:15]
            ) + (f"\n• *+{len(chosen_list) - 15} more*" if len(chosen_list) > 15 else "")

            desc_parts = [
                f"**Started on:** `{len(ok_devs)}/{len(targets)}` device(s)",
                f"**Files ({len(chosen_list)}):**\n{file_summary}",
                "",
                "Each phone is downloading & installing every `.apk` **in-place** (no uninstall — accounts preserved). Click **Check Install Progress** below to monitor live % and completion!",
            ]
            if fail_lines:
                desc_parts.append("\n**Dispatch errors:**\n" + "\n".join(fail_lines[:10]))

            em = discord.Embed(
                title=f"⬇️ GoFile Auto-Install Started ({len(ok_devs)}/{len(targets)} devices)",
                description="\n".join(desc_parts)[:4000],
                color=0x22C55E if ok_devs else 0xEF4444,
            )
            prog_view = GoFileProgressView(targets, [f["name"] for f in chosen_list])
            await interaction.followup.send(embed=em, view=prog_view)

        dl_btn.callback = _on_install
        self.add_item(dl_btn)

        # Pagination row if > 25 files in folder
        if total_pages > 1:
            pg_row = min(btn_row + 1, 4)
            prev_btn = discord.ui.Button(label="Prev", style=discord.ButtonStyle.secondary, emoji="◀️", disabled=(self.page <= 0), row=pg_row)
            next_btn = discord.ui.Button(label="Next", style=discord.ButtonStyle.secondary, emoji="▶️", disabled=(self.page >= total_pages - 1), row=pg_row)

            async def _on_prev(interaction: discord.Interaction) -> None:
                self.page = max(0, self.page - 1)
                self._rebuild_components()
                await interaction.response.edit_message(embed=self.build_embed(), view=self)

            async def _on_next(interaction: discord.Interaction) -> None:
                self.page = min(total_pages - 1, self.page + 1)
                self._rebuild_components()
                await interaction.response.edit_message(embed=self.build_embed(), view=self)

            prev_btn.callback = _on_prev
            next_btn.callback = _on_next
            self.add_item(prev_btn)
            self.add_item(next_btn)


# ==============================================================================
# NOUSIGI HUB CONFIG PARSER (getgenv().Config Lua <-> JSON) + /nousigi UI
# ==============================================================================

def _parse_lua_table(text: str) -> Any:
    """Recursive-descent parser for Roblox/Nousigi `getgenv().Config = { ... }` Lua tables."""
    n = len(text)
    i = 0

    def skip_ws() -> None:
        nonlocal i
        while i < n:
            ch = text[i]
            if ch in " \t\r\n":
                i += 1
            elif ch == "-" and i + 1 < n and text[i + 1] == "-":
                if i + 3 < n and text[i + 2] == "[" and text[i + 3] == "[":
                    end = text.find("]]", i + 4)
                    i = n if end == -1 else end + 2
                else:
                    nl = text.find("\n", i + 2)
                    i = n if nl == -1 else nl + 1
            else:
                break

    def parse_string() -> str:
        nonlocal i
        quote = text[i]
        i += 1
        out: List[str] = []
        while i < n:
            ch = text[i]
            if ch == "\\":
                i += 1
                if i >= n:
                    break
                esc = text[i]
                esc_map = {"n": "\n", "r": "\r", "t": "\t", "\\": "\\", '"': '"', "'": "'"}
                out.append(esc_map.get(esc, esc))
                i += 1
            elif ch == quote:
                i += 1
                return "".join(out)
            else:
                out.append(ch)
                i += 1
        raise ValueError("Unterminated Lua string literal")

    def parse_number() -> Any:
        nonlocal i
        start = i
        if i < n and text[i] in "+-":
            i += 1
        while i < n and (text[i].isdigit() or text[i] in ".eE+-"):
            if text[i] in "+-" and i > start and text[i - 1] not in "eE":
                break
            i += 1
        raw_num = text[start:i]
        try:
            if "." in raw_num or "e" in raw_num or "E" in raw_num:
                fval = float(raw_num)
                return int(fval) if fval.is_integer() and "e" not in raw_num.lower() else fval
            return int(raw_num)
        except Exception as e:
            raise ValueError(f"Invalid Lua number `{raw_num}`") from e

    def parse_ident() -> str:
        nonlocal i
        start = i
        while i < n and (text[i].isalnum() or text[i] == "_"):
            i += 1
        return text[start:i]

    def parse_value() -> Any:
        nonlocal i
        skip_ws()
        if i >= n:
            raise ValueError("Unexpected end of Lua config")
        ch = text[i]
        if ch == "{":
            return parse_table()
        if ch in ('"', "'"):
            return parse_string()
        if ch.isdigit() or (ch in "+-" and i + 1 < n and (text[i + 1].isdigit() or text[i + 1] == ".")):
            return parse_number()
        if ch.isalpha() or ch == "_":
            ident = parse_ident()
            if ident == "true":
                return True
            if ident == "false":
                return False
            if ident == "nil":
                return None
            return ident
        raise ValueError(f"Unexpected token `{ch}` at offset {i}")

    def parse_table() -> Any:
        nonlocal i
        if text[i] != "{":
            raise ValueError(f"Expected `{{` at offset {i}")
        i += 1
        dict_items: Dict[str, Any] = {}
        list_items: List[Any] = []
        has_kv = False
        while True:
            skip_ws()
            if i >= n:
                raise ValueError("Unterminated Lua table (missing `}`)")
            if text[i] == "}":
                i += 1
                break
            if text[i] == "[":
                has_kv = True
                i += 1
                skip_ws()
                if i < n and text[i] in ('"', "'"):
                    k = parse_string()
                else:
                    k = str(parse_value())
                skip_ws()
                if i >= n or text[i] != "]":
                    raise ValueError(f"Expected `]` after key `{k}` at offset {i}")
                i += 1
                skip_ws()
                if i >= n or text[i] != "=":
                    raise ValueError(f"Expected `=` after `[{k}]` at offset {i}")
                i += 1
                val = parse_value()
                dict_items[str(k)] = val
            else:
                saved = i
                if text[i].isalpha() or text[i] == "_":
                    ident = parse_ident()
                    skip_ws()
                    if i < n and text[i] == "=":
                        has_kv = True
                        i += 1
                        val = parse_value()
                        dict_items[ident] = val
                    else:
                        i = saved
                        list_items.append(parse_value())
                else:
                    list_items.append(parse_value())
            skip_ws()
            if i < n and text[i] in (",", ";"):
                i += 1
        if has_kv:
            for idx_item, val in enumerate(list_items, start=1):
                dict_items[str(idx_item)] = val
            return dict_items
        return list_items if list_items else {}

    # Find first `{` (skips `getgenv().Config =`, `return`, `local Config =`, etc.)
    brace_pos = text.find("{")
    if brace_pos < 0:
        raise ValueError("No `{ ... }` table found in input")
    i = brace_pos
    parsed = parse_table()
    if not isinstance(parsed, dict):
        raise ValueError("Top-level Nousigi config must be a table/object")
    return parsed


def _parse_nousigi_config_text(raw_text: str) -> Tuple[Optional[Dict[str, Any]], str]:
    """Parses raw JSON, `getgenv().Config = { ... }` Lua export, or Base64-encoded config into a dict."""
    s = (raw_text or "").strip()
    if not s:
        return None, "Config input is empty."
    # Strip markdown code fences if user pasted ```lua ... ``` or ```json ... ```
    if s.startswith("```"):
        lines = s.splitlines()
        if len(lines) >= 2 and lines[-1].strip().startswith("```"):
            s = "\n".join(lines[1:-1]).strip()

    # 1. Try direct JSON first
    if s.startswith("{"):
        try:
            obj = json.loads(s)
            if isinstance(obj, dict):
                return obj, ""
        except Exception:
            pass

    # 2. Try Base64 decode if no `{` is present
    if "{" not in s and len(s) >= 16:
        try:
            pad = "=" * ((4 - len(s) % 4) % 4)
            decoded = base64.b64decode(s + pad).decode("utf-8", errors="ignore").strip()
            if "{" in decoded:
                s = decoded
                if s.startswith("{"):
                    try:
                        obj = json.loads(s)
                        if isinstance(obj, dict):
                            return obj, ""
                    except Exception:
                        pass
        except Exception:
            pass

    # 3. Try Lua table parser (`getgenv().Config = { ... }`)
    try:
        parsed = _parse_lua_table(s)
        if isinstance(parsed, dict) and parsed:
            return parsed, ""
        return None, "Parsed config table is empty."
    except Exception as e:
        return None, f"Could not parse config as JSON or `getgenv().Config` Lua table: `{e}`"


def _prune_false_for_lua_export(obj: Any) -> Any:
    """Strips `false` booleans & empty dicts for compact `getgenv().Config = { ... }` exports."""
    if isinstance(obj, dict):
        out: Dict[str, Any] = {}
        for k, v in obj.items():
            if isinstance(v, bool):
                if v:
                    out[k] = True
            elif isinstance(v, dict):
                sub = _prune_false_for_lua_export(v)
                if sub:
                    out[k] = sub
            elif isinstance(v, list):
                if v:
                    out[k] = v
            elif v is not None and v != "":
                out[k] = v
        return out
    return obj


def _to_lua_literal(val: Any, indent: int = 0) -> str:
    pad = "\t" * indent
    inner = "\t" * (indent + 1)
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, (int, float)):
        return str(val)
    if isinstance(val, str):
        esc = val.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\r", "")
        return f'"{esc}"'
    if isinstance(val, list):
        if not val:
            return "{}"
        items = [f"{inner}{_to_lua_literal(x, indent + 1)}" for x in val]
        return "{\n" + ",\n".join(items) + f"\n{pad}}}"
    if isinstance(val, dict):
        if not val:
            return "{}"
        lines = []
        for k, v in val.items():
            ek = str(k).replace("\\", "\\\\").replace('"', '\\"')
            lines.append(f'{inner}["{ek}"] = {_to_lua_literal(v, indent + 1)}')
        return "{\n" + ",\n".join(lines) + f"\n{pad}}}"
    return "nil"


def _export_nousigi_lua(cfg: Dict[str, Any]) -> str:
    pruned = _prune_false_for_lua_export(cfg)
    return "getgenv().Config = " + _to_lua_literal(pruned, 0) + "\n"


def _count_nousigi_booleans(obj: Any) -> Tuple[int, int]:
    """Returns `(enabled_true_count, total_bool_count)` across a nested config dict."""
    on_cnt = 0
    tot_cnt = 0
    if isinstance(obj, dict):
        for v in obj.values():
            if isinstance(v, bool):
                tot_cnt += 1
                if v:
                    on_cnt += 1
            elif isinstance(v, dict):
                a, b = _count_nousigi_booleans(v)
                on_cnt += a
                tot_cnt += b
    return on_cnt, tot_cnt


def _nousigi_get_node(cfg: Dict[str, Any], path: List[str]) -> Dict[str, Any]:
    cur: Any = cfg
    for seg in path:
        if isinstance(cur, dict) and isinstance(cur.get(seg), dict):
            cur = cur[seg]
        else:
            return {}
    return cur if isinstance(cur, dict) else {}


def _nousigi_active_joiners(cfg: Dict[str, Any]) -> List[str]:
    active: List[str] = []
    for k, v in cfg.items():
        if not isinstance(v, dict):
            continue
        if "joiner" in k.lower():
            if v.get("Auto Join") is True or v.get("Enable") is True:
                active.append(k)
    return active


def _nousigi_parse_scalar(raw: str, old_val: Any) -> Any:
    s = (raw or "").strip()
    sl = s.lower()
    if sl in ("true", "on", "yes"):
        return True
    if sl in ("false", "off", "no"):
        return False
    if isinstance(old_val, int) and not isinstance(old_val, bool):
        try:
            return int(float(s))
        except Exception:
            return s
    if isinstance(old_val, float):
        try:
            return float(s)
        except Exception:
            return s
    if isinstance(old_val, list):
        return [x.strip() for x in s.split(",") if x.strip()]
    if s.lstrip("-").isdigit() and not isinstance(old_val, str):
        return int(s)
    return s


async def _nousigi_dispatch_import(
    target_devices: List[str],
    account: str,
    filename: str,
    game: str,
    config_obj: Dict[str, Any],
    mode: str,
    preserve_webhook: bool,
    all_accounts: bool,
    rejoin_after: bool = False,
) -> Tuple[int, int, List[str]]:
    rpc_args = {
        "account": account,
        "filename": filename,
        "game": game,
        "config": config_obj,
        "mode": mode,
        "preserve_webhook": preserve_webhook,
        "preserve_party": False,
        "target_all_accounts": all_accounts,
    }
    resps = await asyncio.gather(*[_rpc(d, "nousigi_import", rpc_args, timeout=25.0) for d in target_devices])
    ok_devs: List[str] = []
    total_files = 0
    errors: List[str] = []
    for d, r in zip(target_devices, resps):
        if r.get("ok"):
            ok_devs.append(d)
            total_files += int((r.get("data") or {}).get("count") or 1)
        else:
            errors.append(f"❌ **{d}**: `{r.get('body') or 'Failed (needs app v2.2.3+)'}`")

    if rejoin_after and ok_devs:
        rj_target = account if (not all_accounts and account) else "all"
        await asyncio.gather(*[_rpc(d, "rejoin", {"target": rj_target}, timeout=20.0) for d in ok_devs])

    return len(ok_devs), total_files, errors


class NousigiImportConfirmView(discord.ui.View):
    def __init__(
        self,
        owner_id: int,
        target_label: str,
        target_devices: List[str],
        account: str,
        filename: str,
        game: str,
        config_obj: Dict[str, Any],
        all_accounts: bool,
        source_name: str = "Export",
    ):
        super().__init__(timeout=300.0)
        self.owner_id = owner_id
        self.target_label = target_label
        self.target_devices = target_devices
        self.account = account
        self.filename = filename
        self.game = game
        self.config_obj = config_obj
        self.all_accounts = all_accounts
        self.source_name = source_name

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.owner_id and not (
            isinstance(interaction.user, discord.Member) and interaction.user.guild_permissions.administrator
        ):
            await interaction.response.send_message("Only the user who ran `/nousigi` can confirm this import.", ephemeral=True)
            return False
        return True

    def build_embed(self) -> discord.Embed:
        secs = list(self.config_obj.keys())
        on_cnt, tot_cnt = _count_nousigi_booleans(self.config_obj)
        joiners = _nousigi_active_joiners(self.config_obj)
        sec_str = ", ".join(f"`{s}`" for s in secs[:18]) + (f" *+{len(secs) - 18} more*" if len(secs) > 18 else "")
        j_str = ", ".join(f"`{j}`" for j in joiners) if joiners else "_None enabled in export_"
        em = discord.Embed(
            title="📥 Confirm Nousigi Config Import",
            description=(
                f"**Source:** `{self.source_name}`\n"
                f"**Target:** `{self.target_label}` (`{len(self.target_devices)}` device(s), "
                f"{'ALL accounts' if self.all_accounts else f'account `{self.account or self.filename}`'})\n"
                f"**Game:** `{self.game}`\n"
                f"**Parsed Sections ({len(secs)}):** {sec_str}\n"
                f"**Enabled Toggles:** `{on_cnt}` (`{tot_cnt}` bools parsed)\n"
                f"**Active Joiners:** {j_str}\n\n"
                "Choose how to apply this config:"
            ),
            color=0x38BDF8,
        )
        em.set_footer(text="Exact Import resets other toggles to false (like in-game Import Config) • Requires app v2.2.3+")
        return em

    async def _run_import(self, interaction: discord.Interaction, mode: str, preserve_wh: bool, rejoin_after: bool) -> None:
        await interaction.response.defer(thinking=True)
        ok_cnt, file_cnt, errs = await _nousigi_dispatch_import(
            self.target_devices,
            self.account,
            self.filename,
            self.game,
            self.config_obj,
            mode=mode,
            preserve_webhook=preserve_wh,
            all_accounts=self.all_accounts,
            rejoin_after=rejoin_after,
        )
        mode_lbl = "Exact Import" if mode == "exact" else "Merge Only"
        wh_lbl = "kept existing Webhooks" if preserve_wh else "full overwrite"
        rj_lbl = "\n🔄 Triggered **Rejoin** so Nousigi reloads the new config immediately!" if (rejoin_after and ok_cnt > 0) else ""
        err_block = ("\n\n**Errors:**\n" + "\n".join(errs[:10])) if errs else ""
        em = discord.Embed(
            title=f"{'✅' if ok_cnt > 0 else '❌'} Nousigi {mode_lbl} Complete",
            description=(
                f"**Target:** `{self.target_label}`\n"
                f"**Devices Updated:** `{ok_cnt}/{len(self.target_devices)}`\n"
                f"**Config Files Written:** `{file_cnt}` ({wh_lbl}){rj_lbl}{err_block}"
            )[:4000],
            color=0x22C55E if ok_cnt > 0 and not errs else (0xF59E0B if ok_cnt > 0 else 0xEF4444),
        )
        for item in self.children:
            if isinstance(item, discord.ui.Button):
                item.disabled = True
        try:
            await interaction.edit_original_response(embed=em, view=self)
        except Exception:
            await interaction.followup.send(embed=em)

    @discord.ui.button(label="Exact Import (Keep Webhook)", style=discord.ButtonStyle.success, emoji="📥", row=0)
    async def btn_exact_keep_wh(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        await self._run_import(interaction, mode="exact", preserve_wh=True, rejoin_after=False)

    @discord.ui.button(label="Exact Import & Rejoin", style=discord.ButtonStyle.primary, emoji="🔄", row=0)
    async def btn_exact_rejoin(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        await self._run_import(interaction, mode="exact", preserve_wh=True, rejoin_after=True)

    @discord.ui.button(label="Exact (Overwrite Webhook)", style=discord.ButtonStyle.secondary, emoji="📝", row=1)
    async def btn_exact_full(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        await self._run_import(interaction, mode="exact", preserve_wh=False, rejoin_after=False)

    @discord.ui.button(label="Merge Only (Keep Others)", style=discord.ButtonStyle.secondary, emoji="🔀", row=1)
    async def btn_merge(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        await self._run_import(interaction, mode="merge", preserve_wh=True, rejoin_after=False)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.danger, emoji="❌", row=1)
    async def btn_cancel(self, interaction: discord.Interaction, button: discord.ui.Button) -> None:
        for item in self.children:
            if isinstance(item, discord.ui.Button):
                item.disabled = True
        await interaction.response.edit_message(content="❌ Import cancelled.", embed=None, view=self)


class NousigiPasteImportModal(discord.ui.Modal):
    def __init__(self, browser_view: "NousigiBrowserView"):
        super().__init__(title="Import Nousigi Config (Lua / JSON)")
        self.browser_view = browser_view
        self.cfg_input = discord.ui.TextInput(
            label="Paste getgenv().Config = { ... } or JSON",
            style=discord.TextStyle.paragraph,
            placeholder='getgenv().Config = {\n  ["Performance"] = { ["Black Screen"] = true }\n}',
            required=True,
            max_length=4000,
        )
        self.add_item(self.cfg_input)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        parsed, err = _parse_nousigi_config_text(str(self.cfg_input.value or ""))
        if not parsed:
            await interaction.response.send_message(
                f"❌ {err}\n*(Tip: if your full export is longer than 4,000 characters, save it as a `.txt` file and attach it directly to `/nousigi target:... config_file:<file>`!)*",
                ephemeral=True,
            )
            return
        bv = self.browser_view
        target_devs = _device_names() if bv.fleet_all else [bv.device]
        target_lbl = f"ALL ({len(target_devs)} connected)" if bv.fleet_all else (
            f"{bv.device} (ALL accounts)" if bv.all_accounts else f"{bv.user} ({bv.device})"
        )
        confirm = NousigiImportConfirmView(
            owner_id=bv.owner_id,
            target_label=target_lbl,
            target_devices=target_devs,
            account="" if bv.all_accounts else bv.user,
            filename="" if bv.all_accounts else bv.filename,
            game=bv.game or "AnimeAdventures",
            config_obj=parsed,
            all_accounts=bv.all_accounts or bv.fleet_all,
            source_name="Pasted Config",
        )
        await interaction.response.send_message(embed=confirm.build_embed(), view=confirm)


class NousigiEditValueModal(discord.ui.Modal):
    def __init__(self, browser_view: "NousigiBrowserView", sample_keys: List[str]):
        sec_title = browser_view.path[-1] if browser_view.path else browser_view.filename
        super().__init__(title=f"Edit Value — {sec_title}"[:45])
        self.browser_view = browser_view
        hint = ", ".join(sample_keys[:5]) if sample_keys else "e.g. Stop at Hearts"
        self.key_input = discord.ui.TextInput(
            label="Exact Setting Name (Key)",
            placeholder=hint[:100],
            required=True,
            max_length=120,
        )
        self.val_input = discord.ui.TextInput(
            label="New Value (true/false, number, or text)",
            placeholder="e.g. 2, true, Lowest Cost First, https://discord.com/...",
            required=True,
            max_length=400,
        )
        self.add_item(self.key_input)
        self.add_item(self.val_input)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        bv = self.browser_view
        cur_node = _nousigi_get_node(bv.config_data, bv.path)
        raw_key = str(self.key_input.value or "").strip()
        # Case-insensitive key resolution against existing keys in this section
        matched_key = next((k for k in cur_node.keys() if k.lower() == raw_key.lower()), raw_key)
        old_val = cur_node.get(matched_key)
        new_val = _nousigi_parse_scalar(str(self.val_input.value or ""), old_val)

        await interaction.response.defer(thinking=True)
        ok, msg = await bv.apply_patch({matched_key: new_val})
        if not ok:
            await interaction.followup.send(f"❌ Failed to update `{matched_key}`: {msg}", ephemeral=True)
            return
        bv._rebuild_components()
        await interaction.followup.send(
            content=f"✅ Set **`{matched_key}`** = `{new_val}` ({msg})",
            embed=bv.build_embed(),
            view=bv,
        )


class NousigiCopyConfigModal(discord.ui.Modal):
    def __init__(self, browser_view: "NousigiBrowserView"):
        super().__init__(title=f"Copy Config from {browser_view.user}"[:45])
        self.browser_view = browser_view
        self.dst_input = discord.ui.TextInput(
            label="Destination (account, device, or 'all')",
            placeholder="e.g. all, Device 12, or Rey_0007",
            required=True,
            max_length=80,
        )
        self.keep_wh_input = discord.ui.TextInput(
            label="Keep destination Webhook URLs? (yes/no)",
            default="yes",
            required=True,
            max_length=10,
        )
        self.add_item(self.dst_input)
        self.add_item(self.keep_wh_input)

    async def on_submit(self, interaction: discord.Interaction) -> None:
        await interaction.response.defer(thinking=True)
        bv = self.browser_view
        dst = str(self.dst_input.value or "").strip()
        keep_wh = str(self.keep_wh_input.value or "yes").strip().lower() not in ("no", "false", "0")
        dst_l = dst.lower()

        if dst_l == "all":
            target_devs = _device_names()
            acct = ""
            all_accts = True
            lbl = f"ALL ({len(target_devs)} connected devices)"
        else:
            dev_sess = _find_device(dst)
            if dev_sess is not None:
                target_devs = [dev_sess.name]
                acct = ""
                all_accts = True
                lbl = f"{dev_sess.name} (ALL accounts)"
            else:
                matched_devs = await _find_devices_for_account(dst)
                if not matched_devs:
                    await interaction.followup.send(f"❌ Could not find device or account `{dst}`.", ephemeral=True)
                    return
                target_devs = [matched_devs[0]]
                acct = dst
                all_accts = False
                lbl = f"{dst} ({matched_devs[0]})"

        ok_cnt, file_cnt, errs = await _nousigi_dispatch_import(
            target_devs,
            account=acct,
            filename="",
            game=bv.game or "AnimeAdventures",
            config_obj=bv.config_data,
            mode="exact",
            preserve_webhook=keep_wh,
            all_accounts=all_accts,
            rejoin_after=False,
        )
        err_txt = ("\n" + "\n".join(errs[:8])) if errs else ""
        em = discord.Embed(
            title=f"{'✅' if ok_cnt > 0 else '❌'} Copied Nousigi Config",
            description=(
                f"**From:** `{bv.user}` (`{bv.device}`)\n"
                f"**To:** `{lbl}`\n"
                f"**Updated:** `{ok_cnt}/{len(target_devs)}` device(s), `{file_cnt}` file(s) "
                f"({'kept webhooks' if keep_wh else 'overwrote webhooks'}){err_txt}"
            )[:4000],
            color=0x22C55E if ok_cnt > 0 and not errs else 0xEF4444,
        )
        await interaction.followup.send(embed=em)


class NousigiBrowserView(discord.ui.View):
    def __init__(
        self,
        owner_id: int,
        device: str,
        user: str,
        filename: str,
        game: str,
        config_data: Dict[str, Any],
        available_files: Optional[List[Dict[str, Any]]] = None,
        all_accounts: bool = False,
        fleet_all: bool = False,
    ):
        super().__init__(timeout=600.0)
        self.owner_id = owner_id
        self.device = device
        self.user = user
        self.filename = filename
        self.game = game or "AnimeAdventures"
        self.config_data: Dict[str, Any] = config_data
        self.available_files: List[Dict[str, Any]] = available_files or []
        self.all_accounts = all_accounts
        self.fleet_all = fleet_all
        self.path: List[str] = []
        self.page: int = 0
        self.status_note: str = ""
        self._rebuild_components()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.owner_id and not (
            isinstance(interaction.user, discord.Member) and interaction.user.guild_permissions.administrator
        ):
            await interaction.response.send_message("Only the user who opened this `/nousigi` panel can control it.", ephemeral=True)
            return False
        return True

    def _scope_label(self) -> str:
        if self.fleet_all:
            return f"ALL Devices ({len(_device_names())} online) • template from {self.user} ({self.device})"
        if self.all_accounts:
            return f"{self.device} — ALL Accounts (previewing {self.user})"
        return f"{self.user} on {self.device}"

    async def apply_patch(self, updates: Dict[str, Any]) -> Tuple[bool, str]:
        target_devs = _device_names() if self.fleet_all else [self.device]
        is_ui_lib = self.filename.lower() == "ui_library.json"
        rpc_args = {
            "account": "" if (self.all_accounts or self.fleet_all) else self.user,
            "filename": "UI_library.json" if is_ui_lib else ("" if (self.all_accounts or self.fleet_all) else self.filename),
            "game": self.game,
            "section_path": list(self.path),
            "updates": updates,
            "target_all_accounts": (self.all_accounts or self.fleet_all) and not is_ui_lib,
        }
        resps = await asyncio.gather(*[_rpc(d, "nousigi_patch", rpc_args, timeout=20.0) for d in target_devs])
        ok_devs = [d for d, r in zip(target_devs, resps) if r.get("ok")]
        if not ok_devs:
            first_err = next((r.get("body") for r in resps if not r.get("ok")), "Patch failed")
            return False, str(first_err)
        # Update local cached config_data immediately
        cur = _nousigi_get_node(self.config_data, self.path)
        for k, v in updates.items():
            cur[k] = v
        tot_files = sum(int((r.get("data") or {}).get("count") or 1) for r in resps if r.get("ok"))
        self.status_note = f"Saved to {tot_files} file(s) across {len(ok_devs)}/{len(target_devs)} device(s)"
        return True, self.status_note

    def build_embed(self) -> discord.Embed:
        cur_node = _nousigi_get_node(self.config_data, self.path)
        crumb = " / ".join([self.filename] + self.path)
        is_ui_lib = self.filename.lower() == "ui_library.json"

        lines: List[str] = [
            f"**Scope:** `{self._scope_label()}`",
            f"**File / Path:** `{crumb}`",
        ]
        if self.status_note:
            lines.append(f"**Last Action:** ✅ {self.status_note}")
        lines.append("")

        if not self.path and not is_ui_lib:
            on_cnt, tot_cnt = _count_nousigi_booleans(self.config_data)
            active_j = _nousigi_active_joiners(self.config_data)
            ap_on = bool((self.config_data.get("Auto Play") or {}).get("Enable")) if isinstance(self.config_data.get("Auto Play"), dict) else False
            perf = self.config_data.get("Performance") if isinstance(self.config_data.get("Performance"), dict) else {}
            lines.append(f"**Active Joiners:** {', '.join(f'`{j}`' for j in active_j) if active_j else '_None_'}")
            lines.append(
                f"**Auto Play:** {'✅ ON' if ap_on else '❌ OFF'} • "
                f"**Black Screen:** {'✅ ON' if perf.get('Black Screen') else '❌ OFF'} • "
                f"**Enabled Toggles:** `{on_cnt}/{tot_cnt}`"
            )
            lines.append("")
            secs = sorted(self.config_data.keys(), key=lambda s: (0 if "joiner" in s.lower() else 1, s.lower()))
            sec_lines = []
            for s in secs[:20]:
                v = self.config_data[s]
                if isinstance(v, dict):
                    a, b = _count_nousigi_booleans(v)
                    badge = f"`{a}/{b} ON`" if b > 0 else f"`{len(v)} keys`"
                    sec_lines.append(f"• **{s}** — {badge}")
                else:
                    sec_lines.append(f"• **{s}** = `{v}`")
            if len(secs) > 20:
                sec_lines.append(f"• *+{len(secs) - 20} more sections in dropdown below*")
            lines.append("**📂 Sections (pick a tab below to edit):**\n" + "\n".join(sec_lines))
        else:
            bool_keys = sorted([k for k, v in cur_node.items() if isinstance(v, bool)], key=str.lower)
            sub_keys = sorted([k for k, v in cur_node.items() if isinstance(v, dict)], key=str.lower)
            val_keys = sorted([k for k, v in cur_node.items() if not isinstance(v, (bool, dict))], key=str.lower)

            if bool_keys:
                b_lines = [f"{'✅' if cur_node[k] else '❌'} `{k}`" for k in bool_keys[:24]]
                if len(bool_keys) > 24:
                    b_lines.append(f"*...+{len(bool_keys) - 24} more toggles (use Next page)*")
                lines.append("**🔘 Toggles (pick from dropdown below to flip ON/OFF):**\n" + " • ".join(b_lines))
                lines.append("")
            if val_keys:
                v_lines = []
                for k in val_keys[:15]:
                    v = cur_node[k]
                    disp = "(hidden webhook)" if (k.lower() == "url" and isinstance(v, str) and "discord.com/api/webhooks" in v) else str(v)
                    if len(disp) > 55:
                        disp = disp[:52] + "..."
                    v_lines.append(f"• `{k}` = `{disp}`")
                if len(val_keys) > 15:
                    v_lines.append(f"• *+{len(val_keys) - 15} more values*")
                lines.append("**🔢 Values (click Edit Value to change):**\n" + "\n".join(v_lines))
                lines.append("")
            if sub_keys:
                s_lines = []
                for k in sub_keys[:15]:
                    a, b = _count_nousigi_booleans(cur_node[k])
                    s_lines.append(f"• 📁 **{k}** (`{a}/{b} ON`)" if b > 0 else f"• 📁 **{k}** (`{len(cur_node[k])} keys`)")
                if len(sub_keys) > 15:
                    s_lines.append(f"• *+{len(sub_keys) - 15} more sub-sections*")
                lines.append("**📁 Sub-Sections (pick below to open):**\n" + "\n".join(s_lines))

        em = discord.Embed(
            title=f"🧩 Nousigi Hub — {self.path[-1] if self.path else self.user}",
            description="\n".join(lines)[:4000],
            color=0x38BDF8,
        )
        em.set_footer(text="Saves directly to Delta/Workspace/Nousigi Hub • Click 🔄 Rejoin to Apply in-game")
        return em

    def _rebuild_components(self) -> None:
        self.clear_items()
        cur_node = _nousigi_get_node(self.config_data, self.path)
        is_ui_lib = self.filename.lower() == "ui_library.json"
        row_idx = 0

        # Root level: Section Picker dropdown (plus UI_library.json shortcut)
        if not self.path and not is_ui_lib:
            secs = sorted(
                [k for k, v in self.config_data.items() if isinstance(v, dict)],
                key=lambda s: (0 if "joiner" in s.lower() else 1, s.lower()),
            )
            page_size = 24
            total_pages = max(1, (len(secs) + page_size - 1) // page_size)
            self.page = max(0, min(self.page, total_pages - 1))
            chunk = secs[self.page * page_size : (self.page + 1) * page_size]

            opts = []
            for s in chunk:
                a, b = _count_nousigi_booleans(self.config_data[s])
                desc = f"{a}/{b} toggles ON" if b > 0 else f"{len(self.config_data[s])} keys"
                opts.append(discord.SelectOption(label=s[:100], value=s[:100], description=desc[:100], emoji="📂"))
            opts.append(discord.SelectOption(label="UI_library.json (Global Settings)", value="__UI_LIB__", description="Auto Rejoin, Auto Execute on Teleport, Toggle UI", emoji="⚙️"))

            sec_sel = discord.ui.Select(
                placeholder=f"📂 Open Nousigi Section (Page {self.page + 1}/{total_pages})..." if total_pages > 1 else "📂 Pick a Nousigi Section / Tab to configure...",
                min_values=1,
                max_values=1,
                options=opts[:25],
                row=row_idx,
            )

            async def _on_sec(interaction: discord.Interaction) -> None:
                chosen = sec_sel.values[0]
                if chosen == "__UI_LIB__":
                    await interaction.response.defer()
                    resp = await _rpc(self.device, "nousigi_read", {"filename": "UI_library.json"}, timeout=15.0)
                    txt = str((resp.get("data") or {}).get("json_text") or "")
                    if resp.get("ok") and txt:
                        self.filename = "UI_library.json"
                        self.config_data = json.loads(txt)
                        self.path = []
                        self.page = 0
                        self.status_note = "Opened global UI_library.json"
                        self._rebuild_components()
                        await interaction.edit_original_response(embed=self.build_embed(), view=self)
                    else:
                        await interaction.followup.send("❌ Could not read `UI_library.json`.", ephemeral=True)
                    return
                self.path = [chosen]
                self.page = 0
                self._rebuild_components()
                await interaction.response.edit_message(embed=self.build_embed(), view=self)

            sec_sel.callback = _on_sec
            self.add_item(sec_sel)
            row_idx += 1

            # Optional account switcher on this device if multiple config files exist
            if len(self.available_files) > 1 and not self.fleet_all:
                acc_opts = [
                    discord.SelectOption(
                        label=f"ALL Accounts on {self.device}"[:100],
                        value="__ALL_ACCTS__",
                        description="Apply edits/imports to every account on this phone",
                        emoji="🌐",
                        default=self.all_accounts,
                    )
                ]
                for f in self.available_files[:24]:
                    fn = str(f.get("name") or "")
                    u = str(f.get("user") or fn)
                    g = str(f.get("game") or "")
                    acc_opts.append(
                        discord.SelectOption(
                            label=f"{u} ({g})"[:100] if g else u[:100],
                            value=fn[:100],
                            description=f"{round(int(f.get('size') or 0) / 1024, 1)} KB",
                            emoji="👤",
                            default=(not self.all_accounts and fn == self.filename),
                        )
                    )
                acc_sel = discord.ui.Select(
                    placeholder="👤 Switch Account / Scope on this device...",
                    min_values=1,
                    max_values=1,
                    options=acc_opts[:25],
                    row=row_idx,
                )

                async def _on_acc(interaction: discord.Interaction) -> None:
                    val = acc_sel.values[0]
                    if val == "__ALL_ACCTS__":
                        self.all_accounts = True
                        self.status_note = f"Switched to ALL accounts on {self.device}"
                        self._rebuild_components()
                        await interaction.response.edit_message(embed=self.build_embed(), view=self)
                        return
                    await interaction.response.defer()
                    resp = await _rpc(self.device, "nousigi_read", {"filename": val}, timeout=15.0)
                    data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
                    txt = str(data.get("json_text") or "")
                    if resp.get("ok") and txt:
                        self.all_accounts = False
                        self.filename = str(data.get("filename") or val)
                        self.user = str(data.get("user") or val.split("_")[0])
                        self.game = str(data.get("game") or self.game)
                        self.config_data = json.loads(txt)
                        self.path = []
                        self.page = 0
                        self.status_note = f"Loaded {self.filename}"
                        self._rebuild_components()
                        await interaction.edit_original_response(embed=self.build_embed(), view=self)
                    else:
                        await interaction.followup.send(f"❌ Failed to load `{val}`.", ephemeral=True)

                acc_sel.callback = _on_acc
                self.add_item(acc_sel)
                row_idx += 1

            # Action buttons row
            imp_btn = discord.ui.Button(label="Import Config", style=discord.ButtonStyle.success, emoji="📥", row=row_idx)
            exp_btn = discord.ui.Button(label="Export Config", style=discord.ButtonStyle.primary, emoji="📤", row=row_idx)
            copy_btn = discord.ui.Button(label="Copy to...", style=discord.ButtonStyle.secondary, emoji="📋", row=row_idx)
            rj_btn = discord.ui.Button(label="Rejoin to Apply", style=discord.ButtonStyle.danger, emoji="🔄", row=row_idx)

            async def _on_imp(interaction: discord.Interaction) -> None:
                await interaction.response.send_modal(NousigiPasteImportModal(self))

            async def _on_exp(interaction: discord.Interaction) -> None:
                await interaction.response.defer(thinking=True)
                lua_txt = _export_nousigi_lua(self.config_data)
                json_txt = json.dumps(self.config_data, indent=2)
                f_lua = discord.File(io.BytesIO(lua_txt.encode("utf-8")), filename=f"{self.user}_NousigiExport.txt")
                f_json = discord.File(io.BytesIO(json_txt.encode("utf-8")), filename=self.filename)
                await interaction.followup.send(
                    content=f"📤 Exported Nousigi config for **`{self.user}`** (`{self.device}`) — both `getgenv().Config` Lua format and full `.json` attached!",
                    files=[f_lua, f_json],
                )

            async def _on_copy(interaction: discord.Interaction) -> None:
                await interaction.response.send_modal(NousigiCopyConfigModal(self))

            async def _on_rj(interaction: discord.Interaction) -> None:
                await interaction.response.defer(thinking=True)
                t_devs = _device_names() if self.fleet_all else [self.device]
                rj_target = "all" if (self.all_accounts or self.fleet_all) else self.user
                resps = await asyncio.gather(*[_rpc(d, "rejoin", {"target": rj_target}, timeout=20.0) for d in t_devs])
                ok_c = sum(1 for r in resps if r.get("ok"))
                await interaction.followup.send(
                    f"🔄 Triggered Rejoin (`{rj_target}`) on **`{ok_c}/{len(t_devs)}`** device(s) — Nousigi will load your new config on join!"
                )

            imp_btn.callback = _on_imp
            exp_btn.callback = _on_exp
            copy_btn.callback = _on_copy
            rj_btn.callback = _on_rj
            self.add_item(imp_btn)
            self.add_item(exp_btn)
            self.add_item(copy_btn)
            self.add_item(rj_btn)

            if total_pages > 1 and row_idx < 4:
                pg_row = row_idx + 1
                prev_b = discord.ui.Button(label="Prev Sections", style=discord.ButtonStyle.secondary, emoji="◀️", disabled=(self.page <= 0), row=pg_row)
                next_b = discord.ui.Button(label="More Sections", style=discord.ButtonStyle.secondary, emoji="▶️", disabled=(self.page >= total_pages - 1), row=pg_row)

                async def _p(interaction: discord.Interaction) -> None:
                    self.page = max(0, self.page - 1)
                    self._rebuild_components()
                    await interaction.response.edit_message(embed=self.build_embed(), view=self)

                async def _n(interaction: discord.Interaction) -> None:
                    self.page = min(total_pages - 1, self.page + 1)
                    self._rebuild_components()
                    await interaction.response.edit_message(embed=self.build_embed(), view=self)

                prev_b.callback = _p
                next_b.callback = _n
                self.add_item(prev_b)
                self.add_item(next_b)
            return

        # Inside a section (or UI_library.json)
        bool_keys = sorted([k for k, v in cur_node.items() if isinstance(v, bool)], key=str.lower)
        sub_keys = sorted([k for k, v in cur_node.items() if isinstance(v, dict)], key=str.lower)
        val_keys = sorted([k for k, v in cur_node.items() if not isinstance(v, (bool, dict))], key=str.lower)

        # Row: Sub-section drill-down dropdown
        if sub_keys and row_idx < 3:
            sub_opts = []
            for k in sub_keys[:25]:
                a, b = _count_nousigi_booleans(cur_node[k])
                desc = f"{a}/{b} toggles ON" if b > 0 else f"{len(cur_node[k])} keys"
                sub_opts.append(discord.SelectOption(label=k[:100], value=k[:100], description=desc[:100], emoji="📁"))
            sub_sel = discord.ui.Select(
                placeholder="📁 Open Sub-Section...",
                min_values=1,
                max_values=1,
                options=sub_opts,
                row=row_idx,
            )

            async def _on_sub(interaction: discord.Interaction) -> None:
                self.path.append(sub_sel.values[0])
                self.page = 0
                self._rebuild_components()
                await interaction.response.edit_message(embed=self.build_embed(), view=self)

            sub_sel.callback = _on_sub
            self.add_item(sub_sel)
            row_idx += 1

        # Row: Multi-select Toggle dropdown (flips selected booleans ON <-> OFF!)
        total_b_pages = max(1, (len(bool_keys) + 24) // 25)
        self.page = max(0, min(self.page, total_b_pages - 1))
        if bool_keys and row_idx < 4:
            b_chunk = bool_keys[self.page * 25 : (self.page + 1) * 25]
            b_opts = [
                discord.SelectOption(
                    label=k[:100],
                    value=k[:100],
                    description=("Currently ON -> click to turn OFF" if cur_node[k] else "Currently OFF -> click to turn ON"),
                    emoji=("✅" if cur_node[k] else "❌"),
                )
                for k in b_chunk
            ]
            tog_sel = discord.ui.Select(
                placeholder=f"🔘 Toggle ON/OFF (pick 1-{len(b_opts)} to flip)...",
                min_values=1,
                max_values=len(b_opts),
                options=b_opts,
                row=row_idx,
            )

            async def _on_tog(interaction: discord.Interaction) -> None:
                await interaction.response.defer()
                updates = {k: (not bool(cur_node.get(k))) for k in tog_sel.values}
                ok, msg = await self.apply_patch(updates)
                if not ok:
                    await interaction.followup.send(f"❌ Toggle failed: {msg}", ephemeral=True)
                    return
                self._rebuild_components()
                await interaction.edit_original_response(embed=self.build_embed(), view=self)

            tog_sel.callback = _on_tog
            self.add_item(tog_sel)
            row_idx += 1

        # Navigation & edit buttons
        btn_row = min(row_idx, 4)
        back_btn = discord.ui.Button(label="Back", style=discord.ButtonStyle.secondary, emoji="⬅️", row=btn_row)

        async def _on_back(interaction: discord.Interaction) -> None:
            if self.path:
                self.path.pop()
                self.page = 0
                self._rebuild_components()
                await interaction.response.edit_message(embed=self.build_embed(), view=self)
                return
            # Returning from UI_library.json back to user config
            await interaction.response.defer()
            resp = await _rpc(self.device, "nousigi_read", {"account": self.user, "game": self.game}, timeout=15.0)
            data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
            txt = str(data.get("json_text") or "")
            if resp.get("ok") and txt:
                self.filename = str(data.get("filename") or f"{self.user}_{self.game}.json")
                self.config_data = json.loads(txt)
                self.path = []
                self.page = 0
                self.status_note = f"Returned to {self.filename}"
                self._rebuild_components()
                await interaction.edit_original_response(embed=self.build_embed(), view=self)

        back_btn.callback = _on_back
        self.add_item(back_btn)

        edit_btn = discord.ui.Button(label="Edit Value", style=discord.ButtonStyle.primary, emoji="✏️", row=btn_row)

        async def _on_edit(interaction: discord.Interaction) -> None:
            await interaction.response.send_modal(NousigiEditValueModal(self, val_keys or bool_keys))

        edit_btn.callback = _on_edit
        self.add_item(edit_btn)

        rj_btn = discord.ui.Button(label="Rejoin to Apply", style=discord.ButtonStyle.danger, emoji="🔄", row=btn_row)

        async def _on_rj_sec(interaction: discord.Interaction) -> None:
            await interaction.response.defer(thinking=True)
            t_devs = _device_names() if self.fleet_all else [self.device]
            rj_target = "all" if (self.all_accounts or self.fleet_all) else self.user
            resps = await asyncio.gather(*[_rpc(d, "rejoin", {"target": rj_target}, timeout=20.0) for d in t_devs])
            ok_c = sum(1 for r in resps if r.get("ok"))
            await interaction.followup.send(f"🔄 Triggered Rejoin (`{rj_target}`) on **`{ok_c}/{len(t_devs)}`** device(s)!")

        rj_btn.callback = _on_rj_sec
        self.add_item(rj_btn)

        if total_b_pages > 1 and btn_row < 4:
            p_row = btn_row + 1
            pb = discord.ui.Button(label="Prev", style=discord.ButtonStyle.secondary, emoji="◀️", disabled=(self.page <= 0), row=p_row)
            nb = discord.ui.Button(label="Next", style=discord.ButtonStyle.secondary, emoji="▶️", disabled=(self.page >= total_b_pages - 1), row=p_row)

            async def _bp(interaction: discord.Interaction) -> None:
                self.page = max(0, self.page - 1)
                self._rebuild_components()
                await interaction.response.edit_message(embed=self.build_embed(), view=self)

            async def _bn(interaction: discord.Interaction) -> None:
                self.page = min(total_b_pages - 1, self.page + 1)
                self._rebuild_components()
                await interaction.response.edit_message(embed=self.build_embed(), view=self)

            pb.callback = _bp
            nb.callback = _bn
            self.add_item(pb)
            self.add_item(nb)


async def _handle_cmd_nousigi(
    interaction: discord.Interaction,
    target: str,
    config_file: Optional[discord.Attachment] = None,
    game: str = "AnimeAdventures",
) -> None:
    if not await _guard(interaction):
        return
    if not await _safe_defer(interaction):
        return

    raw_target = (target or "").strip()
    is_all = raw_target.lower() == "all"
    target_devices: List[str] = []
    account_query = ""
    all_accounts = False

    if is_all:
        target_devices = _device_names()
        all_accounts = True
        if not target_devices:
            await _safe_followup(interaction, "❌ No devices are currently connected.")
            return
    else:
        dev_sess = _find_device(raw_target)
        if dev_sess is not None:
            target_devices = [dev_sess.name]
            all_accounts = False
        else:
            matched_devs = await _find_devices_for_account(raw_target)
            if not matched_devs:
                await _safe_followup(
                    interaction,
                    embed=discord.Embed(
                        title="❌ Target Not Found",
                        description=f"Could not find connected device or Roblox account `{raw_target}`.",
                        color=0xEF4444,
                    ),
                )
                return
            target_devices = [matched_devs[0]]
            account_query = raw_target
            all_accounts = False

    # If user attached a config file (.txt / .lua / .json), parse & show instant Import confirmation!
    if config_file is not None:
        try:
            raw_bytes = await config_file.read()
            raw_text = raw_bytes.decode("utf-8", errors="replace")
        except Exception as e:
            await _safe_followup(interaction, f"❌ Could not read attached file: `{e}`")
            return
        parsed, err = _parse_nousigi_config_text(raw_text)
        if not parsed:
            await _safe_followup(
                interaction,
                embed=discord.Embed(title="❌ Invalid Nousigi Config File", description=err, color=0xEF4444),
            )
            return
        lbl = (
            f"ALL ({len(target_devices)} devices)"
            if is_all
            else (f"{account_query} ({target_devices[0]})" if account_query else f"{target_devices[0]} (ALL accounts)")
        )
        confirm = NousigiImportConfirmView(
            owner_id=interaction.user.id,
            target_label=lbl,
            target_devices=target_devices,
            account=account_query,
            filename="",
            game=game,
            config_obj=parsed,
            all_accounts=(is_all or not account_query),
            source_name=config_file.filename,
        )
        await _safe_followup(interaction, embed=confirm.build_embed(), view=confirm)
        return

    # Interactive browser mode: pick a primary v2.2.3+ phone to load the live config tree from
    primary_dev = target_devices[0]
    if is_all:
        # Prefer a phone already on v2.2.3+ (or highest version) for reading the template tree
        def _ver_key(d: str) -> Tuple[int, int, int]:
            sess = _devices.get(d)
            v = (sess.version if sess else "").lstrip("vV")
            parts = [int(x) for x in re.findall(r"\d+", v)[:3]]
            while len(parts) < 3:
                parts.append(0)
            return (parts[0], parts[1], parts[2])
        primary_dev = max(target_devices, key=_ver_key)

    list_resp = await _rpc(primary_dev, "nousigi_list", {}, timeout=15.0)
    if not list_resp.get("ok"):
        await _safe_followup(
            interaction,
            embed=discord.Embed(
                title="⚠️ App Update Required (v2.2.3+)",
                description=(
                    f"**{primary_dev}** returned: `{list_resp.get('body') or 'Unsupported command'}`\n\n"
                    "Run **`/pupdate device:all`** to update your phones to **v2.2.3+**, then run `/nousigi` again!"
                ),
                color=0xF59E0B,
            ),
        )
        return

    avail_files = (list_resp.get("data") or {}).get("files") or []
    read_resp = await _rpc(primary_dev, "nousigi_read", {"account": account_query, "game": game}, timeout=15.0)
    read_data = read_resp.get("data") if isinstance(read_resp.get("data"), dict) else {}
    json_text = str(read_data.get("json_text") or "")
    if not read_resp.get("ok") or not json_text:
        await _safe_followup(
            interaction,
            embed=discord.Embed(
                title=f"⚠️ No Nousigi Config Found ({primary_dev})",
                description=(
                    f"{read_resp.get('body') or 'No `<Username>_<Game>.json` found in `Delta/Workspace/Nousigi Hub/`.'}\n\n"
                    "Tip: You can still import a new config by attaching a `.txt`/`.lua`/`.json` file directly to `/nousigi`!"
                ),
                color=0xF59E0B,
            ),
        )
        return

    cfg_dict = json.loads(json_text)
    view = NousigiBrowserView(
        owner_id=interaction.user.id,
        device=primary_dev,
        user=str(read_data.get("user") or account_query or "Account"),
        filename=str(read_data.get("filename") or f"{account_query}_{game}.json"),
        game=str(read_data.get("game") or game),
        config_data=cfg_dict,
        available_files=avail_files,
        all_accounts=(not account_query and not is_all and False),
        fleet_all=is_all,
    )
    await _safe_followup(interaction, embed=view.build_embed(), view=view)


async def ensure_started(bot: Optional[discord.Client] = None) -> None:
    global _bot, _runner
    if bot is not None:
        _bot = bot
    async with _start_lock:
        if _runner is not None:
            return
        _load_config()
        app = web.Application(client_max_size=16 * 1024 * 1024)
        app.router.add_get("/", _health_http)
        app.router.add_get("/health", _health_http)
        app.router.add_get("/pilot_ws", _ws_handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", SERVER_PORT)
        await site.start()
        _runner = runner
        print(f"[PILOT_BRIDGE] WebSocket Hub listening on 0.0.0.0:{SERVER_PORT} (/pilot_ws)")
