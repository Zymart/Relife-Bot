"""
ReLife Website <-> ReLife Discord Bot Bridge (`relife_web_bridge.py`)
Connects the ReLife Bot to `https://relife-app-seven.vercel.app/api/bot-bridge`:
- Polls website outbox events every 10s:
  * Order Approved / Rejected -> DMs the buyer directly
  * Cloud Phone Needs Delta Key -> DMs the owner directly with Link + Submit Key button/modal
  * Delta Key Applied -> DMs the owner confirmation
  * Push Update -> Posts formatted Release Notes automatically to channel 1585655471732293733
- User slash commands (always DM private data to the user):
  /mykeys, /myorders, /submitdeltakey, /myaccount, /relife
- Website Staff & Owner slash commands (permissions synced dynamically from website!):
  /pendingorders, /approveorder, /rejectorder, /createkey, /keyinfo, /extendkey,
  /resethwid, /bankey, /unbankey, /userinfo, /banuser, /unbanuser, /sitestats, /pushupdate,
  /setwebbridge
"""

import asyncio
import datetime
import json
import os
import re
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import discord
from discord import app_commands, ui
from discord.ext import commands, tasks

try:
    from live_relay import LiveRelayServer
except Exception:
    LiveRelayServer = None

CONFIG_FILE = "relife_web_config.json"
DEAL_WEBHOOKS_FILE = "relife_deal_webhooks.json"
DEFAULT_SITE_URL = "https://relife-app-seven.vercel.app"
DEFAULT_RELEASE_CHANNEL_ID = 1585655471732293733
DEFAULT_WEBHOOK_BASE_CHANNEL_ID = 1393817548998443109
FALLBACK_WEB_CATEGORY_IDS = [
    1381795248547827762,
    1569659371472953474,
    1570428378903740416,
    1571449981783777280,
    1571450026528604250,
]
MAX_STORED_WEBHOOK_MESSAGES = 50

_BOT: Optional[commands.Bot] = None
_SESSION: Optional[aiohttp.ClientSession] = None
_RELAY: Optional[Any] = None
_STARTED = False
_CONFIG: Dict[str, Any] = {}
_DEAL_WEBHOOKS: Dict[str, Dict[str, Any]] = {}
_WEBHOOK_ID_TO_DEAL: Dict[str, str] = {}
_CHANNEL_ID_TO_DEAL: Dict[str, str] = {}


def _load_config() -> Dict[str, Any]:
    data: Dict[str, Any] = {}
    if os.path.exists(CONFIG_FILE):
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                raw = json.load(f)
                if isinstance(raw, dict):
                    data = raw
        except Exception:
            data = {}
    site_url = (
        os.getenv("RELIFE_SITE_URL")
        or data.get("site_url")
        or DEFAULT_SITE_URL
    ).strip().rstrip("/")
    secret = (
        os.getenv("RELIFE_BOT_SECRET")
        or os.getenv("BOT_BRIDGE_SECRET")
        or os.getenv("ADMIN_API_SECRET")
        or data.get("secret")
        or ""
    ).strip()
    release_ch = int(
        os.getenv("RELIFE_RELEASE_CHANNEL_ID")
        or data.get("release_channel_id")
        or DEFAULT_RELEASE_CHANNEL_ID
    )
    return {
        "site_url": site_url,
        "secret": secret,
        "release_channel_id": release_ch,
    }


def _save_config(cfg: Dict[str, Any]) -> None:
    global _CONFIG
    _CONFIG = dict(cfg)
    try:
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=2)
    except Exception as e:
        print(f"[relife_web_bridge] Failed to save {CONFIG_FILE}: {e}")


def _get_cfg() -> Dict[str, Any]:
    global _CONFIG
    if not _CONFIG:
        _CONFIG = _load_config()
    return _CONFIG


# =============================================================================
# Zero-Vercel-Cost Dedicated Transaction Webhook Store & Discord Sync
# Strictly 1-to-1 isolated per `dealId` (1 dedicated private Discord channel +
# 1 dedicated Discord webhook per transaction chat).
# =============================================================================

def _rebuild_webhook_indexes() -> None:
    _WEBHOOK_ID_TO_DEAL.clear()
    _CHANNEL_ID_TO_DEAL.clear()
    for deal_id, rec in _DEAL_WEBHOOKS.items():
        if not isinstance(rec, dict) or rec.get("closed"):
            continue
        wh_id = str(rec.get("webhookId") or "").strip()
        ch_id = str(rec.get("channelId") or "").strip()
        if wh_id:
            _WEBHOOK_ID_TO_DEAL[wh_id] = deal_id
        if ch_id:
            _CHANNEL_ID_TO_DEAL[ch_id] = deal_id


def _load_deal_webhooks() -> None:
    global _DEAL_WEBHOOKS
    if not os.path.exists(DEAL_WEBHOOKS_FILE):
        _DEAL_WEBHOOKS = {}
        _rebuild_webhook_indexes()
        return
    try:
        with open(DEAL_WEBHOOKS_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
            if isinstance(raw, dict):
                _DEAL_WEBHOOKS = raw
    except Exception as e:
        print(f"[relife_web_bridge] Failed to load {DEAL_WEBHOOKS_FILE}: {e}")
        _DEAL_WEBHOOKS = {}
    _rebuild_webhook_indexes()


def _save_deal_webhooks() -> None:
    try:
        tmp = DEAL_WEBHOOKS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_DEAL_WEBHOOKS, f, indent=2)
        os.replace(tmp, DEAL_WEBHOOKS_FILE)
    except Exception as e:
        print(f"[relife_web_bridge] Failed to save {DEAL_WEBHOOKS_FILE}: {e}")


def _slug_channel(name: str, deal_id: str) -> str:
    clean = re.sub(r"[^a-z0-9]+", "-", (name or "deal").lower()).strip("-")[:28]
    if not clean:
        clean = "deal"
    return f"web-{clean}-{deal_id[:6]}"


def _serialize_discord_message(deal_id: str, message: discord.Message) -> Dict[str, Any]:
    embeds_out: List[Dict[str, Any]] = []
    for e in (message.embeds or []):
        color_hex = ""
        try:
            if e.color and getattr(e.color, "value", 0):
                color_hex = f"#{int(e.color.value):06x}"
        except Exception:
            color_hex = ""
        author_obj = None
        if e.author and e.author.name:
            author_obj = {
                "name": str(e.author.name)[:256],
                "iconUrl": str(e.author.icon_url or ""),
                "url": str(e.author.url or ""),
            }
        footer_obj = None
        if e.footer and e.footer.text:
            footer_obj = {
                "text": str(e.footer.text)[:512],
                "iconUrl": str(e.footer.icon_url or ""),
            }
        fields_out = []
        for fld in (e.fields or [])[:25]:
            fields_out.append({
                "name": str(fld.name or "")[:256],
                "value": str(fld.value or "")[:1024],
                "inline": bool(fld.inline),
            })
        ts_iso = ""
        try:
            if e.timestamp:
                ts_iso = e.timestamp.astimezone(datetime.timezone.utc).isoformat()
        except Exception:
            ts_iso = ""
        embeds_out.append({
            "title": str(e.title or "")[:256],
            "url": str(e.url or ""),
            "description": str(e.description or "")[:4096],
            "color": color_hex,
            "author": author_obj,
            "fields": fields_out,
            "thumbnailUrl": str(e.thumbnail.url) if (e.thumbnail and e.thumbnail.url) else "",
            "imageUrl": str(e.image.url) if (e.image and e.image.url) else "",
            "footer": footer_obj,
            "timestamp": ts_iso,
        })

    attachments_out = [
        {
            "name": str(a.filename or "file")[:120],
            "url": str(a.url or ""),
            "contentType": str(a.content_type or ""),
        }
        for a in (message.attachments or [])[:6]
    ]

    avatar_url = ""
    try:
        if message.author and message.author.display_avatar:
            avatar_url = str(message.author.display_avatar.url)
    except Exception:
        avatar_url = ""

    created_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    try:
        if message.created_at:
            created_iso = message.created_at.astimezone(datetime.timezone.utc).isoformat()
    except Exception:
        pass

    return {
        "id": str(message.id),
        "dealId": deal_id,
        "author": str(getattr(message.author, "display_name", None) or getattr(message.author, "name", None) or "Webhook")[:80],
        "avatarUrl": avatar_url,
        "content": str(message.content or "")[:2000],
        "createdAt": created_iso,
        "embeds": embeds_out,
        "attachments": attachments_out,
    }


async def _resolve_webhook_target_category(bot: commands.Bot) -> Tuple[Optional[discord.Guild], Optional[discord.CategoryChannel], Dict[Any, discord.PermissionOverwrite]]:
    base_id = int(os.getenv("RELIFE_WEBHOOK_CHANNEL_ID") or DEFAULT_WEBHOOK_BASE_CHANNEL_ID)
    base_ch = bot.get_channel(base_id)
    if base_ch is None:
        try:
            base_ch = await bot.fetch_channel(base_id)
        except Exception:
            base_ch = None

    guild: Optional[discord.Guild] = getattr(base_ch, "guild", None)
    if guild is None and bot.guilds:
        guild = bot.guilds[0]
    if guild is None:
        return None, None, {}

    category: Optional[discord.CategoryChannel] = None
    if isinstance(base_ch, discord.CategoryChannel) and len(base_ch.channels) < 50:
        category = base_ch
    elif isinstance(base_ch, discord.TextChannel) and base_ch.category and len(base_ch.category.channels) < 50:
        category = base_ch.category

    if category is None:
        for cid in FALLBACK_WEB_CATEGORY_IDS:
            cat = guild.get_channel(cid)
            if isinstance(cat, discord.CategoryChannel) and len(cat.channels) < 50:
                category = cat
                break

    overwrites: Dict[Any, discord.PermissionOverwrite] = {
        guild.default_role: discord.PermissionOverwrite(view_channel=False),
    }
    if guild.me is not None:
        overwrites[guild.me] = discord.PermissionOverwrite(
            view_channel=True,
            send_messages=True,
            read_message_history=True,
            manage_channels=True,
            manage_webhooks=True,
        )
    # Preserve any staff/admin role view overrides from the reference channel
    if base_ch is not None and hasattr(base_ch, "overwrites"):
        for target, perm in base_ch.overwrites.items():
            if target == guild.default_role or target == guild.me:
                continue
            if perm.view_channel is True:
                overwrites[target] = perm

    return guild, category, overwrites


async def _create_deal_webhook(deal_id: str, deal_name: str, actor_uid: str) -> Dict[str, Any]:
    existing = _DEAL_WEBHOOKS.get(deal_id)
    if existing and not existing.get("closed") and existing.get("webhookUrl"):
        return {
            "ok": True,
            "exists": True,
            "closed": False,
            "dealId": deal_id,
            "channelId": str(existing.get("channelId") or ""),
            "webhookId": str(existing.get("webhookId") or ""),
            "webhookUrl": str(existing.get("webhookUrl") or ""),
            "messages": list(existing.get("messages") or []),
        }

    if _BOT is None or not _BOT.is_ready():
        return {"ok": False, "status": 503, "error": "Discord bot is starting up. Retry in a moment."}

    guild, category, overwrites = await _resolve_webhook_target_category(_BOT)
    if guild is None:
        return {"ok": False, "status": 503, "error": "Bot is not connected to the Discord server."}

    ch_name = _slug_channel(deal_name, deal_id)
    try:
        new_ch = await guild.create_text_channel(
            name=ch_name,
            category=category,
            overwrites=overwrites,
            topic=f"Dedicated ReLife transaction webhook channel for deal {deal_id}",
            reason=f"ReLife Website Create Webhook for deal {deal_id}",
        )
        wh = await new_ch.create_webhook(
            name=f"ReLife-{deal_id[:8]}",
            reason=f"Dedicated webhook for ReLife transaction {deal_id}",
        )
    except Exception as e:
        print(f"[relife_web_bridge] Failed creating deal webhook for {deal_id}: {e}")
        return {"ok": False, "status": 500, "error": f"Discord channel/webhook creation failed: {e}"}

    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    rec = {
        "dealId": deal_id,
        "dealName": (deal_name or "")[:100],
        "channelId": str(new_ch.id),
        "channelName": new_ch.name,
        "webhookId": str(wh.id),
        "webhookUrl": wh.url,
        "createdAt": now_iso,
        "createdBy": actor_uid,
        "closed": False,
        "messages": list(existing.get("messages") or []) if existing else [],
    }
    _DEAL_WEBHOOKS[deal_id] = rec
    _rebuild_webhook_indexes()
    _save_deal_webhooks()

    try:
        await new_ch.send(
            f"🔗 **Dedicated ReLife Transaction Webhook Ready**\n"
            f"Deal: **{deal_name or deal_id[:8]}** (`{deal_id}`)\n"
            f"Any message or embed sent to this webhook streams live to ONLY this transaction's Webhook tab."
        )
    except Exception:
        pass

    if _RELAY is not None:
        await _RELAY.push_deal_webhook_status(
            deal_id,
            {"type": "ready", "exists": True, "closed": False, "channelId": str(new_ch.id)},
        )

    print(f"🔗 [relife_web_bridge] Created dedicated channel #{new_ch.name} ({new_ch.id}) + webhook {wh.id} for deal {deal_id}")
    return {
        "ok": True,
        "exists": True,
        "closed": False,
        "dealId": deal_id,
        "channelId": str(new_ch.id),
        "webhookId": str(wh.id),
        "webhookUrl": wh.url,
        "messages": rec["messages"],
    }


async def _delete_deal_webhook(deal_id: str) -> Dict[str, Any]:
    rec = _DEAL_WEBHOOKS.get(deal_id)
    if not rec:
        return {"ok": True, "exists": False, "closed": True, "dealId": deal_id}
    wh_id = str(rec.get("webhookId") or "").strip()
    ch_id = str(rec.get("channelId") or "").strip()
    if _BOT is not None and _BOT.is_ready() and ch_id.isdigit() and wh_id.isdigit():
        try:
            ch = _BOT.get_channel(int(ch_id)) or await _BOT.fetch_channel(int(ch_id))
            if isinstance(ch, discord.TextChannel):
                for wh in await ch.webhooks():
                    if str(wh.id) == wh_id:
                        await wh.delete(reason=f"ReLife transaction {deal_id} ended")
                        break
        except Exception as e:
            print(f"[relife_web_bridge] Webhook cleanup warning for {deal_id}: {e}")
    rec["closed"] = True
    rec["webhookUrl"] = ""
    _rebuild_webhook_indexes()
    _save_deal_webhooks()
    if _RELAY is not None:
        await _RELAY.push_deal_webhook_status(
            deal_id,
            {"type": "closed", "exists": True, "closed": True, "channelId": ch_id},
        )
    return {"ok": True, "exists": True, "closed": True, "dealId": deal_id}


async def _get_deal_webhook_info(deal_id: str, can_manage: bool) -> Dict[str, Any]:
    rec = _DEAL_WEBHOOKS.get(deal_id)
    if not rec:
        return {
            "ok": True,
            "exists": False,
            "closed": False,
            "dealId": deal_id,
            "channelId": "",
            "messages": [],
        }
    out: Dict[str, Any] = {
        "ok": True,
        "exists": True,
        "closed": bool(rec.get("closed")),
        "dealId": deal_id,
        "channelId": str(rec.get("channelId") or ""),
        "channelName": str(rec.get("channelName") or ""),
        "createdAt": str(rec.get("createdAt") or ""),
        "messages": list(rec.get("messages") or []),
    }
    if can_manage and not rec.get("closed") and rec.get("webhookUrl"):
        out["webhookUrl"] = str(rec["webhookUrl"])
    return out


async def _handle_discord_webhook_message(message: discord.Message) -> None:
    if not message.webhook_id:
        return
    wh_id = str(message.webhook_id)
    ch_id = str(message.channel.id)
    deal_id = _WEBHOOK_ID_TO_DEAL.get(wh_id)
    # Strict 1-to-1 verification: message MUST come from the exact webhook AND channel bound to this deal!
    if not deal_id or _CHANNEL_ID_TO_DEAL.get(ch_id) != deal_id:
        return
    rec = _DEAL_WEBHOOKS.get(deal_id)
    if not rec or rec.get("closed"):
        return
    serialized = _serialize_discord_message(deal_id, message)
    msgs = list(rec.get("messages") or [])
    msgs.append(serialized)
    if len(msgs) > MAX_STORED_WEBHOOK_MESSAGES:
        msgs = msgs[-MAX_STORED_WEBHOOK_MESSAGES:]
    rec["messages"] = msgs
    _save_deal_webhooks()
    if _RELAY is not None:
        await _RELAY.push_deal_webhook_message(deal_id, serialized)


async def _get_http() -> aiohttp.ClientSession:
    global _SESSION
    if _SESSION is None or _SESSION.closed:
        timeout = aiohttp.ClientTimeout(total=15)
        _SESSION = aiohttp.ClientSession(timeout=timeout)
    return _SESSION


async def api_call(payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
    cfg = _get_cfg()
    secret = cfg.get("secret", "")
    site_url = cfg.get("site_url", DEFAULT_SITE_URL)
    if not secret:
        return 0, {"ok": False, "error": "NOT_CONFIGURED", "message": "Bot bridge secret is not configured yet. Run /setwebbridge."}
    url = f"{site_url}/api/bot-bridge"
    headers = {
        "Content-Type": "application/json",
        "x-bot-secret": secret,
        "User-Agent": "ReLife-Discord-Bot/1.0",
    }
    try:
        sess = await _get_http()
        async with sess.post(url, json=payload, headers=headers) as resp:
            text = await resp.text()
            try:
                data = json.loads(text)
            except Exception:
                data = {"ok": False, "error": f"HTTP_{resp.status}", "message": text[:200]}
            return resp.status, data
    except Exception as e:
        return 0, {"ok": False, "error": "NETWORK_ERROR", "message": str(e)}


def _fmt_expiry(key_obj: Dict[str, Any]) -> str:
    exp = key_obj.get("expiresAt")
    days = int(key_obj.get("durationDays") or 0)
    if exp:
        try:
            dt = datetime.datetime.fromisoformat(str(exp).replace("Z", "+00:00"))
            ts = int(dt.timestamp())
            return f"<t:{ts}:R> (<t:{ts}:d>)"
        except Exception:
            return str(exp)
    if days > 0:
        return f"{days}d (starts on first app use)"
    return "Lifetime / Unlimited"


async def _send_dm_or_respond(
    interaction: discord.Interaction,
    *,
    embed: Optional[discord.Embed] = None,
    embeds: Optional[List[discord.Embed]] = None,
    content: Optional[str] = None,
    view: Optional[discord.ui.View] = None,
    ephemeral_notice: str = "📬 Sent to your DMs!",
) -> None:
    """Always delivers private data via DM when invoked in a server channel."""
    send_kwargs: Dict[str, Any] = {}
    if content:
        send_kwargs["content"] = content
    if embed is not None:
        send_kwargs["embed"] = embed
    if embeds is not None:
        send_kwargs["embeds"] = embeds
    if view is not None:
        send_kwargs["view"] = view

    # Already inside DM with the bot
    if interaction.guild is None:
        if interaction.response.is_done():
            await interaction.followup.send(**send_kwargs)
        else:
            await interaction.response.send_message(**send_kwargs)
        return

    # Invoked inside a server: DM the user directly, then acknowledge ephemerally
    try:
        await interaction.user.send(**send_kwargs)
        if interaction.response.is_done():
            await interaction.followup.send(ephemeral_notice, ephemeral=True)
        else:
            await interaction.response.send_message(ephemeral_notice, ephemeral=True)
    except discord.Forbidden:
        msg = (
            "❌ I couldn't DM you because your **Direct Messages** are closed.\n"
            "Enable **Allow direct messages from server members** (or DM me directly) and try again!"
        )
        if interaction.response.is_done():
            await interaction.followup.send(msg, ephemeral=True)
        else:
            await interaction.response.send_message(msg, ephemeral=True)


# =============================================================================
# Persistent Interactive Components (Work in DMs even after bot restarts!)
# =============================================================================

class DeltaKeySubmitModal(ui.Modal, title="Submit Delta Key to Cloud Phone"):
    delta_key = ui.TextInput(
        label="Paste your Delta Executor Key",
        placeholder="FREE_... or your Delta key",
        style=discord.TextStyle.short,
        min_length=4,
        max_length=256,
        required=True,
    )

    def __init__(self, license_key: str = ""):
        super().__init__()
        self.license_key = license_key

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        raw_key = str(self.delta_key.value or "").strip()
        status, data = await api_call({
            "action": "submitDeltaKey",
            "discordId": str(interaction.user.id),
            "deltaKey": raw_key,
            "licenseKey": self.license_key,
        })
        if status == 200 and data.get("ok"):
            emb = discord.Embed(
                title="✅ Delta Key Sent to Cloud Phone",
                description=data.get("message") or "Key queued! Your device will apply it within ~30 seconds.",
                color=0x10B981,
            )
            if data.get("licenseKey"):
                emb.add_field(name="License Key", value=f"`{data['licenseKey']}`", inline=True)
            if data.get("deviceLabel"):
                emb.add_field(name="Device", value=str(data["deviceLabel"]), inline=True)
            await interaction.followup.send(embed=emb, ephemeral=(interaction.guild is not None))
        else:
            err = data.get("message") or data.get("error") or "Failed to submit Delta key."
            await interaction.followup.send(f"❌ {err}", ephemeral=(interaction.guild is not None))


class DeltaKeyDmButton(
    ui.DynamicItem[ui.Button],
    template=r"relife_dk:(?P<lkey>[A-Z0-9_-]*)",
):
    def __init__(self, license_key: str = ""):
        self.license_key = license_key
        super().__init__(
            ui.Button(
                label="Submit Delta Key",
                emoji="🔑",
                style=discord.ButtonStyle.success,
                custom_id=f"relife_dk:{license_key}",
            )
        )

    @classmethod
    async def from_custom_id(
        cls,
        interaction: discord.Interaction,
        item: ui.Button,
        match: re.Match[str],
    ):
        return cls(license_key=match.group("lkey") or "")

    async def callback(self, interaction: discord.Interaction):
        await interaction.response.send_modal(DeltaKeySubmitModal(self.license_key))


class OrderRejectModal(ui.Modal, title="Reject ReLife Order"):
    reason = ui.TextInput(
        label="Rejection Reason (sent to buyer via DM)",
        placeholder="e.g. Receipt unclear or reference number invalid",
        style=discord.TextStyle.paragraph,
        required=False,
        max_length=500,
    )

    def __init__(self, order_id: str):
        super().__init__()
        self.order_id = order_id

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "reviewOrder",
            "discordId": str(interaction.user.id),
            "orderId": self.order_id,
            "decision": "reject",
            "ownerMessage": str(self.reason.value or "").strip(),
        })
        if status == 200 and data.get("ok"):
            await interaction.followup.send(
                f"❌ Order `{self.order_id}` rejected. The buyer will be notified via DM.",
                ephemeral=(interaction.guild is not None),
            )
        else:
            err = data.get("message") or data.get("error") or "Could not reject order."
            await interaction.followup.send(f"⚠️ {err}", ephemeral=(interaction.guild is not None))


class OrderApproveButton(
    ui.DynamicItem[ui.Button],
    template=r"relife_ord_ok:(?P<oid>[A-Za-z0-9_-]+)",
):
    def __init__(self, order_id: str):
        self.order_id = order_id
        super().__init__(
            ui.Button(
                label=f"Approve {order_id[-6:]}",
                emoji="✅",
                style=discord.ButtonStyle.success,
                custom_id=f"relife_ord_ok:{order_id}",
            )
        )

    @classmethod
    async def from_custom_id(cls, interaction: discord.Interaction, item: ui.Button, match: re.Match[str]):
        return cls(order_id=match.group("oid"))

    async def callback(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "reviewOrder",
            "discordId": str(interaction.user.id),
            "orderId": self.order_id,
            "decision": "approve",
        })
        if status == 200 and data.get("ok"):
            cnt = data.get("generatedCount", 0)
            await interaction.followup.send(
                f"✅ Approved order `{self.order_id}` ({data.get('productName', '')}) — generated **{cnt}** key(s). Buyer will be DM'd automatically!",
                ephemeral=(interaction.guild is not None),
            )
        else:
            err = data.get("message") or data.get("error") or "Could not approve order."
            await interaction.followup.send(f"⚠️ {err}", ephemeral=(interaction.guild is not None))


class OrderRejectButton(
    ui.DynamicItem[ui.Button],
    template=r"relife_ord_no:(?P<oid>[A-Za-z0-9_-]+)",
):
    def __init__(self, order_id: str):
        self.order_id = order_id
        super().__init__(
            ui.Button(
                label=f"Reject {order_id[-6:]}",
                emoji="❌",
                style=discord.ButtonStyle.danger,
                custom_id=f"relife_ord_no:{order_id}",
            )
        )

    @classmethod
    async def from_custom_id(cls, interaction: discord.Interaction, item: ui.Button, match: re.Match[str]):
        return cls(order_id=match.group("oid"))

    async def callback(self, interaction: discord.Interaction):
        await interaction.response.send_modal(OrderRejectModal(self.order_id))


def _build_delta_key_view(license_key: str, key_url: str = "") -> ui.View:
    view = ui.View(timeout=None)
    if key_url and (key_url.startswith("https://") or key_url.startswith("http://")):
        view.add_item(
            ui.Button(
                label="Get Delta Key Link",
                emoji="🔗",
                style=discord.ButtonStyle.link,
                url=key_url,
            )
        )
    view.add_item(DeltaKeyDmButton(license_key))
    return view


# =============================================================================
# Outbox Event Dispatcher (DMs Users + Posts Release Notes to Channel!)
# =============================================================================

async def _fetch_discord_user(bot: commands.Bot, raw_id: Any) -> Optional[discord.User]:
    try:
        uid = int(str(raw_id or "").strip())
    except Exception:
        return None
    user = bot.get_user(uid)
    if user is None:
        try:
            user = await bot.fetch_user(uid)
        except Exception:
            return None
    return user


async def _dispatch_event(bot: commands.Bot, ev: Dict[str, Any]) -> bool:
    ev_type = str(ev.get("type") or "")
    cfg = _get_cfg()
    site_url = cfg.get("site_url", DEFAULT_SITE_URL)

    if ev_type == "order_approved":
        user = await _fetch_discord_user(bot, ev.get("discordId"))
        if not user:
            return True  # Invalid/unreachable user ID — ack so it doesn't stall queue
        order_id = ev.get("orderId") or ""
        product = ev.get("productName") or "ReLife Order"
        msg = ev.get("ownerMessage") or "Your order has been approved and completed!"
        keys = ev.get("generatedKeys") or []
        highlights = ev.get("highlights") or []

        emb = discord.Embed(
            title=f"✅ Order Approved & Done — {product}",
            description=msg,
            color=0x10B981,
            timestamp=datetime.datetime.now(datetime.timezone.utc),
        )
        if order_id:
            emb.add_field(name="Order ID", value=f"`{order_id}`", inline=True)
        if keys:
            emb.add_field(
                name=f"🔑 ReLife License Key{'s' if len(keys) > 1 else ''}",
                value="\n".join(f"`{k}`" for k in keys[:10]),
                inline=False,
            )
        extra_lines = []
        for h in highlights[:8]:
            if not isinstance(h, dict):
                continue
            if h.get("kind") == "key" and h.get("value") in keys:
                continue
            lbl = str(h.get("label") or "Info")
            val = str(h.get("value") or "")
            if val:
                extra_lines.append(f"**{lbl}:** {val}")
        if extra_lines:
            emb.add_field(name="📦 Delivery & Links", value="\n".join(extra_lines)[:1024], inline=False)
        emb.set_footer(text=f"ReLife Dashboard • {site_url}")

        view = ui.View(timeout=None)
        view.add_item(ui.Button(label="Open ReLife Dashboard", emoji="🌐", style=discord.ButtonStyle.link, url=site_url))
        try:
            await user.send(embed=emb, view=view)
        except discord.Forbidden:
            print(f"[relife_web_bridge] Could not DM user {user.id} for order_approved (DMs closed).")
        return True

    if ev_type == "order_rejected":
        user = await _fetch_discord_user(bot, ev.get("discordId"))
        if not user:
            return True
        emb = discord.Embed(
            title=f"❌ Order Rejected — {ev.get('productName') or 'ReLife Order'}",
            description=ev.get("ownerMessage") or "Your order was rejected. Please check your payment details.",
            color=0xEF4444,
            timestamp=datetime.datetime.now(datetime.timezone.utc),
        )
        if ev.get("orderId"):
            emb.add_field(name="Order ID", value=f"`{ev['orderId']}`", inline=True)
        emb.set_footer(text=f"ReLife Dashboard • {site_url}")
        try:
            await user.send(embed=emb)
        except discord.Forbidden:
            print(f"[relife_web_bridge] Could not DM user {user.id} for order_rejected (DMs closed).")
        return True

    if ev_type == "delta_key_needed":
        user = await _fetch_discord_user(bot, ev.get("discordId"))
        if not user:
            return True
        device = ev.get("deviceLabel") or "Your Cloud Phone"
        clone = ev.get("cloneLabel") or ""
        lkey = str(ev.get("licenseKey") or "")
        key_url = str(ev.get("keyUrl") or "")

        desc = (
            f"**{device}** needs a new **Delta Executor Key**.\n\n"
            "1️⃣ Click **Get Delta Key Link** below and complete verification.\n"
            "2️⃣ Click **🔑 Submit Delta Key** right here in this DM and paste your key — "
            "your cloud phone will apply it automatically within ~30 seconds!"
        )
        emb = discord.Embed(
            title="🔑 Cloud Phone Needs Delta Key",
            description=desc,
            color=0x06B6D4,
            timestamp=datetime.datetime.now(datetime.timezone.utc),
        )
        emb.add_field(name="📱 Device", value=str(device), inline=True)
        if clone:
            emb.add_field(name="🎮 Clone", value=str(clone), inline=True)
        if lkey:
            emb.add_field(name="🪪 ReLife Key", value=f"`{lkey}`", inline=True)
        if key_url:
            emb.add_field(name="🔗 Direct Key Link", value=key_url[:1000], inline=False)
        emb.set_footer(text="ReLife Auto-Key System • Submit key directly from DM")

        view = _build_delta_key_view(lkey, key_url)
        try:
            await user.send(embed=emb, view=view)
        except discord.Forbidden:
            print(f"[relife_web_bridge] Could not DM user {user.id} for delta_key_needed (DMs closed).")
        return True

    if ev_type == "delta_key_applied":
        user = await _fetch_discord_user(bot, ev.get("discordId"))
        if not user:
            return True
        device = ev.get("deviceLabel") or "Your Cloud Phone"
        emb = discord.Embed(
            title="✅ Delta Key Applied",
            description=f"**{device}** applied your new Delta key and is resuming clones!",
            color=0x10B981,
            timestamp=datetime.datetime.now(datetime.timezone.utc),
        )
        if ev.get("licenseKey"):
            emb.add_field(name="License Key", value=f"`{ev['licenseKey']}`", inline=True)
        try:
            await user.send(embed=emb)
        except discord.Forbidden:
            pass
        return True

    if ev_type == "release_announcement":
        ch_id = int(ev.get("channelId") or cfg.get("release_channel_id") or DEFAULT_RELEASE_CHANNEL_ID)
        channel = bot.get_channel(ch_id)
        if channel is None:
            try:
                channel = await bot.fetch_channel(ch_id)
            except Exception as e:
                print(f"[relife_web_bridge] Could not fetch release channel {ch_id}: {e}")
                return False
        version = str(ev.get("version") or "Latest").strip()
        notes = str(ev.get("notes") or f"ReLife v{version} is now live!").strip()
        force_upd = bool(ev.get("forceUpdate"))
        epoch = ev.get("updateEpoch")

        emb = discord.Embed(
            title=f"🚀 ReLife Update — v{version}",
            description=notes[:4000],
            color=0x8B5CF6,
            timestamp=datetime.datetime.now(datetime.timezone.utc),
        )
        if force_upd:
            emb.add_field(name="⚠️ Update Type", value="**Required Update** — Please update in-app right away.", inline=False)
        else:
            emb.add_field(name="📲 How to Update", value="Open the **ReLife App** and tap the update prompt to install automatically.", inline=False)
        footer_txt = f"ReLife Official Release • v{version}"
        if epoch:
            footer_txt += f" • Build #{epoch}"
        emb.set_footer(text=footer_txt)

        try:
            await channel.send(embed=emb)
            print(f"[relife_web_bridge] Posted release notes v{version} to channel {ch_id}.")
            return True
        except Exception as e:
            print(f"[relife_web_bridge] Failed sending release notes to {ch_id}: {e}")
            return False

    return True


async def sync_daily_discord_invite(bot: commands.Bot) -> Tuple[bool, str]:
    """Creates a fresh 25-hour Discord server invite and pushes it to the ReLife website."""
    cfg = _get_cfg()
    if not cfg.get("secret"):
        return False, "Bot bridge secret not configured."

    guild: Optional[discord.Guild] = None
    ch_id = int(cfg.get("release_channel_id") or DEFAULT_RELEASE_CHANNEL_ID)
    rel_ch = bot.get_channel(ch_id)
    if rel_ch is not None and hasattr(rel_ch, "guild"):
        guild = rel_ch.guild
    if guild is None and bot.guilds:
        guild = bot.guilds[0]
    if guild is None:
        return False, "Bot is not in any Discord server."

    target_ch = None
    candidates = [
        getattr(guild, "rules_channel", None),
        getattr(guild, "system_channel", None),
        getattr(guild, "public_updates_channel", None),
        rel_ch if isinstance(rel_ch, discord.TextChannel) else None,
        *list(guild.text_channels),
    ]
    me = guild.me or guild.get_member(bot.user.id) if bot.user else None
    for ch in candidates:
        if ch is None or not isinstance(ch, discord.TextChannel):
            continue
        perms = ch.permissions_for(me) if me else None
        if perms is None or perms.create_instant_invite:
            target_ch = ch
            break
    if target_ch is None:
        return False, f"No channel with Create Invite permission in {guild.name}."

    try:
        # 25h lifetime gives a 1-hour overlap buffer before the next daily 24h refresh
        invite = await target_ch.create_invite(
            max_age=25 * 3600,
            max_uses=0,
            unique=True,
            reason="ReLife Website daily auto-refreshed server invite",
        )
    except Exception as e:
        return False, f"Failed creating Discord invite: {e}"

    status, data = await api_call({
        "action": "updateDiscordInvite",
        "inviteUrl": invite.url,
        "serverName": guild.name,
    })
    if status == 200 and data.get("ok"):
        print(f"🔗 [relife_web_bridge] Synced daily Discord invite -> {invite.url} ({guild.name})")
        return True, invite.url
    return False, str(data.get("message") or data.get("error") or f"HTTP {status}")


@tasks.loop(hours=24)
async def _daily_invite_refresher():
    if _BOT is None or not _BOT.is_ready():
        return
    cfg = _get_cfg()
    if not cfg.get("secret"):
        return
    ok, info = await sync_daily_discord_invite(_BOT)
    if not ok:
        print(f"[relife_web_bridge] Daily invite refresh skipped/failed: {info}")


@_daily_invite_refresher.before_loop
async def _before_daily_invite():
    if _BOT is not None:
        await _BOT.wait_until_ready()


@tasks.loop(seconds=10)
async def _outbox_poller():
    if _BOT is None or not _BOT.is_ready():
        return
    cfg = _get_cfg()
    if not cfg.get("secret"):
        return
    status, data = await api_call({"action": "pollEvents", "limit": 25})
    if status != 200 or not data.get("ok"):
        return
    events = data.get("events") or []
    if not events:
        return
    acked: List[str] = []
    for ev in events:
        ev_id = str(ev.get("id") or "")
        if not ev_id:
            continue
        try:
            ok = await _dispatch_event(_BOT, ev)
            if ok:
                acked.append(ev_id)
        except Exception as e:
            print(f"[relife_web_bridge] Error dispatching event {ev_id}: {e}")
    if acked:
        await api_call({"action": "ackEvents", "ids": acked})


# =============================================================================
# Registration & Slash Commands
# =============================================================================

def register(bot: commands.Bot) -> None:
    global _BOT
    _BOT = bot
    _load_config()
    _load_deal_webhooks()

    @bot.listen("on_message")
    async def _on_deal_webhook_message(message: discord.Message):
        try:
            await _handle_discord_webhook_message(message)
        except Exception as e:
            print(f"[relife_web_bridge] on_message webhook relay error: {e}")

    # ---------- USER COMMANDS (DM-First!) ----------

    @bot.tree.command(name="mykeys", description="DM yourself all your ReLife license keys & device status")
    async def cmd_mykeys(interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "getUserProfile",
            "discordId": str(interaction.user.id),
        })
        if status != 200 or not data.get("ok"):
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Bridge error.'}", ephemeral=True)
            return
        keys = data.get("keys") or []
        if not keys:
            emb = discord.Embed(
                title="🔑 Your ReLife Keys",
                description=(
                    "No ReLife license keys are linked to your Discord account yet.\n"
                    f"Log in & connect Discord at **{_get_cfg()['site_url']}** to redeem or purchase a key."
                ),
                color=0x64748B,
            )
            await _send_dm_or_respond(interaction, embed=emb)
            return

        emb = discord.Embed(
            title=f"🔑 Your ReLife License Keys ({len(keys)})",
            description="Only visible to you in DMs. Tap **Submit Delta Key** below anytime your cloud phone needs a key.",
            color=0x06B6D4,
            timestamp=datetime.datetime.now(datetime.timezone.utc),
        )
        primary_key = ""
        for k in keys[:10]:
            code = k.get("key") or ""
            if not primary_key:
                primary_key = code
            st = str(k.get("status") or "active").upper()
            tier = str(k.get("tier") or "standard").upper()
            dev = k.get("boundDeviceLabel") or ("Bound" if k.get("hwidBound") else "Not bound yet")
            exp_txt = _fmt_expiry(k)
            val = (
                f"**Status:** `{st}` • **Tier:** `{tier}` • **Max Clones:** `{k.get('maxClones', 9)}`\n"
                f"**Device:** {dev}\n"
                f"**Expires:** {exp_txt}"
            )
            emb.add_field(name=f"`{code}` — {k.get('label') or 'ReLife Key'}", value=val, inline=False)

        view = _build_delta_key_view(primary_key)
        view.add_item(ui.Button(label="Open Website", emoji="🌐", style=discord.ButtonStyle.link, url=_get_cfg()["site_url"]))
        await _send_dm_or_respond(interaction, embed=emb, view=view)

    @bot.tree.command(name="myorders", description="DM yourself your ReLife website orders & delivered keys")
    async def cmd_myorders(interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "getUserProfile",
            "discordId": str(interaction.user.id),
        })
        if status != 200 or not data.get("ok"):
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Bridge error.'}", ephemeral=True)
            return
        orders = data.get("orders") or []
        if not orders:
            emb = discord.Embed(
                title="📦 Your ReLife Orders",
                description=f"You have no orders yet. Browse packages at **{_get_cfg()['site_url']}**.",
                color=0x64748B,
            )
            await _send_dm_or_respond(interaction, embed=emb)
            return

        emb = discord.Embed(
            title=f"📦 Your Recent Orders ({len(orders)})",
            color=0x8B5CF6,
            timestamp=datetime.datetime.now(datetime.timezone.utc),
        )
        for o in orders[:8]:
            st = str(o.get("status") or "pending").upper()
            emoji = "✅" if st == "APPROVED" else ("❌" if st == "REJECTED" else "⏳")
            keys = o.get("generatedKeys") or []
            lines = [
                f"**Status:** {emoji} `{st}` • **Total:** {o.get('currency', 'USD')} {o.get('totalPrice', 0)} (x{o.get('quantity', 1)})",
            ]
            if o.get("ownerMessage"):
                lines.append(f"**Note:** {str(o['ownerMessage'])[:180]}")
            if keys:
                lines.append("**Key(s):** " + ", ".join(f"`{k}`" for k in keys[:4]))
            emb.add_field(name=f"{o.get('productName', 'Order')} • `{o.get('id', '')}`", value="\n".join(lines), inline=False)
        await _send_dm_or_respond(interaction, embed=emb)

    @bot.tree.command(name="submitdeltakey", description="Send your Delta Executor key directly to your cloud phone")
    @app_commands.describe(delta_key="Your Delta Executor key", license_key="Optional specific ReLife license key (DC-...)")
    async def cmd_submitdeltakey(interaction: discord.Interaction, delta_key: str, license_key: str = ""):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "submitDeltaKey",
            "discordId": str(interaction.user.id),
            "deltaKey": delta_key.strip(),
            "licenseKey": license_key.strip(),
        })
        if status == 200 and data.get("ok"):
            emb = discord.Embed(
                title="✅ Delta Key Queued",
                description=data.get("message") or "Key sent to your cloud phone!",
                color=0x10B981,
            )
            if data.get("licenseKey"):
                emb.add_field(name="ReLife Key", value=f"`{data['licenseKey']}`", inline=True)
            await _send_dm_or_respond(interaction, embed=emb, ephemeral_notice="✅ Delta key queued — confirmation sent to your DMs!")
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Failed.'}", ephemeral=True)

    @bot.tree.command(name="myaccount", description="DM yourself your linked ReLife website account summary")
    async def cmd_myaccount(interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "getUserProfile",
            "discordId": str(interaction.user.id),
        })
        if status != 200 or not data.get("ok"):
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Bridge error.'}", ephemeral=True)
            return
        acc = data.get("account")
        role = str(data.get("role") or "member").upper()
        keys = data.get("keys") or []
        orders = data.get("orders") or []
        emb = discord.Embed(
            title="👤 Your ReLife Website Account",
            color=0x06B6D4,
            timestamp=datetime.datetime.now(datetime.timezone.utc),
        )
        if acc:
            emb.add_field(name="Email", value=f"`{acc.get('email') or '—'}` ({'Verified' if acc.get('emailVerified') else 'Unverified'})", inline=False)
            emb.add_field(name="Website Role", value=f"`{role}`", inline=True)
            emb.add_field(name="Keys", value=f"`{len(keys)}`", inline=True)
            emb.add_field(name="Orders", value=f"`{len(orders)}`", inline=True)
            if data.get("permissions"):
                emb.add_field(name="Staff Permissions", value=", ".join(f"`{p}`" for p in data["permissions"]), inline=False)
        else:
            emb.description = f"No website account is linked to your Discord ID yet.\nSign in & link Discord at **{_get_cfg()['site_url']}**."
        await _send_dm_or_respond(interaction, embed=emb)

    @bot.tree.command(name="relife", description="DM yourself the latest ReLife app version & release notes")
    async def cmd_relife(interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({"action": "getLatestRelease"})
        if status != 200 or not data.get("ok"):
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Could not fetch release info.'}", ephemeral=True)
            return
        ver = data.get("liveVersion") or data.get("githubLatestVersion") or "Latest"
        notes = data.get("updateNotes") or data.get("githubLatestNotes") or "No release notes available yet."
        emb = discord.Embed(
            title=f"🚀 ReLife — v{ver}",
            description=str(notes)[:3800],
            color=0x8B5CF6,
        )
        emb.set_footer(text=f"ReLife Dashboard • {_get_cfg()['site_url']}")
        view = ui.View(timeout=None)
        view.add_item(ui.Button(label="Open ReLife Website", emoji="🌐", style=discord.ButtonStyle.link, url=_get_cfg()["site_url"]))
        await _send_dm_or_respond(interaction, embed=emb, view=view)

    # ---------- STAFF & OWNER COMMANDS (Role-checked against Website!) ----------

    @bot.tree.command(name="sitestats", description="[Staff/Owner] DM live ReLife website stats")
    async def cmd_sitestats(interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({"action": "getStats", "discordId": str(interaction.user.id)})
        if status != 200 or not data.get("ok"):
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Forbidden.'}", ephemeral=True)
            return
        st = data.get("stats") or {}
        emb = discord.Embed(
            title="📊 ReLife Website Stats",
            color=0x10B981,
            timestamp=datetime.datetime.now(datetime.timezone.utc),
        )
        emb.add_field(name="Total Keys", value=f"`{st.get('totalKeys', 0)}`", inline=True)
        emb.add_field(name="Unclaimed", value=f"`{st.get('unclaimedKeys', 0)}`", inline=True)
        emb.add_field(name="Bound Devices", value=f"`{st.get('boundDevices', 0)}`", inline=True)
        emb.add_field(name="Pending Orders", value=f"`{st.get('pendingOrders', 0)}`", inline=True)
        emb.add_field(name="Total Users", value=f"`{st.get('totalUsers', 0)}`", inline=True)
        emb.add_field(name="Banned Keys", value=f"`{st.get('bannedKeys', 0)}`", inline=True)
        emb.add_field(
            name="App Version",
            value=f"Live: `v{st.get('liveAppVersion') or '—'}` • GitHub: `v{st.get('githubLatestVersion') or '—'}` • Epoch `#{st.get('updateEpoch', 0)}`",
            inline=False,
        )
        await _send_dm_or_respond(interaction, embed=emb)

    @bot.tree.command(name="pendingorders", description="[Staff/Owner] DM pending website orders with Approve/Reject buttons")
    async def cmd_pendingorders(interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({"action": "listPendingOrders", "discordId": str(interaction.user.id)})
        if status != 200 or not data.get("ok"):
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Forbidden.'}", ephemeral=True)
            return
        orders = data.get("orders") or []
        if not orders:
            await _send_dm_or_respond(interaction, content="✅ No pending website orders right now!")
            return
        emb = discord.Embed(
            title=f"⏳ Pending ReLife Orders ({len(orders)})",
            description="Click **Approve** or **Reject** below (buyers are automatically notified in DM!).",
            color=0xF59E0B,
        )
        view = ui.View(timeout=None)
        for idx, o in enumerate(orders[:5]):
            oid = str(o.get("id") or "")
            buyer = f"<@{o['buyerDiscordId']}> ({o.get('buyerUsername', '')})" if o.get("buyerDiscordId") else str(o.get("buyerUsername", "Unknown"))
            emb.add_field(
                name=f"#{idx + 1} • `{oid}` — {o.get('productName', '')}",
                value=(
                    f"**Buyer:** {buyer}\n"
                    f"**Total:** {o.get('currency', 'USD')} {o.get('totalPrice', 0)} (x{o.get('quantity', 1)})\n"
                    f"**Method:** {o.get('paymentMethodLabel') or '—'} • **Ref:** `{o.get('referenceNo') or '—'}`"
                ),
                inline=False,
            )
            if oid:
                view.add_item(OrderApproveButton(oid))
                view.add_item(OrderRejectButton(oid))
        await _send_dm_or_respond(interaction, embed=emb, view=view)

    @bot.tree.command(name="approveorder", description="[Staff/Owner] Approve a pending website order & DM buyer")
    @app_commands.describe(order_id="Website Order ID", message="Optional seller note sent to buyer")
    async def cmd_approveorder(interaction: discord.Interaction, order_id: str, message: str = ""):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "reviewOrder",
            "discordId": str(interaction.user.id),
            "orderId": order_id.strip(),
            "decision": "approve",
            "ownerMessage": message.strip(),
        })
        if status == 200 and data.get("ok"):
            emb = discord.Embed(
                title="✅ Order Approved",
                description=f"Order `{order_id}` ({data.get('productName', '')}) approved!\nGenerated **{data.get('generatedCount', 0)}** key(s). Buyer will be notified via DM.",
                color=0x10B981,
            )
            if data.get("generatedKeys"):
                emb.add_field(name="Generated Key(s)", value="\n".join(f"`{k}`" for k in data["generatedKeys"]), inline=False)
            await _send_dm_or_respond(interaction, embed=emb, ephemeral_notice=f"✅ Approved `{order_id}` — details sent to your DMs!")
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Failed.'}", ephemeral=True)

    @bot.tree.command(name="rejectorder", description="[Staff/Owner] Reject a pending website order & DM buyer")
    @app_commands.describe(order_id="Website Order ID", reason="Reason shown to buyer")
    async def cmd_rejectorder(interaction: discord.Interaction, order_id: str, reason: str = ""):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "reviewOrder",
            "discordId": str(interaction.user.id),
            "orderId": order_id.strip(),
            "decision": "reject",
            "ownerMessage": reason.strip(),
        })
        if status == 200 and data.get("ok"):
            await _send_dm_or_respond(
                interaction,
                content=f"❌ Order `{order_id}` rejected. The buyer will be notified via DM.",
                ephemeral_notice=f"❌ Rejected `{order_id}`.",
            )
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Failed.'}", ephemeral=True)

    @bot.tree.command(name="createkey", description="[Staff/Owner] Create a ReLife license key (sent to your DM)")
    @app_commands.describe(days="Duration in days (0 = lifetime)", label="Optional label", tier="standard / pro / owner (Owner only for pro/owner)")
    async def cmd_createkey(interaction: discord.Interaction, days: int = 30, label: str = "Discord Key", tier: str = "standard"):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "createKey",
            "discordId": str(interaction.user.id),
            "days": days,
            "label": label.strip(),
            "tier": tier.strip().lower(),
        })
        if status == 200 and data.get("ok"):
            k = data.get("key") or {}
            emb = discord.Embed(
                title="🔑 License Key Created",
                description=f"```\n{k.get('key', '')}\n```",
                color=0x10B981,
            )
            emb.add_field(name="Tier", value=f"`{str(k.get('tier', 'standard')).upper()}`", inline=True)
            emb.add_field(name="Duration", value=_fmt_expiry(k), inline=True)
            emb.add_field(name="Label", value=str(k.get("label") or label), inline=False)
            await _send_dm_or_respond(interaction, embed=emb, ephemeral_notice="🔑 New key sent to your DMs!")
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Failed.'}", ephemeral=True)

    @bot.tree.command(name="keyinfo", description="[Staff/Owner] Inspect a ReLife license key in DM")
    @app_commands.describe(key="License key code (e.g. DC-...)")
    async def cmd_keyinfo(interaction: discord.Interaction, key: str):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "keyAction",
            "discordId": str(interaction.user.id),
            "subAction": "info",
            "key": key.strip(),
        })
        if status != 200 or not data.get("ok"):
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Not found.'}", ephemeral=True)
            return
        k = data.get("key") or {}
        emb = discord.Embed(title=f"🪪 Key Info — `{k.get('key', '')}`", color=0x06B6D4)
        emb.add_field(name="Status", value=f"`{str(k.get('status', '')).upper()}`", inline=True)
        emb.add_field(name="Tier", value=f"`{str(k.get('tier', '')).upper()}`", inline=True)
        emb.add_field(name="Max Clones", value=f"`{k.get('maxClones', 9)}`", inline=True)
        emb.add_field(name="Owner", value=f"<@{k['ownerDiscordId']}>" if k.get("ownerDiscordId") else "Unclaimed", inline=True)
        emb.add_field(name="Device", value=str(k.get("boundDeviceLabel") or ("Bound" if k.get("hwidBound") else "Unbound")), inline=True)
        emb.add_field(name="Expires", value=_fmt_expiry(k), inline=False)
        await _send_dm_or_respond(interaction, embed=emb)

    @bot.tree.command(name="extendkey", description="[Staff/Owner] Add (or subtract) days on a ReLife key")
    @app_commands.describe(key="License key code", days="Days to add (negative to subtract)")
    async def cmd_extendkey(interaction: discord.Interaction, key: str, days: int):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "keyAction",
            "discordId": str(interaction.user.id),
            "subAction": "extend",
            "key": key.strip(),
            "days": days,
        })
        if status == 200 and data.get("ok"):
            k = data.get("key") or {}
            await _send_dm_or_respond(
                interaction,
                content=f"⏱️ Updated `{k.get('key', key)}` by `{days:+d}` day(s). New expiry: {_fmt_expiry(k)}",
                ephemeral_notice="✅ Key duration updated (sent to DMs).",
            )
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Failed.'}", ephemeral=True)

    @bot.tree.command(name="resethwid", description="[Staff/Owner] Reset HWID binding on a ReLife key")
    @app_commands.describe(key="License key code")
    async def cmd_resethwid(interaction: discord.Interaction, key: str):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "keyAction",
            "discordId": str(interaction.user.id),
            "subAction": "resetHwid",
            "key": key.strip(),
        })
        if status == 200 and data.get("ok"):
            await _send_dm_or_respond(
                interaction,
                content=f"🔓 HWID reset for `{key.strip().upper()}`. The user can bind a new device now.",
                ephemeral_notice="✅ HWID reset confirmed in DMs.",
            )
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Failed.'}", ephemeral=True)

    @bot.tree.command(name="bankey", description="[Staff/Owner] Ban a ReLife license key")
    @app_commands.describe(key="License key code")
    async def cmd_bankey(interaction: discord.Interaction, key: str):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "keyAction",
            "discordId": str(interaction.user.id),
            "subAction": "ban",
            "key": key.strip(),
        })
        if status == 200 and data.get("ok"):
            await _send_dm_or_respond(interaction, content=f"🚫 Banned key `{key.strip().upper()}`.", ephemeral_notice="🚫 Key banned.")
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Failed.'}", ephemeral=True)

    @bot.tree.command(name="unbankey", description="[Staff/Owner] Reactivate a banned ReLife license key")
    @app_commands.describe(key="License key code")
    async def cmd_unbankey(interaction: discord.Interaction, key: str):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "keyAction",
            "discordId": str(interaction.user.id),
            "subAction": "unban",
            "key": key.strip(),
        })
        if status == 200 and data.get("ok"):
            await _send_dm_or_respond(interaction, content=f"✅ Reactivated key `{key.strip().upper()}`.", ephemeral_notice="✅ Key unbanned.")
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Failed.'}", ephemeral=True)

    @bot.tree.command(name="userinfo", description="[Staff/Owner] DM a member's ReLife website account & keys")
    @app_commands.describe(user="Discord member to inspect")
    async def cmd_userinfo(interaction: discord.Interaction, user: discord.User):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "userAction",
            "discordId": str(interaction.user.id),
            "subAction": "info",
            "targetDiscordId": str(user.id),
        })
        if status != 200 or not data.get("ok"):
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Not found.'}", ephemeral=True)
            return
        u = data.get("user") or {}
        keys = data.get("keys") or []
        emb = discord.Embed(title=f"👤 Website Member — {user}", color=0x8B5CF6)
        emb.add_field(name="Discord", value=f"<@{user.id}> (`{user.id}`)", inline=False)
        emb.add_field(name="Email", value=f"`{u.get('email') or '—'}`", inline=True)
        emb.add_field(name="Role", value=f"`{str(u.get('role', 'member')).upper()}`", inline=True)
        emb.add_field(name="Banned", value="🚫 YES" if u.get("banned") else "✅ NO", inline=True)
        emb.add_field(name="Keys / Orders", value=f"`{u.get('keyCount', 0)}` keys • `{u.get('orderCount', 0)}` orders", inline=False)
        if keys:
            emb.add_field(
                name="Linked Keys",
                value="\n".join(f"`{k.get('key')}` — {str(k.get('status', '')).upper()} ({_fmt_expiry(k)})" for k in keys[:8]),
                inline=False,
            )
        await _send_dm_or_respond(interaction, embed=emb)

    @bot.tree.command(name="banuser", description="[Staff/Owner] Ban a member on the ReLife website")
    @app_commands.describe(user="Discord member to ban on website")
    async def cmd_banuser(interaction: discord.Interaction, user: discord.User):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "userAction",
            "discordId": str(interaction.user.id),
            "subAction": "ban",
            "targetDiscordId": str(user.id),
        })
        if status == 200 and data.get("ok"):
            await _send_dm_or_respond(interaction, content=f"🚫 Website account for {user.mention} has been banned.", ephemeral_notice="🚫 User banned on website.")
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Failed.'}", ephemeral=True)

    @bot.tree.command(name="unbanuser", description="[Staff/Owner] Unban a member on the ReLife website")
    @app_commands.describe(user="Discord member to unban on website")
    async def cmd_unbanuser(interaction: discord.Interaction, user: discord.User):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "userAction",
            "discordId": str(interaction.user.id),
            "subAction": "unban",
            "targetDiscordId": str(user.id),
        })
        if status == 200 and data.get("ok"):
            await _send_dm_or_respond(interaction, content=f"✅ Website account for {user.mention} has been unbanned.", ephemeral_notice="✅ User unbanned on website.")
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Failed.'}", ephemeral=True)

    @bot.tree.command(name="pushupdate", description="[Owner] Pull latest GitHub version & release notes, push to all apps, and announce!")
    @app_commands.describe(force_update="Require users to update immediately (default: False)")
    async def cmd_pushupdate(interaction: discord.Interaction, force_update: bool = False):
        await interaction.response.defer(ephemeral=(interaction.guild is not None))
        status, data = await api_call({
            "action": "pushUpdate",
            "discordId": str(interaction.user.id),
            "forceUpdate": force_update,
        })
        if status == 200 and data.get("ok"):
            ver = data.get("version") or "latest"
            ch = data.get("channelId") or DEFAULT_RELEASE_CHANNEL_ID
            await _send_dm_or_respond(
                interaction,
                content=f"🚀 Pushed **ReLife v{ver}** (Epoch `#{data.get('updateEpoch', 0)}`) to all devices! Release notes will be posted to <#{ch}> within seconds.",
                ephemeral_notice=f"🚀 Pushed ReLife v{ver} — announcement queued for <#{ch}>!",
            )
        else:
            await interaction.followup.send(f"❌ {data.get('message') or data.get('error') or 'Owner role required.'}", ephemeral=True)

    @bot.tree.command(name="refreshinvite", description="[Admin] Generate a fresh 24h Discord server invite and sync it to the ReLife website")
    @app_commands.default_permissions(manage_guild=True)
    async def cmd_refreshinvite(interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        ok, info = await sync_daily_discord_invite(bot)
        if ok:
            await interaction.followup.send(
                f"✅ Fresh 24-hour invite synced to the ReLife website topbar!\n🔗 {info}",
                ephemeral=True,
            )
        else:
            await interaction.followup.send(f"❌ {info}", ephemeral=True)

    @bot.tree.command(name="setwebbridge", description="[Admin] Connect this bot to the ReLife website using your bridge secret")
    @app_commands.describe(secret="Your Vercel BOT_BRIDGE_SECRET or ADMIN_API_SECRET", site_url="Website URL (default: https://relife-app-seven.vercel.app)")
    @app_commands.default_permissions(administrator=True)
    async def cmd_setwebbridge(interaction: discord.Interaction, secret: str, site_url: str = DEFAULT_SITE_URL):
        await interaction.response.defer(ephemeral=True)
        cfg = _get_cfg()
        cfg["secret"] = secret.strip()
        cfg["site_url"] = site_url.strip().rstrip("/") or DEFAULT_SITE_URL
        _save_config(cfg)
        status, data = await api_call({"action": "getLatestRelease"})
        if status == 200 and data.get("ok"):
            if not _outbox_poller.is_running():
                _outbox_poller.start()
            if not _daily_invite_refresher.is_running():
                _daily_invite_refresher.start()
            else:
                await sync_daily_discord_invite(bot)
            if _RELAY is not None and getattr(_RELAY, "public_url", ""):
                await _publish_live_relay_url(_RELAY.public_url)
            await interaction.followup.send(
                f"✅ Connected to **{cfg['site_url']}**!\n"
                f"Detected live app: `v{data.get('liveVersion') or '—'}` • GitHub: `v{data.get('githubLatestVersion') or '—'}`\n"
                f"Release channel: <#{cfg['release_channel_id']}> • Outbox DM poller is **LIVE**.",
                ephemeral=True,
            )
        else:
            await interaction.followup.send(
                f"⚠️ Saved config, but test call failed (`HTTP {status}`): {data.get('message') or data.get('error')}",
                ephemeral=True,
            )


async def _publish_live_relay_url(relay_url: str) -> bool:
    if not relay_url:
        return False
    cfg = _get_cfg()
    if not cfg.get("secret"):
        return False
    status, data = await api_call({"action": "updateLiveRelay", "relayUrl": relay_url})
    return status == 200 and bool(data.get("ok"))


async def ensure_started(bot: commands.Bot) -> None:
    global _STARTED, _BOT, _RELAY
    _BOT = bot
    if _STARTED:
        return
    _STARTED = True
    bot.add_dynamic_items(DeltaKeyDmButton, OrderApproveButton, OrderRejectButton)
    cfg = _load_config()
    _CONFIG.update(cfg)
    _load_deal_webhooks()
    if not _outbox_poller.is_running():
        _outbox_poller.start()
    if not _daily_invite_refresher.is_running():
        _daily_invite_refresher.start()
    if LiveRelayServer is not None and _RELAY is None:
        _RELAY = LiveRelayServer(
            get_secret=lambda: _get_cfg().get("secret", ""),
            publish_relay_url=_publish_live_relay_url,
            on_create_deal_webhook=_create_deal_webhook,
            on_delete_deal_webhook=_delete_deal_webhook,
            on_get_deal_webhook=_get_deal_webhook_info,
        )
        try:
            await _RELAY.start()
        except Exception as e:
            print(f"[relife_web_bridge] Live relay failed to start: {e}")
    status_txt = "configured & polling" if cfg.get("secret") else "awaiting /setwebbridge or RELIFE_BOT_SECRET env var"
    print(f"🌐 [relife_web_bridge] Ready ({status_txt} -> {cfg.get('site_url')}).")
