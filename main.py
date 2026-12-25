import io
import datetime
import asyncio
import os
import json
import re
import time
import calendar
import py_compile
from typing import Optional
import discord
from discord.ext import commands, tasks
from discord import ui, app_commands
import pilot_bridge
import relife_web_bridge

# NOTE: This version REQUIRES discord.py 2.6 or newer
# (modal components: ui.Label, ui.FileUpload, ui.Select inside modals).
# Check with:  pip show discord.py

# 1. Setup Intents
intents = discord.Intents.default()
intents.members = True
intents.guilds = True
intents.message_content = True

# Slash-commands only (disables '!' prefix commands; all commands live in this central bot)
bot = commands.Bot(command_prefix=commands.when_mentioned, intents=intents, help_command=None)
pilot_bridge.register(bot)
relife_web_bridge.register(bot)

# Configurable IDs
TRANSCRIPT_CHANNEL_ID = 1390334450457383094

# Ticket Categories (Overflow chain: 1 -> 2 -> 3 -> 4 -> 5)
TICKET_CATEGORY_ID = 1381276042475339776         # Primary Category where user tickets are created
TICKET_CATEGORY_ID_2 = 1569256741999349862      # Secondary Category when the first is full
TICKET_CATEGORY_ID_3 = 1570428351414534194      # Third Ticket Category (New Overflow)
TICKET_CATEGORY_ID_4 = 1571449952301879356      # Fourth Ticket Category (New Overflow)
TICKET_CATEGORY_ID_5 = 1571450006077055007      # Fifth Ticket Category (New Overflow)
TICKET_CATEGORY_IDS = [TICKET_CATEGORY_ID, TICKET_CATEGORY_ID_2, TICKET_CATEGORY_ID_3,
                       TICKET_CATEGORY_ID_4, TICKET_CATEGORY_ID_5]

# Webhook (Pilot) Categories (Overflow chain: 1 -> 2 -> 3 -> 4 -> 5)
DONE_CATEGORY_ID = 1429216893654405333         # done pilots
CUT_CATEGORY_ID = 1573937803786719303          # cut pilots
EXTEND_CATEGORY_ID = 1573937720131198986       # extend pilots (ongoing-extend-...)


WEB_CATEGORY_ID = 1381795248547827762          # Primary Webhook Category where /webcreate channels are made
WEB_CATEGORY_ID_2 = 1569659371472953474        # Secondary Webhook Category
WEB_CATEGORY_ID_3 = 1570428378903740416        # Third Webhook Category (New Overflow)
WEB_CATEGORY_ID_4 = 1571449981783777280        # Fourth Webhook Category (New Overflow)
WEB_CATEGORY_ID_5 = 1571450026528604250        # Fifth Webhook Category (New Overflow)
WEB_CATEGORY_IDS = [WEB_CATEGORY_ID, WEB_CATEGORY_ID_2, WEB_CATEGORY_ID_3,
                    WEB_CATEGORY_ID_4, WEB_CATEGORY_ID_5]

VOUCH_LOG_CHANNEL_ID = 1381279878313148546     # Vouch Log Text Channel ID
ORDERS_COUNTER_CHANNEL_ID = 1498621701670568046 # Voice or text channel displaying completed orders count
PANEL_BACKUP_CHANNEL_ID = 1569671243123269643  # Panel Backup Text Channel ID
SLOT_STATUS_CHANNEL_ID = 1570972312659034234   # Text channel where the live slot status embed is posted
SLOT_EMBED_DELAY = 3.0                         # seconds to wait before refreshing the embed after a change

# Philippine Timezone Offset (UTC+8)
PHT_OFFSET = datetime.timezone(datetime.timedelta(hours=8))

# JSON Storage Files for Bot Hosting Persistence
REMINDERS_FILE = "reminders.json"
PANELS_FILE = "panels.json"
PAYMENTS_FILE = "payments.json"
VOUCHES_FILE = "vouches.json"
QUEUE_FILE = "queue.json"
SLOTS_FILE = "slots.json"
SLOT_MESSAGES_FILE = "slot_messages.json"
WEBHOOK_CHANNELS_FILE = "webhook_channels.json"    # ticket channel id -> its latest webhook channel id
CLOSED_TICKETS_FILE = "closed_tickets.json"        # closed ticket id -> {"prev": old status, "reminder": unix time}
TICKET_OWNERS_FILE = "ticket_owners.json"          # ticket id -> owner id (set by /reproduct)
CUT_TICKETS_FILE = "cut_tickets.json"              # cut ticket id -> {"prev": old status, "reminder": unix time}
EXTEND_PENDING_FILE = "extend_pending.json"        # ticket id -> user id who clicked Extend and still has to pay
ONGOING_PANEL_FILE = "ongoing_panels.json"         # ticket channel id -> {"due": unix time, "message_id": panel message}
VOUCH_REMINDERS_FILE = "vouch_reminders.json"      # ticket channel id -> {"owner_id", "guild_id", "next_dm", "status"}

ACCOUNT_STATUS_CHANNEL_ID = 1393817548998443109    # channel where the account status webhook messages are posted
SUPPORT_PING_ID = 1381256734403854436              # pinged for "Extend" and "Cut Pilot" (role or user id)
ONGOING_PANEL_DELAY = 2 * 60 * 60                  # seconds after the last chat before the ongoing panel appears
VOUCH_DM_INTERVAL = 24 * 60 * 60                   # seconds between daily DM reminders after /donepilot

# Messages
PAYMENT_PROMPT = "💳 **For you to avail a service, kindly select your payment method below.**"
UPLOAD_PROMPT = "Please click **Upload Receipt** to upload the receipt of your payment."
NO_SLOT_MESSAGE = "🚫 **No Slot For Now!**"
SLOT_UNAVAILABLE_PROMPT = (
    "🚫 **Slots are currently not available.**\n"
    "You can still reserve a slot for the next available slots. "
    "Click **Pay for Reserved Slot** below to continue to payment."
)
RESERVE_PAYMENT_PROMPT = "💳 **Please select your payment method below to reserve your slot.**"

PAYMENT_MESSAGE_CUSTOM_IDS = {
    "persistent_payment_method_select",
    "persistent_gcash_type_select",
    "persistent_upload_receipt_btn",
    "persistent_pay_reserved_slot_btn",
    "persistent_slot_pay_here_btn",
}

# Memory Stores
PANEL_CONFIGS = {}
VERIFIED_PAYMENTS = {}
ACTIVE_WEBHOOK_CHANNELS = {}
ACTIVE_REMINDER_TASKS = {}
VOUCH_IN_PROGRESS = set()


# ==========================================
# JSON Storage Helper Functions
# ==========================================
def load_json_file(filename):
    if not os.path.exists(filename):
        return {} if filename != REMINDERS_FILE else []
    try:
        with open(filename, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        print(f"Error loading {filename}: {e}")
        return {} if filename != REMINDERS_FILE else []

def save_json_file(filename, data):
    try:
        with open(filename, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=4, ensure_ascii=False)
    except Exception as e:
        print(f"Error saving {filename}: {e}")

def normalize_pilot_options(raw_options) -> list[str]:
    """Split comma- or newline-separated product/price options into clean entries."""
    items = [raw_options] if isinstance(raw_options, str) else list(raw_options or [])
    result = []
    for item in items:
        for line in str(item).splitlines():
            line = line.strip()
            if not line:
                continue
            # Keep thousands commas inside a single price (e.g. "10 Days = 1,000"),
            # while splitting multiple comma-separated options on one line.
            if line.count("=") == 1 and re.match(r"^[^=]+=\s*[\d,.\s₱$]+$", line):
                result.append(line)
            else:
                result.extend(part.strip() for part in line.split(",") if part.strip())
    return result

PANEL_CONFIGS = load_json_file(PANELS_FILE)
if isinstance(PANEL_CONFIGS, dict):
    _panels_updated = False
    for _cfg in PANEL_CONFIGS.values():
        if isinstance(_cfg, dict) and "options" in _cfg:
            _normalized = normalize_pilot_options(_cfg.get("options", []))
            if _normalized != _cfg.get("options"):
                _cfg["options"] = _normalized
                _panels_updated = True
    if _panels_updated:
        save_json_file(PANELS_FILE, PANEL_CONFIGS)
raw_payments = load_json_file(PAYMENTS_FILE)
VERIFIED_PAYMENTS = {int(k): v for k, v in raw_payments.items()}

ACTIVE_WEBHOOK_CHANNELS = {int(k): int(v) for k, v in load_json_file(WEBHOOK_CHANNELS_FILE).items()}
ONGOING_PANEL_STATE = {int(k): v for k, v in load_json_file(ONGOING_PANEL_FILE).items() if isinstance(v, dict)}
CLOSED_TICKETS = {int(k): v for k, v in load_json_file(CLOSED_TICKETS_FILE).items() if isinstance(v, dict)}

def save_closed_tickets():
    save_json_file(CLOSED_TICKETS_FILE, {str(k): v for k, v in CLOSED_TICKETS.items()})

TICKET_OWNERS = {int(k): int(v) for k, v in load_json_file(TICKET_OWNERS_FILE).items()}
PENDING_BASE_NAME = {}

def save_ticket_owners():
    save_json_file(TICKET_OWNERS_FILE, {str(k): v for k, v in TICKET_OWNERS.items()})

CUT_TICKETS = {int(k): v for k, v in load_json_file(CUT_TICKETS_FILE).items() if isinstance(v, dict)}
EXTEND_PENDING = {int(k): int(v) for k, v in load_json_file(EXTEND_PENDING_FILE).items()}

def save_cut_tickets():
    save_json_file(CUT_TICKETS_FILE, {str(k): v for k, v in CUT_TICKETS.items()})

def save_extend_pending():
    save_json_file(EXTEND_PENDING_FILE, {str(k): v for k, v in EXTEND_PENDING.items()})

def save_webhook_channels():
    save_json_file(WEBHOOK_CHANNELS_FILE, {str(k): v for k, v in ACTIVE_WEBHOOK_CHANNELS.items()})

def save_ongoing_panel_state():
    save_json_file(ONGOING_PANEL_FILE, {str(k): v for k, v in ONGOING_PANEL_STATE.items()})

VOUCH_REMINDERS = {int(k): v for k, v in load_json_file(VOUCH_REMINDERS_FILE).items() if isinstance(v, dict)}

def save_vouch_reminders():
    save_json_file(VOUCH_REMINDERS_FILE, {str(k): v for k, v in VOUCH_REMINDERS.items()})

def schedule_vouch_reminder(channel: discord.TextChannel, owner: discord.abc.User):
    """Start or reset the daily DM vouch reminder after /donepilot is used."""
    VOUCH_REMINDERS[channel.id] = {
        "owner_id": owner.id,
        "guild_id": channel.guild.id,
        "next_dm": int(time.time()) + VOUCH_DM_INTERVAL,
        "status": "cut" if is_cut_ticket(channel) else "done",
    }
    save_vouch_reminders()

def clear_vouch_reminder(channel_id: int):
    if VOUCH_REMINDERS.pop(channel_id, None) is not None:
        save_vouch_reminders()

# ==========================================
# Queue Order Persistence
# ==========================================
QUEUE_ORDER = []
QUEUE_LOCK = asyncio.Lock()
BACKGROUND_TASKS = set()
PENDING_STATUS = {}
RENAME_HISTORY = {}
RENAME_BLOCKED_UNTIL = {}
STATUS_TASKS = {}

def load_queue_order():
    data = load_json_file(QUEUE_FILE)
    if not isinstance(data, dict):
        return []
    order = data.get("order", [])
    return [int(x) for x in order if str(x).isdigit()]

def load_pending_status():
    data = load_json_file(QUEUE_FILE)
    raw = data.get("pending", {}) if isinstance(data, dict) else {}
    pending = {}
    for key, value in raw.items():
        try:
            pending[int(key)] = str(value)
        except (TypeError, ValueError):
            continue
    return pending

def save_queue_order():
    save_json_file(QUEUE_FILE, {
        "last_number": len(QUEUE_ORDER),
        "order": QUEUE_ORDER,
        "pending": {str(k): v for k, v in PENDING_STATUS.items()},
    })

QUEUE_ORDER = load_queue_order()
PENDING_STATUS = load_pending_status()

def delete_panel_by_message_id(message_id):
    panels = load_json_file(PANELS_FILE)
    updated = False
    target_game = None

    for game_title, data in list(panels.items()):
        if isinstance(data, dict) and data.get("message_id") == message_id:
            target_game = game_title
            del panels[game_title]
            updated = True
            break

    if updated:
        save_json_file(PANELS_FILE, panels)
        global PANEL_CONFIGS
        PANEL_CONFIGS = panels
        print(f"🗑️ Panel for '{target_game}' automatically deleted from panels.json because its message was deleted.")

def load_reminders():
    data = load_json_file(REMINDERS_FILE)
    return data if isinstance(data, list) else []

def save_reminders(reminders_list):
    save_json_file(REMINDERS_FILE, reminders_list)

def get_channel_reminder(channel_id):
    reminders = load_reminders()
    for r in reminders:
        if r["channel_id"] == channel_id:
            return r
    return None

def set_saved_reminder(channel_id, timestamp):
    reminders = load_reminders()
    reminders = [r for r in reminders if r["channel_id"] != channel_id]
    reminders.append({"channel_id": channel_id, "timestamp": timestamp})
    save_reminders(reminders)

def remove_saved_reminder(channel_id, timestamp=None):
    reminders = load_reminders()
    if timestamp is not None:
        reminders = [r for r in reminders if not (r["channel_id"] == channel_id and r["timestamp"] == timestamp)]
    else:
        reminders = [r for r in reminders if r["channel_id"] != channel_id]
    save_reminders(reminders)

def schedule_reminder_task(channel: discord.TextChannel, timestamp: int, delay: float):
    existing_task = ACTIVE_REMINDER_TASKS.pop(channel.id, None)
    if existing_task and not existing_task.done():
        existing_task.cancel()

    task = bot.loop.create_task(trigger_reminder_task(channel, timestamp, delay))
    ACTIVE_REMINDER_TASKS[channel.id] = task

def mark_payment_verified(channel_id):
    VERIFIED_PAYMENTS[channel_id] = True
    save_json_file(PAYMENTS_FILE, {str(k): v for k, v in VERIFIED_PAYMENTS.items()})

def record_vouch(stars: int):
    stats = load_json_file(VOUCHES_FILE)
    if not isinstance(stats, dict):
        stats = {}
    count = int(stats.get("count", 0)) + 1
    total = int(stats.get("total_stars", 0)) + stars
    save_json_file(VOUCHES_FILE, {"count": count, "total_stars": total})
    return count, total / count

# ==========================================
# Interaction Safety Helpers
# ==========================================
async def safe_defer(interaction: discord.Interaction, ephemeral: bool = True) -> bool:
    try:
        await interaction.response.defer(ephemeral=ephemeral)
        return True
    except discord.NotFound:
        print("⚠️ Interaction expired before defer (10062). Continuing without a reply token.")
        return False
    except discord.HTTPException as e:
        print(f"⚠️ Could not defer interaction: {e}")
        return False

async def safe_followup(interaction: discord.Interaction, content: str = None, ephemeral: bool = True, **kwargs):
    try:
        await interaction.followup.send(content, ephemeral=ephemeral, **kwargs)
    except (discord.NotFound, discord.HTTPException) as e:
        print(f"⚠️ Followup failed (interaction expired?): {e}")

# ==========================================
# Utility Functions & Auto-Queue Renumbering
# ==========================================
def get_available_ticket_category(guild: discord.Guild):
    for cat_id in TICKET_CATEGORY_IDS:
        cat = guild.get_channel(cat_id)
        if cat and isinstance(cat, discord.CategoryChannel):
            if len(cat.channels) < 50:
                return cat
    for cat_id in reversed(TICKET_CATEGORY_IDS):
        cat = guild.get_channel(cat_id)
        if cat:
            return cat
    return None

def get_available_web_category(guild: discord.Guild):
    for cat_id in WEB_CATEGORY_IDS:
        cat = guild.get_channel(cat_id)
        if cat and isinstance(cat, discord.CategoryChannel):
            if len(cat.channels) < 50:
                return cat
    for cat_id in reversed(WEB_CATEGORY_IDS):
        cat = guild.get_channel(cat_id)
        if cat:
            return cat
    return None

def get_private_overwrites(guild: discord.Guild, ticket_owner: discord.Member):
    overwrites = {
        guild.default_role: discord.PermissionOverwrite(view_channel=False),
        guild.me: discord.PermissionOverwrite(view_channel=True, send_messages=True, manage_channels=True)
    }

    if ticket_owner:
        overwrites[ticket_owner] = discord.PermissionOverwrite(view_channel=True, send_messages=True, read_message_history=True)

    for role in guild.roles:
        if role.permissions.administrator or role.permissions.manage_guild:
            overwrites[role] = discord.PermissionOverwrite(view_channel=True, send_messages=True, read_message_history=True)

    return overwrites

async def get_ticket_owner(channel: discord.TextChannel):
    owner_id = TICKET_OWNERS.get(channel.id)
    if owner_id:
        member = channel.guild.get_member(owner_id)
        if member:
            return member
    async for message in channel.history(limit=25, oldest_first=True):
        if message.mentions:
            return message.mentions[0]
    return None

async def find_ticket_info_embed(channel: discord.TextChannel):
    async for message in channel.history(limit=100):
        for embed in message.embeds:
            if any(f.name.lower() == "roblox username" for f in embed.fields):
                return embed
    return None

async def get_ticket_details(channel: discord.TextChannel):
    roblox_name = "Unknown"
    service = "Unknown"
    embed = await find_ticket_info_embed(channel)
    if embed:
        for field in embed.fields:
            if field.name.lower() == "roblox username":
                roblox_name = field.value.strip()
        if embed.footer and embed.footer.text and "Selected Pilot:" in embed.footer.text:
            service = embed.footer.text.replace("Selected Pilot:", "").strip()
    return roblox_name, service

def clean_base_name(name: str) -> str:
    cleaned = re.sub(r"^(?:(?:in-queue-\d+|in-queue|ongoing-extend|ongoing|done|cut|ticket|2nd-order-ticket|closed)-)+", "", name)
    for suffix in ("-in-queue", "-ongoing"):
        if cleaned.endswith(suffix):
            cleaned = cleaned[:-len(suffix)]
    return cleaned or "ticket"

# ==========================================
# Rename cooldown handling
# ==========================================
RENAME_LIMIT = 2
RENAME_WINDOW = 605
RENAME_TIMEOUT = 12
RENAME_RETRY_AFTER = 120

def rename_cooldown_remaining(channel_id: int) -> float:
    now = time.time()
    history = [t for t in RENAME_HISTORY.get(channel_id, []) if now - t < RENAME_WINDOW]
    RENAME_HISTORY[channel_id] = history
    remaining = 0.0
    if len(history) >= RENAME_LIMIT:
        remaining = history[-RENAME_LIMIT] + RENAME_WINDOW - now
    remaining = max(remaining, RENAME_BLOCKED_UNTIL.get(channel_id, 0) - now)
    return max(0.0, remaining)

async def safe_rename(channel: discord.TextChannel, new_name: str, reason: str = "Ticket status update") -> str:
    if channel.name == new_name:
        return "ok"
    if rename_cooldown_remaining(channel.id) > 0:
        return "cooldown"
    try:
        await asyncio.wait_for(channel.edit(name=new_name, reason=reason), timeout=RENAME_TIMEOUT)
    except asyncio.TimeoutError:
        RENAME_BLOCKED_UNTIL[channel.id] = time.time() + RENAME_RETRY_AFTER
        print(f"[queue] rename of {channel.name!r} is rate limited by Discord, will retry automatically")
        return "cooldown"
    except discord.NotFound:
        return "gone"
    except discord.Forbidden:
        print(f"[queue] FAILED {channel.name!r}: bot lacks Manage Channels permission here")
        return "error"
    except discord.HTTPException as e:
        if e.status == 429:
            RENAME_BLOCKED_UNTIL[channel.id] = time.time() + RENAME_RETRY_AFTER
            return "cooldown"
        print(f"[queue] FAILED {channel.name!r}: {type(e).__name__}: {e}")
        return "error"
    RENAME_HISTORY.setdefault(channel.id, []).append(time.time())
    return "ok"

def cooldown_note(wait: float) -> str:
    if wait <= 0:
        return ""
    ts = int(time.time() + wait)
    return f"\n⏳ Discord is limiting channel renames, so the channel name will change <t:{ts}:R> automatically."

# ==========================================
# Queue ordering (always by ticket age)
# ==========================================
def is_queued(channel: discord.TextChannel) -> bool:
    pending = PENDING_STATUS.get(channel.id)
    if pending is not None:
        return pending == "in-queue"
    return channel.name.startswith("in-queue-")

def sync_queue_order(guild: discord.Guild):
    queued = [c for c in guild.text_channels if is_queued(c)]
    ordered = sorted(queued, key=lambda c: (c.created_at, c.id))

    QUEUE_ORDER[:] = [c.id for c in ordered]
    save_queue_order()
    return ordered

def queue_position_for(guild: discord.Guild, channel: discord.TextChannel) -> int:
    key = (channel.created_at, channel.id)
    older = sum(
        1 for c in guild.text_channels
        if c.id != channel.id and is_queued(c) and (c.created_at, c.id) < key
    )
    return older + 1

def target_channel_name(guild: discord.Guild, channel: discord.TextChannel, status_prefix: str) -> str:
    base_name = PENDING_BASE_NAME.get(channel.id) or clean_base_name(channel.name)
    if status_prefix == "in-queue":
        return f"in-queue-{queue_position_for(guild, channel)}-{base_name}"[:100]
    return f"{status_prefix}-{base_name}"[:100]

async def _rearrange_guild(guild: discord.Guild):
    async with QUEUE_LOCK:
        ordered = sync_queue_order(guild)

        for index, channel in enumerate(ordered, start=1):
            if channel.id in PENDING_STATUS:
                continue
            new_name = f"in-queue-{index}-{clean_base_name(channel.name)}"[:100]
            if channel.name == new_name:
                continue

            result = await safe_rename(channel, new_name, "Queue renumber")
            if result == "ok":
                print(f"[queue] renamed {channel.name!r} -> {new_name!r}")
                await asyncio.sleep(0.5)
            elif result == "cooldown":
                print(f"[queue] {channel.name!r} is on rename cooldown, the 2-minute check will retry")

async def rearrange_queue_channels(guild: discord.Guild):
    task = asyncio.create_task(_rearrange_guild(guild))
    BACKGROUND_TASKS.add(task)
    task.add_done_callback(BACKGROUND_TASKS.discard)

def build_queue_report(guild: discord.Guild):
    ordered = sync_queue_order(guild)
    lines = []
    pending = 0
    for i, c in enumerate(ordered[:40], start=1):
        expected = f"in-queue-{i}-{clean_base_name(c.name)}"[:100]
        flag = ""
        if c.name != expected:
            flag = " ⏳ *rename pending*"
            pending += 1
        lines.append(f"**{i}.** {c.mention}{flag}")
    if len(ordered) > 40:
        lines.append(f"...and {len(ordered) - 40} more")

    waiting = []
    for c in guild.text_channels:
        status = PENDING_STATUS.get(c.id)
        if status and status != "in-queue":
            when = int(time.time() + rename_cooldown_remaining(c.id))
            waiting.append(f"{c.mention} → **{status}** <t:{when}:R>")
            pending += 1
    if waiting:
        lines.append("")
        lines.append("**Waiting for rename cooldown:**")
        lines.extend(waiting)
    return lines, pending

# ==========================================
# Status changes (never block on Discord's rename limit)
# ==========================================
def start_status_worker(channel: discord.TextChannel):
    existing = STATUS_TASKS.get(channel.id)
    if existing and not existing.done():
        return
    STATUS_TASKS[channel.id] = asyncio.create_task(_status_worker(channel))

async def _status_worker(channel: discord.TextChannel):
    errors = 0
    try:
        while channel.id in PENDING_STATUS:
            wanted = PENDING_STATUS[channel.id]
            wait = rename_cooldown_remaining(channel.id)
            if wait > 0:
                await asyncio.sleep(wait + 1)
                continue

            new_name = target_channel_name(channel.guild, channel, wanted)
            result = await safe_rename(channel, new_name)
            if result in ("ok", "gone"):
                if PENDING_STATUS.get(channel.id) == wanted:
                    PENDING_STATUS.pop(channel.id, None)
                    PENDING_BASE_NAME.pop(channel.id, None)
                    save_queue_order()
                    print(f"[queue] pending status {wanted!r} applied -> {new_name!r}")
                    await rearrange_queue_channels(channel.guild)
            elif result == "error":
                errors += 1
                if errors >= 3:
                    print(f"[queue] giving up on pending status {wanted!r} for {channel.name!r}")
                    PENDING_STATUS.pop(channel.id, None)
                    save_queue_order()
                    break
                await asyncio.sleep(RENAME_RETRY_AFTER)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        print(f"[queue] status worker error for {channel.id}: {type(e).__name__}: {e}")
    finally:
        if STATUS_TASKS.get(channel.id) is asyncio.current_task():
            STATUS_TASKS.pop(channel.id, None)

STATUS_CATEGORY = {"done": DONE_CATEGORY_ID, "cut": CUT_CATEGORY_ID, "ongoing-extend": EXTEND_CATEGORY_ID}
SPECIAL_CATEGORY_IDS = {DONE_CATEGORY_ID, CUT_CATEGORY_ID, EXTEND_CATEGORY_ID}
NORMAL_CATEGORY_STATUSES = {"ticket", "2nd-order-ticket", "in-queue", "ongoing"}

async def place_channel_for_status(channel: discord.TextChannel, status_prefix: str):
    guild = channel.guild
    try:
        if status_prefix in STATUS_CATEGORY:
            target = guild.get_channel(STATUS_CATEGORY[status_prefix])
            if isinstance(target, discord.CategoryChannel) and channel.category_id != target.id:
                await channel.edit(category=target, reason=f"Status changed to {status_prefix}")
        elif status_prefix in NORMAL_CATEGORY_STATUSES and channel.category_id in SPECIAL_CATEGORY_IDS:
            target = get_available_ticket_category(guild)
            if isinstance(target, discord.CategoryChannel) and channel.category_id != target.id:
                await channel.edit(category=target, reason=f"Status changed to {status_prefix}")
    except Exception as e:
        print(f"[category] could not move {channel.name!r} for status {status_prefix}: {type(e).__name__}: {e}")


async def update_channel_status(channel: discord.TextChannel, status_prefix: str, base_name: str = None) -> float:
    PENDING_STATUS[channel.id] = status_prefix
    if base_name:
        PENDING_BASE_NAME[channel.id] = base_name
    save_queue_order()

    await place_channel_for_status(channel, status_prefix)

    new_name = target_channel_name(channel.guild, channel, status_prefix)
    print(f"[queue] {status_prefix}: {channel.name!r} -> {new_name!r}")
    result = await safe_rename(channel, new_name)

    if result in ("ok", "gone"):
        PENDING_STATUS.pop(channel.id, None)
        PENDING_BASE_NAME.pop(channel.id, None)
        save_queue_order()
        wait = 0.0
    else:
        wait = max(rename_cooldown_remaining(channel.id), 1.0)
        start_status_worker(channel)

    await rearrange_queue_channels(channel.guild)
    schedule_slot_embed_refresh()
    schedule_queue_message_refresh(channel.guild)
    return wait

async def execute_webcreate(interaction: discord.Interaction):
    guild = interaction.guild
    channel = interaction.channel

    roblox_name = "unknown"
    selected_pilot = "pilot"
    ticket_owner = await get_ticket_owner(channel)

    info_embed = await find_ticket_info_embed(channel)
    if info_embed:
        for field in info_embed.fields:
            if field.name.lower() == "roblox username":
                roblox_name = field.value.strip()
            elif "selected service / price" in field.name.lower() or "pilot" in field.name.lower():
                selected_pilot = field.value.strip()
        if info_embed.footer and info_embed.footer.text:
            if "Selected Pilot:" in info_embed.footer.text:
                selected_pilot = info_embed.footer.text.replace("Selected Pilot:", "").strip()

    new_channel_name = f"{roblox_name}-{selected_pilot}".lower().replace(" ", "-")
    target_category = get_available_web_category(guild)

    overwrites = get_private_overwrites(guild, ticket_owner)

    new_channel = await guild.create_text_channel(
        name=new_channel_name,
        category=target_category if isinstance(target_category, discord.CategoryChannel) else None,
        overwrites=overwrites
    )

    ACTIVE_WEBHOOK_CHANNELS[channel.id] = new_channel.id
    save_webhook_channels()

    webhook = await new_channel.create_webhook(name=f"Webhook-{new_channel_name}")
    await new_channel.send(f"✅ Webhook generated successfully:\n`{webhook.url}`")

    wait = 0.0
    try:
        wait = await update_channel_status(channel, "ongoing")
    except Exception as e:
        print(f"Error updating channel status in webcreate: {e}")

    owner_mention = ticket_owner.mention if ticket_owner else ""
    if wait > 0:
        status_line = "Status will be set to **Ongoing** shortly."
    else:
        status_line = "Status set to **Ongoing**."
    await channel.send(
        f"🚀 **Pilot started!** {status_line} {owner_mention}\n"
        f"🌐 **Webhook channel:** {new_channel.mention}"
        f"{cooldown_note(wait)}"
    )

    schedule_ongoing_panel(channel)


# ==========================================
# Vouch Flow (Modal with live file upload)
# ==========================================
RATING_INFO = {
    5: ("Excellent", discord.Color.gold()),
    4: ("Great", discord.Color.green()),
    3: ("Good", discord.Color.blue()),
    2: ("Fair", discord.Color.orange()),
    1: ("Poor", discord.Color.red()),
}

def star_bar(stars: int) -> str:
    return "★" * stars + "☆" * (5 - stars)


class VouchModal(ui.Modal, title="⭐ Vouch Your Seller"):
    def __init__(
        self,
        ticket_owner: discord.User = None,
        ticket_channel: Optional[discord.TextChannel] = None,
        ticket_guild: Optional[discord.Guild] = None,
        source_message: Optional[discord.Message] = None,
    ):
        super().__init__(timeout=600)
        self.ticket_owner = ticket_owner
        self.ticket_channel = ticket_channel
        self.ticket_guild = ticket_guild
        self.source_message = source_message

        self.rating_select = ui.Select(
            placeholder="Choose your rating...",
            min_values=1,
            max_values=1,
            required=True,
            options=[
                discord.SelectOption(label="5 Stars - Excellent", value="5", emoji="🤩"),
                discord.SelectOption(label="4 Stars - Great", value="4", emoji="😄"),
                discord.SelectOption(label="3 Stars - Good", value="3", emoji="🙂"),
                discord.SelectOption(label="2 Stars - Fair", value="2", emoji="😐"),
                discord.SelectOption(label="1 Star - Poor", value="1", emoji="😞"),
            ],
        )
        self.comment_input = ui.TextInput(
            style=discord.TextStyle.paragraph,
            placeholder="Tell us how the service went...",
            required=False,
            max_length=500,
        )
        self.proof_upload = ui.FileUpload(required=True, min_values=1, max_values=1)

        self.add_item(ui.Label(text="How was the service?", component=self.rating_select))
        self.add_item(ui.Label(text="Comment (optional)", component=self.comment_input))
        self.add_item(ui.Label(
            text="Proof Screenshot",
            description="Upload a screenshot of the completed service (image only).",
            component=self.proof_upload,
        ))

    async def on_submit(self, interaction: discord.Interaction):
        channel = self.ticket_channel or interaction.channel
        guild = self.ticket_guild or interaction.guild
        if channel is None or guild is None:
            await interaction.response.send_message("❌ Could not find the ticket channel for this vouch.", ephemeral=True)
            return

        if channel.id in VOUCH_IN_PROGRESS:
            await interaction.response.send_message("⏳ A vouch is already being processed for this ticket.", ephemeral=True)
            return

        VOUCH_IN_PROGRESS.add(channel.id)
        try:
            await safe_defer(interaction, ephemeral=True)

            stars = int(self.rating_select.values[0])
            comment = (self.comment_input.value or "").strip()
            attachment = self.proof_upload.values[0]

            if not (attachment.content_type or "").startswith("image/"):
                await safe_followup(interaction, "❌ Proof must be an **image** (png / jpg / webp). Please click **Vouch Seller** and try again.")
                return

            proof_file = await attachment.to_file()
            rating_label, rating_color = RATING_INFO.get(stars, ("", discord.Color.gold()))
            vouch_number, average = record_vouch(stars)
            clear_vouch_reminder(channel.id)
            _, service = await get_ticket_details(channel)
            now = datetime.datetime.now(PHT_OFFSET)

            log_channel = guild.get_channel(VOUCH_LOG_CHANNEL_ID)
            if log_channel and isinstance(log_channel, discord.TextChannel):
                embed = discord.Embed(
                    title=f"🌟 New Vouch • #{vouch_number}",
                    description=f"### {star_bar(stars)}  `{stars}/5 • {rating_label}`\n" + (f"> {comment}" if comment else "> *No comment left.*"),
                    color=rating_color,
                    timestamp=now,
                )
                embed.set_author(name=interaction.user.display_name, icon_url=interaction.user.display_avatar.url)
                embed.set_thumbnail(url=interaction.user.display_avatar.url)
                embed.add_field(name="👤 Buyer", value=interaction.user.mention, inline=True)
                embed.add_field(name="📦 Service", value=service, inline=False)
                embed.add_field(name="🕒 Date", value=f"<t:{int(now.timestamp())}:F>", inline=False)
                embed.set_image(url=f"attachment://{proof_file.filename}")
                embed.set_footer(text=f"Average rating: {average:.2f}/5 • {vouch_number} total vouches")
                await log_channel.send(embed=embed, file=proof_file)

            counter_channel = guild.get_channel(ORDERS_COUNTER_CHANNEL_ID)
            if counter_channel and isinstance(counter_channel, (discord.TextChannel, discord.VoiceChannel)):
                try:
                    current_name = counter_channel.name
                    digits = "".join([c for c in current_name if c.isdigit()])
                    if digits:
                        new_count = int(digits) + 1
                        new_name = current_name.replace(digits, str(new_count))
                        await counter_channel.edit(name=new_name)
                    else:
                        await counter_channel.edit(name="Orders Completed: 87")
                except Exception as e:
                    print(f"Failed to update counter channel: {e}")

            transcript_channel = guild.get_channel(TRANSCRIPT_CHANNEL_ID)
            if transcript_channel and isinstance(transcript_channel, discord.TextChannel):
                try:
                    history_msgs = [f"{m.author}: {m.content}" async for m in channel.history(limit=100, oldest_first=True)]
                    transcript_text = "\n".join(history_msgs)
                    io_bytes = io.BytesIO(transcript_text.encode("utf-8"))
                    file = discord.File(fp=io_bytes, filename=f"transcript-{channel.name}.txt")
                    await transcript_channel.send(f"📁 **Auto-saved transcript for vouch-completed ticket:** `{channel.name}`", file=file)
                except Exception as e:
                    print(f"Failed to auto-save transcript: {e}")

            web_channel_id = ACTIVE_WEBHOOK_CHANNELS.pop(channel.id, None)
            save_webhook_channels()
            if web_channel_id:
                web_channel = guild.get_channel(web_channel_id)
                if web_channel:
                    try:
                        await web_channel.delete()
                    except Exception as e:
                        print(f"Failed to delete connected webhook channel: {e}")

            thanks = discord.Embed(
                title="💖 Thank you for your vouch!",
                description=f"{star_bar(stars)}  **{stars}/5**\nYour feedback helps us grow. See you on your next order!\n\n-# This ticket will close in 5 seconds.",
                color=rating_color,
            )
            thanks.set_thumbnail(url=interaction.user.display_avatar.url)
            try:
                await channel.send(content=interaction.user.mention, embed=thanks)
            except Exception:
                pass

            if self.ticket_channel is not None:
                await _cleanup_dm_vouch_messages(interaction.channel, self.source_message, guild.id, channel.id)
                dm_thanks = discord.Embed(
                    title="💖 Thank you for your vouch!",
                    description=(
                        f"{star_bar(stars)}  **{stars}/5**\n"
                        f"Thank you for trusting us with your pilot, {interaction.user.mention}!\n"
                        f"Your feedback helps us grow — your transcript has been saved and your ticket & connected webhook are now closed. See you on your next order! ✨"
                    ),
                    color=rating_color,
                    timestamp=now,
                )
                dm_thanks.set_thumbnail(url=interaction.user.display_avatar.url)
                try:
                    await interaction.user.send(embed=dm_thanks)
                except (discord.Forbidden, discord.HTTPException):
                    pass

            await safe_followup(interaction, "✅ Vouch received! Saving the transcript and closing the ticket in 5 seconds...")

            await asyncio.sleep(5)
            try:
                await channel.delete()
            except Exception as e:
                print(f"Failed to auto-delete ticket channel: {e}")

            await rearrange_queue_channels(guild)
        except Exception as e:
            print(f"Error while processing vouch: {e}")
            await safe_followup(interaction, f"❌ Something went wrong while processing your vouch: `{e}`")
        finally:
            VOUCH_IN_PROGRESS.discard(channel.id)

    async def on_error(self, interaction: discord.Interaction, error: Exception):
        print(f"VouchModal error: {error}")
        await safe_followup(interaction, "❌ Unexpected error. Please try again.")


class VouchTriggerView(ui.View):
    def __init__(self, ticket_owner: discord.User = None):
        super().__init__(timeout=None)
        self.ticket_owner = ticket_owner

    @ui.button(label="⭐ Vouch Seller", style=discord.ButtonStyle.green, custom_id="persistent_vouch_button")
    async def vouch_button(self, interaction: discord.Interaction, button: ui.Button):
        owner = self.ticket_owner or await get_ticket_owner(interaction.channel)
        if owner and interaction.user.id != owner.id:
            await interaction.response.send_message("❌ Only the ticket client/owner can vouch the seller.", ephemeral=True)
            return

        await interaction.response.send_modal(VouchModal(owner))


async def _cleanup_dm_vouch_messages(
    dm_channel: Optional[discord.abc.Messageable],
    source_message: Optional[discord.Message],
    guild_id: int,
    ticket_channel_id: int,
):
    """Delete the DM vouch panel message(s) for a completed ticket."""
    deleted_ids = set()
    if source_message is not None:
        try:
            await source_message.delete()
            deleted_ids.add(source_message.id)
        except Exception:
            pass
    if dm_channel is None:
        return
    prefix = f"dm_vouch:{guild_id}:{ticket_channel_id}:"
    try:
        async for msg in dm_channel.history(limit=30):
            if msg.id in deleted_ids or not bot.user or msg.author.id != bot.user.id:
                continue
            has_match = any(
                (getattr(child, "custom_id", "") or "").startswith(prefix)
                for row in (msg.components or [])
                for child in getattr(row, "children", [])
            )
            if has_match:
                try:
                    await msg.delete()
                except Exception:
                    pass
    except Exception:
        pass


class DmVouchButton(
    ui.DynamicItem[ui.Button],
    template=r"dm_vouch:(?P<guild_id>\d+):(?P<channel_id>\d+):(?P<owner_id>\d+)",
):
    def __init__(self, guild_id: int, channel_id: int, owner_id: int):
        super().__init__(
            ui.Button(
                label="⭐ Vouch Seller",
                style=discord.ButtonStyle.green,
                custom_id=f"dm_vouch:{guild_id}:{channel_id}:{owner_id}",
            )
        )
        self.guild_id = guild_id
        self.channel_id = channel_id
        self.owner_id = owner_id

    @classmethod
    async def from_custom_id(cls, interaction: discord.Interaction, item: ui.Button, match: re.Match[str]):
        return cls(
            int(match.group("guild_id")),
            int(match.group("channel_id")),
            int(match.group("owner_id")),
        )

    async def callback(self, interaction: discord.Interaction):
        if interaction.user.id != self.owner_id:
            await interaction.response.send_message("❌ Only the ticket client/owner can vouch the seller.", ephemeral=True)
            return

        guild = bot.get_guild(self.guild_id)
        ticket_channel = (guild.get_channel(self.channel_id) if guild else None) or bot.get_channel(self.channel_id)
        if guild is None or ticket_channel is None or is_closed_ticket(ticket_channel):
            clear_vouch_reminder(self.channel_id)
            await _cleanup_dm_vouch_messages(interaction.channel, interaction.message, self.guild_id, self.channel_id)
            await interaction.response.send_message(
                "ℹ️ This ticket is already closed or completed, so no vouch is needed anymore.",
                ephemeral=True,
            )
            return

        await interaction.response.send_modal(
            VouchModal(
                interaction.user,
                ticket_channel=ticket_channel,
                ticket_guild=guild,
                source_message=interaction.message,
            )
        )


class DmVouchView(ui.View):
    def __init__(self, guild_id: int, channel_id: int, owner_id: int):
        super().__init__(timeout=None)
        self.add_item(DmVouchButton(guild_id, channel_id, owner_id))


def build_dm_vouch_payload(
    channel: discord.TextChannel,
    owner: discord.abc.User,
    is_cut: bool,
    is_reminder: bool = False,
) -> tuple[discord.Embed, ui.View]:
    """Build the DM vouch panel embed + persistent DM Vouch Seller button."""
    if is_reminder:
        title = f"⏰ Reminder: Your Pilot Is {'Cut' if is_cut else 'Done'}!"
    else:
        title = "✂️ Pilot Cut — Please Leave a Vouch!" if is_cut else "✅ Pilot Completed!"

    state_word = "cut" if is_cut else "done"
    embed = discord.Embed(
        title=title,
        description=(
            f"Hey {owner.mention}, your pilot in **{channel.guild.name}** ({channel.mention}) is **{state_word}**!\n\n"
            "Click **⭐ Vouch Seller** below to leave your rating and proof right here.\n"
            "It only takes a few seconds and helps us a lot. 💖\n\n"
            "-# You will receive this reminder once a day until you vouch or the ticket is closed."
        ),
        color=discord.Color.orange() if is_cut else discord.Color.gold(),
        timestamp=datetime.datetime.now(PHT_OFFSET),
    )
    return embed, DmVouchView(channel.guild.id, channel.id, owner.id)


# ==========================================
# Ticket Management View
# ==========================================
class TicketManagementView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @ui.button(label="🔒 Close Ticket", style=discord.ButtonStyle.danger, custom_id="persistent_ticket_close")
    async def close_ticket(self, interaction: discord.Interaction, button: ui.Button):
        channel = interaction.channel
        if is_closed_ticket(channel):
            await interaction.response.send_message("ℹ️ This ticket is already closed.", ephemeral=True)
            return

        await safe_defer(interaction, ephemeral=False)

        reminder = get_channel_reminder(channel.id)
        CLOSED_TICKETS[channel.id] = {
            "prev": current_status_prefix(channel),
            "reminder": reminder["timestamp"] if reminder else None,
        }
        save_closed_tickets()

        reminder_task = ACTIVE_REMINDER_TASKS.pop(channel.id, None)
        if reminder_task and not reminder_task.done():
            reminder_task.cancel()
        remove_saved_reminder(channel.id)
        clear_ongoing_panel(channel.id)
        clear_vouch_reminder(channel.id)

        wait = 0.0
        try:
            wait = await update_channel_status(channel, "closed")
        except Exception as e:
            print(f"Failed to set closed status: {e}")

        await safe_followup(
            interaction,
            f"🔒 **Ticket closed.**{cooldown_note(wait)}",
            ephemeral=False,
            view=ClosedTicketView()
        )

    @ui.button(label="🌐 Create Webhook", style=discord.ButtonStyle.success, custom_id="persistent_webcreate_button")
    async def webcreate_button(self, interaction: discord.Interaction, button: ui.Button):
        if not interaction.user.guild_permissions.manage_guild and not interaction.user.guild_permissions.administrator:
            await interaction.response.send_message("❌ Only admins can use this button.", ephemeral=True)
            return

        await safe_defer(interaction, ephemeral=False)
        try:
            await execute_webcreate(interaction)
            await safe_followup(interaction, "✅ Webhook channel has been created successfully!")
        except Exception as e:
            await safe_followup(interaction, f"❌ Failed to create webhook channel: {e}")


def is_closed_ticket(channel: discord.TextChannel) -> bool:
    pending = PENDING_STATUS.get(channel.id)
    if pending is not None:
        return pending == "closed"
    return channel.name.startswith("closed-")


def current_status_prefix(channel: discord.TextChannel) -> str:
    pending = PENDING_STATUS.get(channel.id)
    if pending:
        return pending
    for prefix, status in (
        ("in-queue-", "in-queue"), ("ongoing-extend-", "ongoing-extend"), ("ongoing-", "ongoing"), ("done-", "done"),
        ("cut-", "cut"), ("2nd-order-ticket-", "2nd-order-ticket"),
    ):
        if channel.name.startswith(prefix):
            return status
    return "ticket"


def _is_admin_member(member: discord.Member) -> bool:
    return member.guild_permissions.manage_guild or member.guild_permissions.administrator


class ClosedTicketView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @ui.button(label="🗑️ Delete", style=discord.ButtonStyle.danger, custom_id="admin_delete_channel_btn")
    async def delete_channel(self, interaction: discord.Interaction, button: ui.Button):
        if not _is_admin_member(interaction.user):
            await interaction.response.send_message("❌ Only admins can delete the ticket.", ephemeral=True)
            return

        await interaction.response.send_message("Deleting ticket channel in 3 seconds...", ephemeral=True)
        await asyncio.sleep(3)
        guild_ref = interaction.guild
        try:
            await interaction.channel.delete()
        except discord.NotFound:
            pass
        await rearrange_queue_channels(guild_ref)

    @ui.button(label="🔓 Open", style=discord.ButtonStyle.success, custom_id="admin_open_ticket_btn")
    async def open_ticket(self, interaction: discord.Interaction, button: ui.Button):
        channel = interaction.channel
        user = interaction.user
        owner = await get_ticket_owner(channel)
        if not (_is_admin_member(user) or (owner and owner.id == user.id)):
            await interaction.response.send_message("❌ Only the ticket owner or an admin can open this ticket.", ephemeral=True)
            return

        if not is_closed_ticket(channel):
            await interaction.response.send_message("ℹ️ This ticket is not closed.", ephemeral=True)
            return

        await safe_defer(interaction, ephemeral=False)

        info = CLOSED_TICKETS.pop(channel.id, {})
        save_closed_tickets()
        previous = info.get("prev") or "ticket"

        wait = 0.0
        try:
            wait = await update_channel_status(channel, previous)
        except Exception as e:
            print(f"Failed to reopen ticket: {e}")

        now_ts = int(datetime.datetime.now(PHT_OFFSET).timestamp())
        saved_ts = info.get("reminder")
        if saved_ts and saved_ts > now_ts:
            set_saved_reminder(channel.id, saved_ts)
            schedule_reminder_task(channel, saved_ts, saved_ts - now_ts)

        if previous in ("ongoing", "ongoing-extend"):
            schedule_ongoing_panel(channel)

        try:
            await interaction.message.delete()
        except Exception:
            pass

        label = previous.replace("-", " ").title()
        await safe_followup(
            interaction,
            f"🔓 **Ticket opened again** by {user.mention}. Status: **{label}**.{cooldown_note(wait)}",
            ephemeral=False
        )

    @ui.button(label="📜 Transcript", style=discord.ButtonStyle.primary, custom_id="admin_save_transcript_btn")
    async def save_transcript(self, interaction: discord.Interaction, button: ui.Button):
        if not _is_admin_member(interaction.user):
            await interaction.response.send_message("❌ Only admins can save the transcript.", ephemeral=True)
            return

        log_channel = interaction.guild.get_channel(TRANSCRIPT_CHANNEL_ID)

        history_msgs = [f"{msg.author}: {msg.content}" async for msg in interaction.channel.history(limit=100, oldest_first=True)]
        transcript_text = "\n".join(history_msgs)

        io_bytes = io.BytesIO(transcript_text.encode('utf-8'))
        file = discord.File(fp=io_bytes, filename=f"transcript-{interaction.channel.name}.txt")

        if log_channel and isinstance(log_channel, discord.TextChannel):
            await log_channel.send(f"📁 **Transcript for ticket:** `{interaction.channel.name}` saved by {interaction.user.mention}", file=file)
            await interaction.response.send_message(f"✅ Transcript successfully sent to <#{TRANSCRIPT_CHANNEL_ID}>!", ephemeral=True)
        else:
            await interaction.response.send_message("❌ Error: Transcript channel not found or is not a text channel.", ephemeral=True)


# ==========================================
# Receipt Upload & Payment Views
# ==========================================
class ReceiptModal(ui.Modal, title="🧾 Upload Payment Receipt"):
    def __init__(self, source_message: discord.Message = None):
        super().__init__(timeout=600)
        self.source_message = source_message

        self.receipt_upload = ui.FileUpload(required=True, min_values=1, max_values=1)
        self.add_item(ui.Label(
            text="Payment Receipt / Screenshot",
            description="Pick the screenshot of your payment from your device (image only).",
            component=self.receipt_upload,
        ))

    async def on_submit(self, interaction: discord.Interaction):
        await safe_defer(interaction, ephemeral=True)

        attachment = self.receipt_upload.values[0]
        if not (attachment.content_type or "").startswith("image/"):
            await safe_followup(interaction, "❌ The receipt must be an **image** (png / jpg / webp). Click **Upload Receipt** and try again.")
            return

        try:
            receipt_file = await attachment.to_file()
        except Exception as e:
            print(f"Failed to read receipt attachment: {e}")
            await safe_followup(interaction, "❌ Could not read that file. Please try again.")
            return

        if self.source_message:
            try:
                await self.source_message.delete()
            except Exception:
                pass

        if interaction.channel.id in EXTEND_PENDING:
            await handle_extension_receipt(interaction, receipt_file)
            return

        mark_payment_verified(interaction.channel.id)
        try:
            await update_channel_status(interaction.channel, "in-queue")
        except Exception as e:
            print(f"Failed to set in-queue status: {e}")

        embed = discord.Embed(
            title="🧾 Payment Receipt Uploaded",
            description=f"Submitted by {interaction.user.mention}\nStatus: **In Queue**",
            color=discord.Color.green(),
            timestamp=datetime.datetime.now(PHT_OFFSET)
        )
        embed.set_image(url=f"attachment://{receipt_file.filename}")

        await interaction.channel.send(content="||@here|| 📢 New receipt uploaded!", embed=embed, file=receipt_file)

        if not slots_available():
            try:
                position = queue_position_for(interaction.guild, interaction.channel)
                await safe_clear_slot_messages(interaction.channel)
                await send_slot_message(interaction.channel, f"{interaction.user.mention} {reserved_slot_message(position)}", "reserved", position=position)
            except Exception as e:
                print(f"Failed to send reserved-slot notice: {e}")
        try:
            await interaction.delete_original_response()
        except Exception:
            pass

    async def on_error(self, interaction: discord.Interaction, error: Exception):
        print(f"ReceiptModal error: {error}")
        await safe_followup(interaction, "❌ Unexpected error while uploading your receipt. Please try again.")


class UploadReceiptView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @ui.button(label="📁 Upload Receipt", style=discord.ButtonStyle.primary, custom_id="persistent_upload_receipt_btn")
    async def upload_receipt_button(self, interaction: discord.Interaction, button: ui.Button):
        await interaction.response.send_modal(ReceiptModal(source_message=interaction.message))


class GCashTypeSelect(ui.Select):
    def __init__(self):
        options = [
            discord.SelectOption(label="📱 Number", value="number", description="Get GCash mobile number and name"),
            discord.SelectOption(label="📸 QR Code", value="qr", description="Get GCash QR code details")
        ]
        super().__init__(placeholder="Choose GCash Payment Type...", min_values=1, max_values=1, options=options, custom_id="persistent_gcash_type_select")

    async def callback(self, interaction: discord.Interaction):
        try:
            await interaction.response.defer()
        except Exception:
            pass
        try:
            await interaction.message.delete()
        except Exception:
            pass

        upload_view = UploadReceiptView()

        if self.values[0] == "number":
            msg_content = f"Number = ``09679704662``\nName = **RE..R L.**\n\n{UPLOAD_PROMPT}"
            await interaction.channel.send(content=msg_content, view=upload_view)
        else:
            qr_image_url = "https://cdn.discordapp.com/attachments/1381259060090765422/1569290509229367366/GCash-MyQR-09112026175950.PNG.jpg?ex=6af2eb2d&is=6af199ad&hm=8ef4be22a188ebe8189d10ecc3d7b821caba6ffb7f1294ce0dbc29a379473798"

            embed = discord.Embed(
                title="📸 GCash QR Code",
                description="Scan or save this QR code to pay via GCash.",
                color=discord.Color.green()
            )
            embed.set_image(url=qr_image_url)

            await interaction.channel.send(content=UPLOAD_PROMPT, embed=embed, view=upload_view)


class GCashTypeView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)
        self.add_item(GCashTypeSelect())


class PaymentMethodSelect(ui.Select):
    def __init__(self):
        options = [
            discord.SelectOption(label="🟢 GCash", value="gcash", description="Pay via GCash (Number / QR)"),
            discord.SelectOption(label="🔵 PayPal", value="paypal", description="Pay via PayPal email")
        ]
        super().__init__(placeholder="Select your payment method...", min_values=1, max_values=1, options=options, custom_id="persistent_payment_method_select")

    async def callback(self, interaction: discord.Interaction):
        try:
            await interaction.response.defer()
        except Exception:
            pass
        try:
            await interaction.message.delete()
        except Exception:
            pass

        if self.values[0] == "gcash":
            view = GCashTypeView()
            await interaction.channel.send("Please select your GCash payment option below:", view=view)
        else:
            upload_view = UploadReceiptView()
            msg_content = (
                "💳 **PayPal Payment Details:**\n```text\nPayPal Email: zymart06@gmail.com\n```\n"
                f"{UPLOAD_PROMPT}"
            )
            await interaction.channel.send(content=msg_content, view=upload_view)


class PaymentMethodView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)
        self.add_item(PaymentMethodSelect())


# ==========================================
# Slot availability (status embed + ticket notices)
# ==========================================
def load_slot_state() -> dict:
    data = load_json_file(SLOTS_FILE)
    return data if isinstance(data, dict) else {}

def save_slot_state(**changes):
    state = load_slot_state()
    state.update(changes)
    save_json_file(SLOTS_FILE, state)

def slots_available() -> bool:
    return bool(load_slot_state().get("available", True))

def set_slots_available(value: bool):
    save_slot_state(available=bool(value))

def load_slot_messages():
    data = load_json_file(SLOT_MESSAGES_FILE)
    result = {}
    if isinstance(data, dict):
        for channel_id, entries in data.items():
            try:
                result[int(channel_id)] = [
                    {"id": int(e["id"]), "kind": str(e.get("kind", "")),
                     **({"position": int(e["position"])} if e.get("position") is not None else {})}
                    for e in entries
                ]
            except (TypeError, ValueError, KeyError, AttributeError):
                continue
    return result

SLOT_MESSAGES = load_slot_messages()

def save_slot_messages():
    save_json_file(SLOT_MESSAGES_FILE, {str(k): v for k, v in SLOT_MESSAGES.items() if v})

def remember_slot_message(channel_id: int, message_id: int, kind: str, position: int = None):
    entry = {"id": message_id, "kind": kind}
    if position is not None:
        entry["position"] = position
    SLOT_MESSAGES.setdefault(channel_id, []).append(entry)
    save_slot_messages()

def forget_slot_message(channel_id: int, message_id: int):
    entries = SLOT_MESSAGES.get(channel_id)
    if not entries:
        return
    SLOT_MESSAGES[channel_id] = [e for e in entries if e["id"] != message_id]
    if not SLOT_MESSAGES[channel_id]:
        SLOT_MESSAGES.pop(channel_id, None)
    save_slot_messages()

async def send_slot_message(channel: discord.TextChannel, content: str, kind: str, view=None, position: int = None):
    kwargs = {"content": content}
    if view is not None:
        kwargs["view"] = view
    message = await channel.send(**kwargs)
    remember_slot_message(channel.id, message.id, kind, position)
    return message

QUEUE_POSITION_KINDS = ("reserved", "open_queue")
POSITION_PATTERN = re.compile(r"\*\*#\d+\*\*")
QUEUE_EDIT_PAUSE = 0.3
QUEUE_MESSAGE_LOCK = asyncio.Lock()
QUEUE_MESSAGE_TASK = {"task": None, "dirty": False}

async def refresh_queue_position_messages(guild: discord.Guild) -> int:
    edited = 0
    async with QUEUE_MESSAGE_LOCK:
        ordered = sync_queue_order(guild)
        positions = {channel.id: index for index, channel in enumerate(ordered, start=1)}

        for channel_id, entries in list(SLOT_MESSAGES.items()):
            position = positions.get(channel_id)
            if position is None:
                continue
            channel = guild.get_channel(channel_id)
            if channel is None:
                continue

            for entry in list(entries):
                if entry.get("kind") not in QUEUE_POSITION_KINDS or entry.get("position") == position:
                    continue
                try:
                    message = await channel.fetch_message(entry["id"])
                    new_content = POSITION_PATTERN.sub(f"**#{position}**", message.content or "", count=1)
                    if new_content != message.content:
                        await message.edit(content=new_content)
                        edited += 1
                        print(f"[slots] queue number updated to #{position} in {channel.name!r}")
                    entry["position"] = position
                    save_slot_messages()
                except discord.NotFound:
                    forget_slot_message(channel_id, entry["id"])
                except Exception as e:
                    print(f"[slots] could not update queue number in {channel.name!r}: {type(e).__name__}: {e}")
                await asyncio.sleep(QUEUE_EDIT_PAUSE)
    return edited

def schedule_queue_message_refresh(guild: discord.Guild):
    task = QUEUE_MESSAGE_TASK["task"]
    if task and not task.done():
        QUEUE_MESSAGE_TASK["dirty"] = True
        return

    async def _run():
        try:
            while True:
                QUEUE_MESSAGE_TASK["dirty"] = False
                await asyncio.sleep(SLOT_EMBED_DELAY)
                await refresh_queue_position_messages(guild)
                if not QUEUE_MESSAGE_TASK["dirty"]:
                    break
        except Exception as e:
            print(f"[slots] queue number refresh failed: {e}")

    QUEUE_MESSAGE_TASK["task"] = asyncio.create_task(_run())

def is_slot_status_message(message: discord.Message) -> bool:
    content = message.content or ""
    return any(text in content for text in (
        "No Slot For Now!",
        "Slots are currently not available",
        "Your slot has been reserved",
        "Slots are now available",
        "New slots are available",
    ))

async def clear_slot_messages(channel: discord.TextChannel, scan_fallback: bool = True) -> int:
    saved = SLOT_MESSAGES.pop(channel.id, [])
    save_slot_messages()
    deleted = 0
    for entry in saved:
        try:
            await channel.get_partial_message(entry["id"]).delete()
            deleted += 1
        except discord.NotFound:
            pass
        except Exception as e:
            print(f"[slots] could not delete saved message {entry['id']} in {channel.id}: {e}")
    if not saved and scan_fallback:
        deleted += await delete_bot_messages(channel, is_slot_status_message)
    return deleted

async def safe_clear_slot_messages(channel: discord.TextChannel) -> int:
    try:
        return await clear_slot_messages(channel)
    except Exception as e:
        print(f"[slots] could not clear old slot messages in {channel.name!r}: {e}")
        return 0

async def clear_stale_slot_messages(guild: discord.Guild, handled_ids: set) -> int:
    deleted = 0
    for channel_id in list(SLOT_MESSAGES):
        if channel_id in handled_ids:
            continue
        channel = guild.get_channel(channel_id)
        if channel is None:
            SLOT_MESSAGES.pop(channel_id, None)
            save_slot_messages()
            continue
        deleted += await clear_slot_messages(channel, scan_fallback=False)
    return deleted

# ==========================================
# Live slot status embed (one message, edited in place)
# ==========================================
SLOT_EMBED_LOCK = asyncio.Lock()
SLOT_EMBED_CACHE = {"key": None}
SLOT_EMBED_TASK = {"task": None, "force": False}

def count_tickets(guild: discord.Guild) -> dict:
    ongoing = queued = unpaid = 0
    for channel in guild.text_channels:
        pending = PENDING_STATUS.get(channel.id)
        if pending is not None:
            if pending == "in-queue":
                queued += 1
            elif pending in ("ongoing", "ongoing-extend"):
                ongoing += 1
            continue
        if channel.name.startswith("in-queue-"):
            queued += 1
        elif channel.name.startswith("ongoing-"):
            ongoing += 1
        elif channel.name.startswith(("ticket-", "2nd-order-ticket-")):
            unpaid += 1
    return {"ongoing": ongoing, "queued": queued, "unpaid": unpaid, "total": ongoing + queued + unpaid}

def build_slot_embed(counts: dict, available: bool) -> discord.Embed:
    if available:
        color = discord.Color.green()
        status_line = "✅  **AVAILABLE**"
        note = "The owner is currently working on other accounts."
    else:
        color = discord.Color.red()
        status_line = "⛔  **NOT AVAILABLE**"
        note = "All slots are currently full."

    embed = discord.Embed(
        title="🎮  PILOT SLOT STATUS",
        description="━━━━━━━━━━━━━━━━━━━━━━━━━━",
        color=color,
        timestamp=datetime.datetime.now(PHT_OFFSET),
    )
    embed.add_field(name="🔄 Ongoing", value=f"```\n{counts['ongoing']}\n```", inline=True)
    embed.add_field(name="⏳ In Queue", value=f"```\n{counts['queued']}\n```", inline=True)
    embed.add_field(name="🎫 All Tickets", value=f"```\n{counts['total']}\n```", inline=True)
    embed.add_field(name="📌 Status", value=f"{status_line}\n> {note}", inline=False)
    embed.set_footer(text="Updates automatically • All Tickets includes unpaid, in-queue and ongoing")
    return embed

async def refresh_slot_embed(force: bool = False) -> str:
    channel = bot.get_channel(SLOT_STATUS_CHANNEL_ID)
    if channel is None or not hasattr(channel, "send"):
        return "missing"

    async with SLOT_EMBED_LOCK:
        counts = count_tickets(channel.guild)
        available = slots_available()
        message_id = load_slot_state().get("embed_message_id")
        key = (available, counts["ongoing"], counts["queued"], counts["total"], message_id)
        if not force and key == SLOT_EMBED_CACHE["key"]:
            return "ok"

        embed = build_slot_embed(counts, available)
        try:
            if message_id:
                try:
                    await channel.get_partial_message(message_id).edit(embed=embed)
                    SLOT_EMBED_CACHE["key"] = key
                    return "ok"
                except discord.NotFound:
                    pass
            message = await channel.send(embed=embed)
            save_slot_state(embed_message_id=message.id)
            SLOT_EMBED_CACHE["key"] = (available, counts["ongoing"], counts["queued"], counts["total"], message.id)
            return "ok"
        except discord.Forbidden:
            print(f"[slots] no permission to post the status embed in {SLOT_STATUS_CHANNEL_ID} (needs Send Messages + Embed Links)")
            return "error"
        except Exception as e:
            print(f"[slots] could not update the status embed: {type(e).__name__}: {e}")
            return "error"

def schedule_slot_embed_refresh(force: bool = False):
    task = SLOT_EMBED_TASK["task"]
    if task and not task.done():
        if force:
            SLOT_EMBED_TASK["force"] = True
        return
    SLOT_EMBED_TASK["force"] = force

    async def _run():
        try:
            await asyncio.sleep(SLOT_EMBED_DELAY)
            await refresh_slot_embed(force=SLOT_EMBED_TASK["force"])
        except Exception as e:
            print(f"[slots] scheduled embed refresh failed: {e}")

    SLOT_EMBED_TASK["task"] = asyncio.create_task(_run())

def reserved_slot_message(position: int) -> str:
    return (
        "✅ **Your slot has been reserved for the next available slots.**\n"
        f"Your in-queue position is: **#{position}**"
    )

def get_ticket_channels(guild: discord.Guild):
    found = {}
    for cat_id in TICKET_CATEGORY_IDS:
        category = guild.get_channel(cat_id)
        if isinstance(category, discord.CategoryChannel):
            for c in category.text_channels:
                found[c.id] = c
    for c in guild.text_channels:
        if c.name.startswith(("ticket-", "2nd-order-ticket-", "in-queue-")):
            found[c.id] = c
    return list(found.values())

def is_no_status_ticket(channel: discord.TextChannel) -> bool:
    return channel.id not in PENDING_STATUS and channel.name.startswith(("ticket-", "2nd-order-ticket-"))

async def broadcast_slots_unavailable(guild: discord.Guild):
    no_slot_sent = reserved_sent = removed = failed = 0
    handled = set()

    ordered = sync_queue_order(guild)
    for position, channel in enumerate(ordered, start=1):
        handled.add(channel.id)
        try:
            removed += await safe_clear_slot_messages(channel)
            owner = await get_ticket_owner(channel)
            mention = f"{owner.mention} " if owner else ""
            await send_slot_message(channel, f"{mention}{reserved_slot_message(position)}", "reserved", position=position)
            reserved_sent += 1
        except Exception as e:
            failed += 1
            print(f"[slots] could not notify {channel.name!r}: {e}")
        await asyncio.sleep(0.4)

    for channel in get_ticket_channels(guild):
        if channel.id in handled or not is_no_status_ticket(channel):
            continue
        handled.add(channel.id)
        try:
            removed += await safe_clear_slot_messages(channel)
            owner = await get_ticket_owner(channel)
            mention = f"{owner.mention} " if owner else ""
            await send_slot_message(channel, f"{mention}{NO_SLOT_MESSAGE}", "no_slot", view=ReserveSlotView())
            no_slot_sent += 1
        except Exception as e:
            failed += 1
            print(f"[slots] could not notify {channel.name!r}: {e}")
        await asyncio.sleep(0.4)

    removed += await clear_stale_slot_messages(guild, handled)
    return no_slot_sent, reserved_sent, removed, failed

def slots_open_queue_message(position: int) -> str:
    return (
        "✅ **Slots are now available, and you might be in one of them.**\n"
        f"Your queue number is: **#{position}**"
    )

def slots_open_ticket_message(queued_count: int) -> str:
    return (
        "🎉 **New slots are available!**\n"
        f"There are currently **{queued_count}** in the queue, and you might be next if you pay.\n"
        "Pay using the button below."
    )

def message_custom_ids(message: discord.Message) -> set:
    ids = set()
    for row in getattr(message, "components", None) or []:
        for child in getattr(row, "children", None) or []:
            custom_id = getattr(child, "custom_id", None)
            if custom_id:
                ids.add(custom_id)
    return ids

def is_payment_message(message: discord.Message) -> bool:
    return bool(message_custom_ids(message) & PAYMENT_MESSAGE_CUSTOM_IDS)

def is_no_slot_message(message: discord.Message) -> bool:
    content = message.content or ""
    return "No Slot For Now!" in content or "Slots are currently not available" in content

async def delete_bot_messages(channel: discord.TextChannel, predicate, limit: int = 100) -> int:
    deleted = 0
    async for message in channel.history(limit=limit):
        if message.author.id != bot.user.id:
            continue
        try:
            matches = predicate(message)
        except Exception:
            matches = False
        if matches:
            try:
                await message.delete()
                deleted += 1
                forget_slot_message(channel.id, message.id)
            except Exception:
                pass
    return deleted

async def resend_payment_prompt(channel: discord.TextChannel):
    await delete_bot_messages(channel, lambda m: is_payment_message(m) or is_no_slot_message(m))
    await channel.send(content=PAYMENT_PROMPT, view=PaymentMethodView())

async def broadcast_slots_available(guild: discord.Guild):
    queue_sent = notice_sent = removed = failed = 0
    handled = set()

    ordered = sync_queue_order(guild)
    queued_count = len(ordered)
    for position, channel in enumerate(ordered, start=1):
        handled.add(channel.id)
        try:
            removed += await safe_clear_slot_messages(channel)
            owner = await get_ticket_owner(channel)
            mention = f"{owner.mention} " if owner else ""
            await send_slot_message(channel, f"{mention}{slots_open_queue_message(position)}", "open_queue", position=position)
            queue_sent += 1
        except Exception as e:
            failed += 1
            print(f"[slots] could not notify {channel.name!r}: {e}")
        await asyncio.sleep(0.4)

    for channel in get_ticket_channels(guild):
        if channel.id in handled or not is_no_status_ticket(channel):
            continue
        handled.add(channel.id)
        try:
            removed += await safe_clear_slot_messages(channel)
            owner = await get_ticket_owner(channel)
            mention = f"{owner.mention} " if owner else ""
            await send_slot_message(channel, f"{mention}{slots_open_ticket_message(queued_count)}", "open_notice", view=SlotsOpenView())
            notice_sent += 1
        except Exception as e:
            failed += 1
            print(f"[slots] could not notify {channel.name!r}: {e}")
        await asyncio.sleep(0.4)

    removed += await clear_stale_slot_messages(guild, handled)
    return queue_sent, notice_sent, removed, failed

async def send_payment_step(channel: discord.TextChannel):
    if slots_available():
        await channel.send(content=PAYMENT_PROMPT, view=PaymentMethodView())
    else:
        await send_slot_message(channel, SLOT_UNAVAILABLE_PROMPT, "unavailable_prompt", view=ReserveSlotView())


class ReserveSlotView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @ui.button(label="💳 Pay for Reserved Slot", style=discord.ButtonStyle.primary, custom_id="persistent_pay_reserved_slot_btn")
    async def pay_reserved_button(self, interaction: discord.Interaction, button: ui.Button):
        try:
            await interaction.response.defer()
        except Exception:
            pass
        try:
            await interaction.message.delete()
        except Exception:
            pass
        forget_slot_message(interaction.channel.id, interaction.message.id)
        await interaction.channel.send(content=RESERVE_PAYMENT_PROMPT, view=PaymentMethodView())


class SlotsOpenView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @ui.button(label="💳 Pay Here", style=discord.ButtonStyle.success, custom_id="persistent_slot_pay_here_btn")
    async def pay_here_button(self, interaction: discord.Interaction, button: ui.Button):
        try:
            await interaction.response.defer()
        except Exception:
            pass
        await resend_payment_prompt(interaction.channel)


# ==========================================
# Panel ticket slots (limit how many tickets a panel can open)
# ==========================================
PANEL_SLOT_LOCK = asyncio.Lock()
PANEL_REFRESH_LOCK = asyncio.Lock()

def parse_slot_limit(text: str):
    text = (text or "").strip()
    if not text:
        return True, None
    if not (text.isascii() and text.isdigit()) or int(text) <= 0:
        return False, None
    return True, int(text)

def panel_slots_full(game: str) -> bool:
    cfg = PANEL_CONFIGS.get(game)
    if not isinstance(cfg, dict) or cfg.get("slots") is None:
        return False
    return int(cfg.get("used", 0)) >= int(cfg["slots"])

def panel_slot_footer(cfg: dict):
    if cfg.get("slots") is None:
        return None
    limit = int(cfg["slots"])
    left = max(0, limit - int(cfg.get("used", 0)))
    return f"Slots left: {left}/{limit}" if left else f"Slot Closed (0/{limit} left)"

async def reserve_panel_slot(game: str) -> bool:
    async with PANEL_SLOT_LOCK:
        cfg = PANEL_CONFIGS.get(game)
        if not isinstance(cfg, dict) or cfg.get("slots") is None:
            return True
        used = int(cfg.get("used", 0))
        if used >= int(cfg["slots"]):
            return False
        cfg["used"] = used + 1
        save_json_file(PANELS_FILE, PANEL_CONFIGS)
        return True

async def release_panel_slot(game: str):
    async with PANEL_SLOT_LOCK:
        cfg = PANEL_CONFIGS.get(game)
        if isinstance(cfg, dict) and cfg.get("slots") is not None and int(cfg.get("used", 0)) > 0:
            cfg["used"] = int(cfg["used"]) - 1
            save_json_file(PANELS_FILE, PANEL_CONFIGS)

async def record_panel_ticket(game: str, channel_id: int):
    async with PANEL_SLOT_LOCK:
        cfg = PANEL_CONFIGS.get(game)
        if isinstance(cfg, dict) and cfg.get("slots") is not None:
            cfg.setdefault("tickets", []).append(channel_id)
            save_json_file(PANELS_FILE, PANEL_CONFIGS)

async def refresh_panel_message(game: str) -> str:
    async with PANEL_REFRESH_LOCK:
        cfg = PANEL_CONFIGS.get(game)
        if not isinstance(cfg, dict) or not cfg.get("message_id") or not cfg.get("channel_id"):
            return "missing"
        channel = bot.get_channel(int(cfg["channel_id"]))
        if channel is None:
            try:
                channel = await bot.fetch_channel(int(cfg["channel_id"]))
            except discord.HTTPException:
                return "missing"
        try:
            message = await channel.fetch_message(int(cfg["message_id"]))
            kwargs = {"view": CreateTicketTriggerView(game, cfg.get("message", ""), cfg.get("options", []))}
            if message.embeds:
                embed = message.embeds[0]
                footer = panel_slot_footer(cfg)
                if footer:
                    embed.set_footer(text=footer)
                else:
                    embed.remove_footer()
                kwargs["embed"] = embed
            await message.edit(**kwargs)
            return "ok"
        except discord.NotFound:
            return "missing"
        except Exception as e:
            print(f"[panel] could not update the panel message for {game!r}: {type(e).__name__}: {e}")
            return "error"

def schedule_panel_refresh(game: str):
    cfg = PANEL_CONFIGS.get(game)
    if not isinstance(cfg, dict) or cfg.get("slots") is None:
        return
    task = asyncio.create_task(refresh_panel_message(game))
    BACKGROUND_TASKS.add(task)
    task.add_done_callback(BACKGROUND_TASKS.discard)


# ==========================================
# Pilot Select Dropdown & Roblox Modal
# ==========================================
def parse_price(raw_option: str):
    display_option = raw_option
    price_pesos_str = "N/A"
    price_dollars_str = "N/A"

    if "=" in raw_option:
        parts = raw_option.split("=", 1)
        prod_name = parts[0].strip()
        price_raw = parts[1].strip()
        display_option = prod_name

        digits = "".join([c for c in price_raw if c.isdigit() or c == '.'])
        if digits:
            try:
                pesos = float(digits)
                price_pesos_str = f"₱{pesos:,.2f}"
                dollars = pesos / 58.0
                price_dollars_str = f"${dollars:,.2f} USD"
            except ValueError:
                price_pesos_str = f"₱{price_raw}"
                price_dollars_str = "Calculated via Admin"
        else:
            price_pesos_str = f"₱{price_raw}"
    else:
        price_pesos_str = "₱0.00"
        price_dollars_str = "$0.00 USD"

    return display_option, price_pesos_str, price_dollars_str


def build_option_value(opt: str, max_len: int = 100) -> str:
    """Discord caps a SelectOption value at 100 characters, so shorten
    long options while keeping the "= price" tail that parse_price needs."""
    opt = opt.strip()
    if len(opt) <= max_len:
        return opt
    if "=" in opt:
        name, price = opt.split("=", 1)
        tail = "=" + price.strip()
        room = max_len - len(tail)
        if room > 0:
            return name.strip()[:room].rstrip() + tail
    return opt[:max_len]


def build_pilot_select_options(
    raw_options,
    default_label: str = "Default Option",
    default_value: str = "Default Option = 0",
) -> list[discord.SelectOption]:
    """Build up to 25 unique SelectOptions from normalized panel options."""
    options = []
    seen_values = set()
    for opt in normalize_pilot_options(raw_options):
        clean_label = opt.split("=")[0].strip() if "=" in opt else opt.strip()
        if not clean_label:
            continue
        val = build_option_value(opt)
        if val in seen_values:
            continue
        seen_values.add(val)
        options.append(discord.SelectOption(label=clean_label[:100], value=val))
        if len(options) >= 25:
            break
    if not options:
        options.append(discord.SelectOption(label=default_label, value=default_value))
    return options


class RobloxModal(ui.Modal, title="Enter Roblox Information"):
    roblox_name = ui.TextInput(
        label="Roblox Username",
        placeholder="Enter your exact Roblox username here...",
        required=True,
        max_length=50
    )

    def __init__(self, game: str, message: str, raw_option: str):
        super().__init__()
        self.game = game
        self.message_content = message
        self.raw_option = raw_option

    async def on_submit(self, interaction: discord.Interaction):
        deferred = await safe_defer(interaction, ephemeral=True)

        if not await reserve_panel_slot(self.game):
            await safe_followup(interaction, "🚫 **Slot Closed.** All slots for this panel are already taken.")
            schedule_panel_refresh(self.game)
            return

        guild = interaction.guild
        r_name = self.roblox_name.value.strip()

        target_category = get_available_ticket_category(guild)
        overwrites = get_private_overwrites(guild, interaction.user)

        display_option, price_pesos_str, price_dollars_str = parse_price(self.raw_option)

        channel_name = f"ticket-{r_name}-{display_option}".lower().replace(" ", "-")
        try:
            ticket_channel = await guild.create_text_channel(
                name=channel_name,
                category=target_category if isinstance(target_category, discord.CategoryChannel) else None,
                overwrites=overwrites
            )
        except Exception:
            await release_panel_slot(self.game)
            schedule_panel_refresh(self.game)
            raise

        ticket_embed = discord.Embed(
            title=f"Support Ticket: {r_name}",
            color=discord.Color.blue()
        )
        ticket_embed.add_field(name="Game", value=self.game, inline=False)
        ticket_embed.add_field(name="Selected Service / Price", value=f"**{display_option}**\nPrice: {price_pesos_str}\n*(Equivalent: {price_dollars_str} )*", inline=False)
        ticket_embed.add_field(name="Details / Message", value=self.message_content, inline=False)
        ticket_embed.add_field(name="Roblox Username", value=r_name, inline=False)
        ticket_embed.set_footer(text=f"Selected Pilot: {display_option}")

        admin_ping_text = "||@here||"
        await ticket_channel.send(
            content=f"{interaction.user.mention} {admin_ping_text} Welcome to your ticket!",
            embed=ticket_embed,
            view=TicketManagementView()
        )

        await send_payment_step(ticket_channel)

        await record_panel_ticket(self.game, ticket_channel.id)
        schedule_panel_refresh(self.game)

        if deferred:
            await safe_followup(interaction, f"✅ Your ticket has been created: {ticket_channel.mention}")

    async def on_error(self, interaction: discord.Interaction, error: Exception):
        print(f"RobloxModal error: {error}")
        await safe_followup(interaction, "❌ Something went wrong creating your ticket. Please try again.")


class PilotSelectDropdown(ui.Select):
    def __init__(self, game: str, message: str, pilot_options: list):
        options = build_pilot_select_options(pilot_options, default_label="Default Service", default_value="Default Service = 0")

        super().__init__(placeholder="Choose your service / product option...", min_values=1, max_values=1, options=options)
        self.game = game
        self.message_content = message

    async def callback(self, interaction: discord.Interaction):
        selected_option = self.values[0]
        await interaction.response.send_modal(RobloxModal(self.game, self.message_content, selected_option))


class PilotSelectView(ui.View):
    def __init__(self, game: str, message: str, pilot_options: list):
        super().__init__(timeout=180)
        self.add_item(PilotSelectDropdown(game, message, pilot_options))


class CreateTicketTriggerView(ui.View):
    def __init__(self, game: str, message: str, pilot_options: list):
        super().__init__(timeout=None)
        self.game = game
        self.message_content = message
        self.pilot_options = pilot_options

        if game and panel_slots_full(game):
            self.trigger_create.label = "Slot Closed"
            self.trigger_create.style = discord.ButtonStyle.secondary
            self.trigger_create.disabled = True

    @ui.button(label="Create Ticket", style=discord.ButtonStyle.green, custom_id="persistent_trigger_create_ticket")
    async def trigger_create(self, interaction: discord.Interaction, button: ui.Button):
        game = self.game
        message = self.message_content
        options = self.pilot_options

        if not options:
            config = None
            for title, data in PANEL_CONFIGS.items():
                if isinstance(data, dict) and data.get("message_id") == interaction.message.id:
                    game, config = title, data
                    break

            if not config and interaction.message.embeds:
                desc = interaction.message.embeds[0].description or ""
                first_line = desc.split("\n", 1)[0].lstrip("# ").strip()
                config = PANEL_CONFIGS.get(first_line)
                if config:
                    game = first_line

            if not config:
                await interaction.response.send_message(
                    "❌ This panel is no longer registered. Please ask an admin to re-create it.",
                    ephemeral=True
                )
                return

            message = config.get("message", "")
            options = config.get("options", [])

        panel_cfg = PANEL_CONFIGS.get(game)
        if isinstance(panel_cfg, dict) and panel_cfg.get("channel_id") != interaction.channel.id:
            panel_cfg["channel_id"] = interaction.channel.id
            save_json_file(PANELS_FILE, PANEL_CONFIGS)

        if panel_slots_full(game):
            await interaction.response.send_message("🚫 **Slot Closed.** All slots for this panel are taken.", ephemeral=True)
            schedule_panel_refresh(game)
            return

        view = PilotSelectView(game, message, options)
        await interaction.response.send_message("Please choose your service / product configuration:", view=view, ephemeral=True)


# ==========================================
# Redoproduct & Orderanother Flows
# ==========================================
async def guess_ticket_owner(channel: discord.TextChannel):
    saved = TICKET_OWNERS.get(channel.id)
    if saved:
        member = channel.guild.get_member(saved)
        if member:
            return member
    candidates = [
        target for target, overwrite in channel.overwrites.items()
        if isinstance(target, discord.Member) and not target.bot
        and overwrite.view_channel is True and not _is_admin_member(target)
    ]
    if len(candidates) == 1:
        return candidates[0]
    return await get_ticket_owner(channel)


class ReproductModal(ui.Modal, title="Update Roblox Information"):
    roblox_name = ui.TextInput(
        label="Roblox Username",
        placeholder="Enter exact Roblox username...",
        required=True,
        max_length=50
    )

    def __init__(self, game: str, selected_option: str, ticket_owner):
        super().__init__()
        self.game = game
        self.raw_option = selected_option
        self.ticket_owner = ticket_owner

    async def on_submit(self, interaction: discord.Interaction):
        await safe_defer(interaction, ephemeral=True)
        channel = interaction.channel
        guild = interaction.guild

        if not await reserve_panel_slot(self.game):
            try:
                await interaction.message.delete()
            except Exception:
                pass
            await safe_followup(interaction, "🚫 **Slot Closed.** All slots for this panel are already taken.")
            schedule_panel_refresh(self.game)
            return

        r_name = self.roblox_name.value.strip()
        display_option, price_pesos_str, price_dollars_str = parse_price(self.raw_option)
        base_name = f"{r_name}-{display_option}".lower().replace(" ", "-")
        owner = self.ticket_owner or interaction.user

        reminder_task = ACTIVE_REMINDER_TASKS.pop(channel.id, None)
        if reminder_task and not reminder_task.done():
            reminder_task.cancel()
        remove_saved_reminder(channel.id)
        clear_ongoing_panel(channel.id)
        clear_vouch_reminder(channel.id)
        if CLOSED_TICKETS.pop(channel.id, None) is not None:
            save_closed_tickets()

        TICKET_OWNERS[channel.id] = owner.id
        save_ticket_owners()

        category = get_available_ticket_category(guild)
        if isinstance(category, discord.CategoryChannel) and channel.category_id != category.id:
            try:
                await channel.edit(category=category, reason="Reproduct: moved to the ticket category")
            except Exception as e:
                print(f"[reproduct] could not move {channel.name!r} to the ticket category: {type(e).__name__}: {e}")

        wait = 0.0
        try:
            wait = await update_channel_status(channel, "ticket", base_name=base_name)
        except Exception as e:
            print(f"[reproduct] status update failed: {e}")

        ticket_embed = discord.Embed(
            title=f"Support Ticket: {r_name}",
            color=discord.Color.blue()
        )
        ticket_embed.add_field(name="Game", value=self.game, inline=False)
        ticket_embed.add_field(name="Selected Service / Price", value=f"**{display_option}**\nPrice: {price_pesos_str}\n*(Equivalent: {price_dollars_str} )*", inline=False)
        panel_message = (PANEL_CONFIGS.get(self.game) or {}).get("message")
        if panel_message:
            ticket_embed.add_field(name="Details / Message", value=panel_message[:1000], inline=False)
        ticket_embed.add_field(name="Roblox Username", value=r_name, inline=False)
        ticket_embed.set_footer(text=f"Selected Pilot: {display_option}")

        await channel.send(
            content=f"🔄 **Ticket re-created with the new product!** {owner.mention}",
            embed=ticket_embed,
            view=TicketManagementView()
        )
        await send_payment_step(channel)

        await record_panel_ticket(self.game, channel.id)

        try:
            await interaction.message.delete()
        except Exception:
            pass

        schedule_panel_refresh(self.game)
        await safe_followup(interaction, f"✅ Ticket updated.{cooldown_note(wait)}")

    async def on_error(self, interaction: discord.Interaction, error: Exception):
        print(f"ReproductModal error: {type(error).__name__}: {error}")
        await safe_followup(interaction, "❌ Something went wrong updating this ticket. Please try again.")


class ReproductClientSelect(ui.Select):
    def __init__(self, game: str, options_list: list, ticket_owner):
        options = build_pilot_select_options(options_list)

        super().__init__(placeholder="Choose your product & days...", min_values=1, max_values=1, options=options)
        self.game = game
        self.ticket_owner = ticket_owner

    async def callback(self, interaction: discord.Interaction):
        if panel_slots_full(self.game):
            await interaction.response.send_message("🚫 **Slot Closed.** All slots for this panel are already taken.", ephemeral=True)
            return
        await interaction.response.send_modal(ReproductModal(self.game, self.values[0], self.ticket_owner))


class ReproductClientView(ui.View):
    def __init__(self, game: str, options_list: list, ticket_owner):
        super().__init__(timeout=300)
        self.ticket_owner = ticket_owner
        self.add_item(ReproductClientSelect(game, options_list, ticket_owner))

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if self.ticket_owner and interaction.user.id != self.ticket_owner.id:
            await interaction.response.send_message("❌ Only the ticket client/owner can choose their product.", ephemeral=True)
            return False
        return True


class ReproductPanelSelect(ui.Select):
    def __init__(self, panel_keys: list, ticket_owner):
        options = [
            discord.SelectOption(
                label=(f"{title[:85]} (Slot Closed)" if panel_slots_full(title) else title[:100]),
                value=title
            )
            for title in panel_keys[:25]
        ]
        super().__init__(placeholder="Choose a panel...", min_values=1, max_values=1, options=options)
        self.ticket_owner = ticket_owner

    async def callback(self, interaction: discord.Interaction):
        selected_game = self.values[0]
        config = PANEL_CONFIGS.get(selected_game)
        if not config:
            await interaction.response.send_message("❌ Panel configuration missing or expired.", ephemeral=True)
            return

        if panel_slots_full(selected_game):
            await interaction.response.send_message("🚫 **Slot Closed.** All slots for this panel are already taken.", ephemeral=True)
            return

        await interaction.response.edit_message(
            content=f"📋 **{interaction.user.mention}**, panel: **{selected_game}**\nNow choose your product & days below:",
            view=ReproductClientView(selected_game, config["options"], self.ticket_owner)
        )


class ReproductPanelView(ui.View):
    def __init__(self, panel_keys: list, ticket_owner):
        super().__init__(timeout=300)
        self.ticket_owner = ticket_owner
        self.add_item(ReproductPanelSelect(panel_keys, ticket_owner))

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if self.ticket_owner and interaction.user.id != self.ticket_owner.id:
            await interaction.response.send_message("❌ Only the ticket client/owner can choose the panel.", ephemeral=True)
            return False
        return True


class OrderAnotherModal(ui.Modal, title="Enter Roblox Information for 2nd Order"):
    roblox_name = ui.TextInput(
        label="Roblox Username",
        placeholder="Enter exact Roblox username...",
        required=True,
        max_length=50
    )

    def __init__(self, game: str, selected_option: str):
        super().__init__()
        self.game = game
        self.raw_option = selected_option

    async def on_submit(self, interaction: discord.Interaction):
        deferred = await safe_defer(interaction, ephemeral=True)

        if not await reserve_panel_slot(self.game):
            try:
                await interaction.message.delete()
            except Exception:
                pass
            await safe_followup(interaction, "🚫 **Slot Closed.** All slots for this panel are already taken.")
            schedule_panel_refresh(self.game)
            return

        guild = interaction.guild
        r_name = self.roblox_name.value.strip()
        display_option, price_pesos_str, price_dollars_str = parse_price(self.raw_option)

        target_category = get_available_ticket_category(guild)
        overwrites = get_private_overwrites(guild, interaction.user)

        channel_name = f"2nd-order-ticket-{r_name}-{display_option}".lower().replace(" ", "-")
        try:
            new_ticket_channel = await guild.create_text_channel(
                name=channel_name,
                category=target_category if isinstance(target_category, discord.CategoryChannel) else None,
                overwrites=overwrites
            )
        except Exception:
            await release_panel_slot(self.game)
            schedule_panel_refresh(self.game)
            raise

        ticket_embed = discord.Embed(
            title=f"2nd Order Ticket: {r_name}",
            color=discord.Color.green()
        )
        ticket_embed.add_field(name="Game", value=self.game, inline=False)
        ticket_embed.add_field(name="Selected Service / Price", value=f"**{display_option}**\nPrice: {price_pesos_str}\n*(Equivalent: {price_dollars_str} )*", inline=False)
        ticket_embed.add_field(name="Roblox Username", value=r_name, inline=False)
        ticket_embed.set_footer(text=f"Selected Pilot: {display_option}")

        admin_ping_text = "||@here||"
        await new_ticket_channel.send(
            content=f"{interaction.user.mention} {admin_ping_text} Welcome to your 2nd order ticket!",
            embed=ticket_embed,
            view=TicketManagementView()
        )

        await send_payment_step(new_ticket_channel)

        await record_panel_ticket(self.game, new_ticket_channel.id)
        schedule_panel_refresh(self.game)

        try:
            await interaction.message.delete()
        except Exception:
            pass

        if deferred:
            await safe_followup(interaction, f"✅ Your 2nd order ticket has been created: {new_ticket_channel.mention}")


class OrderAnotherClientSelect(ui.Select):
    def __init__(self, game: str, options_list: list):
        options = build_pilot_select_options(options_list)

        super().__init__(placeholder="Choose your product & days...", min_values=1, max_values=1, options=options)
        self.game = game

    async def callback(self, interaction: discord.Interaction):
        selected = self.values[0]
        if panel_slots_full(self.game):
            await interaction.response.send_message("🚫 **Slot Closed.** All slots for this panel are already taken.", ephemeral=True)
            return
        await interaction.response.send_modal(OrderAnotherModal(self.game, selected))


class OrderAnotherClientView(ui.View):
    def __init__(self, game: str, options_list: list, ticket_owner: discord.User):
        super().__init__(timeout=300)
        self.ticket_owner = ticket_owner
        self.add_item(OrderAnotherClientSelect(game, options_list))

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if self.ticket_owner and interaction.user.id != self.ticket_owner.id:
            await interaction.response.send_message("❌ Only the ticket client/owner can choose their product.", ephemeral=True)
            return False
        return True


class OrderAnotherPanelSelect(ui.Select):
    def __init__(self, panel_keys: list, ticket_owner: discord.User):
        options = [
            discord.SelectOption(
                label=(f"{game_title[:85]} (Slot Closed)" if panel_slots_full(game_title) else game_title[:100]),
                value=game_title
            )
            for game_title in panel_keys[:25]
        ]
        super().__init__(placeholder="Choose a panel...", min_values=1, max_values=1, options=options)
        self.ticket_owner = ticket_owner

    async def callback(self, interaction: discord.Interaction):
        selected_game = self.values[0]
        config = PANEL_CONFIGS.get(selected_game)

        if not config:
            await interaction.response.send_message("❌ Panel configuration missing or expired.", ephemeral=True)
            return

        if panel_slots_full(selected_game):
            await interaction.response.send_message("🚫 **Slot Closed.** All slots for this panel are already taken.", ephemeral=True)
            return

        client_view = OrderAnotherClientView(selected_game, config["options"], self.ticket_owner)
        await interaction.response.edit_message(
            content=f"📋 **{interaction.user.mention}**, panel: **{selected_game}**\nNow choose your product & days below:",
            view=client_view
        )


class OrderAnotherPanelView(ui.View):
    def __init__(self, panel_keys: list, ticket_owner: discord.User):
        super().__init__(timeout=300)
        self.ticket_owner = ticket_owner
        self.add_item(OrderAnotherPanelSelect(panel_keys, ticket_owner))

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if self.ticket_owner and interaction.user.id != self.ticket_owner.id:
            await interaction.response.send_message("❌ Only the ticket client/owner can choose the panel.", ephemeral=True)
            return False
        return True


# ==========================================
# Ongoing Ticket Panel (spawns 2 hours after the last chat in an ongoing ticket)
# ==========================================
WEBHOOK_MENTION_RE = re.compile(r"Webhook channel:\**\s*<#(\d+)>")
ONGOING_PANEL_TASKS = {}
NO_PING_EXCEPT_SUPPORT = discord.AllowedMentions(everyone=False, users=True, roles=True)


def support_mention(guild: discord.Guild) -> str:
    role = guild.get_role(SUPPORT_PING_ID)
    return role.mention if role else f"<@{SUPPORT_PING_ID}>"


def _normalize_name(text: str) -> str:
    return re.sub(r"[^0-9a-z]", "", (text or "").lower())


async def find_latest_webhook_channel(channel: discord.TextChannel):
    guild = channel.guild

    saved_id = ACTIVE_WEBHOOK_CHANNELS.get(channel.id)
    if saved_id:
        found = guild.get_channel(saved_id)
        if found:
            return found
        ACTIVE_WEBHOOK_CHANNELS.pop(channel.id, None)
        save_webhook_channels()

    async for msg in channel.history(limit=1000):
        if msg.author.id != bot.user.id:
            continue
        match = WEBHOOK_MENTION_RE.search(msg.content or "")
        if match:
            found = guild.get_channel(int(match.group(1)))
            if found:
                ACTIVE_WEBHOOK_CHANNELS[channel.id] = found.id
                save_webhook_channels()
                return found

    roblox_name, service = await get_ticket_details(channel)
    if roblox_name != "Unknown" and service != "Unknown":
        wanted = _normalize_name(f"{roblox_name}-{service}")
        candidates = []
        for cat_id in WEB_CATEGORY_IDS:
            category = guild.get_channel(cat_id)
            if category and isinstance(category, discord.CategoryChannel):
                candidates += [c for c in category.text_channels if _normalize_name(c.name) == wanted]
        if candidates:
            found = max(candidates, key=lambda c: c.id)
            ACTIVE_WEBHOOK_CHANNELS[channel.id] = found.id
            save_webhook_channels()
            return found

    return None


def clear_ongoing_panel(channel_id: int):
    task = ONGOING_PANEL_TASKS.pop(channel_id, None)
    if task and not task.done():
        task.cancel()
    if ONGOING_PANEL_STATE.pop(channel_id, None) is not None:
        save_ongoing_panel_state()


def schedule_ongoing_panel(channel: discord.TextChannel, due_ts: int = None):
    if due_ts is None:
        due_ts = int(time.time()) + ONGOING_PANEL_DELAY

    state = ONGOING_PANEL_STATE.setdefault(channel.id, {})
    state["due"] = due_ts
    save_ongoing_panel_state()

    old = ONGOING_PANEL_TASKS.pop(channel.id, None)
    if old and not old.done():
        old.cancel()
    ONGOING_PANEL_TASKS[channel.id] = bot.loop.create_task(ongoing_panel_task(channel, due_ts))


ONGOING_PANEL_TITLE = "🎫 Ticket Panel"
STARTUP_STATE = {"panels_sent": False}


async def followup_autodelete(interaction: discord.Interaction, content: str = None, delay: float = 30,
                              ephemeral: bool = False, **kwargs):
    try:
        msg = await interaction.followup.send(content, ephemeral=ephemeral, wait=True, **kwargs)
    except (discord.NotFound, discord.HTTPException) as e:
        print(f"⚠️ Followup failed (interaction expired?): {e}")
        return None
    if msg and not ephemeral:
        task = asyncio.create_task(delete_after_delay(msg, delay))
        BACKGROUND_TASKS.add(task)
        task.add_done_callback(BACKGROUND_TASKS.discard)
    return msg


async def post_ongoing_panel(channel: discord.TextChannel):
    state = ONGOING_PANEL_STATE.setdefault(channel.id, {})

    old_ids = set()
    if state.get("message_id"):
        old_ids.add(state["message_id"])
    try:
        async for msg in channel.history(limit=50):
            if msg.author.id == bot.user.id and msg.embeds and msg.embeds[0].title == ONGOING_PANEL_TITLE:
                old_ids.add(msg.id)
    except discord.HTTPException:
        pass
    for old_id in old_ids:
        try:
            await channel.get_partial_message(old_id).delete()
        except Exception:
            pass

    embed = discord.Embed(
        title=ONGOING_PANEL_TITLE,
        description=(
            "Need anything for your ongoing pilot? Use the buttons below.\n\n"
            "📊 **Check Account Status** - see if your account is running, stopped or rejoining\n"
            "🛒 **Order Another** - extend, or order for another account\n"
            "✂️ **Cut Pilot** - stop the pilot and notify the team"
        ),
        color=discord.Color.blurple()
    )
    panel_msg = await channel.send(embed=embed, view=OngoingTicketPanelView())

    state["message_id"] = panel_msg.id
    state["due"] = None
    save_ongoing_panel_state()
    return panel_msg


async def send_ongoing_panels_on_start():
    sent = 0
    for guild in bot.guilds:
        for channel in list(guild.text_channels):
            if not is_ongoing_ticket(channel):
                continue
            timer = ONGOING_PANEL_TASKS.pop(channel.id, None)
            if timer and not timer.done():
                timer.cancel()
            try:
                await post_ongoing_panel(channel)
                sent += 1
            except Exception as e:
                print(f"[ongoing panel] startup panel failed for {channel.name!r}: {type(e).__name__}: {e}")
            await asyncio.sleep(1)
    print(f"🎫 Sent a fresh ticket panel to {sent} ongoing ticket(s).")


async def ongoing_panel_task(channel: discord.TextChannel, due_ts: int):
    try:
        delay = due_ts - time.time()
        if delay > 0:
            await asyncio.sleep(delay)

        state = ONGOING_PANEL_STATE.get(channel.id)
        if not state or state.get("due") != due_ts:
            return
        if not is_ongoing_ticket(channel):
            clear_ongoing_panel(channel.id)
            return

        await post_ongoing_panel(channel)
    except asyncio.CancelledError:
        pass
    except Exception as e:
        print(f"[ongoing panel] failed for {channel.id}: {type(e).__name__}: {e}")
    finally:
        if ONGOING_PANEL_TASKS.get(channel.id) is asyncio.current_task():
            ONGOING_PANEL_TASKS.pop(channel.id, None)


def admin_ping_text(guild: discord.Guild) -> str:
    roles = [r.mention for r in guild.roles if r.permissions.administrator or r.permissions.manage_guild]
    return " ".join(roles[:5])


async def handle_extension_receipt(interaction: discord.Interaction, receipt_file: discord.File):
    channel = interaction.channel
    EXTEND_PENDING.pop(channel.id, None)
    save_extend_pending()
    clear_vouch_reminder(channel.id)

    wait = 0.0
    try:
        wait = await update_channel_status(channel, "ongoing-extend")
    except Exception as e:
        print(f"Failed to set ongoing-extend status: {e}")

    embed = discord.Embed(
        title="🧾 Extension Payment Receipt",
        description=f"Submitted by {interaction.user.mention}\nStatus: **Ongoing (Extend)**",
        color=discord.Color.green(),
        timestamp=datetime.datetime.now(PHT_OFFSET)
    )
    embed.set_image(url=f"attachment://{receipt_file.filename}")

    await channel.send(
        content=(
            f"||@here|| {admin_ping_text(channel.guild)} {support_mention(channel.guild)}\n"
            f"📢 {interaction.user.mention} has **extended**! Here's the receipt. "
            f"Please click the button below to extend the user's time.{cooldown_note(wait)}"
        ),
        embed=embed,
        file=receipt_file,
        view=ExtensionApprovalView()
    )
    try:
        await interaction.delete_original_response()
    except Exception:
        pass


class ExtensionApprovalView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @ui.button(label="Extend Reminder", emoji="⏩", style=discord.ButtonStyle.primary, custom_id="persistent_extension_approve_btn")
    async def approve_extension(self, interaction: discord.Interaction, button: ui.Button):
        if not _is_admin_member(interaction.user):
            await interaction.response.send_message("❌ Only admins can extend the user's time.", ephemeral=True)
            return
        await interaction.response.send_modal(ExtendReminderModal(True, interaction.message))


class OrderAnotherChoiceView(ui.View):
    def __init__(self):
        super().__init__(timeout=120)

    @ui.button(label="Extend", emoji="⏩", style=discord.ButtonStyle.success)
    async def extend_button(self, interaction: discord.Interaction, button: ui.Button):
        await interaction.response.edit_message(content="✅ Please complete the payment in the message below.", view=None)

        EXTEND_PENDING[interaction.channel.id] = interaction.user.id
        save_extend_pending()

        await interaction.channel.send(
            f"🔁 {interaction.user.mention} wants to **extend** their pilot. "
            f"Please pay below, then click **Upload Receipt**."
        )
        await resend_payment_prompt(interaction.channel)

    @ui.button(label="Order Another Account", emoji="🛒", style=discord.ButtonStyle.primary)
    async def order_button(self, interaction: discord.Interaction, button: ui.Button):
        if not PANEL_CONFIGS:
            await interaction.response.edit_message(content="❌ No active panel configurations found.", view=None)
            return

        await interaction.response.edit_message(content="✅ Choose your panel in the message below.", view=None)
        await interaction.channel.send(
            content=f"📋 {interaction.user.mention}, choose the **panel** for your new account:",
            view=OrderAnotherPanelView(list(PANEL_CONFIGS.keys()), interaction.user),
            delete_after=300
        )


# ---- Account status lookup ----
ACCOUNT_ICON_TO_STATE = {
    "🟢": "green", ":green_circle:": "green",
    "🔴": "red", ":red_circle:": "red",
    "⚪": "white", ":white_circle:": "white",
}
ACCOUNT_STATE_INFO = {
    "green": ("🟢", "Running", discord.Color.green()),
    "red": ("🔴", "Stopped / Error", discord.Color.red()),
    "white": ("⚪", "Rejoining / Starting", discord.Color.light_grey()),
}

def _collect_component_text(component, out: list, depth: int = 0):
    if component is None or depth > 8:
        return
    content = getattr(component, "content", None)
    if isinstance(content, str):
        out.append(content)
    for attr in ("children", "components"):
        for child in getattr(component, attr, None) or []:
            _collect_component_text(child, out, depth + 1)
    _collect_component_text(getattr(component, "accessory", None), out, depth + 1)

def status_message_text(msg: discord.Message) -> str:
    parts = [msg.content or ""]
    for e in msg.embeds:
        if e.title:
            parts.append(e.title)
        if e.description:
            parts.append(e.description)
        for f in e.fields:
            parts.append(f"{f.name}\n{f.value}")
    for comp in getattr(msg, "components", None) or []:
        _collect_component_text(comp, parts)
    return "\n".join(parts)

def parse_account_line(text: str, username: str):
    """Finds the exact account line (case-insensitive), e.g. '🟢 **Rip_Eros47** (clienv) — Online · 9 rejoins · 13m 37s · 1839 MB'."""
    pattern = re.compile(
        r"(?P<icon>🟢|🔴|⚪|:green_circle:|:red_circle:|:white_circle:)\uFE0F?\s*\*{0,2}"
        r"(?<!\w)(?P<uname>" + re.escape(username) + r")(?!\w)\*{0,2}\s*(?:\((?P<client>[^)]*)\))?(?P<rest>[^\n]*)",
        re.IGNORECASE
    )
    m = pattern.search(text)
    if not m:
        return None
    details = re.sub(r"^[\s—–-]+", "", m.group("rest") or "").strip()
    return {
        "username": m.group("uname"),
        "state": ACCOUNT_ICON_TO_STATE.get(m.group("icon")),
        "client": (m.group("client") or "").strip(),
        "details": details,
    }

async def fetch_account_status(username: str):
    """Newest status message that contains the exact account (case-insensitive). Returns a dict, or None."""
    channel = bot.get_channel(ACCOUNT_STATUS_CHANNEL_ID)
    if channel is None:
        channel = await bot.fetch_channel(ACCOUNT_STATUS_CHANNEL_ID)

    async for msg in channel.history(limit=100):
        text = status_message_text(msg)
        if username.lower() not in text.lower():
            continue
        parsed = parse_account_line(text, username)
        if parsed and parsed["state"]:
            parsed["timestamp"] = int((msg.edited_at or msg.created_at).timestamp())
            return parsed
    return None

async def send_account_status_reply(interaction: discord.Interaction, username: str):
    """Handler for Ongoing Ticket Panel -> Check Account Status (text status only)."""
    try:
        if await pilot_bridge.handle_ticket_account_status(interaction, username):
            return
    except Exception as _pb_err:
        print(f"[TICKET-STATUS] pilot_bridge check failed: {_pb_err}")

    try:
        result = await fetch_account_status(username)
    except (discord.Forbidden, discord.NotFound):
        await followup_autodelete(interaction, "❌ I can't read the account status channel. Please tell an admin.", delay=30)
        return

    if not result:
        await followup_autodelete(
            interaction,
            f"❌ I couldn't find **{username}** in the latest account status updates. "
            f"Check the spelling, or the account may not be running yet.",
            delay=30
        )
        return

    display_name = result.get("username") or username
    icon, label, color = ACCOUNT_STATE_INFO[result["state"]]
    embed = discord.Embed(title=f"{icon} {display_name}: {label}", color=color)
    if result["client"]:
        embed.add_field(name="Client", value=result["client"], inline=True)
    if result["details"]:
        embed.add_field(name="Details", value=result["details"][:1000], inline=False)
    embed.add_field(name="Last update", value=f"<t:{result['timestamp']}:R>", inline=False)

    await followup_autodelete(interaction, embed=embed, delay=30)


class AccountStatusModal(ui.Modal, title="Check Account Status"):
    roblox_name = ui.TextInput(
        label="Roblox Username",
        placeholder="Enter your exact Roblox username (caps not needed)...",
        required=True,
        max_length=50
    )

    async def on_submit(self, interaction: discord.Interaction):
        await safe_defer(interaction, ephemeral=False)
        username = self.roblox_name.value.strip().lstrip("@")
        await send_account_status_reply(interaction, username)


def is_cut_ticket(channel: discord.TextChannel) -> bool:
    pending = PENDING_STATUS.get(channel.id)
    if pending is not None:
        return pending == "cut"
    return channel.name.startswith("cut-")


async def perform_cut(channel: discord.TextChannel, user: discord.Member, panel_message: Optional[discord.Message]):
    reminder = get_channel_reminder(channel.id)
    CUT_TICKETS[channel.id] = {
        "prev": current_status_prefix(channel),
        "reminder": reminder["timestamp"] if reminder else None,
    }
    save_cut_tickets()

    reminder_task = ACTIVE_REMINDER_TASKS.pop(channel.id, None)
    if reminder_task and not reminder_task.done():
        reminder_task.cancel()
    remove_saved_reminder(channel.id)
    clear_ongoing_panel(channel.id)
    clear_vouch_reminder(channel.id)

    wait = 0.0
    try:
        wait = await update_channel_status(channel, "cut")
    except Exception as e:
        print(f"Failed to set cut status: {e}")

    if panel_message is not None:
        try:
            await panel_message.delete()
        except Exception:
            pass

    await channel.send(
        f"✂️ {user.mention} cut the pilot. {support_mention(channel.guild)}\n"
        f"Status set to **Cut**.{cooldown_note(wait)}",
        view=OpenPilotAgainView(),
        allowed_mentions=NO_PING_EXCEPT_SUPPORT
    )


class CutConfirmView(ui.View):
    def __init__(self, panel_message: Optional[discord.Message]):
        super().__init__(timeout=60)
        self.panel_message = panel_message

    @ui.button(label="Yes, cut pilot", emoji="✂️", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: ui.Button):
        if is_cut_ticket(interaction.channel):
            await interaction.response.edit_message(content="ℹ️ This pilot is already cut.", view=None)
            return
        await interaction.response.edit_message(content="✂️ Cutting the pilot...", view=None)
        await perform_cut(interaction.channel, interaction.user, self.panel_message)

    @ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: ui.Button):
        await interaction.response.edit_message(content="👍 Cancelled. The pilot was **not** cut.", view=None)


class OpenPilotAgainView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @ui.button(label="Open Pilot Again", emoji="🔓", style=discord.ButtonStyle.success, custom_id="persistent_open_pilot_again_btn")
    async def open_again(self, interaction: discord.Interaction, button: ui.Button):
        channel = interaction.channel
        user = interaction.user
        if not _is_admin_member(user):
            await interaction.response.send_message("❌ Only admins can open the pilot again.", ephemeral=True)
            return
        if not is_cut_ticket(channel):
            await interaction.response.send_message("ℹ️ This pilot is not cut.", ephemeral=True)
            return

        await safe_defer(interaction, ephemeral=False)

        info = CUT_TICKETS.pop(channel.id, {})
        save_cut_tickets()
        clear_vouch_reminder(channel.id)
        previous = info.get("prev") or "ongoing"
        if previous in ("cut", "done", "closed"):
            previous = "ongoing"

        wait = 0.0
        try:
            wait = await update_channel_status(channel, previous)
        except Exception as e:
            print(f"Failed to open pilot again: {e}")

        now_ts = int(datetime.datetime.now(PHT_OFFSET).timestamp())
        saved_ts = info.get("reminder")
        if saved_ts and saved_ts > now_ts:
            set_saved_reminder(channel.id, saved_ts)
            schedule_reminder_task(channel, saved_ts, saved_ts - now_ts)

        if previous in ("ongoing", "ongoing-extend"):
            schedule_ongoing_panel(channel)

        try:
            await interaction.message.delete()
        except Exception:
            pass

        label = previous.replace("-", " ").title()
        await safe_followup(
            interaction,
            f"🔓 **Pilot opened again** by {user.mention}. Status: **{label}**.{cooldown_note(wait)}",
            ephemeral=False
        )


class OngoingTicketPanelView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @ui.button(label="Check Account Status", emoji="📊", style=discord.ButtonStyle.secondary, custom_id="persistent_ongoing_account_status")
    async def account_status(self, interaction: discord.Interaction, button: ui.Button):
        owner = await get_ticket_owner(interaction.channel)
        if owner and interaction.user.id != owner.id:
            await interaction.response.send_message("❌ Only the ticket owner can use this button.", ephemeral=True)
            return
        await interaction.response.send_modal(AccountStatusModal())

    @ui.button(label="Order Another", emoji="🛒", style=discord.ButtonStyle.success, custom_id="persistent_ongoing_order_another")
    async def order_another(self, interaction: discord.Interaction, button: ui.Button):
        owner = await get_ticket_owner(interaction.channel)
        if owner and interaction.user.id != owner.id:
            await interaction.response.send_message("❌ Only the ticket owner can use this button.", ephemeral=True)
            return
        await interaction.response.send_message("What would you like to do?", view=OrderAnotherChoiceView(), ephemeral=True)

    @ui.button(label="Cut Pilot", emoji="✂️", style=discord.ButtonStyle.danger, custom_id="persistent_ongoing_cut_pilot")
    async def cut_pilot(self, interaction: discord.Interaction, button: ui.Button):
        channel = interaction.channel
        user = interaction.user
        is_admin = user.guild_permissions.manage_guild or user.guild_permissions.administrator
        owner = await get_ticket_owner(channel)
        if not (is_admin or (owner and owner.id == user.id)):
            await interaction.response.send_message("❌ Only the ticket owner can cut the pilot.", ephemeral=True)
            return

        if is_cut_ticket(channel):
            await interaction.response.send_message("ℹ️ This pilot is already cut.", ephemeral=True)
            return

        await interaction.response.send_message(
            "⚠️ **Are you sure you want to cut the pilot?**\nThis stops the pilot and notifies the team.",
            view=CutConfirmView(interaction.message),
            ephemeral=True
        )


# ==========================================
# Extend Reminder Dropdown & Notification View (Persistent)
# ==========================================
EXTEND_PART_PATTERN = re.compile(
    r"(\d+)\s*(months?|mos?|minutes?|mins?|hours?|hrs?|days?|weeks?|wks?|m|h|d|w)(?![a-z])"
)
EXTEND_MAX_YEARS = 10
EXTEND_FORMAT_HELP = (
    "❌ I couldn't understand that duration.\n"
    "Type how much time to add, for example: `30 minutes`, `2 hours`, `3 days`, "
    "`1 week`, `1 month`, or combine them: `1 week 2 days`, `1 day and 6 hours`."
)

def parse_extend_duration(text: str, base: datetime.datetime, snap: bool = True):
    cleaned = re.sub(r"\band\b|[,&+]", " ", text.lower())
    parts = list(EXTEND_PART_PATTERN.finditer(cleaned))
    if not parts:
        return None
    leftover = EXTEND_PART_PATTERN.sub(" ", cleaned)
    if leftover.strip():
        return None

    months = 0
    delta = datetime.timedelta()
    has_clock_unit = False
    for part in parts:
        amount = int(part.group(1))
        unit = part.group(2)
        if amount <= 0 or amount > 999:
            return None
        if unit.startswith("mo"):
            months += amount
        elif unit.startswith("mi") or unit == "m":
            delta += datetime.timedelta(minutes=amount)
            has_clock_unit = True
        elif unit.startswith("h"):
            delta += datetime.timedelta(hours=amount)
            has_clock_unit = True
        elif unit.startswith("d"):
            delta += datetime.timedelta(days=amount)
        else:
            delta += datetime.timedelta(weeks=amount)

    try:
        target = add_months(base, months) + delta
    except (OverflowError, ValueError):
        return None
    if snap and not has_clock_unit:
        target = target.replace(hour=0, minute=0, second=0, microsecond=0)
    if target > base + datetime.timedelta(days=365 * EXTEND_MAX_YEARS):
        return None
    return target


async def apply_reminder_extension(interaction: discord.Interaction, text: str, add_to_existing: bool,
                                   source_message: Optional[discord.Message] = None):
    now_pht = datetime.datetime.now(PHT_OFFSET)
    now_ts = int(now_pht.timestamp())

    existing = get_channel_reminder(interaction.channel.id)
    if add_to_existing and existing and existing["timestamp"] > now_ts:
        base = datetime.datetime.fromtimestamp(existing["timestamp"], PHT_OFFSET)
    else:
        base = now_pht

    target = parse_extend_duration(text, base)
    if target is None or int(target.timestamp()) <= now_ts:
        await interaction.response.send_message(EXTEND_FORMAT_HELP, ephemeral=True)
        return

    new_timestamp = int(target.timestamp())
    await interaction.response.send_message(
        f"⏩ **Reminder Extended!** New schedule: <t:{new_timestamp}:F> (<t:{new_timestamp}:R>)"
    )

    if source_message is not None:
        try:
            done_view = ExtendReminderView(add_to_existing=add_to_existing)
            for item in done_view.children:
                item.disabled = True
            await source_message.edit(view=done_view)
        except Exception:
            pass

    set_saved_reminder(interaction.channel.id, new_timestamp)
    schedule_reminder_task(interaction.channel, new_timestamp, max(0, new_timestamp - now_ts))

    if current_status_prefix(interaction.channel) in ("done", "ongoing-extend"):
        try:
            await update_channel_status(interaction.channel, "ongoing")
            schedule_ongoing_panel(interaction.channel)
        except Exception as e:
            print(f"Failed to set ongoing status after extending: {e}")


class ExtendReminderModal(ui.Modal, title="Extend Reminder"):
    duration = ui.TextInput(
        label="How much time to add?",
        placeholder="e.g. 30 minutes, 2 hours, 3 days, 1 week, 1 month",
        style=discord.TextStyle.short,
        required=True,
        max_length=60,
    )

    def __init__(self, add_to_existing: bool = False, source_message: Optional[discord.Message] = None):
        super().__init__()
        self.add_to_existing = add_to_existing
        self.source_message = source_message

    async def on_submit(self, interaction: discord.Interaction):
        await apply_reminder_extension(interaction, self.duration.value, self.add_to_existing, self.source_message)

    async def on_error(self, interaction: discord.Interaction, error: Exception):
        print(f"⚠️ ExtendReminderModal error: {error}")
        try:
            if interaction.response.is_done():
                await interaction.followup.send("❌ Something went wrong extending the reminder.", ephemeral=True)
            else:
                await interaction.response.send_message("❌ Something went wrong extending the reminder.", ephemeral=True)
        except Exception:
            pass


class ExtendReminderView(ui.View):
    def __init__(self, add_to_existing: bool = False):
        super().__init__(timeout=None)
        self.add_to_existing = add_to_existing

    @ui.button(label="⏩ Extend Reminder", style=discord.ButtonStyle.primary, custom_id="persistent_extend_reminder_btn")
    async def extend_button(self, interaction: discord.Interaction, button: ui.Button):
        await interaction.response.send_modal(ExtendReminderModal(self.add_to_existing, interaction.message))


class LegacyExtendReminderSelect(ui.Select):
    def __init__(self):
        options = [discord.SelectOption(label="⏱️ Extend...", value="custom")]
        super().__init__(placeholder="⏱️ Extend this reminder...", min_values=1, max_values=1,
                         options=options, custom_id="persistent_extend_reminder_select")

    async def callback(self, interaction: discord.Interaction):
        await interaction.response.send_modal(ExtendReminderModal(False, interaction.message))


class LegacyExtendReminderView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)
        self.add_item(LegacyExtendReminderSelect())


class ExistingReminderActionView(ui.View):
    def __init__(self):
        super().__init__(timeout=60)

    @ui.button(label="⏩ Extend Active Reminder", style=discord.ButtonStyle.primary)
    async def extend_btn(self, interaction: discord.Interaction, button: ui.Button):
        await interaction.response.send_modal(ExtendReminderModal(add_to_existing=True))

    @ui.button(label="🔄 Overwrite / Set New", style=discord.ButtonStyle.secondary)
    async def overwrite_btn(self, interaction: discord.Interaction, button: ui.Button):
        await interaction.response.send_modal(ReminderModal())


# ==========================================
# Reminder Modal & Background Task
# ==========================================
DURATION_PATTERN = re.compile(r"^\s*(\d+)\s*(days?|d|weeks?|w|months?|mos?)\s*$", re.IGNORECASE)

def add_months(dt: datetime.datetime, months: int) -> datetime.datetime:
    month_index = dt.month - 1 + months
    year = dt.year + month_index // 12
    month = month_index % 12 + 1
    day = min(dt.day, calendar.monthrange(year, month)[1])
    return dt.replace(year=year, month=month, day=day)

def parse_duration_to_midnight(text: str, now: datetime.datetime):
    match = DURATION_PATTERN.match(text)
    if not match:
        return None
    amount = int(match.group(1))
    unit = match.group(2).lower()
    if amount <= 0 or amount > 999:
        return None

    if unit.startswith("d"):
        target = now + datetime.timedelta(days=amount)
    elif unit.startswith("w"):
        target = now + datetime.timedelta(weeks=amount)
    else:
        target = add_months(now, amount)

    return target.replace(hour=0, minute=0, second=0, microsecond=0)

class ReminderModal(ui.Modal, title="Set Reminder"):
    duration_input = ui.TextInput(
        label="How long from now?",
        placeholder="e.g. 10 days, 1 day, 2 weeks, 1 month",
        required=True,
        max_length=20
    )

    async def on_submit(self, interaction: discord.Interaction):
        now_pht = datetime.datetime.now(PHT_OFFSET)
        pht_dt = parse_duration_to_midnight(self.duration_input.value, now_pht)

        if pht_dt is None:
            await interaction.response.send_message(
                "❌ I couldn't understand that. Use a number plus days / weeks / months, like `10 days`, `1 week` or `1 month`.",
                ephemeral=True
            )
            return

        unix_timestamp = int(pht_dt.timestamp())
        hammer_str = f"<t:{unix_timestamp}:F> (<t:{unix_timestamp}:R>)"

        await interaction.response.send_message(
            f"⏰ **Reminder Set Successfully (PHT)!**\nScheduled for 12:00 AM: {hammer_str}",
            ephemeral=False
        )

        channel = interaction.channel
        set_saved_reminder(channel.id, unix_timestamp)

        delay = (pht_dt - now_pht).total_seconds()
        schedule_reminder_task(channel, unix_timestamp, delay)


async def trigger_reminder_task(channel: discord.TextChannel, timestamp: int, delay: float):
    try:
        if delay > 0:
            await asyncio.sleep(delay)

        remove_saved_reminder(channel.id, timestamp)
        ACTIVE_REMINDER_TASKS.pop(channel.id, None)

        admin_mentions = [
            role.mention for role in channel.guild.roles
            if role.permissions.administrator or role.permissions.manage_guild
        ]
        admin_ping_str = " ".join(admin_mentions[:5]) if admin_mentions else "Admins"

        wait = 0.0
        try:
            wait = await update_channel_status(channel, "done")
        except Exception as e:
            print(f"Failed to set done status after reminder: {e}")

        view = ExtendReminderView(add_to_existing=False)
        await channel.send(
            f"||@here|| {admin_ping_str}\n⏰ **REMINDER ALERT!** The scheduled time has arrived: <t:{timestamp}:F> (<t:{timestamp}:R>)\n"
            f"✅ Status set to **Done**."
            f"{cooldown_note(wait)}",
            view=view
        )
    except asyncio.CancelledError:
        pass
    except Exception as e:
        print(f"Failed to send scheduled reminder: {e}")


# ==========================================
# Overwrite View
# ==========================================
class OverwriteSelect(ui.Select):
    def __init__(self):
        options = [
            discord.SelectOption(label="⏳ In Queue", value="in-queue", description="Mark status as In Queue and load panel"),
            discord.SelectOption(label="🔄 Ongoing", value="ongoing", description="Mark status as Ongoing and load panel")
        ]
        super().__init__(placeholder="Select status to overwrite ticket...", min_values=1, max_values=1, options=options, custom_id="persistent_overwrite_select")

    async def callback(self, interaction: discord.Interaction):
        status = self.values[0]
        await safe_defer(interaction, ephemeral=True)

        clear_vouch_reminder(interaction.channel.id)
        wait = await update_channel_status(interaction.channel, status)

        status_text = "**In Queue** ⏳" if status == "in-queue" else "**Ongoing** 🔄"
        status_text += cooldown_note(wait)

        embed = discord.Embed(
            title="⚙️ Ticket Panel Overridden",
            description=f"Status set to: {status_text}\nUse the controls below to manage this ticket or generate webhooks.",
            color=discord.Color.green() if status == "ongoing" else discord.Color.gold(),
            timestamp=datetime.datetime.now(PHT_OFFSET)
        )

        await interaction.channel.send(embed=embed, view=TicketManagementView())
        await safe_followup(interaction, f"✅ Ticket status successfully set to `{status}` and panel injected!")


class OverwriteView(ui.View):
    def __init__(self):
        super().__init__(timeout=None)
        self.add_item(OverwriteSelect())


# ==========================================
# Slash Commands (100% Centralized in Bot — Zero App Command Duplicates)

# ==========================================
@bot.tree.command(name="help", description="Show all available slash commands")
async def help_command(interaction: discord.Interaction):
    is_admin = _is_admin_member(interaction.user)
    lines = [
        "**📖 Ticket & Reminder Commands**",
        "• `/reminder` — Set a scheduled reminder on this ticket",
        "• `/checkreminder` — Check, extend, or overwrite the active reminder",
        "• `/extendreminder` — Add extra time to the active reminder",
        "• `/help` — Show this command list",
    ]
    if is_admin:
        lines.extend([
            "",
            "**🛠️ Admin Panel, Queue & Ticket Commands**",
            "• `/ticket` / `/jsonuse` — Create or deploy a game ticket panel",
            "• `/slots` / `/openslot` / `/slotupdate` — Manage panel & global slot availability",
            "• `/queue` — View the real queue order and pending renames",
            "• `/webcreate` / `/inqueue` / `/ongoing` / `/donepilot` — Manage ticket pilot lifecycle",
            "• `/extendall` / `/scannoreminders` / `/reproduct` / `/orderanother` / `/overwrite` / `/redopayment`",
        ])
    await interaction.response.send_message("\n".join(lines), ephemeral=True)


@bot.tree.command(name="reproduct", description="Let the ticket owner pick a new panel, product and days for this ticket (Admin Only)")
async def reproduct_command(interaction: discord.Interaction):
    if not (interaction.user.guild_permissions.manage_guild or interaction.user.guild_permissions.administrator):
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    if not PANEL_CONFIGS:
        await interaction.response.send_message("❌ No active panel configurations found. Create a ticket panel first using `/ticket`.", ephemeral=True)
        return

    await safe_defer(interaction, ephemeral=False)
    owner = await guess_ticket_owner(interaction.channel)
    owner_mention = owner.mention if owner else "@here"
    await followup_autodelete(
        interaction,
        f"📋 {owner_mention}, choose the **panel** for your ticket:",
        delay=300,
        view=ReproductPanelView(list(PANEL_CONFIGS.keys()), owner)
    )


@bot.tree.command(name="orderanother", description="Let the ticket owner pick a panel, product and days for another account (Admin Only)")
async def orderanother_command(interaction: discord.Interaction):
    if not (interaction.user.guild_permissions.manage_guild or interaction.user.guild_permissions.administrator):
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    if not PANEL_CONFIGS:
        await interaction.response.send_message("❌ No active panel configurations found.", ephemeral=True)
        return

    await safe_defer(interaction, ephemeral=False)
    owner = await get_ticket_owner(interaction.channel)
    owner_mention = owner.mention if owner else "@here"
    await followup_autodelete(
        interaction,
        f"📋 {owner_mention}, choose the **panel** for your new account:",
        delay=300,
        view=OrderAnotherPanelView(list(PANEL_CONFIGS.keys()), owner)
    )


@bot.tree.command(name="overwrite", description="Overwrite external ticket status and inject management panel")
async def overwrite_command(interaction: discord.Interaction):
    if not (interaction.user.guild_permissions.manage_guild or interaction.user.guild_permissions.administrator):
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    view = OverwriteView()
    await interaction.response.send_message("Select the ticket status to apply and send the control panel:", view=view, ephemeral=True)


class TicketSetupModal(ui.Modal, title="Create Ticket Panel"):
    game_input = ui.TextInput(
        label="What Game?",
        placeholder="e.g. Blox Fruits, Anime Fighters...",
        required=True,
        max_length=50
    )
    pilots_input = ui.TextInput(
        label="Products & Prices (Item = Price)",
        placeholder="10 Days Summer Event = 170, VIP = 250",
        style=discord.TextStyle.paragraph,
        required=True
    )
    message_input = ui.TextInput(
        label="Message Instructions",
        placeholder="Enter details instructions for the ticket...",
        style=discord.TextStyle.paragraph,
        required=True
    )
    slots_input = ui.TextInput(
        label="Slots (leave empty = unlimited)",
        placeholder="e.g. 4  (only 4 tickets can be made)",
        required=False,
        max_length=4
    )

    async def on_submit(self, interaction: discord.Interaction):
        game = self.game_input.value
        pilots_raw = self.pilots_input.value
        msg = self.message_input.value

        valid_slots, slot_limit = parse_slot_limit(self.slots_input.value)
        if not valid_slots:
            await interaction.response.send_message(
                "❌ Slots must be a whole number above 0 (like `4`), or leave it empty for unlimited.",
                ephemeral=True
            )
            return

        pilot_options = normalize_pilot_options(pilots_raw)
        formatted_options = "\n".join(pilot_options)

        await interaction.response.send_message("✅ Ticket panel has been successfully generated and saved to JSON!", ephemeral=True)

        embed = discord.Embed(
            description=f"# {game}\n\n{msg}\n\n**Options:**\n```text\n{formatted_options}\n```",
            color=discord.Color.gold()
        )
        if slot_limit is not None:
            embed.set_footer(text=f"Slots left: {slot_limit}/{slot_limit}")

        view = CreateTicketTriggerView(game, msg, pilot_options)
        sent_msg = await interaction.channel.send(embed=embed, view=view)

        PANEL_CONFIGS[game] = {
            "options": pilot_options, "message": msg, "message_id": sent_msg.id,
            "channel_id": interaction.channel.id, "slots": slot_limit, "used": 0,
        }
        save_json_file(PANELS_FILE, PANEL_CONFIGS)

        if PANEL_BACKUP_CHANNEL_ID:
            backup_chan = interaction.guild.get_channel(PANEL_BACKUP_CHANNEL_ID)
            if backup_chan and isinstance(backup_chan, discord.TextChannel):
                json_data = {
                    "game": game,
                    "message": msg,
                    "options": pilot_options,
                    "slots": slot_limit
                }
                json_str = json.dumps(json_data, indent=4)
                await backup_chan.send(f"📦 **Panel Backup Configuration for `{game}`:**\n```json\n{json_str}\n```")


@bot.tree.command(name="jsonuse", description="Deploy a ticket panel using a pasted JSON configuration string (Admin Only)")
@app_commands.describe(json_code="Paste your panel JSON configuration code here")
async def jsonuse_command(interaction: discord.Interaction, json_code: str):
    if not (interaction.user.guild_permissions.manage_guild or interaction.user.guild_permissions.administrator):
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    try:
        cleaned_code = json_code.strip()
        if cleaned_code.startswith("```json"):
            cleaned_code = cleaned_code[7:]
        elif cleaned_code.startswith("```"):
            cleaned_code = cleaned_code[3:]
        if cleaned_code.endswith("```"):
            cleaned_code = cleaned_code[:-3]

        data = json.loads(cleaned_code.strip())
        game = data.get("game")
        msg = data.get("message")
        pilot_options = normalize_pilot_options(data.get("options", []))

        if not game or not msg or not pilot_options:
            await interaction.response.send_message("❌ Invalid JSON format. Missing 'game', 'message', or 'options'.", ephemeral=True)
            return

        formatted_options = "\n".join(pilot_options)
        raw_slots = data.get("slots")
        slot_limit = int(raw_slots) if str(raw_slots).isdigit() and int(raw_slots) > 0 else None

        embed = discord.Embed(
            description=f"# {game}\n\n{msg}\n\n**Options:**\n```text\n{formatted_options}\n```",
            color=discord.Color.gold()
        )
        if slot_limit is not None:
            embed.set_footer(text=f"Slots left: {slot_limit}/{slot_limit}")

        view = CreateTicketTriggerView(game, msg, pilot_options)
        sent_msg = await interaction.channel.send(embed=embed, view=view)

        PANEL_CONFIGS[game] = {
            "options": pilot_options, "message": msg, "message_id": sent_msg.id,
            "channel_id": interaction.channel.id, "slots": slot_limit, "used": 0,
        }
        save_json_file(PANELS_FILE, PANEL_CONFIGS)

        await interaction.response.send_message(f"✅ Panel for **{game}** successfully deployed via `/jsonuse`!", ephemeral=True)

    except json.JSONDecodeError:
        await interaction.response.send_message("❌ Failed to parse JSON code. Please check your syntax and quotation marks.", ephemeral=True)
    except Exception as e:
        await interaction.response.send_message(f"❌ An error occurred: {e}", ephemeral=True)


@bot.tree.command(name="ticket", description="Create a custom game ticket panel")
async def ticket_command(interaction: discord.Interaction):
    if not (interaction.user.guild_permissions.manage_guild or interaction.user.guild_permissions.administrator):
        await interaction.response.send_message("❌ You do not have permission to use this command.", ephemeral=True)
        return

    await interaction.response.send_modal(TicketSetupModal())


@bot.tree.command(name="reminder", description="Set a new custom reminder on this ticket")
async def reminder_command(interaction: discord.Interaction):
    await interaction.response.send_modal(ReminderModal())


@bot.tree.command(name="checkreminder", description="Check if there is an active reminder on this ticket")
async def checkreminder_command(interaction: discord.Interaction):
    existing = get_channel_reminder(interaction.channel.id)
    now_ts = int(datetime.datetime.now(PHT_OFFSET).timestamp())

    if existing and existing["timestamp"] > now_ts:
        ts = existing["timestamp"]
        view = ExistingReminderActionView()
        await interaction.response.send_message(
            f"⏰ **Active Reminder Found!**\n"
            f"Scheduled for: <t:{ts}:F> (<t:{ts}:R>)\n\n"
            f"You can extend it or overwrite it with a new schedule below:",
            view=view,
            ephemeral=True
        )
    else:
        await interaction.response.send_message(
            "📭 There is currently **no active reminder** set on this ticket. Use `/reminder` to create one.",
            ephemeral=True
        )


@bot.tree.command(name="extendreminder", description="Extend the active reminder on this ticket even before it finishes")
async def extendreminder_command(interaction: discord.Interaction):
    existing = get_channel_reminder(interaction.channel.id)
    now_ts = int(datetime.datetime.now(PHT_OFFSET).timestamp())

    if not existing or existing["timestamp"] <= now_ts:
        await interaction.response.send_message(
            "❌ There is no active pending reminder in this channel. Use `/reminder` to set one first.",
            ephemeral=True
        )
        return

    ts = existing["timestamp"]
    view = ExtendReminderView(add_to_existing=True)
    await interaction.response.send_message(
        f"⏳ **Current Active Reminder:** <t:{ts}:F> (<t:{ts}:R>)\n"
        f"Click the button below, then type how much time to add (e.g. `3 days`, `2 hours`, `1 week`):",
        view=view,
        ephemeral=True
    )


async def panel_autocomplete(interaction: discord.Interaction, current: str):
    current = (current or "").lower()
    return [
        app_commands.Choice(name=title[:100], value=title)
        for title in PANEL_CONFIGS
        if current in title.lower()
    ][:25]


@bot.tree.command(name="slots", description="Show the slot usage of every panel and which tickets used them (Admin Only)")
async def slots_command(interaction: discord.Interaction):
    if not (interaction.user.guild_permissions.manage_guild or interaction.user.guild_permissions.administrator):
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    lines = []
    for title, cfg in PANEL_CONFIGS.items():
        if not isinstance(cfg, dict):
            continue
        if cfg.get("slots") is None:
            lines.append(f"**{title}** - unlimited slots")
            continue
        used, limit = int(cfg.get("used", 0)), int(cfg["slots"])
        lines.append(f"**{title}** - {used}/{limit} used")
        for channel_id in cfg.get("tickets", []):
            exists = interaction.guild.get_channel(channel_id)
            lines.append(f"  • {exists.mention if exists else f'`{channel_id}` (deleted)'}")
        if used > len(cfg.get("tickets", [])):
            lines.append(f"  • +{used - len(cfg.get('tickets', []))} used before tickets were tracked")

    await interaction.response.send_message("\n".join(lines) or "No panels found.", ephemeral=True)


@bot.tree.command(name="openslot", description="Open ticket slots on a panel again (Admin Only)")
@app_commands.describe(
    panel="Which panel to open slots for",
    slots="How many tickets can be made. Leave empty = unlimited"
)
@app_commands.autocomplete(panel=panel_autocomplete)
async def openslot_command(interaction: discord.Interaction, panel: Optional[str] = None,
                           slots: Optional[app_commands.Range[int, 1, 999]] = None):
    if not (interaction.user.guild_permissions.manage_guild or interaction.user.guild_permissions.administrator):
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    if panel is None and len(PANEL_CONFIGS) == 1:
        panel = next(iter(PANEL_CONFIGS))
    cfg = PANEL_CONFIGS.get(panel) if panel else None
    if not isinstance(cfg, dict):
        await interaction.response.send_message("❌ Pick a panel from the list (type to search).", ephemeral=True)
        return

    await safe_defer(interaction, ephemeral=True)

    async with PANEL_SLOT_LOCK:
        cfg["slots"] = slots
        cfg["used"] = 0
        cfg["tickets"] = []
        save_json_file(PANELS_FILE, PANEL_CONFIGS)

    result = await refresh_panel_message(panel)
    amount_text = f"**{slots}** slot(s)" if slots is not None else "**unlimited** slots"
    lines = [f"✅ **{panel}** now has {amount_text}. Counting starts again from 0."]
    if result == "ok":
        lines.append("🟢 The panel button is open again.")
    elif result == "missing":
        lines.append("⚠️ I can't find the panel message. The slots are saved, but the button was not updated. "
                     "If the panel was deleted, create it again with `/ticket`.")
    else:
        lines.append("⚠️ I couldn't edit the panel message (check the bot's permissions in that channel).")
    await safe_followup(interaction, "\n".join(lines))


def is_ongoing_ticket(channel: discord.TextChannel) -> bool:
    pending = PENDING_STATUS.get(channel.id)
    if pending is not None:
        return pending in ("ongoing", "ongoing-extend")
    return channel.name.startswith("ongoing-")


@bot.tree.command(name="extendall", description="Extend the reminder of ALL ongoing pilots at once (Admin Only)")
@app_commands.describe(duration="Time to add, e.g. 6 hours, 1 day, 1 Day 1 Hour, 1h, 1d")
async def extendall_command(interaction: discord.Interaction, duration: str):
    if not (interaction.user.guild_permissions.manage_guild or interaction.user.guild_permissions.administrator):
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    now_pht = datetime.datetime.now(PHT_OFFSET)
    now_ts = int(now_pht.timestamp())
    if parse_extend_duration(duration, now_pht, snap=False) is None:
        await interaction.response.send_message(EXTEND_FORMAT_HELP, ephemeral=True)
        return

    await safe_defer(interaction, ephemeral=True)

    extended = no_reminder = 0
    for channel in interaction.guild.text_channels:
        if not is_ongoing_ticket(channel):
            continue
        existing = get_channel_reminder(channel.id)
        if not existing or existing["timestamp"] <= now_ts:
            no_reminder += 1
            continue

        base = datetime.datetime.fromtimestamp(existing["timestamp"], PHT_OFFSET)
        target = parse_extend_duration(duration, base, snap=False)
        if target is None:
            no_reminder += 1
            continue

        new_ts = int(target.timestamp())
        set_saved_reminder(channel.id, new_ts)
        schedule_reminder_task(channel, new_ts, max(0, new_ts - now_ts))
        extended += 1
        try:
            await channel.send(f"⏩ **Reminder Extended!** New schedule: <t:{new_ts}:F> (<t:{new_ts}:R>)")
        except Exception as e:
            print(f"[extendall] could not notify {channel.name!r}: {e}")
        await asyncio.sleep(0.4)

    lines = [f"⏩ Extended **{extended}** ongoing ticket(s) by `{duration.strip()}`."]
    if no_reminder:
        lines.append(f"⏭️ Skipped **{no_reminder}** ongoing ticket(s) with no active reminder (use `/reminder` there first).")
    await safe_followup(interaction, "\n".join(lines))


@bot.tree.command(name="scannoreminders", description="List all ongoing tickets that do not have an active reminder (Admin Only)")
async def scannoreminders_command(interaction: discord.Interaction):
    if not _is_admin_member(interaction.user):
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    now_ts = int(datetime.datetime.now(PHT_OFFSET).timestamp())
    missing = []
    with_reminder = 0

    for channel in sorted(interaction.guild.text_channels, key=lambda c: c.name.lower()):
        if not is_ongoing_ticket(channel):
            continue
        existing = get_channel_reminder(channel.id)
        if not existing or existing["timestamp"] <= now_ts:
            tag = " *(expired)*" if existing else ""
            missing.append(f"• {channel.mention}{tag}")
        else:
            with_reminder += 1

    if not missing:
        await interaction.response.send_message(
            f"✅ All **{with_reminder}** ongoing ticket(s) currently have an active reminder!",
            ephemeral=True
        )
        return

    header = (
        f"Found **{len(missing)}** ongoing ticket(s) with no active reminder "
        f"(**{with_reminder}** other ongoing ticket(s) have active reminders):\n\n"
    )
    body_lines = []
    char_count = len(header)
    shown = 0
    for line in missing:
        if char_count + len(line) + 1 > 3900:
            break
        body_lines.append(line)
        char_count += len(line) + 1
        shown += 1

    if shown < len(missing):
        body_lines.append(f"\n*...and {len(missing) - shown} more.*")

    embed = discord.Embed(
        title="🔍 Ongoing Tickets Without Reminders",
        description=header + "\n".join(body_lines),
        color=discord.Color.orange(),
        timestamp=datetime.datetime.now(PHT_OFFSET),
    )
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="webcreate", description="Create a result pilot channel and webhook inside the target category")
async def webcreate_command(interaction: discord.Interaction):
    if not interaction.user.guild_permissions.manage_guild and not interaction.user.guild_permissions.administrator:
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    await safe_defer(interaction, ephemeral=False)
    try:
        await execute_webcreate(interaction)
        await safe_followup(interaction, "✅ Webhook channel created successfully!")
    except Exception as e:
        await safe_followup(interaction, f"❌ Failed to create webhook channel: {e}")


@bot.tree.command(name="donepilot", description="Mark the pilot as done and prompt user vouch")
async def donepilot_command(interaction: discord.Interaction):
    if not interaction.user.guild_permissions.manage_guild and not interaction.user.guild_permissions.administrator:
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    ticket_owner = await guess_ticket_owner(interaction.channel)
    owner_mention = ticket_owner.mention if ticket_owner else "@here"
    view = VouchTriggerView(ticket_owner)

    embed = discord.Embed(
        title="✅ Pilot Completed!",
        description=(
            f"Hey {owner_mention}, your service is done!\n\n"
            "Click **⭐ Vouch Seller** below to leave your rating and proof.\n"
            "It only takes a few seconds and helps us a lot. 💖"
        ),
        color=discord.Color.gold(),
        timestamp=datetime.datetime.now(PHT_OFFSET)
    )

    await interaction.response.send_message(content=owner_mention, embed=embed, view=view)
    if ticket_owner and not ticket_owner.bot:
        schedule_vouch_reminder(interaction.channel, ticket_owner)
        dm_embed, dm_view = build_dm_vouch_payload(
            interaction.channel,
            ticket_owner,
            is_cut=is_cut_ticket(interaction.channel),
            is_reminder=False,
        )
        try:
            await ticket_owner.send(embed=dm_embed, view=dm_view)
        except (discord.Forbidden, discord.HTTPException) as e:
            print(f"[vouch dm] Could not send initial DM vouch panel to {ticket_owner.id}: {e}")


@bot.tree.command(name="inqueue", description="Mark ticket status as In Queue with auto-updating sequential number")
async def inqueue_command(interaction: discord.Interaction):
    if not interaction.user.guild_permissions.manage_guild and not interaction.user.guild_permissions.administrator:
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    await safe_defer(interaction, ephemeral=True)
    clear_vouch_reminder(interaction.channel.id)
    wait = await update_channel_status(interaction.channel, "in-queue")

    await safe_followup(interaction, "⏳ **Status Update:** Ticket marked as **In Queue** and queue numbers updated!" + cooldown_note(wait))
    await interaction.channel.send("⏳ **Status Update:** This ticket is currently **In Queue** waiting for a pilot assignment.")


@bot.tree.command(name="ongoing", description="Mark ticket status as Ongoing and re-index remaining queue channels")
async def ongoing_command(interaction: discord.Interaction):
    if not interaction.user.guild_permissions.manage_guild and not interaction.user.guild_permissions.administrator:
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    await safe_defer(interaction, ephemeral=True)
    clear_vouch_reminder(interaction.channel.id)
    wait = await update_channel_status(interaction.channel, "ongoing")

    await safe_followup(interaction, "🔄 **Status Update:** Ticket marked as **Ongoing** and remaining queue channels re-numbered!" + cooldown_note(wait))
    await interaction.channel.send("🔄 **Status Update:** The service for this ticket is now **Ongoing**!")


@bot.tree.command(name="redopayment", description="Resend the initial payment method selection prompt")
async def redopayment_command(interaction: discord.Interaction):
    if not interaction.user.guild_permissions.manage_guild and not interaction.user.guild_permissions.administrator:
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    await safe_defer(interaction, ephemeral=True)
    await resend_payment_prompt(interaction.channel)
    await safe_followup(interaction, "✅ The old payment message was removed and a new payment prompt was sent.")


@bot.tree.command(name="queue", description="Show the real queue order and any pending channel renames (Admin Only)")
async def queue_command(interaction: discord.Interaction):
    if not interaction.user.guild_permissions.manage_guild and not interaction.user.guild_permissions.administrator:
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    lines, pending = build_queue_report(interaction.guild)
    await rearrange_queue_channels(interaction.guild)
    if not lines:
        await interaction.response.send_message("📭 The queue is empty.", ephemeral=True)
        return

    embed = discord.Embed(
        title="📋 Queue Order",
        description="\n".join(lines),
        color=discord.Color.gold(),
        timestamp=datetime.datetime.now(PHT_OFFSET)
    )
    if pending:
        embed.set_footer(text=f"{pending} channel name(s) are still waiting to be renamed (Discord limits renames to ~2 per 10 min per channel).")
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="slotupdate", description="Set slots AVAILABLE (true) or NOT AVAILABLE (false) (Admin Only)")
@app_commands.describe(available="true = SLOT : AVAILABLE, false = SLOT : NOT AVAILABLE")
async def slotupdate_command(interaction: discord.Interaction, available: bool):
    if not interaction.user.guild_permissions.manage_guild and not interaction.user.guild_permissions.administrator:
        await interaction.response.send_message("❌ Only admins can use this command.", ephemeral=True)
        return

    await safe_defer(interaction, ephemeral=True)

    was_available = slots_available()
    set_slots_available(available)
    state_text = "AVAILABLE" if available else "NOT AVAILABLE"
    lines = [f"✅ Slots set to **{state_text}**."]

    result = await refresh_slot_embed(force=True)
    if result == "ok":
        lines.append(f"📊 Status embed updated in <#{SLOT_STATUS_CHANNEL_ID}>.")
    elif result == "missing":
        lines.append(f"⚠️ I can't find the status channel `{SLOT_STATUS_CHANNEL_ID}`. Check the ID and that the bot can see it.")
    else:
        lines.append(f"⚠️ I couldn't post in <#{SLOT_STATUS_CHANNEL_ID}>. Check that the bot has **Send Messages** and **Embed Links** there.")

    if available:
        if not was_available:
            queue_sent, notice_sent, removed, failed = await broadcast_slots_available(interaction.guild)
            lines.append(f"📨 Sent the queue number to **{queue_sent}** in-queue ticket(s).")
            lines.append(f"📨 Sent the new-slots notice to **{notice_sent}** ticket(s) with no status.")
            lines.append(f"🧹 Deleted **{removed}** old slot message(s) (No Slot / reserved).")
            if failed:
                lines.append(f"⚠️ {failed} ticket(s) could not be notified (see the console).")
        else:
            lines.append("Slots were already AVAILABLE, so no ticket messages were sent.")
    elif was_available:
        no_slot, reserved, removed, failed = await broadcast_slots_unavailable(interaction.guild)
        lines.append(f"📨 Sent **No Slot For Now!** to **{no_slot}** ticket(s) with no status.")
        lines.append(f"📨 Sent the reserved-slot notice to **{reserved}** in-queue ticket(s).")
        lines.append(f"🧹 Deleted **{removed}** old slot message(s) (slots-open notices).")
        if failed:
            lines.append(f"⚠️ {failed} ticket(s) could not be notified (see the console).")
    else:
        lines.append("Slots were already NOT AVAILABLE, so no ticket messages were re-sent.")

    await safe_followup(interaction, "\n".join(lines))


# ==========================================
# Event Listeners (Media Protection & Panel Auto-Delete)
# ==========================================
@bot.event
async def on_raw_message_delete(payload):
    delete_panel_by_message_id(payload.message_id)
    if payload.message_id == load_slot_state().get("embed_message_id"):
        schedule_slot_embed_refresh(force=True)


@bot.event
async def on_message(message: discord.Message):
    if message.author.bot or not message.guild:
        return

    if isinstance(message.channel, discord.TextChannel) and is_ongoing_ticket(message.channel):
        schedule_ongoing_panel(message.channel)

    if "ticket" in message.channel.name or "2nd-order-ticket" in message.channel.name:
        is_admin = message.author.guild_permissions.manage_guild or message.author.guild_permissions.administrator
        has_media = len(message.attachments) > 0 or len(message.embeds) > 0

        if has_media and not is_admin:
            is_paid = VERIFIED_PAYMENTS.get(message.channel.id, False)
            if not is_paid:
                try:
                    await message.delete()
                except Exception:
                    pass

                payment_view = PaymentMethodView()
                warning_msg = await message.channel.send(
                    content=f"⚠️ {message.author.mention} **Bawal magpadala ng media/pictures kung hindi pa bayad o hindi pa nakakapag-upload ng receipt!**\n"
                            f"Mangyaring pumili ng payment method o i-click ang Upload Receipt sa ibaba para ma-verify ang iyong bayad:",
                    view=payment_view
                )

                asyncio.create_task(delete_after_delay(warning_msg, 10))
                return

async def delete_after_delay(msg, delay):
    await asyncio.sleep(delay)
    try:
        await msg.delete()
    except Exception:
        pass


@tasks.loop(minutes=5)
async def vouch_reminder_watchdog():
    """Daily DM reminder for ticket owners who received /donepilot and haven't vouched yet."""
    if not VOUCH_REMINDERS:
        return
    now_ts = int(time.time())
    changed = False
    for channel_id, info in list(VOUCH_REMINDERS.items()):
        channel = bot.get_channel(channel_id)
        if channel is None or is_closed_ticket(channel):
            VOUCH_REMINDERS.pop(channel_id, None)
            changed = True
            continue

        next_dm = int(info.get("next_dm") or 0)
        if now_ts < next_dm:
            continue

        owner_id = info.get("owner_id")
        if not owner_id:
            VOUCH_REMINDERS.pop(channel_id, None)
            changed = True
            continue

        owner = channel.guild.get_member(owner_id) or bot.get_user(owner_id)
        if owner is None:
            try:
                owner = await bot.fetch_user(owner_id)
            except Exception:
                VOUCH_REMINDERS.pop(channel_id, None)
                changed = True
                continue

        is_cut = is_cut_ticket(channel) or info.get("status") == "cut"
        state_word = "cut" if is_cut else "done"
        embed, dm_view = build_dm_vouch_payload(channel, owner, is_cut=is_cut, is_reminder=True)
        try:
            await owner.send(embed=embed, view=dm_view)
        except (discord.Forbidden, discord.HTTPException) as e:
            print(f"[vouch dm] Could not DM user {owner_id} for ticket {channel_id}: {e}")

        info["next_dm"] = now_ts + VOUCH_DM_INTERVAL
        info["status"] = state_word
        changed = True

    if changed:
        save_vouch_reminders()


@tasks.loop(minutes=2)
async def queue_watchdog():
    try:
        await refresh_slot_embed()
    except Exception as e:
        print(f"[slots] could not refresh the slot status embed: {e}")
    if QUEUE_LOCK.locked():
        return
    for guild in bot.guilds:
        await rearrange_queue_channels(guild)
        schedule_queue_message_refresh(guild)


@bot.event
async def on_guild_channel_create(channel):
    if isinstance(channel, discord.TextChannel) and channel.name.startswith(("ticket-", "2nd-order-ticket-", "in-queue-", "ongoing-")):
        schedule_slot_embed_refresh()


def status_from_channel_name(name: str):
    for prefix, status in (
        ("ongoing-extend-", "ongoing-extend"), ("ongoing-", "ongoing"), ("in-queue-", "in-queue"),
        ("done-", "done"), ("cut-", "cut"), ("2nd-order-ticket-", "2nd-order-ticket"), ("ticket-", "ticket"),
    ):
        if name.startswith(prefix):
            return status
    return None


@bot.event
async def on_guild_channel_update(before, after):
    if not isinstance(after, discord.TextChannel) or before.name == after.name:
        return
    if after.id in PENDING_STATUS:
        return
    status = status_from_channel_name(after.name)
    if status:
        await place_channel_for_status(after, status)


@bot.event
async def on_guild_channel_delete(channel):
    schedule_slot_embed_refresh()
    schedule_queue_message_refresh(channel.guild)
    if SLOT_MESSAGES.pop(channel.id, None) is not None:
        save_slot_messages()
    clear_ongoing_panel(channel.id)
    clear_vouch_reminder(channel.id)
    if CLOSED_TICKETS.pop(channel.id, None) is not None:
        save_closed_tickets()
    if TICKET_OWNERS.pop(channel.id, None) is not None:
        save_ticket_owners()
    if CUT_TICKETS.pop(channel.id, None) is not None:
        save_cut_tickets()
    if EXTEND_PENDING.pop(channel.id, None) is not None:
        save_extend_pending()
    changed = ACTIVE_WEBHOOK_CHANNELS.pop(channel.id, None) is not None
    for ticket_id in [t for t, w in ACTIVE_WEBHOOK_CHANNELS.items() if w == channel.id]:
        ACTIVE_WEBHOOK_CHANNELS.pop(ticket_id, None)
        changed = True
    if changed:
        save_webhook_channels()
    PENDING_STATUS.pop(channel.id, None)
    RENAME_HISTORY.pop(channel.id, None)
    RENAME_BLOCKED_UNTIL.pop(channel.id, None)
    task = STATUS_TASKS.pop(channel.id, None)
    if task and not task.done():
        task.cancel()
    if channel.id in QUEUE_ORDER:
        QUEUE_ORDER.remove(channel.id)
        save_queue_order()
        await rearrange_queue_channels(channel.guild)


@bot.event
async def on_ready():
    print(f"Logged in as {bot.user.name} (ID: {bot.user.id})")

    global VERIFIED_PAYMENTS
    raw_payments = load_json_file(PAYMENTS_FILE)
    VERIFIED_PAYMENTS = {int(k): v for k, v in raw_payments.items()}

    bot.add_view(TicketManagementView())
    bot.add_view(CreateTicketTriggerView(game="", message="", pilot_options=[]))
    bot.add_view(VouchTriggerView())
    bot.add_dynamic_items(DmVouchButton)
    bot.add_view(PaymentMethodView())
    bot.add_view(GCashTypeView())
    bot.add_view(UploadReceiptView())
    bot.add_view(ExtendReminderView())
    bot.add_view(LegacyExtendReminderView())
    bot.add_view(OverwriteView())
    bot.add_view(ReserveSlotView())
    bot.add_view(SlotsOpenView())
    bot.add_view(OngoingTicketPanelView())
    bot.add_view(ClosedTicketView())
    bot.add_view(ExtensionApprovalView())
    bot.add_view(OpenPilotAgainView())

    for pending_id in list(PENDING_STATUS):
        pending_channel = bot.get_channel(pending_id)
        if pending_channel:
            start_status_worker(pending_channel)
        else:
            PENDING_STATUS.pop(pending_id, None)
    save_queue_order()

    for guild in bot.guilds:
        await rearrange_queue_channels(guild)
    print("📋 Queue scan started for existing in-queue channels.")
    if not queue_watchdog.is_running():
        queue_watchdog.start()
    if not vouch_reminder_watchdog.is_running():
        vouch_reminder_watchdog.start()

    saved_reminders = load_reminders()
    now_pht_timestamp = int(datetime.datetime.now(PHT_OFFSET).timestamp())

    rescheduled_count = 0
    for rem in saved_reminders:
        channel_id = rem["channel_id"]
        timestamp = rem["timestamp"]

        channel = bot.get_channel(channel_id)
        if channel:
            delay = timestamp - now_pht_timestamp
            if delay < 0:
                delay = 0

            schedule_reminder_task(channel, timestamp, delay)
            rescheduled_count += 1

    print(f"⏰ Rescheduled {rescheduled_count} pending reminder(s) from storage.")

    resumed_panels = 0
    for panel_channel_id, panel_state in list(ONGOING_PANEL_STATE.items()):
        panel_channel = bot.get_channel(panel_channel_id)
        if not panel_channel:
            ONGOING_PANEL_STATE.pop(panel_channel_id, None)
            continue
        if panel_state.get("due"):
            schedule_ongoing_panel(panel_channel, int(panel_state["due"]))
            resumed_panels += 1
    save_ongoing_panel_state()
    print(f"🎫 Resumed {resumed_panels} ongoing panel timer(s).")

    if not STARTUP_STATE["panels_sent"]:
        STARTUP_STATE["panels_sent"] = True
        startup_task = asyncio.create_task(send_ongoing_panels_on_start())
        BACKGROUND_TASKS.add(startup_task)
        startup_task.add_done_callback(BACKGROUND_TASKS.discard)

    await pilot_bridge.ensure_started(bot)
    await relife_web_bridge.ensure_started(bot)
    if not STARTUP_STATE.get("commands_synced"):
        STARTUP_STATE["commands_synced"] = True
        try:
            for guild in bot.guilds:
                bot.tree.clear_commands(guild=guild)
                await bot.tree.sync(guild=guild)
            synced = await bot.tree.sync()
            print(f"Synced {len(synced)} slash command(s).")
        except Exception as e:
            print(e)

BOT_TOKEN = os.getenv("DISCORD_TOKEN")
if not BOT_TOKEN:
    print("❌ Error: DISCORD_TOKEN environment variable is not set!")
else:
    bot.run(BOT_TOKEN)
