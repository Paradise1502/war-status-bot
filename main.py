import asyncio
import datetime as _dt  # alias for the RSS queue, so it never clashes with "from datetime import datetime"
import json
import os
import re
import time
import traceback
from datetime import datetime, timedelta, UTC, timezone, date
from zoneinfo import ZoneInfo

import aiohttp
import discord
import gspread
from discord.ext import commands
from discord.ext import tasks
from oauth2client.service_account import ServiceAccountCredentials

import db
import lb
from season_config import (
    SEASON_SHEETS, DEFAULT_SEASON, ALL_SERVERS, SERVER_COLORS, SEASON_CONFIG,
    DEAD_REQUIREMENTS, TEAM_ROSTER, MANA_PER_T5, MANA_PER_T4,
    MANA_DOLLARS_PER_250M, ID_COLUMN_MERITS, LEGACY_MERITS_SEASON, merits_dataset,
    current_zone, find_zone, zone_key, zone_pairings,
)

# Google Sheets 
scope = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
creds_json = os.getenv("CREDENTIALS_JSON")
creds_dict = json.loads(creds_json)
creds = ServiceAccountCredentials.from_json_keyfile_dict(creds_dict, scope)
client = gspread.authorize(creds)

SERVER_375_SHEET = "Call of Dragons - Server 375 Stats"

lb.SERVER_NAMES.update(ALL_SERVERS)
lb.SERVER_COLORS.update(SERVER_COLORS)


# The current season's start date. Merits exports should use it as their start
# date so they stay cumulative; ingest refuses one that doesn't.
SEASON_START = SEASON_CONFIG[DEFAULT_SEASON]["start"]


def season_cfg(season, day=None):
    """Config for a season, with the pairings of `day` (today by default) and safe
    fallbacks if it hasn't been set up."""
    cfg = SEASON_CONFIG.get(season, {})
    zone = current_zone(season, day)
    # Pairings change per zone: the current zone's fights when the season has zones
    # (season_config "zones"), else the season's fixed "matchups" list.
    pairings = zone_pairings(season, zone) if zone else cfg.get("matchups", [])
    every = [s for z in cfg.get("zones", []) for f in z.get("fights", []) for side in f for s in side]
    every += [s for side in cfg.get("camps", ()) for s in side]
    every += [s for a, b in cfg.get("matchups", []) for s in a + b]
    return {
        "label":    cfg.get("label", season.upper()),
        "start":    cfg.get("start", SEASON_START),
        "home":     cfg.get("home", lb.DEFAULT_SERVER),
        "matchups": pairings,
        "zone":     zone,
        "servers":  list(dict.fromkeys(every)),
    }


def season_start(season=None):
    return season_cfg(season or DEFAULT_SEASON)["start"]


def home_server(season=None):
    return season_cfg(season or DEFAULT_SEASON)["home"]

def dead_requirement_text():
    """'200M+ → 5.6M · 150M–200M → 3.1M · under 150M → 1.6M', from DEAD_REQUIREMENTS."""
    def short(n):
        return f"{n / 1e9:g}B" if n >= 1e9 else f"{n / 1e6:g}M"

    parts, upper = [], None
    for threshold, req in DEAD_REQUIREMENTS:
        if threshold == 0:
            band = f"under {short(upper)}" if upper else "everyone"
        elif upper is None:
            band = f"{short(threshold)}+"
        else:
            band = f"{short(threshold)}–{short(upper)}"
        parts.append(f"{band} → {short(req)}")
        upper = threshold
    return " · ".join(parts)


def dead_requirement(highest_power):
    for threshold, req in DEAD_REQUIREMENTS:
        if highest_power >= threshold:
            return req
    return DEAD_REQUIREMENTS[-1][1] if DEAD_REQUIREMENTS else None

def save_json_atomic(path, data):
    """Write JSON to a temp file, then swap it in. A crash or deploy mid-write
    leaves the previous file intact instead of a half-written one."""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def load_json_file(path):
    """Read a JSON state file. Returns {} when it's missing. A damaged file is
    kept as <name>.corrupt-<time> (so nothing is lost) and {} is returned."""
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return {}
    except (json.JSONDecodeError, UnicodeDecodeError, OSError) as e:
        backup = f"{path}.corrupt-{int(time.time())}"
        try:
            os.replace(path, backup)
            print(f"⚠️ {path} was unreadable ({e}); kept it as {backup} and started fresh.")
        except OSError:
            print(f"⚠️ {path} was unreadable ({e}); starting fresh.")
        return {}


# Global memory bank for background tasks
bot_cache = {
    "375_data": None,
    "seasons": {} 
}

# Now your bot setup
intents = discord.Intents.default()
intents.guilds = True
intents.messages = True
intents.members = True
intents.reactions = True
intents.guild_reactions = True
intents.message_content = True  

# No @everyone or role pings unless a message asks for them itself: replies repeat what people type
bot = commands.Bot(command_prefix="!", intents=intents,
                   allowed_mentions=discord.AllowedMentions(everyone=False, roles=False, users=True))
bot.remove_command('help')  # Add it right here!

# Global flag
VACATION_MODE = False
VACATION_MSG = "🗣️ not updated 🗣️ old data 🗣️ update update"

# Simple check before every command
@bot.check
async def global_vacation_check(ctx):
    if VACATION_MODE:
        await ctx.send(VACATION_MSG)
        return False
    return True

# Config values
CONFIRM_CHANNEL_ID = 1527938722987900978  # ID of the channel with the message + reactions
WAR_CHANNEL_ID = 1369071691111600168  # ⬅️ replace with your war channel ID
ALLOWED_COMMAND_CHANNEL_ID = [1378735765827358791, 1383515877793595435, 1236059889411952690]


async def channel_allowed(ctx):
    """True in a stats channel. Elsewhere, says where commands work and returns False."""
    if ctx.channel.id in ALLOWED_COMMAND_CHANNEL_ID:
        return True
    mentions = ", ".join(f"<#{c}>" for c in ALLOWED_COMMAND_CHANNEL_ID)
    await ctx.send(f"❌ Commands are only allowed in {mentions}.")
    return False

SCAN_INGEST_CHANNEL_ID = 1236059889411952690   # where !ingest is allowed
SCAN_ADMIN_ROLE_ID     = 1528211607556198482   # role permitted to ingest
 
 
def scan_admin():
    """Only allow ingest/delete from an admin role in the designated channel."""
    async def predicate(ctx):
        if ctx.channel.id != SCAN_INGEST_CHANNEL_ID:
            await ctx.send(f"❌ Use this in <#{SCAN_INGEST_CHANNEL_ID}>.")
            return False
        if not any(r.id == SCAN_ADMIN_ROLE_ID for r in getattr(ctx.author, "roles", [])):
            await ctx.send("❌ You don't have permission to manage scans.")
            return False
        return True
    return commands.check(predicate)


# ─────────────────────────────────────────────────────────────
#  SHELL BUILD STATUS
# ─────────────────────────────────────────────────────────────

# ── Config ───────────────────────────────────────────────────
SHELL_CHANNEL_ID = 1551945976812671076              # ⬅️ channel that gets renamed + holds the status embed
SHELL_REACTION_CHANNEL_ID = 1551946364878065704     # ⬅️ channel where the reaction message lives
SHELL_REACTION_MESSAGE_ID = 1551946863526027337     # ⬅️ message builders react on
SHELL_LOG_CHANNEL_ID = CONFIRM_CHANNEL_ID  # where "changed by X" logs go
BUILDER_ROLE_ID = None            # ⬅️ role ID to restrict who can change it, or None = everyone

MAX_SHELLS = 3
BUFF_EMOJI = "⚡"
RENAME_DELAY = 20                 # seconds to wait for more clicks before renaming
# Save data on the /data volume if it exists (survives deploys), otherwise next to main.py
BOT_DATA_DIR = os.getenv("DATA_DIR") or ("/data" if os.path.isdir("/data") else ".")
STATE_FILE = os.path.join(BOT_DATA_DIR, "shell_state.json")

# Emoji → alliance tag (custom emojis: use "<:name:id>" as the key)
SHELL_ALLIANCES = {
    "🇦": "NVR!",
    "🇧": "NVR-",
    "🇨": "NVR2",
    "🇩": "NVR3",
    "🇪": "NVR4",
    "🇫": "NVR5",
    "🇬": "NVR6",
    "🇭": "NxW",
    "🇮": "MFD",
    "🇯": "UHA",
    "🇰": "NOIR",
    "🇱": "-GG-",
}

# ── State (saved to disk so it survives restarts) ────────────
def _load_state():
    data = load_json_file(STATE_FILE)
    return {
        "alliances": data.get("alliances", []),
        "buff": data.get("buff", False),
        "status_message_id": data.get("status_message_id"),
        "buff_auto": data.get("buff_auto", {}),   # {shell: active_until} set by the dashboard
    }


shell_state = _load_state()


def _save_state():
    save_json_atomic(STATE_FILE, shell_state)


# ── Helpers ──────────────────────────────────────────────────
def to_bold(text):
    """Channel names force lowercase, so convert to 𝐁𝐎𝐋𝐃 unicode like the war channel."""
    out = []
    for ch in text:
        if "A" <= ch <= "Z":
            out.append(chr(0x1D400 + ord(ch) - ord("A")))
        elif "a" <= ch <= "z":
            out.append(chr(0x1D41A + ord(ch) - ord("a")))
        elif "0" <= ch <= "9":
            out.append(chr(0x1D7CE + ord(ch) - ord("0")))
        elif ch == "!":
            out.append("ǃ")   # look-alike – Discord strips "!" from channel names
        elif ch == "-":
            out.append("－")  # fullwidth dash – plain "-" gets merged/trimmed
        else:
            out.append(ch)
    return "".join(out)


def build_order():
    """Shells with an active Build Buff (from the alliance dashboard) go first, then the builders' picks.
    Returns [(tag, buff_until or None), ...]"""
    auto = shell_state.get("buff_auto") or {}
    buffed = sorted(auto.items(), key=lambda kv: kv[1])
    rest = [(t, None) for t in shell_state["alliances"] if t not in auto]
    return buffed + rest


def build_channel_name():
    order = build_order()
    auto = shell_state.get("buff_auto") or {}
    if order:
        body = "｜".join((BUFF_EMOJI if until else "") + to_bold(t) for t, until in order)
    else:
        body = to_bold("NO-BUILDS")
    # ⚡ at the end only when it was switched on by hand (no shell attached to it)
    buff = f"｜{BUFF_EMOJI}" if shell_state["buff"] and not auto else ""
    return f"🏗️｜{body}{buff}"[:100]


def build_embed():
    buff_on = shell_state["buff"]
    embed = discord.Embed(
        title="🏗️ Current Shell Builds",
        color=discord.Color.gold() if buff_on else discord.Color.blurple(),
    )
    numbers = ["1️⃣", "2️⃣", "3️⃣", "4️⃣", "5️⃣", "6️⃣", "7️⃣", "8️⃣", "9️⃣", "🔟"]
    order = build_order()
    if order:
        lines = []
        for i, (t, until) in enumerate(order):
            num = numbers[i] if i < len(numbers) else f"{i + 1}."
            if until:
                lines.append(f"{num} {BUFF_EMOJI} **{t}** · build buff until <t:{until}:t> (<t:{until}:R>)")
            else:
                lines.append(f"{num} **{t}**")
        embed.add_field(name="Priority order", value="\n".join(lines), inline=False)
    else:
        embed.add_field(name="Priority order", value="No active shell builds", inline=False)
    auto = shell_state.get("buff_auto") or {}
    if buff_on and auto:
        buff_text = f"{BUFF_EMOJI} **ACTIVE** on " + ", ".join(f"**{t}**" for t in auto) + " – build there first!"
    else:
        buff_text = f"{BUFF_EMOJI} **ACTIVE**" if buff_on else "❌ Off"
    embed.add_field(name="Build buff", value=buff_text, inline=False)
    embed.set_footer(text="Send builders from farm accounts in priority order")
    embed.timestamp = discord.utils.utcnow()
    return embed


def can_edit(member):
    if member is None or member.bot:
        return False
    if BUILDER_ROLE_ID is None:
        return True
    return any(r.id == BUILDER_ROLE_ID for r in member.roles)


async def remove_reaction(guild, payload, member):
    channel = guild.get_channel(payload.channel_id)
    if not channel:
        return
    try:
        await channel.get_partial_message(payload.message_id).remove_reaction(payload.emoji, member)
    except discord.HTTPException:
        pass


async def update_status_message(guild):
    """Instant update – message edits don't have the harsh rename rate limit."""
    channel = guild.get_channel(SHELL_CHANNEL_ID)
    if not channel:
        return
    embed = build_embed()
    msg_id = shell_state.get("status_message_id")
    if msg_id:
        try:
            await channel.get_partial_message(msg_id).edit(embed=embed)
            return
        except discord.NotFound:
            pass  # message was deleted – post a new one
    msg = await channel.send(embed=embed)
    shell_state["status_message_id"] = msg.id
    _save_state()


# Channel renames are limited to 2 per 10 min, so wait for clicks to settle
_rename_task = None


def schedule_rename(guild):
    global _rename_task
    if _rename_task and not _rename_task.done():
        _rename_task.cancel()
    _rename_task = asyncio.create_task(_delayed_rename(guild))


async def _delayed_rename(guild):
    await asyncio.sleep(RENAME_DELAY)
    channel = guild.get_channel(SHELL_CHANNEL_ID)
    if not channel:
        return
    new_name = build_channel_name()
    if channel.name == new_name:
        return
    try:
        await channel.edit(name=new_name)
    except discord.HTTPException as e:
        log = guild.get_channel(SHELL_LOG_CHANNEL_ID)
        if log:
            await log.send(f"❌ Failed to rename shell channel: {e}")


async def _apply_change(guild, action, member):
    _save_state()
    await update_status_message(guild)
    schedule_rename(guild)
    log = guild.get_channel(SHELL_LOG_CHANNEL_ID)
    if log:
        await log.send(f"{action} by **{member.display_name}**")


async def dashboard_build_buff(active):
    """Called by dashboard.py whenever the set of shells with an ACTIVE Build Buff changes.
    active = {shell_tag: active_until_timestamp}. Turns ⚡ on, and off again when the hour is over."""
    active = {str(k): int(v) for k, v in (active or {}).items()}
    prev = shell_state.get("buff_auto") or {}
    if active == prev:
        return
    shell_state["buff_auto"] = active
    if active:
        shell_state["buff"] = True
    elif prev:
        shell_state["buff"] = False      # the dashboard switched it on → switch it off again
    _save_state()
    channel = bot.get_channel(SHELL_CHANNEL_ID)
    if channel is None:
        return
    guild = channel.guild
    await update_status_message(guild)
    schedule_rename(guild)
    log = guild.get_channel(SHELL_LOG_CHANNEL_ID)
    if log:
        if active:
            text = "⚡ Build buff turned **ON** from the alliance dashboard · " + ", ".join(active)
        else:
            text = "⚡ Build buff turned **OFF** – the active hour is over"
        await log.send(text)


bot.dashboard_build_buff = dashboard_build_buff

_shell_refreshed = False


@bot.listen("on_ready")
async def _shell_refresh_on_start():
    """After a deploy: make the shell builds channel match the current state (name + message)."""
    global _shell_refreshed
    if _shell_refreshed:
        return
    _shell_refreshed = True
    channel = bot.get_channel(SHELL_CHANNEL_ID)
    if channel is None:
        return
    try:
        await update_status_message(channel.guild)
    except discord.HTTPException:
        pass
    if channel.name != build_channel_name():
        schedule_rename(channel.guild)


# ── Reaction added ───────────────────────────────────────────
@bot.listen("on_raw_reaction_add")  # listen() = runs alongside your war handler
async def shell_reaction_add(payload):
    if payload.message_id != SHELL_REACTION_MESSAGE_ID:
        return
    guild = bot.get_guild(payload.guild_id)
    member = payload.member
    if not guild or member is None or member.bot:
        return

    if not can_edit(member):
        await remove_reaction(guild, payload, member)
        return

    emoji = str(payload.emoji)

    if emoji == BUFF_EMOJI:
        if shell_state["buff"]:
            return
        shell_state["buff"] = True
        action = "⚡ Build buff turned **ON**"

    elif emoji in SHELL_ALLIANCES:
        tag = SHELL_ALLIANCES[emoji]
        if tag in shell_state["alliances"]:
            return
        if len(shell_state["alliances"]) >= MAX_SHELLS:
            await remove_reaction(guild, payload, member)
            log = guild.get_channel(SHELL_LOG_CHANNEL_ID)
            if log:
                await log.send(
                    f"⚠️ {member.mention} {MAX_SHELLS} shells are already active – "
                    f"remove one before adding **{tag}**.",
                    delete_after=15,
                )
            return
        shell_state["alliances"].append(tag)
        action = f"🏗️ **{tag}** added as priority #{len(shell_state['alliances'])}"

    else:
        await remove_reaction(guild, payload, member)  # stray emoji
        return

    await _apply_change(guild, action, member)


# ── Reaction removed ─────────────────────────────────────────
@bot.listen("on_raw_reaction_remove")
async def shell_reaction_remove(payload):
    if payload.message_id != SHELL_REACTION_MESSAGE_ID:
        return
    guild = bot.get_guild(payload.guild_id)
    if not guild:
        return

    # payload.member is None on remove events, so look the member up
    member = guild.get_member(payload.user_id)
    if member is None:
        try:
            member = await guild.fetch_member(payload.user_id)
        except discord.HTTPException:
            return
    if not can_edit(member):
        return

    emoji = str(payload.emoji)

    # If another builder still has this emoji reacted, keep it active
    channel = guild.get_channel(payload.channel_id)
    if not channel:
        return
    try:
        msg = await channel.fetch_message(payload.message_id)
    except discord.HTTPException:
        return
    for r in msg.reactions:
        if str(r.emoji) == emoji and r.count > (1 if r.me else 0):
            return

    if emoji == BUFF_EMOJI:
        if not shell_state["buff"]:
            return
        shell_state["buff"] = False
        shell_state["buff_auto"] = {}
        action = "⚡ Build buff turned **OFF**"

    elif emoji in SHELL_ALLIANCES:
        tag = SHELL_ALLIANCES[emoji]
        if tag not in shell_state["alliances"]:
            return
        shell_state["alliances"].remove(tag)
        action = f"🧹 **{tag}** removed (priorities shifted up)"

    else:
        return

    await _apply_change(guild, action, member)


# ── !shellreset – clears everything / first-time setup ───────
@bot.command(name="shellreset")
async def shell_reset(ctx):
    if ctx.channel.id not in ALLOWED_COMMAND_CHANNEL_ID:
        return
    if not can_set_war(ctx.author):
        await ctx.send("❌ Only officers can reset the shell status.", delete_after=10)
        return

    shell_state["alliances"] = []
    shell_state["buff"] = False
    shell_state["buff_auto"] = {}
    _save_state()

    channel = ctx.guild.get_channel(SHELL_REACTION_CHANNEL_ID)
    if channel:
        try:
            msg = await channel.fetch_message(SHELL_REACTION_MESSAGE_ID)
            await msg.clear_reactions()
            for e in list(SHELL_ALLIANCES) + [BUFF_EMOJI]:
                await msg.add_reaction(e)
        except discord.HTTPException as e:
            await ctx.send(f"⚠️ Couldn't reset reactions: {e}")

    await update_status_message(ctx.guild)
    schedule_rename(ctx.guild)
    await ctx.send("✅ Shell builds cleared – ready for today's builds.")


# ─────────────────────────────────────────────────────────────
#  WAR STATUS  (button panel in the war channel, officers only)
# ─────────────────────────────────────────────────────────────
WAR_EDITOR_ROLE_IDS = {1290174362472681472, 1528211607556198482}  # Officers (R4/R5) + Boss
WAR_STATE_FILE = os.path.join(BOT_DATA_DIR, "war_state.json")

# key: (emoji, button label, channel name, what it means, embed colour)
WAR_STATUSES = {
    "fullwar":   ("🔴", "Full war",    "🔴｜𝐅𝐔𝐋𝐋𝐖𝐀𝐑",      "**FULL WAR – GET ONLINE!**", discord.Color.red()),
    "skirmish":  ("🟡", "Skirmishes",  "🟡｜𝐒𝐊𝐈𝐑𝐌𝐈𝐒𝐇𝐄𝐒",   "Skirmishes – stay alert, shield if you're farming outside.", discord.Color.gold()),
    "nofight":   ("🟢", "No fighting", "🟢｜𝐍𝐎-𝐅𝐈𝐆𝐇𝐓𝐈𝐍𝐆",  "No fighting right now.", discord.Color.green()),
    "gofarm":    ("🧑‍🌾", "Go farm",   "🧑‍🌾｜𝐆𝐎-𝐅𝐀𝐑𝐌",     "Go farm! Gather and use the quiet time.", discord.Color.teal()),
    "buildbuff": ("⚠️", "Build buff",  "⚠️｜𝐁𝐔𝐈𝐋𝐃-𝐁𝐔𝐅𝐅",   "Build buff is up – send builders.", discord.Color.orange()),
}

_war_saved = load_json_file(WAR_STATE_FILE)
war_state = {
    "status": _war_saved.get("status"),
    "by": _war_saved.get("by"),
    "at": _war_saved.get("at"),
    "panel_id": _war_saved.get("panel_id"),
}


def can_set_war(member):
    if member is None or getattr(member, "bot", False):
        return False
    perms = getattr(member, "guild_permissions", None)
    if perms and perms.administrator:
        return True
    return any(r.id in WAR_EDITOR_ROLE_IDS for r in getattr(member, "roles", []))


def war_embed():
    s = WAR_STATUSES.get(war_state["status"])
    if not s:
        return discord.Embed(title="⚔️ War Status", description="No status set yet.",
                             color=discord.Color.dark_grey())
    emoji, label, _, meaning, color = s
    e = discord.Embed(title=f"{emoji} War Status: {label.upper()}", description=meaning, color=color)
    if war_state["at"]:
        e.add_field(name="Since", value=f"<t:{war_state['at']}:t> (<t:{war_state['at']}:R>)")
    if war_state["by"]:
        e.add_field(name="Set by", value=war_state["by"])
    e.set_footer(text="Only officers can change the status")
    return e


async def war_update_panel(channel):
    msg_id = war_state["panel_id"]
    if msg_id:
        try:
            await channel.get_partial_message(msg_id).edit(embed=war_embed(), view=WarStatusView())
            return
        except discord.NotFound:
            pass
    msg = await channel.send(embed=war_embed(), view=WarStatusView())
    war_state["panel_id"] = msg.id
    save_json_atomic(WAR_STATE_FILE, war_state)


# Channel renames are limited to 2 per 10 min – wait for clicks to settle, then rename once
_war_rename_task = None


async def _war_log(text):
    print(f"[war status] {text}", flush=True)   # shows in the Railway logs too
    log = bot.get_channel(CONFIRM_CHANNEL_ID)
    if log:
        try:
            await log.send(text)
        except discord.HTTPException:
            pass


async def _war_delayed_rename(_channel=None):
    await asyncio.sleep(RENAME_DELAY)
    channel = bot.get_channel(WAR_CHANNEL_ID)
    s = WAR_STATUSES.get(war_state["status"])
    if channel is None:
        await _war_log(f"❌ War channel {WAR_CHANNEL_ID} not found – can't rename it.")
        return
    if not s or channel.name == s[2]:
        return
    edit = asyncio.create_task(channel.edit(name=s[2], reason="War status changed"))
    try:
        done, _ = await asyncio.wait({edit}, timeout=15)
        if not done:
            await _war_log("⏳ Discord is holding the war channel rename (max 2 renames per 10 min). "
                           "The name will change by itself when the limit resets.")
        await edit
    except asyncio.CancelledError:
        edit.cancel()   # a newer click took over – don't let this older name land later
        raise
    except Exception as e:
        await _war_log(f"❌ Failed to rename war channel: {type(e).__name__}: {e}")
        return
    await _war_log(f"✏️ War channel renamed to `{s[2]}`")


def war_schedule_rename(channel):
    global _war_rename_task
    if _war_rename_task and not _war_rename_task.done():
        _war_rename_task.cancel()   # a newer click wins
    _war_rename_task = asyncio.create_task(_war_delayed_rename(channel))


async def war_set_status(interaction, key):
    member = interaction.user
    if not can_set_war(member):
        await interaction.response.send_message("❌ Only officers (R4/R5) can change the war status.",
                                                ephemeral=True)
        return
    if war_state["status"] == key:
        await interaction.response.send_message("ℹ️ That's already the status.", ephemeral=True)
        return
    emoji, label = WAR_STATUSES[key][:2]
    war_state.update(status=key, by=member.display_name, at=int(time.time()))
    save_json_atomic(WAR_STATE_FILE, war_state)
    await interaction.response.edit_message(embed=war_embed(), view=WarStatusView())
    channel = interaction.channel
    war_schedule_rename(channel)
    log = channel.guild.get_channel(CONFIRM_CHANNEL_ID)
    if log:
        await log.send(f"{emoji} War status set to **{label}** by **{member.display_name}**")


def _war_button(key, row):
    emoji, label = WAR_STATUSES[key][:2]

    async def callback(interaction):
        await war_set_status(interaction, key)

    selected = war_state["status"] == key
    b = discord.ui.Button(label=label, emoji=emoji, custom_id=f"war:{key}", row=row,
                          style=discord.ButtonStyle.primary if selected else discord.ButtonStyle.secondary)
    b.callback = callback
    return b


class WarStatusView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)  # persistent – survives restarts
        for i, key in enumerate(WAR_STATUSES):
            self.add_item(_war_button(key, 0 if i < 3 else 1))


_war_view_added = False


@bot.listen("on_ready")
async def _war_on_ready():
    global _war_view_added
    if not _war_view_added:
        bot.add_view(WarStatusView())
        _war_view_added = True
        war_schedule_rename(None)   # after a deploy: make the name match the saved status


@bot.command(name="warpanel")
async def war_panel(ctx):
    """Post (or re-post) the war status button panel in the war channel."""
    if not can_set_war(ctx.author):
        await ctx.send("❌ Only officers can do that.", delete_after=10)
        return
    channel = ctx.guild.get_channel(WAR_CHANNEL_ID)
    if channel is None:
        await ctx.send("❌ War channel not found.")
        return
    old = war_state["panel_id"]
    war_state["panel_id"] = None
    await war_update_panel(channel)
    if old:
        try:
            await channel.get_partial_message(old).delete()
        except discord.HTTPException:
            pass
    if ctx.channel.id != WAR_CHANNEL_ID:
        await ctx.send(f"✅ War status panel posted in <#{WAR_CHANNEL_ID}>.")
    else:
        try:
            await ctx.message.delete()
        except discord.HTTPException:
            pass


def scan_ingest_embed(season, target, date_source, result, filename):
    """The "✅ Scan ingested" summary, shared by !ingest and the webhook auto-ingest."""
    embed = discord.Embed(
        title="✅ Scan ingested",
        description=f"**{season.upper()}** — `{target}`\n*Date {date_source}.*",
        color=discord.Color.green(),
    )
    embed.add_field(name="Rows", value=f"{result['rows']:,}", inline=True)
    embed.add_field(name="Columns", value=str(result["columns"]), inline=True)
    embed.add_field(name="File", value=f"`{filename}`", inline=True)

    notes = []
    if result["replaced"] is not None:
        notes.append(f"↻ Replaced an existing scan for this date ({result['replaced']:,} rows).")
    if result["duplicate_ids"]:
        notes.append(f"⚠️ {result['duplicate_ids']} duplicate lord_id(s) — kept the last occurrence.")
    if result["skipped_no_id"]:
        notes.append(f"⚠️ Skipped {result['skipped_no_id']} row(s) with no lord_id.")
    if notes:
        embed.add_field(name="Notes", value="\n".join(notes), inline=False)
    return embed


@bot.command(name="ingest")
@scan_admin()
async def ingest_scan_cmd(ctx, season: str = DEFAULT_SEASON, scan_date: str = None,
                          force: str = ""):
    """
    Upload a daily scan CSV.
 
        !ingest                     -> default season, date from filename or today
        !ingest sos2                -> explicit season
        !ingest sos2 2026-09-01     -> explicit season and date (backfilling)
        !ingest sos2 2026-09-01 force   -> store it even if it looks incomplete
 
    Re-running for the same date replaces that day — safe to redo a bad upload.
    """
    async with ctx.typing():
        if (scan_date or "").lower() == "force":
            scan_date, force = None, "force"
        season = season.lower()
        if season not in SEASON_SHEETS:
            await ctx.send(f"❌ Unknown season. Options: {', '.join(SEASON_SHEETS.keys())}")
            return
 
        if not ctx.message.attachments:
            await ctx.send("❌ Attach the scan CSV to the same message as the command.")
            return
 
        attachment = ctx.message.attachments[0]
        if not attachment.filename.lower().endswith((".csv", ".txt", ".tsv")):
            await ctx.send(f"❌ `{attachment.filename}` doesn't look like a CSV.")
            return
 
        # Work out which day this scan represents
        if scan_date:
            try:
                target = datetime.strptime(scan_date, "%Y-%m-%d").date()
            except ValueError:
                await ctx.send("❌ Date must be `YYYY-MM-DD`.")
                return
            date_source = "you specified it"
        else:
            target = db.date_from_filename(attachment.filename)
            if target:
                date_source = "read from the filename"
            else:
                target = datetime.now(UTC).date()
                date_source = "today's UTC date — no date in the filename"
 
        try:
            raw = await attachment.read()
            headers, rows = db.parse_scan_csv(raw)
            result = await db.ingest_scan(
                season=season,
                scan_date=target,
                headers=headers,
                rows=rows,
                source_file=attachment.filename,
                ingested_by=str(ctx.author),
                force=force.lower() == "force",
            )
        except Exception as e:
            await ctx.send(f"❌ **Ingest failed:** {e}")
            return
 
        embed = scan_ingest_embed(season, target, date_source, result, attachment.filename)
        embed.set_footer(text="Cache refreshes within 10 minutes, or run !resync now.")
        await ctx.send(embed=embed)
 
        # Refresh immediately so the new scan is live right away
        await refresh_season_cache()
 
 
# -----------------------------------------------------------------------------
# 3. ADMIN UTILITIES
# -----------------------------------------------------------------------------
 
@bot.command(name="scans")
async def list_scans_cmd(ctx, season: str = DEFAULT_SEASON, limit: int = 15):
    """Show which scan dates are stored for a season."""
    async with ctx.typing():
        if not await channel_allowed(ctx):
            return
 
        season = season.lower()
        rows = await db.list_scan_dates(season, limit=min(max(limit, 1), 50))
        if not rows:
            await ctx.send(f"📭 No scans stored for **{season.upper()}** yet.")
            return
 
        lines = [
            f"`{r['scan_date']}` — {r['row_count']:,} rows"
            for r in rows
        ]
        embed = discord.Embed(
            title=f"🗂️ Stored scans — {season.upper()}",
            description="\n".join(lines),
            color=discord.Color.blurple(),
        )
        embed.set_footer(text=f"Showing the {len(rows)} most recent.")
        await ctx.send(embed=embed)
 
 
@bot.command(name="unscan")
@scan_admin()
async def delete_scan_cmd(ctx, season: str, scan_date: str):
    """Delete one stored scan: !unscan sos2 2026-09-01"""
    try:
        target = datetime.strptime(scan_date, "%Y-%m-%d").date()
    except ValueError:
        await ctx.send("❌ Date must be `YYYY-MM-DD`.")
        return
 
    await db.delete_scan(season.lower(), target)
    await ctx.send(f"🗑️ Deleted scan `{target}` for **{season.upper()}**.")
    await refresh_season_cache()
 
 
@bot.command(name="resync")
@scan_admin()
async def resync_cmd(ctx):
    """Force an immediate cache refresh."""
    async with ctx.typing():
        await refresh_season_cache(reload_sheets=True)
        await ctx.send("✅ Cache refreshed from the database.")


async def open_worksheets(sheet_name):
    """All tabs of a Google Sheet. Both network calls run off the event loop, so
    the bot keeps answering while Sheets is slow."""
    sheet = await asyncio.to_thread(client.open, sheet_name)
    return await asyncio.to_thread(sheet.worksheets)


async def _load_season_from_sheets(season_key):
    """The old behaviour — used as a fallback until the DB has data."""
    sheet_name = SEASON_SHEETS[season_key]
    tabs = await open_worksheets(sheet_name)
    scan_tabs = [t for t in tabs if t.title.lower() != "roster"]
    if len(scan_tabs) < 2:
        return None

    latest_data = await asyncio.to_thread(scan_tabs[-1].get_all_values)
    prev_data   = await asyncio.to_thread(scan_tabs[-2].get_all_values)
    oldest_data = await asyncio.to_thread(scan_tabs[0].get_all_values)

    return {
        "latest":       latest_data,
        "prev":         prev_data,
        "oldest":       oldest_data,
        "latest_title": scan_tabs[-1].title,
        "prev_title":   scan_tabs[-2].title,
        "oldest_title": scan_tabs[0].title,
        "source":       "sheets",
    }


async def _load_season_from_db(season_key):
    dates = await db.get_latest_dates(season_key, n=1)
    if not dates:
        return None
 
    latest_date = dates[0]
    oldest_date = await db.get_oldest_date(season_key)
 
    if oldest_date == latest_date:
        return None  # only one scan — no deltas possible yet
 
    latest_data = await db.get_scan(season_key, latest_date)
    oldest_data = await db.get_scan(season_key, oldest_date)
 
    return {
        "latest":       latest_data,
        "prev":         oldest_data,              # <-- season start
        "oldest":       oldest_data,
        "latest_title": latest_date.isoformat(),
        "prev_title":   oldest_date.isoformat(),
        "oldest_title": oldest_date.isoformat(),
        "source":       "database",
    }

async def season_not_ready_msg(season):
    """Why a season has no season-to-date data yet, instead of a generic 'syncing'."""
    try:
        dates = await db.get_latest_dates(season, n=1)
    except Exception:
        dates = None
    if not dates:
        return f"📭 No scans for **{season.upper()}** yet. Upload one with `!ingest`."
    oldest = await db.get_oldest_date(season)
    if oldest == dates[0]:
        return (f"📭 Only one **{season.upper()}** scan so far ({dates[0].isoformat()}). "
                f"Gains need two scans, so this works after the next scan is uploaded.")
    return "⏳ The bot is still loading the latest scans. Try again in a minute."


async def refresh_season_cache(reload_sheets=False):
    """
    Prefer the database. Fall back to Google Sheets for any season that isn't
    in the database yet, so the bot never ends up with an empty cache.

    Sheet-backed seasons are finished seasons, so they're read once and then
    kept; !resync (reload_sheets=True) reads them again.
    """
    for season_key in SEASON_SHEETS:
        try:
            data = await _load_season_from_db(season_key)
            # Seasons without a Google Sheet (None) live only in the database
            if data is None and SEASON_SHEETS.get(season_key):
                cached = bot_cache["seasons"].get(season_key)
                if cached and cached.get("source") == "sheets" and not reload_sheets:
                    continue
                data = await _load_season_from_sheets(season_key)
                await asyncio.sleep(2)  # be polite to the Sheets API
            if data:
                bot_cache["seasons"][season_key] = data
        except Exception as e:
            print(f"⚠️ Failed to cache season '{season_key}': {e}")

# -----------------------------------------------------------------------------
# BACKFILL — import existing Google Sheets tabs into the database
# -----------------------------------------------------------------------------

def _parse_tab_date(title: str):
    """
    Turn a tab title into a date. Handles 2026-08-31, 2026_08_31, 20260831,
    31-08-2026, 08/31/2026. Returns None if it doesn't look like a date.
    """
    t = title.strip()

    m = re.search(r"(20\d{2})[-_./]?(\d{1,2})[-_./]?(\d{1,2})", t)
    if m:
        try:
            return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            pass

    m = re.search(r"(\d{1,2})[-_./](\d{1,2})[-_./](20\d{2})", t)
    if m:
        for day, month in ((m.group(1), m.group(2)), (m.group(2), m.group(1))):
            try:
                return date(int(m.group(3)), int(month), int(day))
            except ValueError:
                continue

    return None


@bot.command(name="backfill")
@scan_admin()
async def backfill_cmd(ctx, season: str, confirm: str = None):
    """
    Import a season's existing Google Sheets tabs into the database.

        !backfill sos2            -> dry run, shows what it WOULD import
        !backfill sos2 confirm    -> actually imports

    Safe to run more than once: re-importing a date just replaces it.
    """
    season = season.lower()
    if season not in SEASON_SHEETS:
        await ctx.send(f"❌ Unknown season. Options: {', '.join(SEASON_SHEETS.keys())}")
        return

    committing = (confirm == "confirm")
    sheet_name = SEASON_SHEETS[season]

    status = await ctx.send(
        f"{'📥 Importing' if committing else '🔍 Dry run for'} **{season.upper()}** "
        f"(`{sheet_name}`)... reading tab list."
    )

    try:
        tabs = await open_worksheets(sheet_name)
    except Exception as e:
        await status.edit(content=f"❌ Could not open `{sheet_name}`: {e}")
        return

    planned = []   # (tab, date)
    skipped = []   # tab titles with no parseable date

    for tab in tabs:
        if tab.title.strip().lower() == "roster":
            continue
        d = _parse_tab_date(tab.title)
        if d is None:
            skipped.append(tab.title)
        else:
            planned.append((tab, d))

    if not planned:
        msg = (
            f"❌ None of the tabs in `{sheet_name}` have a date in their title, "
            f"so nothing can be imported.\n"
            f"Tab names found: {', '.join(t.title for t in tabs[:10])}"
        )
        await status.edit(content=msg)
        return

    # ---- Dry run: report and stop ----
    if not committing:
        lines = [f"`{t.title}` → **{d}**" for t, d in planned[:25]]
        embed = discord.Embed(
            title=f"🔍 Backfill dry run — {season.upper()}",
            description="\n".join(lines),
            color=discord.Color.blurple(),
        )
        if len(planned) > 25:
            embed.description += f"\n*...and {len(planned) - 25} more.*"
        if skipped:
            embed.add_field(
                name="⏭️ Skipped (no date in title)",
                value=", ".join(f"`{s}`" for s in skipped[:10]),
                inline=False,
            )
        embed.set_footer(
            text=f"{len(planned)} tab(s) would be imported. "
                 f"Check the dates are right, then run: !backfill {season} confirm"
        )
        await status.edit(content=None, embed=embed)
        return

    # ---- Real import ----
    imported = 0
    total_rows = 0
    failures = []

    for i, (tab, d) in enumerate(planned, 1):
        try:
            await status.edit(
                content=f"📥 Importing **{season.upper()}** — "
                        f"tab {i}/{len(planned)} (`{tab.title}`)..."
            )
            values = await asyncio.to_thread(tab.get_all_values)
            if len(values) < 2:
                failures.append(f"`{tab.title}`: empty")
                continue

            headers = [str(h).strip() for h in values[0]]
            result = await db.ingest_scan(
                season=season,
                scan_date=d,
                headers=headers,
                rows=values[1:],
                source_file=f"backfill:{sheet_name}/{tab.title}",
                ingested_by=str(ctx.author),
                force=True,
            )
            imported += 1
            total_rows += result["rows"]
            await asyncio.sleep(2)   # Sheets API rate limit
        except Exception as e:
            failures.append(f"`{tab.title}`: {e}")

    embed = discord.Embed(
        title=f"✅ Backfill complete — {season.upper()}",
        color=discord.Color.green() if not failures else discord.Color.orange(),
    )
    embed.add_field(name="Tabs imported", value=f"{imported} / {len(planned)}", inline=True)
    embed.add_field(name="Total rows", value=f"{total_rows:,}", inline=True)
    if failures:
        embed.add_field(
            name="⚠️ Problems",
            value="\n".join(failures[:5]),
            inline=False,
        )
    await status.edit(content=None, embed=embed)

    await refresh_season_cache()

parse_window = lb.parse_window

resolve_window_dates = db.resolve_window_dates

async def get_window_data(season, window=None, include_excluded=False):
    """
    Returns {latest, prev, latest_title, prev_title, label} for a window,
    with excluded IDs removed.
    """
    parsed = lb.parse_window(window) if window else None
 
    # Season-to-date reads straight from the cache — no queries needed
    if parsed is None or parsed[0] == "season":
        cached = bot_cache["seasons"].get(season)
        if not cached:
            return None
        latest, prev = cached["latest"], cached["prev"]
        latest_title, prev_title = cached["latest_title"], cached["prev_title"]
        label = "Season to date"
    else:
        base_date, end_date, label = await resolve_window_dates(season, window)
        if base_date is None:
            return None
 
        latest = await db.get_scan(season, end_date)
        prev   = await db.get_scan(season, base_date)
        if not latest or not prev:
            return None
        latest_title, prev_title = end_date.isoformat(), base_date.isoformat()
 
    if not include_excluded:
        latest = strip_excluded(latest, "lord_id")
        prev   = strip_excluded(prev, "lord_id")
 
    return {
        "latest": latest,
        "prev": prev,
        "latest_title": latest_title,
        "prev_title": prev_title,
        "label": label,
    }
 
 
def split_args(args, valid_seasons):
    """
    Pull a season and a window out of loose trailing arguments, in any order.
 
        ! 123 1d
        ! 123 sos4
        ! 123 sos4 7d
        ! 123 7d sos4
 
    Returns (season, window, leftovers).
    """
    season = DEFAULT_SEASON
    window = None
    leftovers = []
 
    for a in args:
        t = str(a).strip().lower()
        if t in valid_seasons:
            season = t
        elif parse_window(t) is not None:
            window = t
        else:
            leftovers.append(a)
 
    return season, window, leftovers

EXCLUDED_IDS = set()
 
 
async def refresh_exclusions():
    global EXCLUDED_IDS
    try:
        EXCLUDED_IDS = await db.load_exclusions()
    except Exception as e:
        print(f"⚠️ Could not load exclusions: {e}")
 
 
def strip_excluded(table, id_col="lord_id"):
    """
    Remove excluded players from a [headers, row, ...] table.
    Returns the table unchanged if there's nothing to strip.
    """
    if not table or not EXCLUDED_IDS:
        return table
 
    headers = table[0]
    lower = [str(h).strip().lower() for h in headers]
    try:
        idx = lower.index(id_col.strip().lower())
    except ValueError:
        return table
 
    return [headers] + [
        r for r in table[1:]
        if idx >= len(r) or str(r[idx]).strip() not in EXCLUDED_IDS
    ]

# =============================================================================
# SERVER 375 MERITS EXPORT — season-to-date cache
# =============================================================================
# The daily export script posts each server's .xlsx in the ingest channel
# (auto-ingested below); !ingestmerits does the same by hand.
# =============================================================================
 
 
# -----------------------------------------------------------------------------
# 1. CONFIG
# -----------------------------------------------------------------------------
 
ID_COLUMN_375 = "Character ID"

# SEASON_START now comes from SEASON_CONFIG near the top of the file.

# -----------------------------------------------------------------------------
# 3. CACHE
# -----------------------------------------------------------------------------
 
async def load_375_cache():
    """
    bot_cache["375_data"] holds SEASON-TO-DATE values — i.e. the newest export
    exactly as uploaded, since those files are already cumulative.
    Falls back to the live Google Sheet if nothing is stored yet.
    """
    try:
        data = await db.materialize_period(merits_dataset("375"), ID_COLUMN_375)
        if data:
            dates = await db.get_latest_dates(merits_dataset("375"), n=1)
            bot_cache["375_data"] = data
            bot_cache["375_date"] = dates[0] if dates else None
            return
    except Exception as e:
        print(f"⚠️ Could not load 375 data from DB: {e}")
 
    try:
        sheet = await asyncio.to_thread(client.open, SERVER_375_SHEET)
        bot_cache["375_data"] = await asyncio.to_thread(sheet.sheet1.get_all_values)
        bot_cache["375_date"] = None
    except Exception as e:
        print(f"⚠️ Failed to refresh Server 375 sheet: {e}")
 
 
@tasks.loop(minutes=10)
async def fetch_sheets_background():
    try:
        print("🔄 [Background Task] Refreshing caches...")
        await refresh_exclusions()
        await load_375_cache()
        await refresh_season_cache()
        print("✅ [Background Task] Caches refreshed.")
    except Exception as e:
        print(f"❌ [Background Task] Critical Error: {e}")
 
 
# -------------------------------------------------------------
# UTC TIME & DATE CHANNEL UPDATER
# -------------------------------------------------------------

# Replace these with the actual IDs of the channels you created
DATE_CHANNEL_ID = 1535650935525609552  # Channel for "Date UTC:M/D/YYYY"
TIME_CHANNEL_ID = 1535650977921900636  # Channel for "Time UTC:HH:MM"

@tasks.loop(minutes=10)
async def update_utc_channels():
    try:
        now_utc = datetime.now(timezone.utc)
        
        # Formats: "📅 Date UTC: 08/08/2026" & "⏰ Time UTC: 14:05"
        date_str = f"📅 Date UTC: {now_utc.strftime('%m/%d/%Y')}"
        time_str = f"⏰ Time UTC: {now_utc.strftime('%H:%M')}"

        date_channel = bot.get_channel(DATE_CHANNEL_ID)
        time_channel = bot.get_channel(TIME_CHANNEL_ID)

        if date_channel and date_channel.name != date_str:
            await date_channel.edit(name=date_str)

        if time_channel and time_channel.name != time_str:
            await time_channel.edit(name=time_str)

    except Exception as e:
        print(f"Error updating UTC time channels: {e}")

# Wait until the bot is completely logged in before starting the task loop
@update_utc_channels.before_loop
async def before_utc_update():
    await bot.wait_until_ready()

# =============================================================================
# LEADERBOARDS + MULTI-SERVER MERITS EXPORTS  (ranking engine lives in lb.py)
# =============================================================================


# -----------------------------------------------------------------------------
# 1. MERITS SHEETS — one dataset per server
# -----------------------------------------------------------------------------
# The in-game tool exports a cumulative merits breakdown per server. Store each
# server under its own dataset key so you can pull 375 and 357 independently.
# -----------------------------------------------------------------------------


# Exports uploaded before datasets were season-scoped are stored as plain
# s375 / s357 / s5. They belong to this season.




# A file exactly as the in-game tool names it: 375_2026-10-16_2026-10-20.xlsx
EXPORT_FILENAME_RE = re.compile(r"^(\d+)_(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})\.(xlsx|csv)$", re.I)

# Webhook posts in this channel are ingested automatically. The daily export
# script on the PC posts here; nobody needs to type !ingestmerits.
AUTO_INGEST_CHANNEL_ID = SCAN_INGEST_CHANNEL_ID


async def ingest_merits_file(attachment, server=None, dates_given=(), ingested_by=None, force=False):
    """
    Store one merits export. The server comes from `server`, else the number
    the tool puts at the start of the filename, else our own server.

    Returns (server, period_start, period_end, result, warnings).
    Raises ValueError with a readable message on bad input.
    """
    if server is None:
        m = re.match(r"(\d+)_", attachment.filename)
        server = m.group(1) if m else lb.DEFAULT_SERVER

    file_start, file_end = db.date_range_from_filename(attachment.filename)
    if len(dates_given) >= 2:
        period_start, period_end = dates_given[0], dates_given[1]
    elif len(dates_given) == 1:
        period_start, period_end = (file_start or SEASON_START), dates_given[0]
    else:
        period_start = file_start or SEASON_START
        period_end = file_end or datetime.now(UTC).date()

    if period_end < period_start:
        raise ValueError("The end date is before the start date.")
    # Every export in a season must share the season start, or windows (which
    # subtract one export from another) come out wrong. Refuse instead of
    # storing, so a leftover export from an earlier season can't land here.
    if period_start != SEASON_START:
        raise ValueError(
            f"Start date is {period_start}, but {season_cfg(DEFAULT_SEASON)['label']} "
            f"started {SEASON_START}. Not stored: export again from {SEASON_START}."
        )

    raw = await attachment.read()
    headers, rows = db.parse_scan_file(raw, attachment.filename)
    result = await db.ingest_period(
        season=merits_dataset(server),
        period_start=period_start,
        period_end=period_end,
        headers=headers,
        rows=rows,
        id_column=ID_COLUMN_MERITS,
        source_file=attachment.filename,
        ingested_by=ingested_by,
        force=force,
    )

    warnings = []
    if result["replaced"] is not None:
        warnings.append(f"↻ Replaced the existing export for {period_end}.")
    return server, period_start, period_end, result, warnings


async def ingest_merits_batch(channel, attachments, ingested_by, force=False):
    """Ingest several exports and post one summary embed."""
    lines, problems = [], []
    refresh_375 = False
    for att in attachments:
        try:
            server, start, end, result, warnings = await ingest_merits_file(
                att, ingested_by=ingested_by, force=force
            )
        except Exception as e:
            problems.append(f"❌ `{att.filename}` — {e}")
            continue
        refresh_375 = refresh_375 or server == lb.DEFAULT_SERVER
        note = " · " + " ".join(w.split(" ", 1)[0] for w in warnings) if warnings else ""
        lines.append(
            f"✅ **{lb.server_label(server)}** · {start} → {end} · "
            f"{result['rows']:,} players{note}"
        )
        problems.extend(f"{lb.server_label(server)}: {w}" for w in warnings
                        if w.startswith("⚠️"))

    embed = discord.Embed(
        title=f"📥 Merits exports — {len(lines)}/{len(attachments)} stored",
        description="\n".join(lines) or "*Nothing stored.*",
        color=discord.Color.green() if not problems else discord.Color.orange(),
    )
    if problems:
        embed.add_field(name="Problems", value="\n".join(problems)[:1024], inline=False)
    embed.set_footer(text=f"Season {season_cfg(DEFAULT_SEASON)['label']} · ↻ = replaced an earlier upload")
    await channel.send(embed=embed)

    if refresh_375:
        await load_375_cache()


@bot.command(name="ingestmerits", aliases=["im", "ingest375"])
@scan_admin()
async def ingest_merits_cmd(ctx, *args):
    """
    Upload merits exports (.xlsx or .csv). Attach one file or several.

        !ingestmerits                     server and dates from each filename
        !ingestmerits 357                 force a server (one file only)
        !ingestmerits 357 2026-09-03      explicit end date
        !ingestmerits 357 2026-08-28 2026-09-03
        !ingestmerits force               store it even if it looks incomplete

    Always export with the season start as the start date, so the files stay
    cumulative and windows work.
    """
    async with ctx.typing():
        attachments = ctx.message.attachments
        if not attachments:
            await ctx.send("❌ Attach the export file(s) to the same message.")
            return

        server = None
        dates_given = []
        force = any(a.lower() == "force" for a in args)
        for a in args:
            if a.lower() == "force":
                continue
            srv = lb.parse_server(a)
            # No count argument here, so a bare known number is a server
            if srv is None and a.strip().isdigit() and a.strip() in lb.SERVER_NAMES:
                srv = a.strip()
            if srv and srv != "all":
                server = srv
                continue
            try:
                dates_given.append(datetime.strptime(a.strip(), "%Y-%m-%d").date())
            except ValueError:
                await ctx.send(f"❌ Didn't understand `{a}`.")
                return

        if len(attachments) > 1:
            if server or dates_given:
                await ctx.send(
                    "❌ With several files, the server and dates come from each "
                    "filename. Drop the extra arguments, or upload one file at a time."
                )
                return
            await ingest_merits_batch(ctx.channel, attachments, str(ctx.author), force)
            return

        try:
            server, period_start, period_end, result, warnings = await ingest_merits_file(
                attachments[0], server=server, dates_given=dates_given,
                ingested_by=str(ctx.author), force=force,
            )
        except Exception as e:
            await ctx.send(f"❌ **Ingest failed:** {e}")
            return

        embed = discord.Embed(
            title=f"✅ Merits export stored — {lb.server_label(server)}",
            description=f"**{period_start}** → **{period_end}**",
            color=lb.server_color(server),
        )
        embed.add_field(name="Players", value=f"{result['rows']:,}", inline=True)
        embed.add_field(name="Columns", value=str(result["columns"]), inline=True)
        if warnings:
            embed.add_field(name="Notes", value="\n".join(warnings), inline=False)

        embed.set_footer(text=f"Dataset: {merits_dataset(server)} · !scans {merits_dataset(server)}")
        await ctx.send(embed=embed)

        if server == lb.DEFAULT_SERVER:
            await load_375_cache()


@bot.listen("on_message")
async def _auto_ingest_merits(message):
    """
    Ingest merits exports posted by a webhook (the daily export script).

    Bots ignore commands from webhooks, so the script can't type
    !ingestmerits; this does the same job for files that are named exactly
    as the in-game tool names them.
    """
    if message.webhook_id is None or message.channel.id != AUTO_INGEST_CHANNEL_ID:
        return
    exports = [a for a in message.attachments if EXPORT_FILENAME_RE.match(a.filename)]
    if not exports:
        return
    try:
        await ingest_merits_batch(
            message.channel, exports, f"webhook:{message.author.name}"
        )
    except Exception as e:
        await message.channel.send(f"❌ **Auto-ingest failed:** {e}")


# A daily scan as the PC's scan script names it: scan_2026-12-12.csv
SCAN_FILENAME_RE = re.compile(r"^scan_(\d{4}-\d{2}-\d{2})\.csv$", re.I)


@bot.listen("on_message")
async def _auto_ingest_scans(message):
    """
    Ingest daily scans posted by a webhook (the scan script on the PC), the
    same way !ingest does for a scan admin. Only files named
    scan_<YYYY-MM-DD>.csv are taken; they go into the current season.
    """
    if message.webhook_id is None or message.channel.id != AUTO_INGEST_CHANNEL_ID:
        return
    scans = [a for a in message.attachments if SCAN_FILENAME_RE.match(a.filename)]
    for att in scans:
        try:
            target = datetime.strptime(
                SCAN_FILENAME_RE.match(att.filename).group(1), "%Y-%m-%d"
            ).date()
            if target > datetime.now(UTC).date() + timedelta(days=1):
                raise ValueError(f"{target} is in the future.")
            raw = await att.read()
            headers, rows = db.parse_scan_csv(raw)
            result = await db.ingest_scan(
                season=DEFAULT_SEASON,
                scan_date=target,
                headers=headers,
                rows=rows,
                source_file=att.filename,
                ingested_by=f"webhook:{message.author.name}",
            )
        except Exception as e:
            await message.channel.send(f"❌ **Scan auto-ingest failed** (`{att.filename}`): {e}")
            continue
        embed = scan_ingest_embed(DEFAULT_SEASON, target, "read from the filename",
                                  result, att.filename)
        embed.set_footer(text="Posted by the scan script.")
        await message.channel.send(embed=embed)
    if scans:
        await refresh_season_cache()


# -----------------------------------------------------------------------------
# 2. WINDOW RESOLUTION for merits datasets
# -----------------------------------------------------------------------------

async def get_merits_window(server, window=None, include_excluded=False, season=None, strict=False):
    """
    Returns (table, label) for a server's merits data over a window.

    A window without data falls back to season to date; strict returns
    (None, reason) instead, so a zone never shows numbers from before it began.
    """
    dataset = merits_dataset(server, season)
    parsed = lb.parse_window(window) if window else None

    dates = await db.get_latest_dates(dataset, n=1)
    if not dates:
        return None, f"No merits export stored for {lb.server_label(server)} this season."
    newest = dates[0]
 
    # Season to date: the newest export already IS the season total
    if parsed is None or parsed[0] == "season":
        data = await db.materialize_period(dataset, ID_COLUMN_MERITS, end_date=newest)
        label = f"Season to date · through {newest}"
    else:
        base_date, end_date, label = await resolve_window_dates(dataset, window)
        if end_date is None and strict:
            return None, label
        if end_date is None:
            # Fall back rather than erroring, so a window that works on the
            # scans doesn't break a command just because merits lack history
            data = await db.materialize_period(
                dataset, ID_COLUMN_MERITS, end_date=newest
            )
            return (
                strip_excluded(data, ID_COLUMN_MERITS) if data and not include_excluded else data,
                f"Season to date · {label}",
            )
 
        data = await db.materialize_period(
            dataset, ID_COLUMN_MERITS, base_date=base_date, end_date=end_date
        )
 
    if data and not include_excluded:
        data = strip_excluded(data, ID_COLUMN_MERITS)
 
    return data, label


# -----------------------------------------------------------------------------
# Merits and T4/T5 deads come from the daily merits exports (always current).
# Mana still comes from the scans. These helpers let scan-based
# commands swap in export merits, falling back to the scan when a server has
# no export.
# -----------------------------------------------------------------------------

async def export_rows(season, window=None, servers=None):
    """
    lord_id -> {column: value} from the merits exports over the window
    (season to date when window is None).

    Returns (rows, label), or (None, reason) when none of the servers has an
    export, so callers can fall back to scan data. A player missing from an
    existing export (below 15M power, or not in the top 800 on both days)
    simply isn't in the dict.
    """
    servers = servers or [home_server(season)]
    out, label, reason = {}, None, None
    for server in servers:
        data, lbl = await get_merits_window(server, window, season=season)
        if data is None:
            reason = reason or lbl
            continue
        label = label or lbl
        headers, rows = lb.as_dicts(data)
        c_id = lb.find_col(headers, ID_COLUMN_MERITS)
        for r in rows:
            out[str(r.get(c_id, "")).strip()] = r
    return (out, label) if label else (None, reason or "no merits export stored")


def export_value(rows, lord_id, column):
    """One number from export_rows() output; 0 when the player isn't listed."""
    r = rows.get(str(lord_id).strip()) if rows else None
    if not r:
        return 0
    col = lb.find_col(list(r.keys()), column)
    return lb.to_int(r.get(col, 0)) if col else 0


async def merits_tables(servers, window, season):
    """
    Stack several servers' merits exports into one table, with a Tag column
    (the server's tag, e.g. NVR) and a Server column added to every row.

    Returns (table, servers_used, label); table is None when none had data.
    """
    headers, rows, used, label = None, [], [], None
    for server in servers:
        data, lbl = await get_merits_window(server, window, season=season)
        if not data:
            if len(servers) == 1:
                label = lbl
            continue
        h = [str(x).strip() for x in data[0]]
        if headers is None:
            headers = h + ["Tag", "Server"]
        idx = {name: i for i, name in enumerate(h)}
        tag = lb.SERVER_NAMES.get(server, server)
        for r in data[1:]:
            rows.append([r[idx[c]] if c in idx and idx[c] < len(r) else ""
                         for c in headers[:-2]] + [tag, server])
        used.append(server)
        label = label or lbl
    if headers is None:
        return None, [], label or "No merits exports stored this season."
    return [headers] + rows, used, label

# -----------------------------------------------------------------------------
# 3. SCAN LEADERBOARDS — one engine, thin wrappers
# -----------------------------------------------------------------------------

async def run_scan_leaderboard(ctx, args, *, title, emoji, value, unit="",
                               top=True, min_power=25_000_000,
                               detail=None, extra_cols=None,
                               default_server=lb.DEFAULT_SERVER):
    """
    Generic scan-based leaderboard.

    value: column name, list of columns (summed), or callable(get) -> int
    detail: optional fn(entry) -> str, rendered under each line
    """
    if not await channel_allowed(ctx):
        return

    async with ctx.typing():
        opts, unknown = lb.parse_args(
            args, SEASON_SHEETS, DEFAULT_SEASON, default_server=default_server
        )
        if unknown:
            await ctx.send(
                f"❌ Didn't understand `{unknown[0]}`.\n"
                f"Servers: {', '.join(lb.SERVER_NAMES)} or `all` · "
                f"Windows: `7d`, `2w`, `season` · Seasons: {', '.join(SEASON_SHEETS)}"
            )
            return

        win = await get_window_data(opts["season"], opts["window"])
        if win is None:
            await ctx.send(
                f"❌ Not enough scan history. Check `!scans {opts['season']}`."
            )
            return

        gains = lb.materialize_gains(win["latest"], win["prev"], id_col="lord_id")

        try:
            entries, total = lb.rank_table(
                gains,
                value,
                server=opts["server"],
                min_power=min_power,
                top=top,
                limit=opts["limit"],
                extra_cols=extra_cols,
            )
        except ValueError as e:
            await ctx.send(f"❌ {e}")
            return

        if not entries:
            await ctx.send(
                f"📭 No players matched — {lb.server_label(opts['server'])}, "
                f"≥{lb.fmt(min_power)} power."
            )
            return

        direction = "Top" if top else "Lowest"
        subtitle = (
            f"**{lb.server_label(opts['server'])}** · {win['label']}\n"
            f"*≥{lb.fmt(min_power)} power · {total:,} players eligible*"
        )
        footer = f"{win['prev_title']} → {win['latest_title']}"

        await lb.send_leaderboard(
            ctx,
            title=f"{emoji} {direction} {len(entries)} — {title}",
            subtitle=subtitle,
            footer=footer,
            color=lb.server_color(opts["server"]),
            entries=entries,
            unit=unit,
            show_detail=detail,
            medals=top,
        )


# --- Scan command wrappers ---------------------------------------------------

def _dead_req_detail(e):
    req = dead_requirement(e["power"])
    pct = (e["value"] / req * 100) if req else 0
    icon = "✅" if pct >= 100 else ("🟡" if pct >= 75 else "🔴")
    return f"   └ {icon} `{pct:.0f}%` of {lb.fmt(req)} required"


# Felix 12-21: deads are T4 + T5 Deaths from the daily export (only tracks T4/T5)
def t45_deads(get):
    return get("T4 Deaths") + get("T5 Deaths")


@bot.command(aliases=["td"])
async def topdeads(ctx, *args):
    """!topdeads [server] [count] [window] — e.g. !topdeads 357 50 7d. T4/T5 only, from the daily export."""
    await run_merits_leaderboard(ctx, args, title="T4/T5 Deads (only tracks T4/T5)", emoji="💀",
                                 value=t45_deads, top=True, min_power=25_000_000,
                                 detail=_dead_req_detail if DEAD_REQUIREMENTS else None)


@bot.command(aliases=["ld"])
async def lowdeads(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="T4/T5 Deads (only tracks T4/T5)", emoji="🔻",
                                 value=t45_deads, top=False,
                                 min_power=50_000_000,
                                 detail=_dead_req_detail if DEAD_REQUIREMENTS else None)


@bot.command(aliases=["tm"])
async def topmerits(ctx, *args):
    """!topmerits [server] [count] [window] — e.g. !topmerits 357 50. From the daily export."""
    await run_merits_leaderboard(ctx, args, title="Merits", emoji="🧠",
                                 value="Total Merits", top=True,
                                 min_power=25_000_000)


@bot.command(aliases=["lm"])
async def lowmerits(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Merits", emoji="🔻",
                                 value="Total Merits", top=False,
                                 min_power=50_000_000)


@bot.command(aliases=["tmana"])
async def topmana(ctx, *args):
    await run_scan_leaderboard(ctx, args, title="Mana Gathered", emoji="💧",
                               value="mana", top=True)


@bot.command()
async def topefficiency(ctx, *args):
    """Merits per million power — who punches above their weight. From the daily export."""
    def ratio(get):
        power = get("Historical Highest Power")
        return round(get("Total Merits") / (power / 1_000_000)) if power else 0

    await run_merits_leaderboard(ctx, args, title="Merits per 1M Power",
                                 emoji="📊", value=ratio, top=True,
                                 min_power=50_000_000)


# -----------------------------------------------------------------------------
# 4. MERITS-SHEET LEADERBOARDS
# -----------------------------------------------------------------------------

async def run_merits_leaderboard(ctx, args, *, title, emoji, value, unit="",
                                 top=True, min_power=50_000_000, detail=None,
                                 extra_cols=None):
    if not await channel_allowed(ctx):
        return

    async with ctx.typing():
        opts, unknown = lb.parse_args(args, SEASON_SHEETS, DEFAULT_SEASON)
        if unknown:
            await ctx.send(f"❌ Didn't understand `{unknown[0]}`.")
            return

        server = opts["server"]          # None means "all"
        servers = [server] if server else list(lb.SERVER_NAMES)
        data, used, label = await merits_tables(servers, opts["window"], opts["season"])
        if data is None:
            await ctx.send(f"❌ {label}")
            return

        try:
            entries, total = lb.rank_table(
                data,
                value,
                id_col="Character ID",
                name_col="Character Name",
                alliance_col="Tag",
                power_col="Historical Highest Power",
                server_col=None,
                min_power=min_power,
                top=top,
                limit=opts["limit"],
                extra_cols=extra_cols,
            )
        except ValueError as e:
            await ctx.send(f"❌ {e}")
            return

        if not entries:
            await ctx.send("📭 No players matched those filters.")
            return

        direction = "Top" if top else "Lowest"
        scope = (lb.server_label(server) if server else
                 "All servers (" + ", ".join(lb.SERVER_NAMES.get(x, x) for x in used) + ")")
        subtitle = (
            f"**{scope}** · {label}\n"
            f"*≥{lb.fmt(min_power)} power · {total:,} players eligible*"
        )

        await lb.send_leaderboard(
            ctx,
            title=f"{emoji} {direction} {len(entries)} — {title}",
            subtitle=subtitle,
            footer=("Merits export · " + (merits_dataset(server, opts["season"]) if server
                                          else f"{len(used)} servers")),
            color=lb.server_color(server) if server else 0x2F3136,
            entries=entries,
            unit=unit,
            show_detail=detail,
            medals=top,
        )


# --- Merits command wrappers -------------------------------------------------

@bot.command(aliases=["topinfantry"])
async def topinf(ctx, *args):
    """!topinf [server] [count] [window] — e.g. !topinf 357 25 7d"""
    await run_merits_leaderboard(ctx, args, title="Infantry Merits",
                                 emoji="⚔️", value="Infantry Only")


@bot.command(aliases=["lowinfantry"])
async def lowinf(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Infantry Merits",
                                 emoji="⚔️", value="Infantry Only", top=False)


@bot.command(aliases=["topcavalry"])
async def topcav(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Cavalry Merits",
                                 emoji="🐎", value="Cavalry Only")


@bot.command(aliases=["lowcavalry"])
async def lowcav(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Cavalry Merits",
                                 emoji="🐎", value="Cavalry Only", top=False)


@bot.command(aliases=["topmarksman", "toparchers"])
async def toparcher(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Archer Merits",
                                 emoji="🏹", value="Marksman Only")


@bot.command(aliases=["lowmarksman", "lowarchers"])
async def lowarcher(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Archer Merits",
                                 emoji="🏹", value="Marksman Only", top=False)


@bot.command(aliases=["topmagic", "topmages"])
async def topmage(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Magic Merits",
                                 emoji="🪄", value="Magic Only")


@bot.command(aliases=["lowmagic", "lowmages"])
async def lowmage(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Magic Merits",
                                 emoji="🪄", value="Magic Only", top=False)


def _healing_detail(e):
    """One quiet line under each player: units healed. T4 only when they healed any."""
    parts = [f"{lb.fmt(e.get('t5', 0))} T5"]
    if e.get("t4"):
        parts.append(f"{lb.fmt(e['t4'])} T4")
    return f"-# └ ❤️ {' · '.join(parts)} healed"


def _healing_mana(get):
    """Rank by mana spent, so T5 healing counts for what it actually costs."""
    return int(get("T5 Healed") * MANA_PER_T5 + get("T4 Healed") * MANA_PER_T4)


@bot.command(aliases=["toprsshealing", "toprssheals", "topheal375"])
async def toprssheal(ctx, *args):
    """!toprssheal [server] [count] [window] — ranked by mana spent healing."""
    await run_merits_leaderboard(
        ctx, args, title="RSS Healing (mana spent)", emoji="🧪",
        value=_healing_mana, unit=" mana", detail=_healing_detail,
        extra_cols={"t5": "T5 Healed", "t4": "T4 Healed"},
    )


@bot.command(aliases=["lowrsshealing", "lowrssheals"])
async def lowrssheal(ctx, *args):
    await run_merits_leaderboard(
        ctx, args, title="RSS Healing (mana spent)", emoji="🧪",
        value=_healing_mana, unit=" mana", top=False, detail=_healing_detail,
        extra_cols={"t5": "T5 Healed", "t4": "T4 Healed"},
    )


@bot.command(aliases=["topbuildtime"])
async def topbuild(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Build Time", emoji="🔨",
                                 value="Build Time")


@bot.command(aliases=["lowbuildtime"])
async def lowbuild(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Build Time", emoji="🔨",
                                 value="Build Time", top=False)


@bot.command(aliases=["topdestruction", "topdestruct"])
async def topdest(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Destruction", emoji="🧨",
                                 value="Destruction Time")


@bot.command(aliases=["lowdestruction", "lowdestruct"])
async def lowdest(ctx, *args):
    await run_merits_leaderboard(ctx, args, title="Destruction", emoji="🧨",
                                 value="Destruction Time", top=False)


@bot.command(aliases=["topenemy", "toprealmerits"])
async def topreal(ctx, *args):
    """Merits earned against actual enemies."""
    await run_merits_leaderboard(ctx, args, title="Enemy (Real) Merits",
                                 emoji="🎯", value="Enemy Merits")


@bot.command(aliases=["toptraded", "traders"])
async def toptraders(ctx, *args):
    """
    Total Merits minus Enemy Merits — merits NOT earned against enemies.

        !toptraders            375
        !toptraders 357 25     server 357, top 25
        !toptraders 357 7d     last 7 days
    """
    def traded(get):
        return max(0, get("Total Merits") - get("Enemy Merits"))

    def detail(e):
        pct = (e["value"] / e["total"] * 100) if e.get("total") else 0
        return (f"   └ Total `{lb.fmt(e.get('total', 0))}` · "
                f"Enemy `{lb.fmt(e.get('enemy', 0))}` · **{pct:.0f}% traded**")

    if not await channel_allowed(ctx):
        return

    async with ctx.typing():
        opts, unknown = lb.parse_args(args, SEASON_SHEETS, DEFAULT_SEASON)
        if unknown:
            await ctx.send(f"❌ Didn't understand `{unknown[0]}`.")
            return

        server = opts["server"] or lb.DEFAULT_SERVER
        data, label = await get_merits_window(server, opts["window"], season=opts["season"])
        if data is None:
            await ctx.send(f"❌ {label}")
            return

        entries, total = lb.rank_table(
            data, traded,
            id_col="Character ID",
            name_col="Character Name",
            power_col="Historical Highest Power",
            server_col=None,
            min_power=50_000_000,
            top=True,
            limit=opts["limit"],
            drop_zero=True,
            extra_cols={"total": "Total Merits", "enemy": "Enemy Merits"},
        )

        if not entries:
            await ctx.send("📭 No players matched those filters.")
            return

        await lb.send_leaderboard(
            ctx,
            title=f"🤝 Top {len(entries)} — Traded Merits",
            subtitle=(
                f"**{lb.server_label(server)}** · {label}\n"
                f"*Total merits minus enemy merits · {total:,} eligible*"
            ),
            footer=f"Merits export · {merits_dataset(server, opts['season'])}",
            color=lb.server_color(server),
            entries=entries,
            show_detail=detail,
        )

@bot.command(name="exclude")
@scan_admin()
async def exclude_cmd(ctx, lord_id: str, *, reason: str = None):
    """
    Permanently exclude an account from all stats.
 
        !exclude 12345678
        !exclude 12345678 dead account, no activity since July
    """
    lid = lord_id.strip()
    if not lid.isdigit():
        await ctx.send("❌ That doesn't look like a Lord ID.")
        return
 
    # Try to find their name so the confirmation is readable
    name = None
    cached = bot_cache["seasons"].get(DEFAULT_SEASON)
    if cached:
        headers = cached["latest"][0]
        lower = [str(h).strip().lower() for h in headers]
        if "lord_id" in lower and "name" in lower:
            i_id, i_name = lower.index("lord_id"), lower.index("name")
            for r in cached["latest"][1:]:
                if i_id < len(r) and str(r[i_id]).strip() == lid:
                    name = str(r[i_name]).strip() if i_name < len(r) else None
                    break
 
    await db.add_exclusion(lid, reason, str(ctx.author))
    await refresh_exclusions()
 
    embed = discord.Embed(
        title="🚫 Account excluded",
        description=f"**{name or 'Unknown'}** — `{lid}`",
        color=discord.Color.orange(),
    )
    if reason:
        embed.add_field(name="Reason", value=reason, inline=False)
    embed.set_footer(
        text=f"{len(EXCLUDED_IDS)} account(s) excluded · undo with !unexclude {lid}"
    )
    await ctx.send(embed=embed)
 
 
@bot.command(name="unexclude", aliases=["include"])
@scan_admin()
async def unexclude_cmd(ctx, lord_id: str):
    """Put an account back into the stats."""
    lid = lord_id.strip()
    removed = await db.remove_exclusion(lid)
    await refresh_exclusions()
 
    if removed:
        await ctx.send(f"✅ `{lid}` is counted again. "
                       f"({len(EXCLUDED_IDS)} still excluded.)")
    else:
        await ctx.send(f"ℹ️ `{lid}` wasn't on the exclusion list.")
 
 
@bot.command(name="excluded", aliases=["exclusions"])
async def excluded_cmd(ctx):
    """Show the exclusion list."""
    if not await channel_allowed(ctx):
        return
 
    rows = await db.list_exclusions()
    if not rows:
        await ctx.send("✅ No accounts are excluded.")
        return
 
    lines = []
    for r in rows:
        reason = f" — *{r['reason']}*" if r["reason"] else ""
        lines.append(f"`{r['lord_id']}`{reason}")
 
    embed = discord.Embed(
        title=f"🚫 Excluded accounts ({len(rows)})",
        description="\n".join(lines[:40]),
        color=discord.Color.orange(),
    )
    if len(rows) > 40:
        embed.description += f"\n*...and {len(rows) - 40} more.*"
    embed.set_footer(text="These are removed from every leaderboard and total.")
    await ctx.send(embed=embed)

@bot.command(name="deadcheck", aliases=["reqs", "deadreq"])
async def deadcheck(ctx, *args, min_power=50_000_000):
    """
    Season dead requirement , worst first.

        !deadcheck           375, everyone under 100%
        !deadcheck 50        show 50
        !deadcheck 357       another server
        !deadcheck done      everyone who has met it
    """
    if not await channel_allowed(ctx):
        return

    if not DEAD_REQUIREMENTS:
        await ctx.send("ℹ️ There's no dead requirement this season.")
        return

    async with ctx.typing():
        MIN_POWER_DEADCHECK = 50_000_000   # skip farms

        show_done = any(str(a).strip().lower() == "done" for a in args)

        opts, unknown = lb.parse_args(args, SEASON_SHEETS, DEFAULT_SEASON,
                                      default_limit=25)
        if unknown:
            await ctx.send(f"❌ Didn't understand `{unknown[0]}`.")
            return

        # Always season to date — the requirement is seasonal
        win = await get_window_data(opts["season"], None)
        if win is None:
            await ctx.send(f"❌ Not enough scan history. Try `!scans {opts['season']}`.")
            return

        gains = lb.materialize_gains(win["latest"], win["prev"], id_col="lord_id")
        headers, rows = lb.as_dicts(gains)
        c_id   = lb.find_col(headers, "lord_id")
        c_name = lb.find_col(headers, "name")
        c_tag  = lb.find_col(headers, "alliance_tag", "alliance")
        c_srv  = lb.find_col(headers, "home_server")
        c_pow  = lb.find_col(headers, "highest_power")
        c_dead = lb.find_col(headers, "units_dead")

        entries = []
        for r in rows:
            if opts["server"] and c_srv:
                sid = "".join(ch for ch in str(r.get(c_srv, "")) if ch.isdigit())
                if sid != str(opts["server"]):
                    continue
            power = lb.to_int(r.get(c_pow, 0))
            if power < MIN_POWER_DEADCHECK:
                continue
            deads = lb.to_int(r.get(c_dead, 0))
            req = dead_requirement(power)
            pct = (deads / req * 100) if req else 0
            if show_done != (pct >= 100):
                continue
            entries.append({
                "lord_id": str(r.get(c_id, "")).strip(),
                "name": str(r.get(c_name, "?")).strip() or "?",
                "alliance": str(r.get(c_tag, "")).strip(),
                "power": power,
                "value": deads,
                "req": req,
                "pct": pct,
            })

        if not entries:
            await ctx.send(
                "✅ Everyone has met the requirement." if not show_done
                else "📭 Nobody has met it yet."
            )
            return

        entries.sort(key=lambda e: e["pct"], reverse=show_done)
        total = len(entries)
        entries = entries[:opts["limit"]]

        def line(i, e):
            icon = "✅" if e["pct"] >= 100 else ("🟡" if e["pct"] >= 75 else "🔴")
            tag = f"`[{e['alliance']}]` " if e["alliance"] else ""
            return (f"{icon} {tag}**{e['name']}** — `{e['pct']:.0f}%`\n"
                    f"   └ {lb.fmt(e['value'])} / {lb.fmt(e['req'])} · "
                    f"{lb.fmt(e['power'])} power")

        await lb.send_leaderboard(
            ctx,
            title=("✅ Requirement met" if show_done else "💀 Behind on dead requirement"),
            subtitle=(f"**{lb.server_label(opts['server'])}** · Season to date\n"
                      f"*{total:,} player(s) ≥{lb.fmt(MIN_POWER_DEADCHECK)} power · "
                      f"{dead_requirement_text()}*"),
            footer=f"{win['prev_title']} → {win['latest_title']}",
            color=lb.server_color(opts["server"]),
            entries=entries,
            show_detail=None,
        )
        return

@bot.command()
async def mana(ctx, lord_id: str, season: str = DEFAULT_SEASON):
    if not await channel_allowed(ctx):
        return

    async with ctx.typing():
        try:
            season = season.lower()
            lord_id = lord_id.strip()
            if season not in SEASON_SHEETS:
                await ctx.send(f"❌ Invalid season. Options: {', '.join(SEASON_SHEETS.keys())}")
                return

            cached = bot_cache["seasons"].get(season)
            if not cached:
                await ctx.send(await season_not_ready_msg(season))
                return

            data_latest  = cached["latest"]
            data_oldest  = cached["oldest"]
            latest_title = cached["latest_title"]
            oldest_title = cached["oldest_title"]

            headers = [str(h).strip().lower() for h in data_latest[0]]

            def col(name, fallback):
                """Column by its header; the old fixed position if the header is missing."""
                return headers.index(name) if name in headers else fallback

            id_idx       = col("lord_id", 0)
            name_idx     = col("name", 1)
            alliance_idx = col("alliance_tag", 3)
            server_idx   = col("home_server", 5)
            mana_idx     = col("mana", 26)

            def cell(row, i):
                return str(row[i]).strip() if i < len(row) else ""

            oldest_lookup = {cell(r, id_idx): r for r in data_oldest[1:] if len(r) > mana_idx}
            row_latest = next((r for r in data_latest[1:] if cell(r, id_idx) == lord_id), None)
            row_oldest = oldest_lookup.get(lord_id)

            if not row_latest or not row_oldest:
                await ctx.send("❌ Lord ID not found in both the start and end of this season.")
                return

            def gain(row, old_row):
                return lb.to_int(cell(row, mana_idx)) - lb.to_int(cell(old_row, mana_idx))

            # Rank among our own server, leaving out excluded accounts
            home = home_server(season)
            home_gains = []
            for row in data_latest[1:]:
                l_id = cell(row, id_idx)
                if l_id in EXCLUDED_IDS and l_id != lord_id:
                    continue
                if "".join(ch for ch in cell(row, server_idx) if ch.isdigit()) != home:
                    continue
                old_row = oldest_lookup.get(l_id)
                if old_row:
                    home_gains.append((l_id, gain(row, old_row)))

            home_gains.sort(key=lambda x: x[1], reverse=True)
            rank = next((i + 1 for i, (lid, _) in enumerate(home_gains) if lid == lord_id), None)

            mana_gain = gain(row_latest, row_oldest)
            name = cell(row_latest, name_idx)
            alliance = cell(row_latest, alliance_idx)
            home_tag = lb.SERVER_NAMES.get(home, home)

            embed = discord.Embed(
                title=f"🌿 Mana : {season.upper()}",
                description=f"Total gain from **{oldest_title}** to **{latest_title}**",
                color=discord.Color.blue()
            )
            embed.add_field(name="Lord", value=f"[{alliance}] {name}", inline=True)
            embed.add_field(
                name="💧 Mana gathered",
                value=(f"Total: **{mana_gain:,}**\n"
                       f"*You gathered mana worth **${mana_dollars(mana_gain):,}*** "),
                inline=False
            )

            if rank:
                embed.add_field(name=f"🏅 {home_tag} Rank", value=f"#{rank} / {len(home_gains)}", inline=True)
            else:
                embed.set_footer(text=f"ℹ️ Player is not in {home_tag}.")

            await ctx.send(embed=embed)

        except Exception as e:
            await ctx.send(f"❌ Error: {e}")

@bot.command()
async def groupstats(ctx, *args):
    
    if not await channel_allowed(ctx):
        return

    
    try:
        season, window, unknown = split_args(args, SEASON_SHEETS)
        if unknown:
            await ctx.send(
                f"❌ Didn't understand `{unknown[0]}`.\n"
                f"Seasons: {', '.join(SEASON_SHEETS)} · "
                f"Windows: `7d`, `on:2026-09-02`, `2026-09-01..2026-09-04`"
            )
            return

        win = await get_window_data(season, window)
        if win is None:
            await ctx.send(f"❌ Not enough scan history. Try `!scans {season}`.")
            return

        data_latest  = win["latest"]
        data_prev    = win["prev"]
        latest_title = win["latest_title"]
        prev_title   = win["prev_title"]
        headers = data_latest[0]

        def find_idx(name, fallback):
            if name in headers: return headers.index(name)
            for i, h in enumerate(headers):
                if name.lower() in h.lower(): return i
            return fallback

        def to_int(val):
            try:
                v = str(val).replace(',', '').replace(' ', '').strip()
                return int(v) if v not in ("", "-") else 0
            except: return 0

        # Indices (Using robust header lookups matching your working commands)
        id_idx     = find_idx("lord_id", 0)
        name_idx   = find_idx("name", 1)
        power_idx  = find_idx("highest_power", 2)
        merits_idx = find_idx("merits", 11) 

        max_needed_idx = max(merits_idx, power_idx)

        prev_map = {
            str(row[id_idx]).strip(): row for row in data_prev[1:]
            if len(row) > max_needed_idx and str(row[id_idx]).strip()
        }

        group_data = {
            "Sun":  {"power": 0, "deads": 0, "merits": 0, "players": []},
            "Moon": {"power": 0, "deads": 0, "merits": 0, "players": []}
        }

        # Merits from the daily export (always current); scan only as fallback
        em, em_label = await export_rows(season, window)

        for row in data_latest[1:]:
            if len(row) <= max_needed_idx: continue
            lid = (row[id_idx] or "").strip()
            group = TEAM_ROSTER.get(lid)
            if not group: continue 

            prev_row = prev_map.get(lid)
            if prev_row is None: continue

            # Safely calculate gains with a floor of 0 to prevent sheet correction bugs
            # T4/T5 deads from the export (Felix 12-21); no export, no deads
            deads_gain  = export_value(em, lid, "T4 Deaths") + export_value(em, lid, "T5 Deaths")
            merits_gain = (export_value(em, lid, "Total Merits") if em is not None else
                           max(0, to_int(row[merits_idx]) - to_int(prev_row[merits_idx])))

            p_gain = {
                "name": row[name_idx],
                "power": to_int(row[power_idx]),
                "deads": deads_gain,
                "merits": merits_gain
            }

            g_stats = group_data[group]
            g_stats["power"]  += p_gain["power"]
            g_stats["deads"]  += p_gain["deads"]
            g_stats["merits"] += p_gain["merits"]
            g_stats["players"].append(p_gain)

        # UI FORMATTING
        def format_group_section(name, emoji, stats):
            power = stats["power"]
            merits = stats["merits"]
            efficiency = (merits / power * 100) if power > 0 else 0
            
            def fmt(num):
                if num >= 1_000_000_000: return f"{num / 1_000_000_000:.2f}B"
                elif num >= 1_000_000: return f"{num / 1_000_000:.2f}M"
                elif num >= 1_000: return f"{num / 1_000:.1f}K"
                return str(num)
            
            stats_block = (
                f"```yaml\n"
                f"Power:  {fmt(power)}\n"
                f"Merits: {fmt(merits)}\n"
                f"T4/T5 deads: {fmt(stats['deads'])}\n"
                f"Eff:    {efficiency:.2f}%\n"
                f"```"
            )

            # Top Performers Block
            top_players = sorted(stats["players"], key=lambda x: x["merits"], reverse=True)[:3]
            medals = ["🥇", "🥈", "🥉"]
            top_str = ""
            for i, p in enumerate(top_players):
                raw_name = p['name']
                display_name = raw_name[:12] + ".." if len(raw_name) > 12 else raw_name
                top_str += f"{medals[i]} **{display_name}**\n└ `{fmt(p['merits'])}` Merits\n"

            # Discord rejects an empty field, e.g. a window where nobody played
            return f"{emoji} __**GROUP {name.upper()}**__", stats_block, top_str or "—"

        # Create Single Embed
        embed = discord.Embed(
            title="📊 Group Stats - Sun vs Moon",
            description=((f"**{em_label}**\n*Merits and deads from the daily export*\n" if em is not None
                          else f"**Comparing:** `{prev_title}` ➔ `{latest_title}`\n")
                         + "▬" * 15),
            color=0x2f3136
        )

        # Sun Group Fields
        title_s, stats_s, top_s = format_group_section("Sun", "☀️", group_data["Sun"])
        embed.add_field(name=title_s, value=stats_s, inline=True)
        embed.add_field(name="⭐ TOP PERFORMERS", value=top_s, inline=True)
        
        # Spacer Field
        embed.add_field(name="\u200b", value="▬" * 30, inline=False)

        # Moon Group Fields
        title_m, stats_m, top_m = format_group_section("Moon", "🌙", group_data["Moon"])
        embed.add_field(name=title_m, value=stats_m, inline=True)
        embed.add_field(name="⭐ TOP PERFORMERS", value=top_m, inline=True)

        embed.set_footer(text="If you read this, sun sucks.")
        embed.timestamp = datetime.now(UTC) 

        await ctx.send(embed=embed)

    except Exception as e:
        await ctx.send(f"❌ **Error:** {e}")
        
@bot.command(aliases=['grouplb', 'gl'])
async def groupleaderboard(ctx, *args):
    async with ctx.typing():

        if not await channel_allowed(ctx):
            return


        try:
            season, window, unknown = split_args(args, SEASON_SHEETS)
            if unknown:
                await ctx.send(
                    f"❌ Didn't understand `{unknown[0]}`.\n"
                    f"Seasons: {', '.join(SEASON_SHEETS)} · "
                    f"Windows: `7d`, `on:2026-09-02`, `2026-09-01..2026-09-04`"
                )
                return
    
            win = await get_window_data(season, window)
            if win is None:
                await ctx.send(f"❌ Not enough scan history. Try `!scans {season}`.")
                return
    
            data_latest  = win["latest"]
            data_prev    = win["prev"]
            latest_title = win["latest_title"]
            prev_title   = win["prev_title"]
            headers = data_latest[0]

            def find_idx(name):
                for i, h in enumerate(headers):
                    if name.lower() in h.lower():
                        return i
                raise ValueError(f"Required column matching '{name}' not found.")

            def to_int(val):
                try:
                    v = str(val).replace(',', '').replace(' ', '').strip()
                    return int(v) if v not in ("", "-") else 0
                except:
                    return 0

            id_idx     = find_idx("lord_id")
            name_idx   = find_idx("name")
            merits_idx = find_idx("merits")
            dead_idx   = find_idx("units_dead")
            max_needed_idx = max(id_idx, name_idx, merits_idx, dead_idx)

            prev_map = {
                str(row[id_idx]).strip(): row for row in data_prev[1:]
                if len(row) > max_needed_idx and str(row[id_idx]).strip()
            }

            # Merits and infantry from the daily export, over the same window
            em, em_label = await export_rows(season, window)

            inf_map = {}
            if em is None and bot_cache.get("375_data"):
                data_375 = bot_cache["375_data"]
                headers_375 = data_375[0]
                id_col_375 = headers_375.index("Character ID")
                inf_col_375 = headers_375.index("Infantry Only")
                for r in data_375[1:]:
                    if len(r) > max(id_col_375, inf_col_375):
                        inf_map[str(r[id_col_375]).strip()] = to_int(r[inf_col_375])

            sun_players = []
            moon_players = []

            for row in data_latest[1:]:
                if len(row) <= max_needed_idx:
                    continue

                lid = str(row[id_idx] or "").strip()
                group = TEAM_ROSTER.get(lid)
                if not group:
                    continue

                prev_row = prev_map.get(lid)
                if prev_row is None:
                    continue

                if em is not None:
                    merits_gain = export_value(em, lid, "Total Merits")
                    inf_val = export_value(em, lid, "Infantry Only")
                else:
                    merits_gain = max(0, to_int(row[merits_idx]) - to_int(prev_row[merits_idx]))
                    inf_val = inf_map.get(lid, 0)
                # T4/T5 deads from the export when there is one (Felix 12-21)
                deads_gain  = (export_value(em, lid, "T4 Deaths") + export_value(em, lid, "T5 Deaths")
                               if em is not None else
                               max(0, to_int(row[dead_idx]) - to_int(prev_row[dead_idx])))

                score = (merits_gain * 1) + (inf_val * 2) + (deads_gain * 5)

                p_data = {
                    "name": row[name_idx],
                    "score": score,
                    "merits": merits_gain,
                    "infantry": inf_val,
                    "deads": deads_gain
                }

                if group == "Sun":
                    sun_players.append(p_data)
                elif group == "Moon":
                    moon_players.append(p_data)

            sun_players.sort(key=lambda x: x["score"], reverse=True)
            moon_players.sort(key=lambda x: x["score"], reverse=True)

            def fmt(num):
                if num >= 1_000_000:
                    return f"{num/1_000_000:.2f}M"
                elif num >= 1_000:
                    return f"{num/1_000:.1f}K"
                return str(num)

            RANK_ICONS = {1: "🥇", 2: "🥈", 3: "🥉"}

            def build_team_description(team_players):
                """Plain markdown list instead of a code block — code blocks render
                emoji at a different width than text, which is what was causing the
                jagged/misaligned columns in the old output."""
                if not team_players:
                    return "*No qualifying players this period.*"
                lines = []
                for i, p in enumerate(team_players[:10], 1):
                    icon = RANK_ICONS.get(i, f"`#{i}`")
                    name = str(p['name'])[:18]
                    lines.append(f"{icon} **{name}** — `{fmt(p['score'])} pts`")
                    lines.append(f"> 🧠 {fmt(p['merits'])}  ⚔️ {fmt(p['infantry'])}  💀 {fmt(p['deads'])}")
                return "\n".join(lines)

            sun_total = sum(p['score'] for p in sun_players)
            moon_total = sum(p['score'] for p in moon_players)

            if sun_total > moon_total:
                lead_text = f"🌞 Sun leads by **{fmt(sun_total - moon_total)}**"
            elif moon_total > sun_total:
                lead_text = f"🌙 Moon leads by **{fmt(moon_total - sun_total)}**"
            else:
                lead_text = "⚖️ Dead even"

            # --- Header embed: comparison window, scoring key, overall lead ---
            header_embed = discord.Embed(
                title="🏆 Group Leaderboard — Sun vs Moon",
                description=(
                    (f"**{em_label}**\n" if em is not None else f"**{prev_title}**  ➜  **{latest_title}**\n")
                    + f"Scoring: 🧠 Merits ×1 · ⚔️ Infantry ×2 · 💀 T4/T5 deads ×5\n\n"
                    f"{lead_text}"
                ),
                color=0x2F3136
            )
            header_embed.set_footer(
                text=f"Top 10 shown · {len(sun_players)} Sun · {len(moon_players)} Moon tracked"
            )
            header_embed.timestamp = datetime.now(UTC)

            # --- One colored embed per team instead of two fields crammed into one ---
            sun_embed = discord.Embed(
                title=f"🌞 Team Sun — {fmt(sun_total)} pts",
                description=build_team_description(sun_players),
                color=0xF5A623  # gold
            )

            moon_embed = discord.Embed(
                title=f"🌙 Team Moon — {fmt(moon_total)} pts",
                description=build_team_description(moon_players),
                color=0x5865F2  # indigo
            )

            # NOTE: sending multiple embeds in one message requires discord.py >= 2.0
            await ctx.send(embeds=[header_embed, sun_embed, moon_embed])

        except Exception as e:
            await ctx.send(f"❌ **Error:** {e}")
        
@bot.command(aliases=['xppvsraz', 'duel2'])
async def duel_xpp_raz(ctx, season: str = DEFAULT_SEASON):
    """Custom asymmetric 1v1 Challenge: xpp vs raz"""
    if not await channel_allowed(ctx):
        return

    async with ctx.typing():
        try:
            season = season.lower()
            if season not in SEASON_SHEETS:
                await ctx.send(f"❌ Invalid season. Options: {', '.join(SEASON_SHEETS.keys())}")
                return

            # 1. CACHE CHECK: Ensure background task has synced both sheets
            if season not in bot_cache["seasons"] or bot_cache.get("375_data") is None:
                await ctx.send(await season_not_ready_msg(season))
                return

            # 2. LOAD DATA DIRECTLY FROM CACHE
            data_latest = bot_cache["seasons"][season]["latest"]
            data_prev   = bot_cache["seasons"][season]["prev"]
            latest_title = bot_cache["seasons"][season]["latest_title"]
            prev_title   = bot_cache["seasons"][season]["prev_title"]
            headers = data_latest[0]

            id_idx = headers.index("lord_id") if "lord_id" in headers else 0
            name_idx = 1
            merits_idx = headers.index("merits")

            prev_map = {row[id_idx].strip(): row for row in data_prev[1:] if len(row) > merits_idx}
            em, _ = await export_rows(season)   # merits from the daily export

            # 3. LOAD SERVER 375 DATA FROM CACHE (For Magic)
            data_375 = bot_cache["375_data"]
            headers_375 = data_375[0]
            
            id_col_375 = headers_375.index("Character ID")
            magic_col_375 = headers_375.index("Magic Only")

            def to_int(v):
                try:
                    val = str(v).replace(",", "").strip()
                    return int(val) if val not in ("-", "") else 0
                except:
                    return 0
            
            # Map Character ID -> Magic Merits
            magic_map = {str(r[id_col_375]).strip(): to_int(r[magic_col_375]) for r in data_375[1:] if len(r) > magic_col_375}

            # 4. CONTENDERS SETUP
            p1_id = "15500649" # xpp
            p2_id = "5751068"  # raz
            
            contenders = {
                p1_id: {"display": "xpp", "emoji": "🔵"},
                p2_id: {"display": "raz", "emoji": "🔴"}
            }
            
            results = {}

            # 5. CALCULATE SCORES
            for row in data_latest[1:]:
                lid = str(row[id_idx]).strip()
                if lid in contenders:
                    prev_row = prev_map.get(lid)
                    if not prev_row: continue
                    
                    merit_gain = (export_value(em, lid, "Total Merits") if em is not None
                                  else to_int(row[merits_idx]) - to_int(prev_row[merits_idx]))
                    magic_total = magic_map.get(lid, 0)
                    
                    # Asymmetric Scoring Logic
                    if lid == p1_id:
                        # xpp: Base Merits (1x) + Magic Total (adds the extra 1x to equal 2x mages)
                        score = merit_gain + magic_total
                    else:
                        # raz: Base Merits only (1x everything)
                        score = merit_gain
                    
                    results[lid] = {
                        "name": row[name_idx],
                        "merit_gain": merit_gain,
                        "magic_total": magic_total,
                        "score": score
                    }

            if len(results) < 2:
                await ctx.send("❌ Could not find both contenders in the current scan data.")
                return

            # 6. DETERMINE LEADER
            p1_data = results[p1_id]
            p2_data = results[p2_id]
            
            if p1_data["score"] > p2_data["score"]:
                leader_text = f"🏆 **{contenders[p1_id]['display']}** is leading by **{p1_data['score'] - p2_data['score']:,}** pts!"
                color = discord.Color.blue()
            elif p2_data["score"] > p1_data["score"]:
                leader_text = f"🏆 **{contenders[p2_id]['display']}** is leading by **{p2_data['score'] - p1_data['score']:,}** pts!"
                color = discord.Color.red()
            else:
                leader_text = "⚖️ **IT'S A PERFECT TIE!**"
                color = discord.Color.gold()

            # Calculate 10-block Tug-of-War Bar
            total_points = p1_data["score"] + p2_data["score"]
            if total_points > 0:
                p1_blocks = round((p1_data["score"] / total_points) * 10)
                p2_blocks = 10 - p1_blocks
                tug_of_war = ("🟦" * p1_blocks) + ("🟥" * p2_blocks)
            else:
                tug_of_war = "⬛" * 10

            # 7. BUILD UI
            embed = discord.Embed(
                title="⚔️ THE DUEL: xpp vs raz ⚔️",
                description=f"*Rules: xpp (Mages 2x, Rest 1x) | raz (All 1x)*\n\n{leader_text}\n{tug_of_war}\n" + "▬" * 15,
                color=color
            )
            
            def fmt(num): return f"{num:,}"

            # xpp's field (shows the magic bonus)
            embed.add_field(
                name=f"{contenders[p1_id]['emoji']} {p1_data['name']}",
                value=(
                    f"**Score:** `{fmt(p1_data['score'])}` pts\n"
                    f"├ Merits: {fmt(p1_data['merit_gain'])}\n"
                    f"└ Magic (2x): +{fmt(p1_data['magic_total'])}"
                ),
                inline=True
            )
            
            embed.add_field(name="🆚", value="\u200b\n\u200b", inline=True) # Spacer

            # raz's field (standard score)
            embed.add_field(
                name=f"{contenders[p2_id]['emoji']} {p2_data['name']}",
                value=(
                    f"**Score:** `{fmt(p2_data['score'])}` pts\n"
                    f"└ Merits: {fmt(p2_data['merit_gain'])}\n"
                    f"*(Standard 1x rules)*"
                ),
                inline=True
            )
            
            # Using the cached titles for the footer
            embed.set_footer(text=f"Comparing: {prev_title} → {latest_title}")
            await ctx.send(embed=embed)

        except Exception as e:
            await ctx.send(f"❌ **Error generating duel:** {e}")

@bot.command(aliases=['mage1v1', 'duel', 'challenge'])
async def duel_challenge(ctx, season: str = DEFAULT_SEASON):
    """Custom 1v1 Challenge: Tinzy vs Balakas"""
    if not await channel_allowed(ctx):
        return

    async with ctx.typing():
        try:
            season = season.lower()
            if season not in SEASON_SHEETS:
                await ctx.send(f"❌ Invalid season. Options: {', '.join(SEASON_SHEETS.keys())}")
                return

            # 1. CACHE CHECK: Ensure background task has synced both sheets
            if season not in bot_cache["seasons"] or bot_cache.get("375_data") is None:
                await ctx.send(await season_not_ready_msg(season))
                return

            # 2. LOAD DATA DIRECTLY FROM CACHE
            data_latest = bot_cache["seasons"][season]["latest"]
            data_prev   = bot_cache["seasons"][season]["prev"]
            latest_title = bot_cache["seasons"][season]["latest_title"]
            prev_title   = bot_cache["seasons"][season]["prev_title"]
            headers = data_latest[0]

            id_idx = headers.index("lord_id") if "lord_id" in headers else 0
            name_idx = 1
            merits_idx = headers.index("merits")

            prev_map = {row[id_idx].strip(): row for row in data_prev[1:] if len(row) > merits_idx}
            em, _ = await export_rows(season)   # merits from the daily export

            # 3. LOAD SERVER 375 DATA FROM CACHE (For Infantry)
            data_375 = bot_cache["375_data"]
            headers_375 = data_375[0]
            
            id_col_375 = headers_375.index("Character ID")
            inf_col_375 = headers_375.index("Infantry Only")
            
            inf_map = {str(r[id_col_375]).strip(): lb.to_int(r[inf_col_375]) for r in data_375[1:] if len(r) > inf_col_375}

            # 4. CONTENDERS SETUP
            contenders = {
                "1240639": {"display": "Tinzy", "emoji": "🔵"},
                "12451416": {"display": "BaLaKaS", "emoji": "🔴"}
            }
            
            results = {}

            # 5. CALCULATE SCORES
            for row in data_latest[1:]:
                lid = str(row[id_idx]).strip()
                if lid in contenders:
                    prev_row = prev_map.get(lid)
                    if not prev_row: continue
                    
                    # Math: Merit Gain (1x) + Infantry Total (2x)
                    merit_gain = (export_value(em, lid, "Total Merits") if em is not None
                                  else lb.to_int(row[merits_idx]) - lb.to_int(prev_row[merits_idx]))
                    inf_total = inf_map.get(lid, 0)
                    
                    score = merit_gain + (inf_total * 2)
                    
                    results[lid] = {
                        "name": row[name_idx],
                        "merit_gain": merit_gain,
                        "inf_total": inf_total,
                        "score": score
                    }

            if len(results) < 2:
                await ctx.send("❌ Could not find both contenders in the current scan data.")
                return

            # 6. DETERMINE LEADER
            p1_id = "1240639"
            p2_id = "12451416"
            p1_data = results[p1_id]
            p2_data = results[p2_id]
            
            if p1_data["score"] > p2_data["score"]:
                leader_text = f"🏆 **{contenders[p1_id]['display']}** is leading by **{p1_data['score'] - p2_data['score']:,}** pts!"
                color = discord.Color.blue()
            elif p2_data["score"] > p1_data["score"]:
                leader_text = f"🏆 **{contenders[p2_id]['display']}** is leading by **{p2_data['score'] - p1_data['score']:,}** pts!"
                color = discord.Color.red()
            else:
                leader_text = "⚖️ **IT'S A PERFECT TIE!**"
                color = discord.Color.gold()

            # Calculate Tug-of-War Bar (10 blocks total)
            total_points = p1_data["score"] + p2_data["score"]
            if total_points > 0:
                p1_blocks = round((p1_data["score"] / total_points) * 10)
                p2_blocks = 10 - p1_blocks
                tug_of_war = ("🟦" * p1_blocks) + ("🟥" * p2_blocks)
            else:
                tug_of_war = "⬛" * 10 # Empty bar if both are at 0

            # 7. BUILD UI
            embed = discord.Embed(
                title="⚔️ THE MAGE DUEL ⚔️",
                description=f"*Rules: All Merits (1x) | Infantry Merits (2x)*\n\n{leader_text}\n{tug_of_war}\n" + "━" * 15,
                color=color
            )
            
            # Format numbers helper
            def fmt(num): return f"{num:,}"

            embed.add_field(
                name=f"{contenders[p1_id]['emoji']} {p1_data['name']}",
                value=(
                    f"**Score:** `{fmt(p1_data['score'])}` pts\n"
                    f"└ Merits: {fmt(p1_data['merit_gain'])}\n"
                    f"└ Infantry: {fmt(p1_data['inf_total'])}"
                ),
                inline=True
            )
            
            embed.add_field(name="🆚", value="\u200b\n\u200b", inline=True) # Spacer

            embed.add_field(
                name=f"{contenders[p2_id]['emoji']} {p2_data['name']}",
                value=(
                    f"**Score:** `{fmt(p2_data['score'])}` pts\n"
                    f"└ Merits: {fmt(p2_data['merit_gain'])}\n"
                    f"└ Infantry: {fmt(p2_data['inf_total'])}"
                ),
                inline=True
            )
            
            # Use cached titles
            embed.set_footer(text=f"Comparing: {prev_title} → {latest_title}")
            await ctx.send(embed=embed)

        except Exception as e:
            await ctx.send(f"❌ **Error generating duel:** {e}")



def mana_dollars(amount):
    return round(amount / 250_000_000 * MANA_DOLLARS_PER_250M)


def mana_by_alliance(gains):
    """
    Sum mana gathered per alliance (by alliance_id, so equal tags on different
    servers never merge) and per home server.
    Returns (alliances sorted desc, servers sorted desc).
    """
    headers = [str(h).strip() for h in gains[0]]
    lower = [h.lower() for h in headers]

    def col(name):
        return lower.index(name) if name in lower else None

    i_aid, i_tag = col("alliance_id"), col("alliance_tag")
    i_srv, i_mana = col("home_server"), col("mana")
    if i_mana is None or i_srv is None:
        raise ValueError("This scan has no mana or home_server column.")

    def cell(row, i):
        return str(row[i]).strip() if i is not None and i < len(row) else ""

    alliances, servers = {}, {}
    for row in gains[1:]:
        mana = lb.to_int(cell(row, i_mana))
        srv = "".join(ch for ch in cell(row, i_srv) if ch.isdigit())
        if not srv:
            continue
        s = servers.setdefault(srv, {"server": srv, "mana": 0, "gatherers": 0})
        s["mana"] += mana
        s["gatherers"] += 1 if mana > 0 else 0

        aid, tag = cell(row, i_aid), cell(row, i_tag)
        if aid in ("", "-") or tag in ("", "-"):
            continue                       # no alliance: counts for the server only
        a = alliances.setdefault(aid, {"tag": tag, "mana": 0, "gatherers": 0,
                                       "members": 0, "home": {}})
        a["mana"] += mana
        a["members"] += 1
        a["gatherers"] += 1 if mana > 0 else 0
        a["home"][srv] = a["home"].get(srv, 0) + 1

    for a in alliances.values():
        a["server"] = max(a["home"], key=a["home"].get)   # where most members are from

    by_mana = lambda d: d["mana"]
    return (sorted((a for a in alliances.values() if a["mana"] > 0), key=by_mana, reverse=True),
            sorted((s for s in servers.values() if s["mana"] > 0), key=by_mana, reverse=True))


@bot.command(aliases=["manarace", "alliancemana"])
async def allmana(ctx, *args):
    """
    Mana race per server: who's leading and what each server gathered in $.

        !allmana            every server in the scan, season to date
        !allmana 375        only 375
        !allmana 7d 20      last 7 days, top 20
    """
    if not await channel_allowed(ctx):
        return

    async with ctx.typing():
        opts, unknown = lb.parse_args(args, SEASON_SHEETS, DEFAULT_SEASON,
                                      default_server=None, default_limit=10,
                                      max_limit=25)
        if unknown:
            await ctx.send(
                f"❌ Didn't understand `{unknown[0]}`. "
                f"Try `!allmana`, `!allmana 375`, `!allmana 7d` or `!allmana 20`."
            )
            return

        win = await get_window_data(opts["season"], opts["window"])
        if win is None:
            await ctx.send(await season_not_ready_msg(opts["season"]))
            return

        gains = lb.materialize_gains(win["latest"], win["prev"], id_col="lord_id")
        try:
            alliances, servers = mana_by_alliance(gains)
        except ValueError as e:
            await ctx.send(f"❌ {e}")
            return

        only = opts["server"]
        if only:
            alliances = [a for a in alliances if a["server"] == only]
            servers = [s for s in servers if s["server"] == only]
        if not servers:
            await ctx.send("📭 Nobody gathered any mana in that window.")
            return

        home = season_cfg(opts["season"])["home"]

        lead = servers[0]
        runner = servers[1] if len(servers) > 1 else None
        lead_line = (f"👑 **{lb.server_label(lead['server'])}** leads with "
                     f"**{lb.fmt(lead['mana'])}** mana (≈ **${mana_dollars(lead['mana']):,}**)")
        if runner:
            lead_line += (f", {lb.fmt(lead['mana'] - runner['mana'])} ahead of "
                          f"{lb.server_label(runner['server'])}")
        lines = [lead_line, ""] if len(servers) > 1 else []

        for i, srv in enumerate(servers[:opts["limit"]], 1):
            star = " ⭐" if srv["server"] == home else ""
            lines.append(
                f"{lb.rank_icon(i)} **{lb.server_label(srv['server'])}** — "
                f"**{lb.fmt(srv['mana'])}** · ${mana_dollars(srv['mana']):,}{star}"
            )
            lines.append(f"-# └ {srv['gatherers']} gatherers")

        if len(servers) > 1:
            total = sum(s["mana"] for s in servers)
            lines += ["", f"💰 **Everyone together:** {lb.fmt(total)} · "
                          f"**${mana_dollars(total):,}**"]

        embed = discord.Embed(
            title=f"💧 Mana Race — {season_cfg(opts['season'])['label']}",
            description=(f"**{lb.server_label(only)}** · {win['label']}\n\n"
                         + "\n".join(lines))[:4096],
            color=lb.server_color(only or home),
        )

        embed.set_footer(text=f"$100 per 250M mana · {win['prev_title']} → {win['latest_title']}")
        await ctx.send(embed=embed)


@bot.command(aliases=['checkfarm', 'farm'])
async def farmcheck(ctx, farm_id: str):
    async with ctx.typing():
        
        # 1. Channel Restriction Check
        if not await channel_allowed(ctx):
            return

        try:
            # 2. Get the NVR Farms Sheet Name
            sheet_name = SEASON_SHEETS.get("farms")
            if not sheet_name:
                await ctx.send("❌ Could not find the 'farms' key configured in `SEASON_SHEETS`.")
                return

            # 3. Fetch Data Asynchronously
            tabs = await open_worksheets(sheet_name)
            if not tabs:
                await ctx.send("❌ No worksheets found in the NVR Farms sheet.")
                return

            latest = tabs[-1]
            data = await asyncio.to_thread(latest.get_all_values)
            if not data:
                await ctx.send("❌ The worksheet is empty.")
                return

            headers = [str(h).strip().lower() for h in data[0]]

            # 4. Find Column Indexes ("ID" in Col A, "Whos Farm" in Col B)
            try:
                id_idx = headers.index("id")
            except ValueError:
                id_idx = 0  # Fallback to Column A

            try:
                owner_idx = headers.index("whos farm")
            except ValueError:
                owner_idx = 1  # Fallback to Column B

            # 5. Search for the Farm ID in Column A
            search_id = farm_id.strip()
            found_owner = None

            for row in data[1:]:
                if len(row) > id_idx and row[id_idx].strip() == search_id:
                    found_owner = row[owner_idx].strip() if len(row) > owner_idx else "Unknown Owner"
                    break

            # 6. Build & Send Embed Response
            if found_owner is not None:
                embed = discord.Embed(
                    title="✅ Farm Account Verified",
                    description="This farm ID is registered and verified in our database.",
                    color=discord.Color.green()
                )
                embed.add_field(name="🆔 Farm ID", value=f"`{search_id}`", inline=True)
                embed.add_field(name="👤 Belongs To", value=f"**{found_owner or 'Unspecified'}**", inline=True)
            else:
                embed = discord.Embed(
                    title="❌ Farm Account Not Verified",
                    description=f"No verified farm account found for ID `{search_id}`.",
                    color=discord.Color.red()
                )
                embed.add_field(name="🆔 Searched ID", value=f"`{search_id}`", inline=True)

            # Fixed: Footer no longer references 'season'
            embed.set_footer(text=f"📋 Sheet: {sheet_name} | Tab: {latest.title}")
            await ctx.send(embed=embed)

        except Exception as e:
            await ctx.send(f"❌ Error: {e}")

# =============================================================================
# !progress — one player's full profile
# =============================================================================
# Scan stats (power, mana) plus the merits breakdown from
# the export of whichever server the player is on. Season to date by default,
# or any window: !progress 123456 7d
# =============================================================================


# -----------------------------------------------------------------------------
# Helper — merits-sheet profile for one player, with ranks
# -----------------------------------------------------------------------------

async def get_merits_profile(server, lord_id, window=None, min_power=50_000_000, season=None):
    """
    Pull one player's merits-sheet values plus their rank for each stat within
    their own server.

    Ranks are computed among players at/above min_power, but the requested
    player is always included even if they're below it.

    Returns (profile_dict, label) or (None, reason).
    """
    data, label = await get_merits_window(server, window, season=season)
    if data is None:
        return None, label

    headers, rows = lb.as_dicts(data)

    col = lambda *names: lb.find_col(headers, *names)
    c_id    = col("Character ID")
    c_power = col("Historical Highest Power")
    if not c_id:
        return None, "That export is missing a Character ID column."

    target = str(lord_id).strip()
    player = next((r for r in rows if str(r.get(c_id, "")).strip() == target), None)
    if player is None:
        return None, f"Not found in the {lb.server_label(server)} merits export."

    # Ranking pool: everyone big enough, plus the player themselves
    pool = [r for r in rows if lb.to_int(r.get(c_power, 0)) >= min_power]
    if player not in pool:
        pool.append(player)

    def value_of(row, spec):
        """spec: a column name, list of names (summed), or callable(get)."""
        get = lambda c: lb.to_int(row.get(col(c), 0))
        if callable(spec):
            return spec(get)
        if isinstance(spec, str):
            return get(spec)
        return sum(get(c) for c in spec)

    def stat(spec):
        """Returns (value, rank, pool_size)."""
        mine = value_of(player, spec)
        ranked = sorted(pool, key=lambda r: value_of(r, spec), reverse=True)
        rank = next(
            (i for i, r in enumerate(ranked, 1)
             if str(r.get(c_id, "")).strip() == target),
            None,
        )
        return mine, rank, len(pool)

    traded = lambda get: max(0, get("Total Merits") - get("Enemy Merits"))

    profile = {
        "label":     label,
        "pool":      len(pool),
        "infantry":  stat("Infantry Only"),
        "cavalry":   stat("Cavalry Only"),
        "archer":    stat("Marksman Only"),
        "magic":     stat("Magic Only"),
        "other":     stat("Other Merits"),
        "gathering": stat("Gathering"),
        "total":     stat("Total Merits"),
        "ratio":     stat(lambda get: (get("Total Merits") / get("Historical Highest Power") * 100)
                          if get("Historical Highest Power") else 0),
        "enemy":     stat("Enemy Merits"),
        "traded":    stat(traded),
        "t4_heal":   stat("T4 Healed"),
        "t5_heal":   stat("T5 Healed"),
        # mana spent healing, same rates as !toprssheal and !matchups
        "heal_mana": stat(lambda get: int(get("T5 Healed") * MANA_PER_T5
                                          + get("T4 Healed") * MANA_PER_T4)),
        "build":     stat("Build Time"),
        "destroy":   stat("Destruction Time"),
        "t4_dead":   stat("T4 Deaths"),
        "t5_dead":   stat("T5 Deaths"),
        "t45_dead":  stat(t45_deads),
    }
    return profile, label


def _stat_line(emoji, name, stat):
    """Render one '(value) (#rank)' line."""
    value, rank, _ = stat
    rank_str = f" `#{rank}`" if rank else ""
    return f"{emoji} **{name}:** {value:,}{rank_str}"


# -----------------------------------------------------------------------------
# The command
# -----------------------------------------------------------------------------

@bot.command(aliases=['stats'])
async def progress(ctx, *args):
    """
    Full progress report.

        !progress                       your linked account (!link once)
        !progress 7d                    your account, last 7 days
        !progress @member               someone's linked account
        !progress 11659353              any account by Lord ID
        !progress 11659353 7d           last 7 days
        !progress 11659353 sos4         a different season
        !progress 11659353 2026-08-30   since a specific date
    """
    if not await channel_allowed(ctx):
        return

    lord_id, args = await resolve_lord_id(ctx, args)
    if lord_id is None:
        return

    async with ctx.typing():
        try:
            season, window, unknown = split_args(args, SEASON_SHEETS)
            if unknown:
                await ctx.send(
                    f"❌ Didn't understand `{unknown[0]}`.\n"
                    f"Seasons: {', '.join(SEASON_SHEETS)} · "
                    f"Windows: `7d`, `2w`, `season`, `2026-08-30`"
                )
                return

            win = await get_window_data(season, window)
            if win is None:
                await ctx.send(f"❌ Not enough scan history. Try `!scans {season}`.")
                return

            data_latest = win["latest"]
            data_prev   = win["prev"]
            headers     = data_latest[0]

            def idx(*names):
                col = lb.find_col(headers, *names)
                return headers.index(col) if col else None

            id_idx     = idx("lord_id")
            name_idx   = idx("name")
            alliance_idx = idx("alliance_tag", "alliance")
            server_idx = idx("home_server")
            power_idx  = idx("highest_power")
            merit_idx  = idx("merits")
            mana_g_idx = idx("mana")

            target = str(lord_id).strip()
            row_latest = next(
                (r for r in data_latest[1:]
                 if id_idx is not None and id_idx < len(r)
                 and str(r[id_idx]).strip() == target),
                None,
            )
            if row_latest is None:
                await ctx.send(
                    "❌ That Lord ID isn't in the latest scan. "
                    "If they migrated in recently they may not appear yet."
                )
                return

            prev_map = {
                str(r[id_idx]).strip(): r for r in data_prev[1:]
                if id_idx < len(r) and str(r[id_idx]).strip()
            }
            row_prev = prev_map.get(target)
            if row_prev is None:
                await ctx.send(
                    "❌ That Lord ID isn't in the earlier scan for this window, "
                    "so gains can't be calculated."
                )
                return

            def val(row, i):
                return lb.to_int(row[i]) if i is not None and i < len(row) else 0

            def gain(i):
                return max(0, val(row_latest, i) - val(row_prev, i))

            name         = str(row_latest[name_idx]).strip() if name_idx is not None else "?"
            alliance     = str(row_latest[alliance_idx]).strip() if alliance_idx is not None else ""
            player_server = "".join(
                ch for ch in str(row_latest[server_idx]) if ch.isdigit()
            ) if server_idx is not None else ""

            power_now  = val(row_latest, power_idx)
            power_gain = gain(power_idx)
            merits_now = val(row_latest, merit_idx)
            merits_gain = gain(merit_idx)
            mana_gain  = gain(mana_g_idx)
            merit_ratio = (merits_now / power_now * 100) if power_now else 0

            # --- Ranks within the player's own server -------------------------

            def rank_gain(col_idx):
                if col_idx is None:
                    return None
                vals = []
                for r in data_latest[1:]:
                    if server_idx is None or server_idx >= len(r):
                        continue
                    rs = "".join(ch for ch in str(r[server_idx]) if ch.isdigit())
                    if rs != player_server:
                        continue
                    rid = str(r[id_idx]).strip()
                    base = prev_map.get(rid)
                    if not base:
                        continue
                    vals.append((rid, max(0, val(r, col_idx) - val(base, col_idx))))
                vals.sort(key=lambda x: x[1], reverse=True)
                return next((i for i, (rid, _) in enumerate(vals, 1) if rid == target), None)

            def rank_total(col_idx):
                if col_idx is None:
                    return None
                vals = []
                for r in data_latest[1:]:
                    if server_idx is None or server_idx >= len(r):
                        continue
                    rs = "".join(ch for ch in str(r[server_idx]) if ch.isdigit())
                    if rs != player_server:
                        continue
                    vals.append((str(r[id_idx]).strip(), val(r, col_idx)))
                vals.sort(key=lambda x: x[1], reverse=True)
                return next((i for i, (rid, _) in enumerate(vals, 1) if rid == target), None)

            def rank_ratio():
                """Merits per unit of power, ranked within the player's server."""
                if merit_idx is None or power_idx is None:
                    return None
                vals = []
                for r in data_latest[1:]:
                    if server_idx is None or server_idx >= len(r):
                        continue
                    rs = "".join(ch for ch in str(r[server_idx]) if ch.isdigit())
                    if rs != player_server:
                        continue
                    p = val(r, power_idx)
                    if p <= 0:
                        continue
                    vals.append((str(r[id_idx]).strip(), val(r, merit_idx) / p * 100))
                vals.sort(key=lambda x: x[1], reverse=True)
                return next((i for i, (rid, _) in enumerate(vals, 1) if rid == target), None)

            r_power  = rank_total(power_idx)
            r_merits = rank_total(merit_idx)
            rm_gain  = rank_gain(merit_idx)
            r_ratio  = rank_ratio() 
            r_mana   = rank_gain(mana_g_idx)

            rt_mana  = rank_total(mana_g_idx)


            # Merits come from the daily merits export when this server has
            # one (always current); the scan's merits are only a fallback.
            profile, merits_label = await get_merits_profile(
                player_server, target, window=window, season=season
            )
            season_profile = profile
            if window and profile is not None:
                season_profile, _ = await get_merits_profile(
                    player_server, target, window=None, season=season
                )
            merits_from_export = profile is not None and season_profile is not None
            if merits_from_export:
                merits_now, r_merits, _ = season_profile["total"]
                merits_gain, rm_gain, _ = profile["total"]
                merit_ratio, r_ratio, _ = season_profile["ratio"]

            # T4/T5 deads from the export (Felix 12-21: only tracks T4/T5)
            deads_field = None
            if merits_from_export:
                d_total, rd_total, _ = season_profile["t45_dead"]
                d_gain, rd_gain, _ = profile["t45_dead"]
                deads_field = (d_total, d_gain, rd_total, rd_gain)

            # Requirement progress always measures the SEASON, not the window
            req = dead_requirement(power_now)
            season_dead_gain = deads_field[0] if deads_field else 0
            req_pct = (season_dead_gain / req * 100) if req else 0
            if not req:
                req_line = None
            elif req_pct >= 100:
                req_line = f"✅ **{req_pct:.0f}%** of {lb.fmt(req)}"
            elif req_pct >= 75:
                req_line = f"🟡 **{req_pct:.0f}%** of {lb.fmt(req)}"
            else:
                req_line = f"🔴 **{req_pct:.0f}%** of {lb.fmt(req)}"

            def rk(r):
                return f" `#{r}`" if r else ""

            def stat_field(total, gain, rank_total_=None, rank_gain_=None):
                """Total on top. Gain underneath, unless it's the same number."""
                line = f"{total:,}{rk(rank_total_)}"
                if gain != total:
                    line += f"\n**+{lb.fmt(gain)}**{rk(rank_gain_)}"
                return line

            # --- Build the embed ---------------------------------------------

            display = f"[{alliance}] {name}" if alliance else name
            embed = discord.Embed(
                title=f"📈 {display}",
                description=(
                    f"**{lb.server_label(player_server)}** · "
                    f"`{season.upper()}` · {win['label']}"
                ),
                color=lb.server_color(player_server),
            )

            embed.add_field(
                name="🟩 Highest Power",
                value=f"{power_now:,}{rk(r_power)}" + (f"\n**+{lb.fmt(power_gain)}**" if power_gain else ""),
                inline=False,
            )
            embed.add_field(name="🧠 Merits" + ("" if merits_from_export else " (scan)"),
                            value=stat_field(merits_now, merits_gain, r_merits, rm_gain),
                            inline=True)
            embed.add_field(name="📊 Merit Ratio",
                            value=f"{merit_ratio:.2f}%{rk(r_ratio)}",
                            inline=True)
            embed.add_field(name="💧 Mana gathered",
                            value=stat_field(val(row_latest, mana_g_idx), mana_gain, rt_mana, r_mana),
                            inline=True)
            embed.add_field(name="💀 T4/T5 deads",
                            value=(stat_field(*deads_field) + "\n*only tracks T4/T5*" if deads_field
                                   else "*needs a merits export*")
                                  + (f"\n{req_line}" if req_line else ""),
                            inline=True)

            embed.add_field(
                name="\u200b",
                value=f"**🧾 Merits Breakdown — {lb.server_label(player_server)}**",
                inline=False,
            )

            # --- Merits sheet, for whichever server they're on ----------------
            # (profile was fetched above, where the merits field needs it)

            if profile is None:
                embed.add_field(
                    name="\u200b",
                    value=(
                        f"*{merits_label}*\n"
                        f"Upload one with `!ingestmerits {player_server}` to see "
                        f"troop-type merits, healing and build stats here."
                    ),
                    inline=False,
                )
            else:
                embed.add_field(
                    name="Troop Merits",
                    value="\n".join([
                        _stat_line("⚔️", "Infantry", profile["infantry"]),
                        _stat_line("🐎", "Cavalry",  profile["cavalry"]),
                        _stat_line("🏹", "Archer",   profile["archer"]),
                        _stat_line("🪄", "Magic",    profile["magic"]),
                    ]),
                    inline=True,
                )
                embed.add_field(
                    name="Utility",
                    value="\n".join([
                        _stat_line("❤️", "T5 Healed", profile["t5_heal"]),
                        f"💧 **Mana used:** {lb.fmt(profile['heal_mana'][0])}"
                        + (f" `#{profile['heal_mana'][1]}`" if profile['heal_mana'][1] else ""),
                        _stat_line("🔨", "Build",     profile["build"]),
                        _stat_line("🧨", "Destroy",   profile["destroy"]),
                    ]),
                    inline=True,
                )

                total_v = profile["total"][0]
                enemy_v = profile["enemy"][0]
                pct = (enemy_v / total_v * 100) if total_v else 0

                embed.add_field(
                    name="Combat Breakdown",
                    value=(
                        f"{_stat_line('🎯', 'Enemy (Real)', profile['enemy'])}\n"
                        f"{_stat_line('🤝', 'Traded', profile['traded'])}\n"
                        f"📈 **Real merit share:** {pct:.1f}%\n"
                    ),
                    inline=False,
                )
                embed.set_footer(
                    text=(
                        f"📅 Scans: {win['prev_title']} → {win['latest_title']}"
                        f"{scan_age_note(win['latest_title'])}\n"
                        f"⚠️ Scan and merits breakdown data are captured at different times — "
                        f"the two halves may differ slightly.\n"
                        f"🧾 Merits: {merits_label} · ranked among {profile['pool']} "
                        f"players ≥50M power\n"
                        f"🔍 Try: !progress {target} 7d"
                    )
                )

            if profile is None:
                embed.set_footer(
                    text=(
                        f"📅 Scans: {win['prev_title']} → {win['latest_title']}"
                        f"{scan_age_note(win['latest_title'])}\n"
                        f"🔍 Try: !progress {target} 7d"
                    )
                )

            # Link to the player's page on the NVR Stats website
            if WEB_URL:
                page_url = f"{WEB_URL}/player/{target}?season={season}"
                embed.url = page_url
                embed.add_field(name="🌐 NVR Stats",
                                value=f"[Charts, ranks and more on the website]({page_url})",
                                inline=False)

            # Gentle nudge for people who haven't linked yet; gone once they do
            if not await db.get_link(ctx.author.id):
                embed.set_footer(text=(embed.footer.text or "") +
                                 f"\n💡 Your account? !link {target} once, then just type !progress")
            embed.timestamp = datetime.now(UTC)
            await ctx.send(embed=embed)

        except Exception as e:
            await ctx.send(f"❌ **Error:** {e}")

# =============================================================================
# !matchups — head-to-head war comparison (power, combat, RSS healing, merits)
# =============================================================================
# Everything is filtered to accounts at/above 50M HIGHEST power, on both the
# scan side and the merits side, so the two datasets describe the same players.
# =============================================================================


# -----------------------------------------------------------------------------
# Config
# -----------------------------------------------------------------------------

MIN_POWER = 50_000_000

# Mana cost of healing, at max healing-cost reduction.
# 1M T5 troops ≈ 66M mana · 1M T4 troops ≈ 16M mana


def healing_mana_cost(t5, t4):
    """Estimated mana spent healing, from T5/T4 unit counts."""
    return int(t5 * MANA_PER_T5 + t4 * MANA_PER_T4)


# -----------------------------------------------------------------------------
# Scan aggregation
# -----------------------------------------------------------------------------

SCAN_STATS = [
    # Deads are replaced by the export's T4 + T5 Deaths where there is one (Felix 12-21)
    ("dead",   "💀", "T4/T5 deads",  "units_dead"),
    ("merits", "🧠", "Merits", "merits"),
]


def aggregate_scan(latest, prev, servers, min_power=MIN_POWER):
    """
    Sum gains per side, and track power separately since power is an absolute
    value rather than an accumulating counter.

    Only counts players present in BOTH scans, on one of the given servers,
    at/above min_power highest power.
    """
    headers = [str(h).strip() for h in latest[0]]
    lower = [h.lower() for h in headers]

    def i(*names):
        for n in names:
            if n.lower() in lower:
                return lower.index(n.lower())
        return None

    i_id      = i("lord_id")
    i_server  = i("home_server")
    i_power   = i("power")             # current power
    i_hpower  = i("highest_power")     # historical highest
    cols = {k: i(name) for k, _, _, name in SCAN_STATS}

    def val(row, idx):
        return lb.to_int(row[idx]) if idx is not None and idx < len(row) else 0

    prev_map = {
        str(r[i_id]).strip(): r for r in prev[1:]
        if i_id is not None and i_id < len(r) and str(r[i_id]).strip()
    }

    wanted = {str(s) for s in servers}
    totals = {k: 0 for k, *_ in SCAN_STATS}
    totals.update({
        "power_now": 0, "power_then": 0, "power_change": 0,
        "highest_power": 0, "players": 0, "losers": 0,
    })

    for row in latest[1:]:
        if i_id is None or i_id >= len(row):
            continue
        sid = "".join(ch for ch in str(row[i_server]) if ch.isdigit()) if i_server is not None else ""
        if sid not in wanted:
            continue

        if val(row, i_hpower) < min_power:
            continue

        base = prev_map.get(str(row[i_id]).strip())
        if base is None:
            continue

        totals["players"] += 1

        p_now  = val(row, i_power)
        p_then = val(base, i_power)
        totals["power_now"]  += p_now
        totals["power_then"] += p_then
        totals["highest_power"] += val(row, i_hpower)
        if p_now < p_then:
            totals["losers"] += 1

        for key, *_ in SCAN_STATS:
            c = cols[key]
            if c is not None:
                totals[key] += max(0, val(row, c) - val(base, c))

    totals["power_change"] = totals["power_now"] - totals["power_then"]
    return totals


# -----------------------------------------------------------------------------
# Merits-sheet aggregation
# -----------------------------------------------------------------------------

MERIT_STATS = [
    ("infantry", "⚔️", "Infantry",  "Infantry Only"),
    ("cavalry",  "🐎", "Cavalry",   "Cavalry Only"),
    ("archer",   "🏹", "Archer",    "Marksman Only"),
    ("magic",    "🪄", "Magic",     "Magic Only"),
]


async def aggregate_merits(servers, window=None, min_power=MIN_POWER, season=None, strict=False):
    """Sum merits-sheet columns across servers. Returns (totals, label) or (None, reason)."""
    combined = {key: 0 for key, *_ in MERIT_STATS}
    combined.update({
        "total": 0, "enemy": 0, "traded": 0,
        "t4_healed": 0, "t5_healed": 0, "heal_mana": 0,
        "build": 0, "destroy": 0,
        "t5_dead": 0, "t4_dead": 0, "players": 0,
        "power_now": 0, "highest_power": 0, "lord_ids": set(),
    })
    label = None
    found = False

    for server in servers:
        data, lbl = await get_merits_window(server, window, season=season, strict=strict)
        if data is None:
            label = label or lbl
            continue
        if not found:
            label = lbl
        found = True

        headers, rows = lb.as_dicts(data)
        col = lambda *n: lb.find_col(headers, *n)
        c_power = col("Historical Highest Power")
        c_id, c_now = col(ID_COLUMN_MERITS), col("Current Power")
        mapping = {key: col(name) for key, _, _, name in MERIT_STATS}
        c_total, c_enemy = col("Total Merits"), col("Enemy Merits")
        c_t4h, c_t5h     = col("T4 Healed"), col("T5 Healed")
        c_build, c_dest  = col("Build Time"), col("Destruction Time")
        c_t5d, c_t4d     = col("T5 Deaths"), col("T4 Deaths")

        for r in rows:
            if lb.to_int(r.get(c_power, 0)) < min_power:
                continue
            combined["players"] += 1
            combined["lord_ids"].add(str(r.get(c_id, "")).strip())
            combined["power_now"] += lb.to_int(r.get(c_now, 0))
            combined["highest_power"] += lb.to_int(r.get(c_power, 0))
            for key, c in mapping.items():
                if c:
                    combined[key] += lb.to_int(r.get(c, 0))

            total = lb.to_int(r.get(c_total, 0))
            enemy = lb.to_int(r.get(c_enemy, 0))
            t4h   = lb.to_int(r.get(c_t4h, 0))
            t5h   = lb.to_int(r.get(c_t5h, 0))

            combined["total"]     += total
            combined["enemy"]     += enemy
            combined["traded"]    += max(0, total - enemy)
            combined["t4_healed"] += t4h
            combined["t5_healed"] += t5h
            combined["build"]     += lb.to_int(r.get(c_build, 0))
            combined["destroy"]   += lb.to_int(r.get(c_dest, 0))
            combined["t5_dead"]   += lb.to_int(r.get(c_t5d, 0))
            combined["t4_dead"]   += lb.to_int(r.get(c_t4d, 0))

    if not found:
        return None, label or "no merits export stored"

    combined["heal_mana"] = healing_mana_cost(combined["t5_healed"], combined["t4_healed"])
    return combined, label


# -----------------------------------------------------------------------------
# Rendering
# -----------------------------------------------------------------------------

BAR_WIDTH = 10
DIVIDER = "\u2500" * 20


def section(rows, divider=True):
    """
    Join rendered rows into a field value: blank line between each, and a rule
    at the end so sections don't run into one another.
    """
    body = "\n\n".join(r for r in rows if r)
    return body + (f"\n\u200b\n{DIVIDER}" if divider else "")


def vs_bar(a, b, left="🟦", right="🟥"):
    total = abs(a) + abs(b)
    if total <= 0:
        return "⬛" * BAR_WIDTH
    la = max(0, min(BAR_WIDTH, round(abs(a) / total * BAR_WIDTH)))
    return left * la + right * (BAR_WIDTH - la)


def vs_row(emoji, label, a, b, suffix=""):
    marker = "◀" if a > b else ("▶" if b > a else "=")
    return (
        f"{emoji} **{label}** {marker}\n"
        f"`{lb.fmt(a):>8}` {vs_bar(a, b)} `{lb.fmt(b):<8}`{suffix}"
    )


def vs_row_power(emoji, label, a, b):
    """
    For power change, where negative is bad. The bar shows relative magnitude
    of LOSS, and the marker points at whoever came off worse.
    """
    def sign(n):
        return f"+{lb.fmt(n)}" if n > 0 else lb.fmt(n)

    if a < b:
        note = "🔻 left side lost more"
    elif b < a:
        note = "🔻 right side lost more"
    else:
        note = "even"

    return (
        f"{emoji} **{label}**\n"
        f"`{sign(a):>9}` {vs_bar(a, b)} `{sign(b):<9}`\n"
        f"*{note}*"
    )


def side_name(servers):
    return " & ".join(lb.SERVER_NAMES.get(s, s) for s in servers)


def side_detail(servers):
    return " & ".join(f"{lb.SERVER_NAMES.get(s, s)} ({s})" for s in servers)


def _sum_totals(parts):
    """Add up a list of stat dicts key by key."""
    out = {}
    for d in parts:
        for k, v in d.items():
            if isinstance(v, (int, float)):
                out[k] = out.get(k, 0) + v
    return out


async def build_matchup_embed(team_a, team_b, win, window, season, season_label):
    """
    One head-to-head embed. Each side can be one kingdom or several.

    Every kingdom is computed once, then summed per side, so the combined
    totals and the per-kingdom breakdown always come from the same numbers.
    """
    servers = list(dict.fromkeys(team_a + team_b))

    # Everything comes from each kingdom's daily export; the scan is only the
    # fallback for a kingdom without one, so win may be None.
    empty = {k: 0 for k, *_ in SCAN_STATS} | {"power_now": 0, "power_change": 0,
                                              "highest_power": 0, "players": 0, "losers": 0}
    scan = {s: aggregate_scan(win["latest"], win["prev"], [s]) if win else dict(empty) for s in servers}
    merits = {}
    merit_label = None
    for s in servers:
        m, lbl = await aggregate_merits([s], window, season=season, strict=True)
        merits[s] = m
        if m is not None and merit_label is None:
            merit_label = lbl

    for s in servers:
        if merits[s]:
            changes, _ = await export_power_change(s, window, season)
            moved = [v[1] for lid, v in (changes or {}).items() if lid in merits[s]["lord_ids"]]
            scan[s] = {
                "merits": merits[s]["total"],
                "dead": merits[s]["t4_dead"] + merits[s]["t5_dead"],
                "power_now": merits[s]["power_now"], "highest_power": merits[s]["highest_power"],
                "players": merits[s]["players"],
                "power_change": sum(moved), "losers": sum(1 for v in moved if v < 0),
            }
    # A kingdom whose newest export is older than the others' is compared over fewer days
    ends = {}
    for s in servers:
        if merits[s]:
            ends[s] = (await resolve_window_dates(merits_dataset(s, season), window))[1]
    older = [s for s in ends if ends[s] < max(ends.values())]

    merits_from_scan = [s for s in servers if not merits[s] and scan[s]["players"]]

    a = _sum_totals(scan[s] for s in team_a)
    b = _sum_totals(scan[s] for s in team_b)
    ma_parts = [merits[s] for s in team_a if merits[s]]
    mb_parts = [merits[s] for s in team_b if merits[s]]
    ma = _sum_totals(ma_parts) if ma_parts else None
    mb = _sum_totals(mb_parts) if mb_parts else None

    if not any(scan[s]["players"] for s in servers):
        return None
    missing_data = [s for s in servers if scan[s]["players"] == 0]
    missing_merits = [s for s in servers if merits[s] is None]
    combined_view = len(team_a) > 1 or len(team_b) > 1

    embed = discord.Embed(
        title=f"⚔️ {side_name(team_a)}  vs  {side_name(team_b)}",
        description=(
            f"🟦 {side_detail(team_a)}  ·  🟥 {side_detail(team_b)}\n"
            f"**{merit_label or win['label']}** · `{season_label}` · *≥50M power only*"
        ),
        color=lb.server_color(team_a[0]),
    )

    # --- Power ---------------------------------------------------------------
    embed.add_field(
        name="⚡  P O W E R",
        value=section([
            vs_row_power("📉", "Power Change", a["power_change"], b["power_change"]),
            f"*{a['losers']} of {a['players']} lost power · "
            f"{b['losers']} of {b['players']} lost power*",
            vs_row("🟩", "Current Power", a["power_now"], b["power_now"]),
            vs_row("🏔️", "Highest Power", a["highest_power"], b["highest_power"]),
        ]),
        inline=False,
    )

    # --- Combat --------------------------------------------------------------
    embed.add_field(
        name=f"📊  C O M B A T   —   {a['players']:,} vs {b['players']:,}",
        value=section([
            vs_row(emoji, label, a[key], b[key])
            for key, emoji, label, _ in SCAN_STATS
        ], divider=bool(ma or mb or combined_view)),
        inline=False,
    )

    # --- Per-kingdom breakdown (only when a side has several kingdoms) -------
    if combined_view:
        def kingdom_line(s, icon):
            t = scan[s]
            if t["players"] == 0:
                return f"{icon} **{lb.server_label(s)}** — *no data for these days*"
            pc = t["power_change"]
            pcs = f"+{lb.fmt(pc)}" if pc > 0 else lb.fmt(pc)
            line = (
                f"{icon} **{lb.server_label(s)}** · {t['players']} "
                f"player{'s' if t['players'] != 1 else ''}\n"
                f"⚡ `{pcs}` · "
                f"💀 `{lb.fmt(t['dead'])}` · 🧠 `{lb.fmt(t['merits'])}`"
            )
            if merits[s]:
                line += f" · 💧 `{lb.fmt(merits[s]['heal_mana'])}`"
            return line

        embed.add_field(
            name="🧩  K I N G D O M S",
            value=section(
                [kingdom_line(s, "🟦") for s in team_a]
                + [kingdom_line(s, "🟥") for s in team_b],
                divider=bool(ma or mb),
            ),
            inline=False,
        )

    # --- Merits sections -----------------------------------------------------
    if ma and mb:
        embed.add_field(
            name="🧪  R S S   H E A L I N G",
            value=section([
                vs_row("💧", "Est. Mana Cost", ma["heal_mana"], mb["heal_mana"]),
                vs_row("5️⃣", "T5 Healed", ma["t5_healed"], mb["t5_healed"]),
                vs_row("4️⃣", "T4 Healed", ma["t4_healed"], mb["t4_healed"]),
                f"*Estimated at {MANA_PER_T5:.0f} mana per T5 · "
                f"{MANA_PER_T4:.0f} per T4*",
            ]),
            inline=False,
        )
        embed.add_field(
            name="🛡️  T R O O P   M E R I T S",
            value=section([
                vs_row(emoji, label, ma[key], mb[key])
                for key, emoji, label, _ in MERIT_STATS
            ]),
            inline=False,
        )
        pct_a = (ma["enemy"] / ma["total"] * 100) if ma["total"] else 0
        pct_b = (mb["enemy"] / mb["total"] * 100) if mb["total"] else 0
        embed.add_field(
            name="🔍  M E R I T   Q U A L I T Y",
            value=section([
                vs_row("🎯", "Enemy (Real) Merits", ma["enemy"], mb["enemy"]),
                f"*Real share: {pct_a:.0f}% vs {pct_b:.0f}%*",
                vs_row("🤝", "Traded Merits", ma["traded"], mb["traded"]),
            ], divider=False),
            inline=False,
        )

    elif ma or mb:
        got = ma or mb
        have_team = team_a if ma else team_b
        missing_team = team_b if ma else team_a
        embed.add_field(
            name=f"🧪  M E R I T S   —   {side_name(have_team)} only",
            value=section([
                f"💧 **Est. Healing Mana:** {got['heal_mana']:,}\n"
                f"5️⃣ **T5 Healed:** {got['t5_healed']:,}\n"
                f"4️⃣ **T4 Healed:** {got['t4_healed']:,}",
                "\n".join(
                    f"{emoji} **{label}:** {got[key]:,}"
                    for key, emoji, label, _ in MERIT_STATS
                ),
                f"*No merits export for {side_name(missing_team)}. "
                f"Upload one with `!ingestmerits <server>`.*",
            ], divider=False),
            inline=False,
        )

    # --- Footer --------------------------------------------------------------
    footer = []
    if ma or mb:
        footer.append(f"🧾 From the daily exports: {merit_label}")
        if missing_merits:
            footer.append("⚠️ No export for these days from "
                          + ", ".join(lb.server_label(s) for s in missing_merits)
                          + ": merit sections cover the others only.")
    if older:
        footer.append("⚠️ Older export, so fewer days: "
                      + ", ".join(f"{lb.server_label(s)} through {ends[s]}" for s in older))
    if merits_from_scan:
        footer.append("📅 From the scans " + f"{win['prev_title']} → {win['latest_title']}: "
                      + ", ".join(lb.server_label(s) for s in merits_from_scan))
    no_data = [s for s in missing_data if s not in missing_merits]
    if no_data:
        footer.append("⚠️ No players at 50M+: " + ", ".join(lb.server_label(s) for s in no_data))
    embed.set_footer(text="\n".join(footer))
    embed.timestamp = datetime.now(UTC)
    return embed


# -----------------------------------------------------------------------------
# The command
# -----------------------------------------------------------------------------

def parse_team(token):
    """'nvr+-i-' or '375+509' -> ['375', '509']; 'yss' -> ['357']; else None."""
    parts = [p.strip() for p in re.split(r"[+&]", str(token)) if p.strip()]
    if not parts:
        return None
    team = []
    for p in parts:
        srv = lb.parse_server(p)
        # No count argument here, so a bare known number is always a server
        if srv is None and p.isdigit() and p in lb.SERVER_NAMES:
            srv = p
        if srv is None or srv == "all":
            return None
        if srv not in team:
            team.append(srv)
    return team


@bot.command(name="matchups", aliases=["matchup", "vs", "versus", "compare"])
async def matchups(ctx, *args):
    """
    War comparison, combined or kingdom by kingdom.

        !matchups                   our fight in the current zone, over that zone's days
        !matchups all               every fight in the current zone
        !matchups z3                our fight in Zone 3 (z2, z3, final)
        !matchups z3 all            every fight in Zone 3
        !matchups rff               the fight that includes RFF in the current zone
        !matchups nvr dice          just NVR vs DICE
        !matchups nvr dice 1d       just NVR vs DICE, yesterday
        !matchups nvr+45vv dice+pgd any custom sides, joined with +
    A window (1d, 7d, season, a date) replaces the zone's days.
    """
    if not await channel_allowed(ctx):
        return

    async with ctx.typing():
        try:
            season = DEFAULT_SEASON
            window = None
            show_all = False
            teams, unknown, zone_tokens = [], [], []

            for token in args:
                t = str(token).strip()
                tl = t.lower()
                if not tl:
                    continue
                if tl in ("all", "*", "everyone"):
                    show_all = True
                    continue
                if tl in SEASON_SHEETS:
                    season = tl
                    continue
                if tl in ("final", "fz", "finalzone") or re.fullmatch(r"z(one)?\d+", tl):
                    zone_tokens.append(tl)
                    continue
                if lb.parse_window(tl) is not None:
                    window = tl
                    continue
                team = parse_team(tl)
                if team:
                    teams.append(team)
                    continue
                unknown.append(t)

            if unknown:
                known = ", ".join(f"`{v}` ({k})" for k, v in lb.SERVER_NAMES.items())
                await ctx.send(f"❌ Didn't understand `{unknown[0]}`.\nServers: {known}")
                return
            if len(teams) > 2:
                await ctx.send(
                    "❌ Name two sides at most. Join kingdoms with `+`, "
                    "e.g. `!matchups nvr+-i- yss`."
                )
                return

            cfg = season_cfg(season)
            zone = current_zone(season)
            if zone_tokens:
                zone = find_zone(season, zone_tokens[-1])
                if zone is None:
                    names = ", ".join(f"`{zone_key(z['name'])}`"
                                      for z in SEASON_CONFIG.get(season, {}).get("zones", []))
                    await ctx.send(f"❌ No zone `{zone_tokens[-1]}` in `{season}`."
                                   + (f" Zones: {names}" if names else ""))
                    return
            zone_days = False   # True when the window is the zone's own days
            if zone is not None:
                cfg["matchups"] = zone_pairings(season, zone)
                cfg["label"] = f"{cfg['label']} · {zone['name']}"
                if zone.get("start") and zone["start"] > date.today():
                    cfg["label"] += f" (starts {zone['start']:%d %b})"
                # No window given: count only the zone's own days, once it has started
                if (window is None and zone.get("start") and zone["start"] <= date.today()):
                    window = f"{zone['start']}..{zone['end']}" if zone.get("end") else zone["start"].isoformat()
                    zone_days = True

            if len(teams) == 2:
                team_a, team_b = teams
                if set(team_a) & set(team_b):
                    await ctx.send("❌ A kingdom can't be on both sides.")
                    return
                pairings = [(team_a, team_b)]
            elif len(teams) == 1:
                wanted = set(teams[0])
                pairings = [p for p in cfg["matchups"] if wanted & set(p[0] + p[1])]
                if not pairings:
                    await ctx.send(
                        f"❌ {side_name(teams[0])} isn't in any fight "
                        f"{'in ' + zone['name'] if zone else 'this season'}. "
                        f"Name an opponent too, e.g. `!matchups {teams[0][0]} 357`."
                    )
                    return
            elif show_all:
                pairings = cfg["matchups"]
            else:
                pairings = [p for p in cfg["matchups"] if cfg["home"] in p[0] + p[1]]

            if not pairings:
                await ctx.send(
                    f"❌ No matchups configured for `{season}`. Add them to `SEASON_CONFIG`."
                )
                return

            # Only for kingdoms without an export; None when there aren't two scans
            win = await get_window_data(season, window)

            for i, (team_a, team_b) in enumerate(pairings):
                embed = await build_matchup_embed(
                    team_a, team_b, win, window, season, cfg["label"]
                )
                if embed is None:
                    day = zone and zone.get("start")
                    await ctx.send(
                        f"⏳ No numbers for **{side_name(team_a)} vs {side_name(team_b)}** in that time yet."
                        + (f" {zone['name']} started {day:%d %b}, and a day's export arrives the night after it."
                           if zone_days else "")
                    )
                    continue
                await ctx.send(embed=embed)
                if i < len(pairings) - 1:
                    await ctx.send("​\n" + "━" * 30 + "\n​")

        except Exception as e:
            await ctx.send(f"❌ **Error:** {e}")


TOKEN = os.getenv("TOKEN")
# The NVR Stats website; !progress links to the player page there. Empty turns the link off.
WEB_URL = os.getenv("WEB_URL", "https://nvr-web-production.up.railway.app").rstrip("/")


# ── Website link that always stays the last message in one channel ──
# Empty WEB_STICKY_CHANNEL_ID (or WEB_URL) turns it off.
WEB_STICKY_CHANNEL_ID = int(os.getenv("WEB_STICKY_CHANNEL_ID", "1378735765827358791") or 0)
WEB_STICKY_DELAY = 60      # seconds of quiet chat before the link moves back to the bottom
WEB_STICKY_TITLE = "NVR Stats"

_web_sticky_task = None
_web_sticky_lock = asyncio.Lock()


def web_sticky_message():
    embed = discord.Embed(
        title=f"{WEB_STICKY_TITLE} · {WEB_URL.split('//')[-1]}", url=WEB_URL, color=0xC9A227,
        description="**My page:** your merits, mana and rank\n"
                    "**Zones:** progress of every alliance per zone\n"
                    "**Leaderboards**, Sun vs Moon and Compare\n"
                    "*Log in with Discord. NVR members only.*")
    embed.set_thumbnail(url=f"{WEB_URL}/static/crest-still.jpg")  # crest centred in the square
    view = discord.ui.View()
    view.add_item(discord.ui.Button(label="Open NVR Stats", url=WEB_URL))
    return embed, view


def _is_web_sticky(message):
    return (message.author.id == bot.user.id and message.embeds
            and (message.embeds[0].title or "").startswith(WEB_STICKY_TITLE + " · "))


async def web_sticky_repost():
    """Post the link at the bottom and delete the previous one (its id is kept in bot_state)."""
    if not (WEB_STICKY_CHANNEL_ID and WEB_URL):
        return
    async with _web_sticky_lock:
        channel = bot.get_channel(WEB_STICKY_CHANNEL_ID)
        if not channel:
            return
        old_id = int(await db.get_state("web_sticky_msg") or 0)
        if old_id and channel.last_message_id == old_id:
            return  # already at the bottom
        embed, view = web_sticky_message()
        try:
            new = await channel.send(embed=embed, view=view)
        except discord.HTTPException:
            return
        await db.set_state("web_sticky_msg", new.id)
        if old_id:
            try:
                await channel.get_partial_message(old_id).delete()
            except discord.HTTPException:
                pass


async def _web_sticky_later():
    await asyncio.sleep(WEB_STICKY_DELAY)
    await web_sticky_repost()


@bot.listen("on_message")
async def _web_sticky_on_message(message):
    global _web_sticky_task
    if message.channel.id != WEB_STICKY_CHANNEL_ID or _is_web_sticky(message):
        return
    # Each new message restarts the wait, so the link moves down once the chat is quiet
    if _web_sticky_task and not _web_sticky_task.done():
        _web_sticky_task.cancel()
    _web_sticky_task = asyncio.create_task(_web_sticky_later())


# =============================================================================
# AUTOMATION — freshness notes, reminders, !link, daily report
# =============================================================================

REPORT_HOUR_UTC = 10          # daily report: never before this hour (UTC) ...
REPORT_SETTLE_MINUTES = 10    # ... and once our newest export has been in this long,
                              # so the other servers' files from the same run are in too
REMINDER_HOUR_UTC = 15        # reminders checked from 15:00 UTC (after the 14:30 export)
SCAN_REMINDER_AFTER_DAYS = 3  # scan reminder once the newest scan is this many days old
SCAN_REMINDER_USER_ID = 342949093401821195   # who the scan reminder pings
# Off switch for the daily report and the scan/export reminders. They also stay
# quiet by themselves before the season's start and 2 days after its end
# (_season_running), so this can be True ahead of the start date.
AUTOMATION_ENABLED = True
LORD_ID_RE = re.compile(r"^\d{5,12}$")


def scan_age_note(latest_title):
    """Footer warning when the newest scan is more than a day old."""
    try:
        d = date.fromisoformat(str(latest_title))
    except ValueError:
        return ""
    days = (datetime.now(UTC).date() - d).days
    if days <= 1:
        return ""
    return (f"\n⚠️ Newest scan is {days} days old — mana may be behind "
            f"(merits and T4/T5 deads are current).")


def _season_running(today=None):
    cfg = SEASON_CONFIG.get(DEFAULT_SEASON, {})
    start, end = cfg.get("start"), cfg.get("end")
    today = today or datetime.now(UTC).date()
    if not start or today < start:
        return False
    return not end or today <= end + timedelta(days=2)


# -----------------------------------------------------------------------------
# Reminders + scheduled report (one loop, hourly)
# -----------------------------------------------------------------------------

@tasks.loop(minutes=30)
async def automation_loop():
    try:
        now = datetime.now(UTC)
        today = now.date()
        if not AUTOMATION_ENABLED or not _season_running(today):
            return

        if now.hour >= REPORT_HOUR_UTC:
            await post_daily_report_once(today)

        if now.hour < REMINDER_HOUR_UTC:
            return
        channel = bot.get_channel(SCAN_INGEST_CHANNEL_ID)
        if channel is None:
            return
        start = season_start()

        # Scans: remind once the newest scan (or the season start, if there's
        # none yet) is SCAN_REMINDER_AFTER_DAYS days old
        dates = await db.get_latest_dates(DEFAULT_SEASON, n=1)
        last_scan = dates[0] if dates else None
        scan_age = (today - (last_scan or start)).days
        if (scan_age >= SCAN_REMINDER_AFTER_DAYS
                and await db.get_state("reminded_scan") != today.isoformat()):
            when = (f"{scan_age} days ago ({last_scan})"
                    if last_scan else "never this season")
            await channel.send(
                f"<@{SCAN_REMINDER_USER_ID}> 📸 **Scan reminder** — the last scan was {when}. "
                f"Mana gathered stays behind until the next `!ingest {DEFAULT_SEASON}`.",
                allowed_mentions=discord.AllowedMentions(users=[discord.Object(SCAN_REMINDER_USER_ID)],
                                                         roles=False, everyone=False),
            )
            await db.set_state("reminded_scan", today.isoformat())

        # Exports: by now yesterday's export should have arrived
        expected = today - timedelta(days=1)
        missing = []
        servers = season_servers()
        for s in servers if expected >= start else []:
            dates = await db.get_latest_dates(merits_dataset(s), n=1)
            if not dates or dates[0] < expected:
                missing.append(s)
        if missing and await db.get_state("reminded_export") != today.isoformat():
            await channel.send(
                f"<@&{SCAN_ADMIN_ROLE_ID}> 📦 **No merits export for {expected}** — "
                + ("the export script hasn't posted. Is the PC on? Check `run_output.txt` in `C:\\codexport`."
                   if len(missing) == len(servers) else
                   "missing: " + ", ".join(lb.server_label(s) for s in missing)
                   + ". Comparisons use their older numbers until it arrives. "
                     "Check `cod_export.log` in `C:\\codexport`."),
                allowed_mentions=discord.AllowedMentions(roles=[discord.Object(SCAN_ADMIN_ROLE_ID)]),
            )
            await db.set_state("reminded_export", today.isoformat())
    except Exception as e:
        print(f"⚠️ automation_loop: {e}")


@automation_loop.before_loop
async def _automation_wait():
    await bot.wait_until_ready()


# -----------------------------------------------------------------------------
# !link — remember a member's Lord ID
# -----------------------------------------------------------------------------

async def find_player(lord_id):
    """(name, server) for a Lord ID, from the latest scan or our export."""
    lid = str(lord_id).strip()
    cached = bot_cache["seasons"].get(DEFAULT_SEASON)
    if cached:
        headers = cached["latest"][0]
        c_id = lb.find_col(headers, "lord_id")
        c_name = lb.find_col(headers, "name")
        c_srv = lb.find_col(headers, "home_server")
        if c_id:
            i_id = headers.index(c_id)
            for r in cached["latest"][1:]:
                if i_id < len(r) and str(r[i_id]).strip() == lid:
                    name = r[headers.index(c_name)] if c_name else "?"
                    srv = "".join(ch for ch in str(r[headers.index(c_srv)]) if ch.isdigit()) if c_srv else ""
                    return str(name).strip(), srv
    for server in season_servers():
        rows, _ = await export_rows(DEFAULT_SEASON, None, [server])
        if rows and lid in rows:
            r = rows[lid]
            col = lb.find_col(list(r.keys()), "Character Name")
            return str(r.get(col, "?")).strip(), server
    return None


def season_servers(season=None):
    """Every kingdom in this season's pairings, our home first."""
    cfg = season_cfg(season or DEFAULT_SEASON)
    out = [cfg["home"]]
    for s in cfg["servers"]:
        if s not in out:
            out.append(s)
    return out


async def resolve_lord_id(ctx, args):
    """
    Work out whose stats a command is for, from loose arguments:
        123456789   that ID          @member   their linked ID
        (nothing)   the caller's linked ID
    Returns (lord_id or None, remaining args). Sends the reason when None.
    """
    args = list(args)
    if args:
        m = re.fullmatch(r"<@!?(\d+)>", str(args[0]).strip())
        if m:
            linked = await db.get_link(int(m.group(1)))
            if not linked:
                await ctx.send("❌ That member hasn't linked a Lord ID yet (`!link <id>`).")
                return None, args[1:]
            return linked, args[1:]
        if LORD_ID_RE.match(str(args[0]).strip()):
            return str(args[0]).strip(), args[1:]
    linked = await db.get_link(ctx.author.id)
    if not linked:
        await ctx.send(
            "❓ Which account? Add a Lord ID, e.g. `!progress 11659353`, or link yours "
            "once with `!link 11659353` and then just type `!progress`."
        )
        return None, args
    return linked, args


@bot.command(name="link")
async def link_cmd(ctx, lord_id: str = None):
    """!link <lord_id> — remember your account, then !progress works without an ID."""
    if not await channel_allowed(ctx):
        return
    if not lord_id or not LORD_ID_RE.match(lord_id.strip()):
        current = await db.get_link(ctx.author.id)
        await ctx.send(
            ("🔗 You're linked to `" + current + "`. " if current else "")
            + "Usage: `!link 11659353` (your Lord ID from your in-game profile)."
        )
        return
    found = await find_player(lord_id)
    if not found:
        await ctx.send(
            f"❌ `{lord_id}` isn't in the latest scan or export. Check the number — "
            f"it's the Lord ID on your in-game profile."
        )
        return
    name, server = found
    await db.set_link(ctx.author.id, lord_id.strip())
    tag = lb.SERVER_NAMES.get(server, "")
    await ctx.send(
        f"🔗 Linked to **{('[' + tag + '] ') if tag else ''}{name}** (`{lord_id.strip()}`). "
        f"Now just type `!progress`, or `!progress 7d`."
    )


@bot.command(name="unlink")
async def unlink_cmd(ctx):
    removed = await db.remove_link(ctx.author.id)
    await ctx.send("🔓 Unlinked." if removed else "ℹ️ You weren't linked.")


# -----------------------------------------------------------------------------
# Daily report — merits and power from the daily exports
# -----------------------------------------------------------------------------

async def export_power_change(server, window, season):
    """
    lord_id -> (name, current-power change) between the window's two exports.
    Returns (dict, None) or (None, reason) when there aren't two exports yet.
    """
    dataset = merits_dataset(server, season)
    base_date, end_date, label = await resolve_window_dates(dataset, window)
    if end_date is None:
        return None, label
    # From the season's first day on: the first export is the closest to "before"
    base_date = base_date or await db.get_oldest_date(dataset)
    latest = strip_excluded(await db.get_scan(dataset, end_date), ID_COLUMN_MERITS)
    base = strip_excluded(await db.get_scan(dataset, base_date), ID_COLUMN_MERITS)
    if not latest or not base:
        return None, "export missing"
    out = {}
    hl, rows_l = lb.as_dicts(latest)
    hb, rows_b = lb.as_dicts(base)
    cid_l, cid_b = lb.find_col(hl, ID_COLUMN_MERITS), lb.find_col(hb, ID_COLUMN_MERITS)
    cp_l, cp_b = lb.find_col(hl, "Current Power"), lb.find_col(hb, "Current Power")
    name_col = lb.find_col(hl, "Character Name")
    before = {str(r.get(cid_b, "")).strip(): lb.to_int(r.get(cp_b, 0)) for r in rows_b}
    for r in rows_l:
        lid = str(r.get(cid_l, "")).strip()
        if lid in before:
            out[lid] = (str(r.get(name_col, "?")).strip(),
                        lb.to_int(r.get(cp_l, 0)) - before[lid], server)
    return out, None


async def build_daily_report(season=None):
    """One embed summarising the newest export day. (embed, None) or (None, reason)."""
    season = season or DEFAULT_SEASON
    cfg = season_cfg(season)
    home = cfg["home"]
    dates = await db.get_latest_dates(merits_dataset(home, season), n=1)
    if not dates:
        return None, "No merits export yet this season."
    day = dates[0]
    cfg = season_cfg(season, day)   # the pairings of the day reported, not of today

    embed = discord.Embed(
        title=f"📰 Daily report — {day:%A %d %B}",
        description=(f"What happened on **{day:%d %b}** (00:00–23:59 UTC) · "
                     f"`{cfg['label']}` · *≥50M power*"),
        color=lb.server_color(home),
    )

    our_team = next((a if home in a else b for a, b in cfg["matchups"]
                     if home in a + b), [home])

    # --- each pairing: yesterday + season so far -----------------------------
    for team_a, team_b in cfg["matchups"]:
        ma, _ = await aggregate_merits(team_a, "1d", season=season)
        mb, _ = await aggregate_merits(team_b, "1d", season=season)
        sa, _ = await aggregate_merits(team_a, None, season=season)
        sb, _ = await aggregate_merits(team_b, None, season=season)

        rows = []
        if ma and mb:
            rows.append(vs_row("🧠", "Merits that day", ma["total"], mb["total"]))
        pa = pb = None
        for team, which in ((team_a, "a"), (team_b, "b")):
            total, ok = 0, False
            for s in team:
                ch, _ = await export_power_change(s, "1d", season)
                if ch is not None:
                    ok = True
                    total += sum(v[1] for v in ch.values())
            if which == "a":
                pa = total if ok else None
            else:
                pb = total if ok else None
        if pa is not None and pb is not None:
            rows.append(vs_row_power("📉", "Power change that day", pa, pb))
        if sa and sb:
            rows.append(vs_row("🏁", "Merits this season", sa["total"], sb["total"]))
        missing = [s for s in team_a + team_b
                   if day not in await db.get_latest_dates(merits_dataset(s, season), n=1)]
        if missing:
            rows.append(f"⚠️ *No export for {day:%d %b} yet: "
                        + ", ".join(lb.server_label(s) for s in missing) + "*")
        if rows:
            embed.add_field(
                name=f"⚔️  {side_name(team_a)}  vs  {side_name(team_b)}",
                value=section(rows),
                inline=False,
            )

    # --- our side: top merits that day ------------------------------------------
    data, used, _ = await merits_tables(our_team, "1d", season)
    if data:
        entries, _ = lb.rank_table(
            data, "Total Merits", id_col="Character ID", name_col="Character Name",
            alliance_col="Tag", power_col="Historical Highest Power",
            server_col=None, min_power=25_000_000, top=True, limit=5, drop_zero=True,
        )
        if entries:
            embed.add_field(
                name=f"🏆  Top merits that day — {side_name(our_team)}",
                value="\n".join(
                    f"{lb.rank_icon(i)} `[{e['alliance']}]` **{e['name']}** — `{lb.fmt(e['value'])}`"
                    for i, e in enumerate(entries, 1)
                ),
                inline=False,
            )

    # --- our side: biggest power losses that day -------------------------------
    losses = []
    for s in our_team:
        ch, _ = await export_power_change(s, "1d", season)
        if ch:
            losses += [(v[1], v[0], v[2]) for v in ch.values() if v[1] < 0]
    losses.sort()
    if losses:
        embed.add_field(
            name=f"📉  Biggest power losses — {side_name(our_team)}",
            value="\n".join(
                f"`{i:>2}.` `[{lb.SERVER_NAMES.get(srv, srv)}]` **{name}** — `{lb.fmt(chg)}`"
                for i, (chg, name, srv) in enumerate(losses[:5], 1)
            ),
            inline=False,
        )

    footer = (f"Merits and power from the daily export · data through {day}\n"
              f"!report shows this any time · !matchups for the full picture")
    if (day - cfg["start"]).days < 7:   # first week of the season only
        footer += "\n🔗 New: !link <your Lord ID> once, then !progress needs no ID"
    embed.set_footer(text=footer)
    embed.timestamp = datetime.now(UTC)
    return embed, None


async def post_daily_report_once(today):
    """
    Post the report once for every new day of export data, if a channel is set.

    It goes out when the export for a new day arrives (the export script runs
    in the afternoon), not at a fixed hour, so it always shows yesterday rather
    than the day before. A day is never reported twice, so a missing export
    means no report instead of a repeat of the last one.
    """
    channel_id = await db.get_state("report_channel")
    if not channel_id:
        return
    channel = bot.get_channel(int(channel_id))
    if channel is None:
        return
    rows = await db.list_scan_dates(merits_dataset(home_server()), limit=1)
    if not rows:
        return
    day, ingested_at = rows[0]["scan_date"], rows[0]["ingested_at"]
    if ingested_at and datetime.now(UTC) - ingested_at < timedelta(minutes=REPORT_SETTLE_MINUTES):
        return

    last_day = await db.get_state("report_last_day")
    if last_day is None:
        # Before this was tracked, the report went out at 10:00 with the export
        # from two days earlier; carry on from there without repeating a day.
        posted = await db.get_state("report_last_posted")
        if posted:
            last_day = min(day, date.fromisoformat(posted) - timedelta(days=2)).isoformat()
    if last_day and day.isoformat() <= last_day:
        return

    embed, _ = await build_daily_report()
    if embed is None:
        return
    await channel.send(embed=embed)
    await db.set_state("report_last_day", day.isoformat())
    await db.set_state("report_last_posted", today.isoformat())


@bot.command(name="report", aliases=["daily"])
async def report_cmd(ctx):
    """Today's daily report, on demand."""
    if not await channel_allowed(ctx):
        return
    async with ctx.typing():
        embed, reason = await build_daily_report()
        await ctx.send(embed=embed) if embed else await ctx.send(f"❌ {reason}")


@bot.command(name="reportchannel")
@scan_admin()
async def reportchannel_cmd(ctx, channel: str = None):
    """!reportchannel #channel — where the daily report goes. 'off' stops it."""
    if channel and channel.lower() == "off":
        await db.set_state("report_channel", None)
        await ctx.send("🔕 Daily report switched off.")
        return
    m = re.fullmatch(r"<#(\d+)>", channel or "")
    if not m:
        current = await db.get_state("report_channel")
        await ctx.send(
            (f"📰 Daily report goes to <#{current}> once each day's export is in. "
             if current else "📰 No report channel set. ")
            + "Set it with `!reportchannel #channel`, or `!reportchannel off`."
        )
        return
    await db.set_state("report_channel", m.group(1))
    await ctx.send(f"✅ Daily report will post in <#{m.group(1)}> every day, once that "
                   f"day's export is in (not before {REPORT_HOUR_UTC}:00 UTC).")



@bot.event
async def setup_hook():
    """
    Runs once, before the bot connects to Discord. If the database can't be
    reached the bot stops here with the error in the logs (and the host
    restarts it), instead of showing as online with nothing working.
    """
    await db.init_db()
    await db.upgrade_schema()
    await db.ensure_exclusions_table()
    await db.ensure_state_tables()
    await refresh_exclusions()
    for ext in ("spydetect", "dashboard", "activity_checks"):
        await bot.load_extension(ext)

    fetch_sheets_background.start()   # caches: exclusions, 375 export, seasons
    update_utc_channels.start()       # waits for the bot to be ready itself
    automation_loop.start()           # reminders + daily report (also waits)


@bot.event
async def on_ready():
    # Runs again after every reconnect, so only light work belongs here
    print(f"✅ Bot is online as {bot.user}")
    asyncio.create_task(web_sticky_repost())  # first post, or catch up on chat missed while offline


@bot.event
async def on_command_error(ctx, error):
    """One place for command errors, so typos and refused checks don't fill the
    logs with tracebacks and people get a hint instead of silence."""
    # Commands and cogs with their own error handler deal with it themselves
    if ctx.command and ctx.command.has_error_handler():
        return
    if ctx.cog and ctx.cog.has_error_handler():
        return

    error = getattr(error, "original", error)
    if isinstance(error, commands.CommandNotFound):
        return                                  # "!!!", typos, other bots' commands
    if isinstance(error, (commands.MissingPermissions, commands.MissingRole,
                          commands.MissingAnyRole)):
        await ctx.send("❌ You don't have permission to use this command.")
        return
    if isinstance(error, commands.CheckFailure):
        return                                  # our checks already explain themselves
    if isinstance(error, commands.MissingRequiredArgument):
        await ctx.send(f"❌ Missing `{error.param.name}`. Usage: `!{ctx.command.qualified_name} "
                       f"{ctx.command.signature}` · `!help {ctx.command.name}` for more.")
        return
    if isinstance(error, (commands.BadArgument, commands.BadUnionArgument)):
        await ctx.send(f"❌ {error}")
        return
    if isinstance(error, commands.CommandOnCooldown):
        await ctx.send(f"⏳ Try again in {error.retry_after:.0f}s.")
        return

    print(f"⚠️ Error in !{ctx.command}: {error!r}")
    traceback.print_exception(type(error), error, error.__traceback__)
    try:
        await ctx.send("❌ Something went wrong with that command. It's been logged.")
    except discord.HTTPException:
        pass



# ─────────────────────────────────────────────────────────────
#  RSS SELLING QUEUE
#
#  Buyers:  📥 Join Queue · 📤 Leave Queue · 📊 My Status · ✅ I'm in position
#  Sellers: ▶️ Call Next (pick what to send + where to go) · 📦 My Deliveries
#           (✅ Delivered / ❌ Decline per buyer, several buyers at once)
# ─────────────────────────────────────────────────────────────

# ── Config ───────────────────────────────────────────────────
RSS_SELLER_ROLE_ID = 1553185357095506000                     # ⬅️ role your RSS sellers have (admins can always use it)
RSS_LOG_CHANNEL_ID = CONFIRM_CHANNEL_ID    # where "delivered / declined" logs go (None = off)
WEEKLY_LIMIT = 2_000_000_000               # max a member can RECEIVE per week (2B)
MAX_ORDER_TOTAL = 10_000_000_000           # biggest single order (10B = 5 weeks) – None = no cap
MIN_ORDER = 1_000_000                      # smallest order allowed (1M)
MAX_ACTIVE_PER_SELLER = 4                  # how many buyers one seller can serve at the same time
RESET_TZ = ZoneInfo("Europe/Berlin")       # weekly limit resets Monday 00:00 in this timezone
DM_ON_CALL = True                          # also DM the buyer when they're called
DM_HEADS_UP = True                         # DM the person who is now next in line
SHOW_MAX = 15                              # how many queue entries the board shows
RSS_STATE_FILE = os.path.join(BOT_DATA_DIR, "rss_queue.json")   # on the /data volume → survives deploys

# Order matters: this is also the order the bot suggests when splitting over weeks
RSS_RESOURCES = {"Gold": "🪙", "Wood": "🪵", "Ore": "⛏️"}

RSS_PANEL_TITLE = "💰 RSS Selling Queue"
RSS_COLOR = discord.Color.from_rgb(241, 196, 15)


# ── State (saved to disk so it survives restarts) ────────────
def _rss_migrate(entry):
    """Older entries only had 'amount' – turn them into a resources dict."""
    if "resources" not in entry:
        entry["resources"] = {entry.get("rss_type") or "RSS": entry.get("amount", 0)}
    entry.pop("amount", None)
    entry.pop("rss_type", None)
    return entry


def _rss_load():
    data = load_json_file(RSS_STATE_FILE)
    data.setdefault("queue", [])        # [{user_id, resources (still to deliver), ign, joined}]
    data.setdefault("deliveries", {})   # {id: {seller_id, user_id, resources, note, ready_at, msgs, ...}}
    data.setdefault("next_id", 1)
    data.setdefault("weekly", {"week": None, "used": {}})
    data.setdefault("panel", {"channel_id": None, "message_id": None})
    data.setdefault("notes", {})        # {seller_id: last used location} – pre-fills the pop-up
    data["queue"] = [_rss_migrate(e) for e in data["queue"]]
    # Old version had one "serving" entry per seller → turn those into deliveries
    for sid, e in data.pop("serving", {}).items():
        _rss_migrate(e)
        did = str(data["next_id"])
        data["next_id"] += 1
        data["deliveries"][did] = {
            "id": did, "seller_id": int(sid), "seller_name": "Seller", "guild_id": None,
            "user_id": e["user_id"], "resources": e["resources"], "ign": e.get("ign", ""),
            "note": e.get("note") or {}, "called_at": e.get("joined", int(time.time())),
            "ready_at": None, "msgs": [],
        }
    return data


rss = _rss_load()
rss_lock = asyncio.Lock()


def _rss_save():
    save_json_atomic(RSS_STATE_FILE, rss)


# ── Week helpers ─────────────────────────────────────────────
def week_key():
    y, w, _ = _dt.datetime.now(RESET_TZ).isocalendar()
    return f"{y}-W{w:02d}"


def _roll_week():
    if rss["weekly"]["week"] != week_key():
        rss["weekly"] = {"week": week_key(), "used": {}}


def _this_monday():
    now = _dt.datetime.now(RESET_TZ)
    return (now - _dt.timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)


def next_reset_ts():
    return int((_this_monday() + _dt.timedelta(days=7)).timestamp())


def week_label(offset):
    if offset == 0:
        return "This week"
    if offset == 1:
        return "Next week"
    monday = _this_monday() + _dt.timedelta(days=7 * offset)
    return f"Week of {monday:%d.%m.}"


def weekly_used(uid):
    _roll_week()
    return rss["weekly"]["used"].get(str(uid), 0)


# ── Amount helpers ───────────────────────────────────────────
def rss_parse_amount(text):
    """Accepts 500m, 1.5b, 1,5b, 2 billion, 750000000, 2.000.000.000 ..."""
    t = text.strip().lower().replace(" ", "").replace("_", "")
    if re.fullmatch(r"\d+,\d{1,2}[a-z]*", t):          # German decimal: 1,5b
        t = t.replace(",", ".")
    elif re.fullmatch(r"\d{1,3}(\.\d{3})+", t):         # 2.000.000.000
        t = t.replace(".", "")
    else:
        t = t.replace(",", "").replace("'", "")
    mult = 1
    for suffix, m in (("billion", 1e9), ("bil", 1e9), ("b", 1e9),
                      ("million", 1e6), ("mil", 1e6), ("m", 1e6), ("k", 1e3)):
        if t.endswith(suffix):
            t, mult = t[: -len(suffix)], m
            break
    try:
        value = float(t)
    except ValueError:
        return None
    return int(round(value * mult)) if value > 0 else None


def rss_fmt(n):
    for size, unit in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if n >= size:
            return f"{n / size:.2f}".rstrip("0").rstrip(".") + unit
    return str(n)


def _fmt_exact(n):
    """Like rss_fmt, but never rounds (used to pre-fill the seller pop-up)."""
    if n % 10_000_000 == 0:
        return rss_fmt(n).lower()
    if n % 1_000_000 == 0:
        return f"{n // 1_000_000}m"
    return str(n)


def res_total(res):
    return sum(res.values())


def _res_order(res):
    known = [k for k in RSS_RESOURCES if res.get(k)]
    other = [k for k in res if k not in RSS_RESOURCES and res.get(k)]
    return known + other


def take_portion(res, allowance):
    """Split `res` into (what fits in `allowance`, what's left). Fills Gold → Wood → Ore."""
    portion, rest = {}, {}
    left = allowance
    for k in _res_order(res):
        v = res[k]
        give = min(v, max(left, 0))
        if give:
            portion[k] = give
            left -= give
        if v - give:
            rest[k] = v - give
    return portion, rest


def res_text(res):
    """🪙 **1B** Gold + 🪵 **1B** Wood (total 2B)"""
    items = [f"{RSS_RESOURCES.get(k, '📦')} **{rss_fmt(res[k])}** {k}" for k in _res_order(res)]
    text = " + ".join(items) if items else "nothing"
    if len(items) > 1:
        text += f" (total {rss_fmt(res_total(res))})"
    return text


def res_short(res):
    """🪙 **1B**  🪵 **1B**  – for the board"""
    return "  ".join(f"{RSS_RESOURCES.get(k, '📦')} **{rss_fmt(res[k])}**" for k in _res_order(res)) or "–"


def res_lines(res):
    """One resource per line – for cards"""
    return "\n".join(f"{RSS_RESOURCES.get(k, '📦')} **{rss_fmt(res[k])}** {k}" for k in _res_order(res)) or "–"


def res_words(res):
    """3B Gold, 3B Wood, 2B Ore – plain text for pop-up titles"""
    return ", ".join(f"{rss_fmt(res[k])} {k}" for k in _res_order(res))


def res_input(res):
    """1b gold 1b wood – what the seller pop-up is pre-filled with"""
    return " ".join(f"{_fmt_exact(res[k])} {k.lower()}" for k in _res_order(res))


_SEND_RE = re.compile(r"(\d[\d.,']*\s*(?:billion|bil|b|million|mil|m|k)?)\s*(gold|wood|ore)\b", re.I)


def parse_send(text):
    """'1b gold 500m wood' → ({'Gold': ..., 'Wood': ...}, None) or (None, error)"""
    found = {}
    for m in _SEND_RE.finditer(text):
        raw, name = m.group(1), m.group(2).capitalize()
        value = rss_parse_amount(raw)
        if value is None:
            if re.fullmatch(r"[0\s.,]+", raw):   # "0 ore" → just skip it
                continue
            return None, f"Couldn't read `{raw.strip()} {name}`."
        if value < 1_000_000:
            return None, f"`{raw.strip()} {name}` is only {value} – did you mean `{raw.strip()}b {name.lower()}`?"
        found[name] = found.get(name, 0) + value
    leftover = re.sub(r"\band\b|[\s,+&/;|]", "", _SEND_RE.sub("", text), flags=re.I)
    if leftover:
        return None, f"Couldn't read `{text}`. Write it like `1b gold 500m wood`."
    return found, None


# ── Location note helpers ────────────────────────────────────
def last_note(seller_id):
    n = rss.get("notes", {}).get(str(seller_id)) or {}
    return {"extra": n} if isinstance(n, str) else n


def location_lines(note):
    if not note:
        return "*Ask the seller*"
    parts = []
    if note.get("alliance"):
        parts.append(f"Alliance: **{note['alliance']}**")
    if note.get("marker"):
        parts.append(f"Marker: **{note['marker']}**")
    if note.get("extra"):
        parts.append(note["extra"])
    return "\n".join(parts) or "*Ask the seller*"


def location_short(note):
    parts = [note.get("alliance"), note.get("marker")] if note else []
    return " · ".join(p for p in parts if p) or "–"


# ── Queue helpers ────────────────────────────────────────────
def deliveries():
    return list(rss["deliveries"].values())


def delivery_of(uid):
    return next((d for d in deliveries() if d["user_id"] == uid), None)


def seller_deliveries(seller_id):
    return sorted((d for d in deliveries() if d["seller_id"] == seller_id), key=lambda d: d["called_at"])


def is_being_served(uid):
    return delivery_of(uid) is not None


def serving_amount(uid):
    return sum(res_total(d["resources"]) for d in deliveries() if d["user_id"] == uid)


def allowance_now(uid):
    return max(WEEKLY_LIMIT - weekly_used(uid) - serving_amount(uid), 0)


def plan_weeks(res, first_allowance):
    """[(week_offset, portion), ...] – how the order will likely be split over the weeks."""
    plan, rest, offset, allowance = [], dict(res), 0, first_allowance
    while res_total(rest) > 0 and offset < 60:
        portion, rest = take_portion(rest, allowance)
        if portion:
            plan.append((offset, portion))
        offset += 1
        allowance = WEEKLY_LIMIT
    return plan


def plan_text(res, uid):
    return "\n".join(f"📅 **{week_label(o)}:** {res_text(p)}" for o, p in plan_weeks(res, allowance_now(uid)))


def queue_index(uid):
    return next((i for i, e in enumerate(rss["queue"]) if e["user_id"] == uid), None)


def next_eligible_index():
    """First person in line who isn't being served and still has allowance this week."""
    for i, e in enumerate(rss["queue"]):
        if not is_being_served(e["user_id"]) and allowance_now(e["user_id"]) > 0:
            return i
    return None


def rss_is_seller(member):
    if not isinstance(member, discord.Member):
        return False
    if member.guild_permissions.administrator:
        return True
    return any(r.id == RSS_SELLER_ROLE_ID for r in member.roles)


def _find_member(user_id, guild_id=None):
    guilds = [bot.get_guild(guild_id)] if guild_id else []
    for g in guilds + list(bot.guilds):
        m = g.get_member(user_id) if g else None
        if m:
            return m
    return None


def can_manage(user, d):
    """The seller who called the buyer – or any other seller/admin (e.g. if they went offline)."""
    if user.id == d["seller_id"]:
        return True
    member = user if isinstance(user, discord.Member) else _find_member(user.id, d.get("guild_id"))
    return rss_is_seller(member)


# ── Messaging helpers ────────────────────────────────────────
async def rss_log(guild, text):
    if RSS_LOG_CHANNEL_ID is None:
        return
    channel = bot.get_channel(RSS_LOG_CHANNEL_ID)
    if channel:
        try:
            await channel.send(text, allowed_mentions=discord.AllowedMentions.none())
        except discord.HTTPException:
            pass


async def rss_dm(user_id, content=None, **kwargs):
    """DM a user. Returns the message, or None if their DMs are closed."""
    try:
        user = bot.get_user(user_id) or await bot.fetch_user(user_id)
        return await user.send(content, **kwargs)
    except discord.HTTPException:
        return None


async def rss_notify_sellers(guild, buyer_id, text):
    """DM everyone with the RSS seller role about a new order (not the buyer themselves)."""
    role = guild.get_role(RSS_SELLER_ROLE_ID) if guild else None
    for member in (role.members if role else []):
        if member.id != buyer_id and not member.bot:
            await rss_dm(member.id, text)


def _msg(ch_id, msg_id):
    return bot.get_partial_messageable(ch_id).get_partial_message(msg_id)


def _buttons(*items):
    """A view that only carries buttons – clicks are handled by _rss_router below,
    so the buttons keep working even after the bot restarts."""
    view = discord.ui.View(timeout=1)
    for item in items:
        view.add_item(item)
    return view


def ready_button(did, disabled=False):
    if disabled:
        return discord.ui.Button(label="Seller notified", emoji="✅", disabled=True,
                                 style=discord.ButtonStyle.secondary, custom_id=f"rssd:ready:{did}:x")
    return discord.ui.Button(label="I'm in position", emoji="✅", style=discord.ButtonStyle.success,
                             custom_id=f"rssd:ready:{did}")


def seller_action_buttons(did, src, name=None, row=None):
    suffix = f" · {name[:18]}" if name else ""
    return [
        discord.ui.Button(label=f"Delivered{suffix}", emoji="✅", style=discord.ButtonStyle.success,
                          custom_id=f"rssd:done:{did}:{src}", row=row),
        discord.ui.Button(label=f"Decline{suffix}", emoji="❌", style=discord.ButtonStyle.danger,
                          custom_id=f"rssd:decline:{did}:{src}", row=row),
    ]


# ── Cards ────────────────────────────────────────────────────
def buyer_call_embed(d, later=None):
    e = discord.Embed(
        title="🔔 It's your turn!",
        description=(f"**{d['seller_name']}** is ready to send you RSS.\n"
                     f"Go to the spot below, then press **✅ I'm in position**."),
        color=RSS_COLOR,
    )
    e.add_field(name="📦 You'll receive", value=res_lines(d["resources"]), inline=True)
    e.add_field(name="🆔 Your ID", value=f"`{d['ign']}`" if d.get("ign") else "*not given*", inline=True)
    e.add_field(name="📍 Where to go", value=location_lines(d.get("note")), inline=False)
    if later:
        e.add_field(name="🗓️ Still to come in later weeks", value=res_short(later), inline=False)
    e.set_footer(text="If you don't show up in time, the seller may skip you.")
    return e


def seller_ready_embed(d, buyer_name):
    e = discord.Embed(
        title=f"📍 {buyer_name} is in position",
        description="Send the RSS now, then press **✅ Delivered**.",
        color=discord.Color.green(),
    )
    e.add_field(name="📦 Send", value=res_lines(d["resources"]), inline=True)
    e.add_field(name="🆔 To ID", value=f"`{d['ign']}`" if d.get("ign") else "*not given*", inline=True)
    e.add_field(name="📍 Location", value=location_short(d.get("note")), inline=False)
    return e


def _status(d):
    if d.get("ready_at"):
        return f"✅ **In position** <t:{d['ready_at']}:R>"
    return f"🚶 On the way · called <t:{d['called_at']}:R>"


def seller_panel(seller_id, header=None):
    """The seller's private '📦 My Deliveries' card with ✅ / ❌ per buyer."""
    mine = seller_deliveries(seller_id)
    e = discord.Embed(title="📦 Your deliveries", color=RSS_COLOR)
    if mine:
        blocks = []
        for n, d in enumerate(mine, 1):
            ign = f" · ID `{d['ign']}`" if d.get("ign") else ""
            blocks.append(f"**{n}.** <@{d['user_id']}> · {res_short(d['resources'])}{ign}\n{_status(d)}")
        e.description = "\n\n".join(blocks)
    else:
        e.description = "*You're not delivering to anyone right now.*"
    e.set_footer(text=f"{len(mine)}/{MAX_ACTIVE_PER_SELLER} buyers · ✅ Delivered counts it · "
                      f"❌ Decline sends them to the back of the queue")

    view = discord.ui.View(timeout=1)
    for row, d in enumerate(mine[:4]):
        member = _find_member(d["user_id"], d.get("guild_id"))
        name = member.display_name if member else f"#{row + 1}"
        for b in seller_action_buttons(d["id"], "l", name, row=row):
            view.add_item(b)
    view.add_item(discord.ui.Button(label="Call next", emoji="▶️", style=discord.ButtonStyle.primary,
                                    custom_id="rssd:call:0", row=4,
                                    disabled=len(mine) >= MAX_ACTIVE_PER_SELLER))
    view.add_item(discord.ui.Button(label="Refresh", emoji="🔄", style=discord.ButtonStyle.secondary,
                                    custom_id="rssd:list:0", row=4))
    return (header or None), e, view


# ── Board ────────────────────────────────────────────────────
def rss_build_embed():
    lines = [f"Weekly limit **{rss_fmt(WEEKLY_LIMIT)}** per member · resets <t:{next_reset_ts()}:R>", ""]

    active = sorted(deliveries(), key=lambda d: d["called_at"])
    lines.append(f"### 🚚 In delivery · {len(active)}")
    if active:
        for d in active:
            icon = "✅" if d.get("ready_at") else "🚶"
            lines.append(f"{icon} <@{d['user_id']}> · {res_short(d['resources'])} · by **{d['seller_name']}**")
    else:
        lines.append("*Nobody right now*")

    waiting = [e for e in rss["queue"] if not is_being_served(e["user_id"])]
    nxt = next_eligible_index()
    nxt_uid = rss["queue"][nxt]["user_id"] if nxt is not None else None
    lines.append("")
    lines.append(f"### 📋 Queue · {len(waiting)}")
    if waiting:
        for n, e in enumerate(waiting[:SHOW_MAX], 1):
            uid = e["user_id"]
            badge = "⏭️" if uid == nxt_uid else f"`{n}.`"
            allow = allowance_now(uid)
            extra = ""
            if allow == 0:
                extra = " · ⏳"
            elif res_total(e["resources"]) > allow:
                extra = f" · 🗓️ {len(plan_weeks(e['resources'], allow))} weeks"
            lines.append(f"{badge} <@{uid}> · {res_short(e['resources'])}{extra}")
        if len(waiting) > SHOW_MAX:
            lines.append(f"*…and {len(waiting) - SHOW_MAX} more*")
    else:
        lines.append("*Empty – press **📥 Join Queue** to order*")

    embed = discord.Embed(title=RSS_PANEL_TITLE, description="\n".join(lines)[:4096], color=RSS_COLOR)
    embed.set_footer(text="🚶 on the way · ✅ in position · ⏳ weekly limit reached · "
                          "🗓️ big orders are split over weeks")
    embed.timestamp = discord.utils.utcnow()
    return embed


async def rss_update_panel():
    ch_id, msg_id = rss["panel"]["channel_id"], rss["panel"]["message_id"]
    if not ch_id or not msg_id:
        return
    channel = bot.get_channel(ch_id)
    if not channel:
        return
    try:
        await channel.get_partial_message(msg_id).edit(embed=rss_build_embed(), view=RSSQueueView())
    except discord.NotFound:
        # Panel was deleted (or just re-posted) – put a fresh one at the bottom
        if rss["panel"]["message_id"] == msg_id:
            await rss_repost_panel()
    except discord.HTTPException:
        pass


# ── Sticky panel: always keep the board as the last message ──
STICKY_PANEL = True        # False = board stays where it was posted
STICKY_DELAY = 5           # seconds to wait after the last chat message before moving the board

_rss_sticky_task = None
_rss_sticky_lock = asyncio.Lock()


async def rss_repost_panel():
    """Post a new board at the bottom and delete the old one."""
    async with _rss_sticky_lock:
        ch_id, old_id = rss["panel"]["channel_id"], rss["panel"]["message_id"]
        channel = bot.get_channel(ch_id) if ch_id else None
        if not channel:
            return
        if old_id and channel.last_message_id == old_id:
            return  # already at the bottom
        try:
            new = await channel.send(embed=rss_build_embed(), view=RSSQueueView())
        except discord.HTTPException:
            return
        rss["panel"]["message_id"] = new.id
        _rss_save()
        if old_id:
            try:
                await channel.get_partial_message(old_id).delete()
            except discord.HTTPException:
                pass


async def _rss_sticky_later():
    await asyncio.sleep(STICKY_DELAY)
    await rss_repost_panel()


@bot.listen("on_message")
async def _rss_sticky_on_message(message):
    global _rss_sticky_task
    if not STICKY_PANEL or message.channel.id != rss["panel"]["channel_id"]:
        return
    if message.id == rss["panel"]["message_id"]:
        return
    if (message.author.id == bot.user.id and message.embeds
            and message.embeds[0].title == RSS_PANEL_TITLE):
        return  # that's the board itself
    # Wait until the chat is quiet for a few seconds, then move the board down once
    if _rss_sticky_task and not _rss_sticky_task.done():
        _rss_sticky_task.cancel()
    _rss_sticky_task = asyncio.create_task(_rss_sticky_later())


# ── Closing a delivery (✅ Delivered / ❌ Decline) ─────────────
async def _cleanup_delivery_msgs(d, text):
    """Remove the 'I'm in position' buttons once a delivery is closed."""
    for m in d.get("msgs", []):
        try:
            if m["kind"] == "ping":
                await _msg(m["ch"], m["id"]).delete()
            else:
                await _msg(m["ch"], m["id"]).edit(content=text, view=None)
        except discord.HTTPException:
            pass


async def close_delivery(did, delivered, closed_by):
    async with rss_lock:
        d = rss["deliveries"].pop(did, None)
        if not d:
            return None
        rest = None
        if delivered:
            _roll_week()
            used = rss["weekly"]["used"]
            key = str(d["user_id"])
            used[key] = used.get(key, 0) + res_total(d["resources"])
            i = queue_index(d["user_id"])
            rest = rss["queue"][i]["resources"] if i is not None else None
        else:
            # Put the undelivered part back into their order and move them to the back
            i = queue_index(d["user_id"])
            entry = rss["queue"].pop(i) if i is not None else {
                "user_id": d["user_id"], "resources": {}, "ign": d.get("ign", ""), "joined": d["called_at"]}
            for k, v in d["resources"].items():
                entry["resources"][k] = entry["resources"].get(k, 0) + v
            rss["queue"].append(entry)
        _rss_save()

    who = closed_by.display_name
    if delivered:
        await _cleanup_delivery_msgs(d, f"✅ **Delivered** by {who}.")
        later = f"\nStill to come in later weeks: {res_short(rest)}" if rest else ""
        await rss_dm(d["user_id"], f"✅ **{who}** marked your delivery as done: {res_text(d['resources'])}.{later}")
        await rss_log(None, f"✅ {closed_by.mention} delivered {res_text(d['resources'])} to <@{d['user_id']}>")
    else:
        await _cleanup_delivery_msgs(d, f"❌ **Declined** by {who}.")
        await rss_dm(d["user_id"],
                     f"❌ **{who}** had to skip your delivery because you didn't reach the spot in time.\n"
                     f"Your order is kept – you're back at the **end of the queue**.")
        await rss_log(None, f"❌ {closed_by.mention} declined <@{d['user_id']}> "
                            f"({res_text(d['resources'])} back in their order)")
    await rss_update_panel()
    return d


# ── Join form ────────────────────────────────────────────────
class RSSOrderModal(discord.ui.Modal, title="Join the RSS queue"):
    gold = discord.ui.TextInput(
        label="🪙 Gold", placeholder="e.g. 1b – leave empty if you don't need gold",
        required=False, max_length=20)
    wood = discord.ui.TextInput(
        label="🪵 Wood", placeholder="e.g. 500m – leave empty if you don't need wood",
        required=False, max_length=20)
    ore = discord.ui.TextInput(
        label="⛏️ Ore", placeholder="e.g. 1.5b – leave empty if you don't need ore",
        required=False, max_length=20)
    ign = discord.ui.TextInput(
        label="In-game ID", placeholder="e.g. 12345678", required=False, max_length=40)

    async def on_submit(self, interaction: discord.Interaction):
        resources = {}
        for name, field in (("Gold", self.gold), ("Wood", self.wood), ("Ore", self.ore)):
            text = field.value.strip()
            if not text or text == "0":
                continue
            value = rss_parse_amount(text)
            if value is None:
                return await interaction.response.send_message(
                    f"❌ Couldn't read the **{name}** amount `{text}`. Try something like `500m` or `1.5b`.",
                    ephemeral=True)
            if value < 1_000_000:
                return await interaction.response.send_message(
                    f"❌ **{name}** `{text}` is only {value}. Did you mean `{text}b` or `{text}m`?", ephemeral=True)
            resources[name] = value

        if not resources:
            return await interaction.response.send_message(
                "❌ Fill in at least one of Gold, Wood or Ore.", ephemeral=True)

        amount = res_total(resources)
        if amount < MIN_ORDER:
            return await interaction.response.send_message(
                f"❌ Minimum order is **{rss_fmt(MIN_ORDER)}**.", ephemeral=True)
        if MAX_ORDER_TOTAL and amount > MAX_ORDER_TOTAL:
            return await interaction.response.send_message(
                f"❌ Max order is **{rss_fmt(MAX_ORDER_TOTAL)}** in total "
                f"({MAX_ORDER_TOTAL // WEEKLY_LIMIT} weeks). Order the rest later.", ephemeral=True)

        uid = interaction.user.id
        async with rss_lock:
            if queue_index(uid) is not None or is_being_served(uid):
                return await interaction.response.send_message(
                    "❌ You're already in the queue. Leave first if you want to change your order.",
                    ephemeral=True)
            rss["queue"].append({
                "user_id": uid,
                "resources": resources,
                "ign": self.ign.value.strip(),
                "joined": int(time.time()),
            })
            position = len(rss["queue"])
            plan = plan_text(resources, uid)
            _rss_save()

        split_note = ("\n*Sellers may split it differently – you'll see exactly what you get each time.*"
                      if len(plan_weeks(resources, allowance_now(uid))) > 1 else "")
        await interaction.response.send_message(
            f"✅ You're **#{position}** in line for {res_text(resources)}.\n{plan}{split_note}\n"
            f"You'll get a ping and a DM when it's your turn.", ephemeral=True)
        await rss_update_panel()
        board = f" · board: <#{rss['panel']['channel_id']}>" if rss["panel"]["channel_id"] else ""
        await rss_notify_sellers(
            interaction.guild, uid,
            f"📥 **New RSS order** from **{interaction.user.display_name}** (<@{uid}>): "
            f"{res_text(resources)} · **#{position}** in line{board}")


# ── Seller "Call next" pop-up ─────────────────────────────────
class RSSCallModal(discord.ui.Modal):
    def __init__(self, buyer_id, order, allowance, suggestion, last, buyer_name, seller_name):
        super().__init__(title=f"{buyer_name or 'Next buyer'} · {res_words(order)}"[:45])
        self.buyer_id = buyer_id
        last = last or {}
        self.send = discord.ui.TextInput(
            label=f"Send now (max {rss_fmt(allowance)} this week)"[:45],
            placeholder="e.g. 1b gold 1b wood",
            default=res_input(suggestion), required=True, max_length=80)
        self.alliance = discord.ui.TextInput(
            label="Alliance the buyer has to join", placeholder="e.g. NVR2",
            default=last.get("alliance") or None, required=True, max_length=40)
        self.marker = discord.ui.TextInput(
            label="Marker / location", placeholder="e.g. marker 'RSS' or X:512 Y:640",
            default=last.get("marker") or None, required=True, max_length=100)
        self.extra = discord.ui.TextInput(
            label="Extra info (optional)", style=discord.TextStyle.paragraph,
            placeholder=f"e.g. ping @{seller_name} if something is wrong"[:100],
            default=last.get("extra") or None, required=False, max_length=200)
        for item in (self.send, self.alliance, self.marker, self.extra):
            self.add_item(item)

    async def on_submit(self, interaction: discord.Interaction):
        seller = interaction.user
        portion, err = parse_send(self.send.value)
        if err:
            return await interaction.response.send_message(f"❌ {err} Press ▶️ Call Next again.", ephemeral=True)
        portion = {k: v for k, v in portion.items() if v}
        if not portion:
            return await interaction.response.send_message("❌ Nothing to send. Press ▶️ Call Next again.",
                                                           ephemeral=True)

        raw_note = {"alliance": self.alliance.value.strip(),
                    "marker": self.marker.value.strip(),
                    "extra": self.extra.value.strip()}
        note = dict(raw_note)
        note["extra"] = note["extra"].replace(f"@{seller.display_name}", seller.mention)

        uid = self.buyer_id
        async with rss_lock:
            i = queue_index(uid)
            if i is None or is_being_served(uid):
                return await interaction.response.send_message(
                    "❌ That buyer was already called by someone else or left the queue. "
                    "Press ▶️ Call Next again.", ephemeral=True)
            entry = rss["queue"][i]
            allowance = allowance_now(uid)
            for k, v in portion.items():
                have = entry["resources"].get(k, 0)
                if v > have:
                    return await interaction.response.send_message(
                        f"❌ <@{uid}> only ordered **{rss_fmt(have)} {k}** (still open). "
                        f"Press ▶️ Call Next again.", ephemeral=True)
            if res_total(portion) > allowance:
                return await interaction.response.send_message(
                    f"❌ That's **{rss_fmt(res_total(portion))}**, but <@{uid}> can only receive "
                    f"**{rss_fmt(allowance)}** more this week. Press ▶️ Call Next again.", ephemeral=True)
            if len(seller_deliveries(seller.id)) >= MAX_ACTIVE_PER_SELLER:
                return await interaction.response.send_message(
                    f"❌ You're already serving {MAX_ACTIVE_PER_SELLER} buyers. Finish one first.",
                    ephemeral=True)

            for k, v in portion.items():
                entry["resources"][k] -= v
                if entry["resources"][k] <= 0:
                    del entry["resources"][k]
            later = dict(entry["resources"]) if entry["resources"] else None
            if not entry["resources"]:
                rss["queue"].pop(i)

            did = str(rss["next_id"])
            rss["next_id"] += 1
            d = {
                "id": did, "seller_id": seller.id, "seller_name": seller.display_name,
                "guild_id": interaction.guild_id, "user_id": uid, "resources": portion,
                "ign": entry.get("ign", ""), "note": note, "called_at": int(time.time()),
                "ready_at": None, "msgs": [],
            }
            rss["deliveries"][did] = d
            rss["notes"][str(seller.id)] = raw_note      # pre-fill next time
            j = next_eligible_index()
            new_first = rss["queue"][j] if j is not None else None
            _rss_save()

        content, embed, view = seller_panel(seller.id, f"📣 Called <@{uid}> – {res_text(portion)}")
        await interaction.response.send_message(content=content, embed=embed, view=view, ephemeral=True)

        card = buyer_call_embed(d, later)
        msgs = []
        try:
            ping = await interaction.channel.send(
                content=f"<@{uid}>", embed=card, view=_buttons(ready_button(did)),
                allowed_mentions=discord.AllowedMentions(users=[discord.Object(uid)]))
            msgs.append({"kind": "ping", "ch": ping.channel.id, "id": ping.id})
        except discord.HTTPException:
            pass
        if DM_ON_CALL:
            dm = await rss_dm(uid, embed=card, view=_buttons(ready_button(did)))
            if dm:
                msgs.append({"kind": "buyer_dm", "ch": dm.channel.id, "id": dm.id})
        async with rss_lock:
            if did in rss["deliveries"]:
                rss["deliveries"][did]["msgs"].extend(msgs)
                _rss_save()

        if DM_HEADS_UP and new_first:
            await rss_dm(new_first["user_id"], "⏭️ Heads up – you're **next** in the RSS queue. Get ready!")
        await rss_update_panel()


async def rss_start_call(interaction: discord.Interaction):
    """Seller pressed ▶️ Call Next – open the pop-up for the next buyer in line."""
    seller = interaction.user
    if not rss_is_seller(seller):
        return await interaction.response.send_message("❌ Only RSS sellers can use this.", ephemeral=True)
    if len(seller_deliveries(seller.id)) >= MAX_ACTIVE_PER_SELLER:
        return await interaction.response.send_message(
            f"❌ You're already serving {MAX_ACTIVE_PER_SELLER} buyers. "
            f"Close one in **📦 My Deliveries** first.", ephemeral=True)
    i = next_eligible_index()
    if i is None:
        waiting = sum(1 for e in rss["queue"] if not is_being_served(e["user_id"]))
        msg = "📭 Nobody left to call right now."
        if waiting:
            msg += f" ({waiting} waiting for next week's limit.)"
        return await interaction.response.send_message(msg, ephemeral=True)
    entry = rss["queue"][i]
    uid = entry["user_id"]
    allowance = allowance_now(uid)
    suggestion, _ = take_portion(entry["resources"], allowance)
    buyer = interaction.guild.get_member(uid) if interaction.guild else None
    await interaction.response.send_modal(RSSCallModal(
        uid, entry["resources"], allowance, suggestion, last_note(seller.id),
        buyer.display_name if buyer else None, seller.display_name))


# ── Board buttons ────────────────────────────────────────────
class RSSQueueView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)  # persistent – survives restarts

    # Buyers (row 0)
    @discord.ui.button(label="Join Queue", emoji="📥", style=discord.ButtonStyle.success,
                       custom_id="rss:join", row=0)
    async def join(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.send_modal(RSSOrderModal())

    @discord.ui.button(label="Leave Queue", emoji="📤", style=discord.ButtonStyle.secondary,
                       custom_id="rss:leave", row=0)
    async def leave(self, interaction: discord.Interaction, button: discord.ui.Button):
        uid = interaction.user.id
        async with rss_lock:
            i = queue_index(uid)
            if i is not None:
                rss["queue"].pop(i)
                _rss_save()
        if i is not None:
            extra = (" Your current delivery still goes ahead – only the rest was cancelled."
                     if is_being_served(uid) else "")
            await interaction.response.send_message(f"👋 You left the queue.{extra}", ephemeral=True)
            await rss_update_panel()
        elif is_being_served(uid):
            await interaction.response.send_message(
                "ℹ️ A seller is already delivering to you – tell them if you want to cancel.", ephemeral=True)
        else:
            await interaction.response.send_message("ℹ️ You're not in the queue.", ephemeral=True)

    @discord.ui.button(label="My Status", emoji="📊", style=discord.ButtonStyle.secondary,
                       custom_id="rss:status", row=0)
    async def status(self, interaction: discord.Interaction, button: discord.ui.Button):
        uid = interaction.user.id
        e = discord.Embed(title="📊 Your RSS status", color=RSS_COLOR)
        view = discord.utils.MISSING

        d = delivery_of(uid)
        if d:
            e.add_field(name="🚚 Delivery in progress",
                        value=(f"**{d['seller_name']}** is sending you {res_text(d['resources'])}\n"
                               f"📍 {location_short(d.get('note'))}\n{_status(d)}"), inline=False)
            if not d.get("ready_at"):
                view = _buttons(ready_button(d["id"]))

        i = queue_index(uid)
        if i is not None:
            entry = rss["queue"][i]
            waiting = [q for q in rss["queue"] if not is_being_served(q["user_id"])]
            pos = next((n for n, q in enumerate(waiting, 1) if q["user_id"] == uid), None)
            where = f"**#{pos}** of {len(waiting)} in line\n" if pos else ""
            e.add_field(name="📋 Your order", value=f"{where}Still open: {res_text(entry['resources'])}",
                        inline=False)
            e.add_field(name="🗓️ Expected plan", value=plan_text(entry["resources"], uid)[:1024], inline=False)
        elif not d:
            e.description = "You're not in the queue. Press **📥 Join Queue** to order."

        e.add_field(name="📈 This week",
                    value=(f"**{rss_fmt(weekly_used(uid))}** received · **{rss_fmt(allowance_now(uid))}** left "
                           f"of {rss_fmt(WEEKLY_LIMIT)}\nResets <t:{next_reset_ts()}:R>"), inline=False)
        await interaction.response.send_message(embed=e, view=view, ephemeral=True)

    # Sellers (row 1)
    @discord.ui.button(label="Call Next", emoji="▶️", style=discord.ButtonStyle.primary,
                       custom_id="rss:next", row=1)
    async def next_customer(self, interaction: discord.Interaction, button: discord.ui.Button):
        await rss_start_call(interaction)

    @discord.ui.button(label="My Deliveries", emoji="📦", style=discord.ButtonStyle.secondary,
                       custom_id="rss:mine", row=1)
    async def my_deliveries(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not rss_is_seller(interaction.user):
            return await interaction.response.send_message("❌ Only RSS sellers can use this.", ephemeral=True)
        content, embed, view = seller_panel(interaction.user.id)
        await interaction.response.send_message(content=content, embed=embed, view=view, ephemeral=True)


# ── Button router for delivery buttons (works after restarts, in DMs too) ──
@bot.listen("on_interaction")
async def _rss_router(interaction: discord.Interaction):
    if interaction.type != discord.InteractionType.component:
        return
    cid = (interaction.data or {}).get("custom_id", "")
    if not cid.startswith("rssd:"):
        return
    parts = cid.split(":")
    action, did = parts[1], parts[2]
    src = parts[3] if len(parts) > 3 else ""
    user = interaction.user

    if action == "call":
        return await rss_start_call(interaction)

    if action == "list":
        content, embed, view = seller_panel(user.id)
        return await interaction.response.edit_message(content=content, embed=embed, view=view)

    d = rss["deliveries"].get(did)

    # Buyer: "✅ I'm in position"
    if action == "ready":
        if not d:
            return await interaction.response.send_message("ℹ️ This delivery is already closed.", ephemeral=True)
        if user.id != d["user_id"]:
            return await interaction.response.send_message("❌ This button is for the buyer only.",
                                                           ephemeral=True)
        if d.get("ready_at"):
            return await interaction.response.send_message("✅ You already confirmed – the seller knows.",
                                                           ephemeral=True)
        async with rss_lock:
            d["ready_at"] = int(time.time())
            _rss_save()
        await interaction.response.edit_message(view=_buttons(ready_button(did, disabled=True)))
        await interaction.followup.send(
            f"✅ **{d['seller_name']}** was told you're in position. Stay there – your RSS is on the way!",
            ephemeral=True)

        # Grey out the button on the other copy (channel ping / DM)
        this_id = interaction.message.id if interaction.message else None
        for m in d.get("msgs", []):
            if m["kind"] in ("ping", "buyer_dm") and m["id"] != this_id:
                try:
                    await _msg(m["ch"], m["id"]).edit(view=_buttons(ready_button(did, disabled=True)))
                except discord.HTTPException:
                    pass

        # Tell the seller – by DM, or in the RSS channel if their DMs are closed
        buyer_name = getattr(user, "display_name", user.name)
        card = seller_ready_embed(d, buyer_name)
        sent = await rss_dm(d["seller_id"], embed=card, view=_buttons(*seller_action_buttons(did, "d")))
        kind = "seller_dm"
        if not sent and rss["panel"]["channel_id"]:
            try:
                sent = await bot.get_channel(rss["panel"]["channel_id"]).send(
                    content=f"<@{d['seller_id']}>", embed=card, view=_buttons(*seller_action_buttons(did, "d")),
                    allowed_mentions=discord.AllowedMentions(users=[discord.Object(d["seller_id"])]))
                kind = "ping"
            except (discord.HTTPException, AttributeError):
                sent = None
        if sent:
            async with rss_lock:
                if did in rss["deliveries"]:
                    rss["deliveries"][did]["msgs"].append({"kind": kind, "ch": sent.channel.id, "id": sent.id})
                    _rss_save()
        return await rss_update_panel()

    # Seller: "✅ Delivered" / "❌ Decline"
    if action in ("done", "decline"):
        if not d:
            if src == "l":
                content, embed, view = seller_panel(user.id, "ℹ️ That delivery was already closed.")
                return await interaction.response.edit_message(content=content, embed=embed, view=view)
            return await interaction.response.edit_message(content="ℹ️ This delivery is already closed.",
                                                           view=None)
        if not can_manage(user, d):
            return await interaction.response.send_message("❌ Only RSS sellers can use this.", ephemeral=True)

        await interaction.response.defer()
        closed = await close_delivery(did, delivered=(action == "done"), closed_by=user)
        if not closed:
            return
        if src == "l":
            verb = "✅ Delivered to" if action == "done" else "❌ Declined"
            content, embed, view = seller_panel(user.id, f"{verb} <@{closed['user_id']}>.")
            await interaction.edit_original_response(content=content, embed=embed, view=view)
        else:
            verb = "✅ **Delivered**" if action == "done" else "❌ **Declined** – buyer moved to the back of the queue"
            try:
                await interaction.edit_original_response(content=verb, view=None)
            except discord.HTTPException:
                pass


# Refresh the board when the week rolls over (so "⏳" people become callable)
_rss_last_week = week_key()


@tasks.loop(minutes=5)
async def rss_week_watch():
    global _rss_last_week
    if week_key() != _rss_last_week:
        _rss_last_week = week_key()
        await rss_update_panel()


# Register the persistent board view once so buttons keep working after a restart
_rss_view_added = False


@bot.listen("on_ready")
async def _rss_on_ready():
    global _rss_view_added
    if not _rss_view_added:
        bot.add_view(RSSQueueView())
        _rss_view_added = True
    if not rss_week_watch.is_running():
        rss_week_watch.start()
    await rss_update_panel()
    if STICKY_PANEL:
        await rss_repost_panel()   # in case people chatted while the bot was offline


# ── Commands (sellers / admins) ──────────────────────────────
@bot.command(name="rsspanel")
async def rss_panel(ctx):
    """Post the queue board in this channel."""
    if not rss_is_seller(ctx.author):
        return
    old = dict(rss["panel"])
    try:
        await ctx.message.delete()
    except discord.HTTPException:
        pass
    msg = await ctx.send(embed=rss_build_embed(), view=RSSQueueView())
    rss["panel"] = {"channel_id": ctx.channel.id, "message_id": msg.id}
    _rss_save()
    # Remove the previous board so there's only ever one
    if old.get("channel_id") and old.get("message_id"):
        old_channel = bot.get_channel(old["channel_id"])
        if old_channel:
            try:
                await old_channel.get_partial_message(old["message_id"]).delete()
            except discord.HTTPException:
                pass


@bot.command(name="rssadd")
async def rss_add(ctx, member: discord.Member, *, order: str = ""):
    """Add someone manually: !rssadd @user 1b gold 500m wood"""
    if not rss_is_seller(ctx.author):
        return
    resources, err = parse_send(order)
    if err or not resources:
        return await ctx.send(f"❌ {err or ''} Use it like `!rssadd @user 1b gold 500m wood`.", delete_after=15)
    async with rss_lock:
        if queue_index(member.id) is not None:
            return await ctx.send(f"❌ {member.display_name} is already in the queue.", delete_after=10)
        rss["queue"].append({"user_id": member.id, "resources": resources,
                             "ign": "", "joined": int(time.time())})
        pos = len(rss["queue"])
        _rss_save()
    await ctx.send(f"✅ Added {member.display_name} as **#{pos}** for {res_text(resources)}.", delete_after=10)
    await rss_update_panel()


@bot.command(name="rssremove")
async def rss_remove(ctx, member: discord.Member):
    """Remove someone completely (queue + running delivery): !rssremove @user"""
    if not rss_is_seller(ctx.author):
        return
    async with rss_lock:
        i = queue_index(member.id)
        if i is not None:
            rss["queue"].pop(i)
        dropped = [rss["deliveries"].pop(d["id"]) for d in deliveries() if d["user_id"] == member.id]
        _rss_save()
    for d in dropped:
        await _cleanup_delivery_msgs(d, "🗑️ Cancelled by a seller.")
    found = i is not None or dropped
    await ctx.send(f"{'🗑️ Removed' if found else 'ℹ️ Not in queue:'} {member.display_name}", delete_after=10)
    await rss_update_panel()


class ConfirmView(discord.ui.View):
    """One red button only the asker can press; `confirmed` tells how it ended."""
    def __init__(self, user_id, label):
        super().__init__(timeout=60)
        self.user_id, self.confirmed = user_id, False
        self.confirm.label = label

    async def interaction_check(self, interaction):
        return interaction.user.id == self.user_id

    @discord.ui.button(style=discord.ButtonStyle.danger)
    async def confirm(self, interaction, button):
        self.confirmed = True
        await interaction.response.defer()
        self.stop()

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction, button):
        await interaction.response.defer()
        self.stop()


@bot.command(name="rssclear")
async def rss_clear(ctx):
    """Empty the whole queue and cancel all running deliveries (weekly totals are kept)."""
    if not rss_is_seller(ctx.author):
        return
    waiting, running = len(rss["queue"]), len(deliveries())
    if not waiting and not running:
        return await ctx.send("ℹ️ The RSS queue is already empty.", delete_after=10)
    view = ConfirmView(ctx.author.id, "Clear the queue")
    question = await ctx.send(f"⚠️ This removes **{waiting}** waiting order(s) and cancels **{running}** "
                              f"running delivery(ies). It can't be undone.", view=view)
    await view.wait()
    try:
        await question.delete()
    except discord.HTTPException:
        pass
    if not view.confirmed:
        return await ctx.send("Nothing was cleared.", delete_after=10)
    async with rss_lock:
        dropped = deliveries()
        rss["queue"] = []
        rss["deliveries"] = {}
        _rss_save()
    for d in dropped:
        await _cleanup_delivery_msgs(d, "🗑️ Cancelled by a seller.")
    await ctx.send("🧹 RSS queue cleared.", delete_after=10)
    await rss_update_panel()

# ─────────────────────────────────────────────────────────────
#  TRANSLATOR
#   • Right-click a message → Apps → "Translate"  (private, into YOUR Discord language)
#   • React with a flag 🇬🇧 🇨🇳 🇩🇪 …              (bot DMs you the translation in that language)
#   • Auto-translate: non-English messages in chosen channels get an English reply
#  Uses Google Translate's free web endpoint – no API key needed.
# ─────────────────────────────────────────────────────────────

# ── Config ───────────────────────────────────────────────────
AUTO_TRANSLATE_CHANNEL_IDS = []      # ⬅️ channel IDs for auto-translate, e.g. [123, 456]  ([] = off)
AUTO_TRANSLATE_TO = "en"             # auto-translate non-English messages into this language
FLAG_NOTICE_DELETE_AFTER = 15        # the "check your DMs" ping after a flag reaction deletes itself after 15 s
TRANSLATE_MIN_CHARS = 2              # ignore super short messages ("k", "?")
# Optional but recommended: a free DeepL key (500k characters/month) – set it as the
# DEEPL_API_KEY environment variable on your host, like TOKEN. Without it the bot uses
# Google's free web endpoint, which often blocks shared hosting (HTTP 429).
DEEPL_API_KEY = os.getenv("DEEPL_API_KEY", "").strip()
MYMEMORY_EMAIL = os.getenv("MYMEMORY_EMAIL", "").strip()   # optional: raises MyMemory's free limit 10x

FLAG_LANGS = {
    "🇬🇧": "en", "🇺🇸": "en", "🇨🇳": "zh-CN", "🇹🇼": "zh-TW", "🇭🇰": "zh-TW",
    "🇩🇪": "de", "🇦🇹": "de", "🇫🇷": "fr", "🇪🇸": "es", "🇲🇽": "es", "🇮🇹": "it",
    "🇷🇺": "ru", "🇺🇦": "uk", "🇵🇱": "pl", "🇳🇱": "nl", "🇹🇷": "tr", "🇧🇷": "pt",
    "🇵🇹": "pt", "🇯🇵": "ja", "🇰🇷": "ko", "🇻🇳": "vi", "🇹🇭": "th", "🇮🇩": "id",
    "🇵🇭": "tl", "🇲🇾": "ms", "🇸🇦": "ar", "🇮🇳": "hi",
}

LANG_NAMES = {
    "en": "English", "zh-CN": "Chinese", "zh-TW": "Chinese (Trad.)", "zh": "Chinese", "de": "German",
    "fr": "French", "es": "Spanish", "it": "Italian", "ru": "Russian", "uk": "Ukrainian",
    "pl": "Polish", "nl": "Dutch", "tr": "Turkish", "pt": "Portuguese", "ja": "Japanese",
    "ko": "Korean", "vi": "Vietnamese", "th": "Thai", "id": "Indonesian", "tl": "Filipino",
    "ms": "Malay", "ar": "Arabic", "hi": "Hindi", "sv": "Swedish", "da": "Danish",
    "no": "Norwegian", "fi": "Finnish", "cs": "Czech", "ro": "Romanian", "hu": "Hungarian",
    "el": "Greek", "he": "Hebrew", "iw": "Hebrew",
}


def lang_name(code):
    return LANG_NAMES.get(code) or LANG_NAMES.get((code or "").split("-")[0]) or (code or "?").upper()


# ── Translation engine ───────────────────────────────────────
_tr_session = None


async def _tr_http():
    global _tr_session
    if _tr_session is None or _tr_session.closed:
        _tr_session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))
    return _tr_session


_CUSTOM_EMOJI_RE = re.compile(r"<a?:\w+:\d+>")
_URL_RE = re.compile(r"https?://\S+")


def _clean_for_translation(text):
    text = _CUSTOM_EMOJI_RE.sub("", text)
    return text.strip()


def _worth_translating(text):
    """Skip messages that are only links, numbers, emojis or punctuation."""
    letters = _URL_RE.sub("", text)
    return len(letters.strip()) >= TRANSLATE_MIN_CHARS and any(ch.isalpha() for ch in letters)


_TR_HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"),
}
_tr_last_error = ""


async def _tr_google(text, target):
    """Google Translate web endpoint (same one the browser extension uses)."""
    session = await _tr_http()
    params = {"client": "gtx", "sl": "auto", "tl": target, "dt": "t", "q": text}
    async with session.get("https://translate.googleapis.com/translate_a/single",
                           params=params, headers=_TR_HEADERS) as resp:
        if resp.status != 200:
            raise RuntimeError(f"google HTTP {resp.status}")
        data = await resp.json(content_type=None)
    translated = "".join(seg[0] for seg in (data[0] or []) if seg and seg[0])
    return translated, (data[2] if len(data) > 2 else None)


async def _tr_google_dict(text, target):
    """Second Google endpoint – used if the first one is blocked or rate-limited."""
    session = await _tr_http()
    params = {"client": "dict-chrome-ex", "sl": "auto", "tl": target, "q": text}
    async with session.get("https://clients5.google.com/translate_a/t",
                           params=params, headers=_TR_HEADERS) as resp:
        if resp.status != 200:
            raise RuntimeError(f"google-dict HTTP {resp.status}")
        data = await resp.json(content_type=None)
    first = data[0] if isinstance(data, list) and data else data
    if isinstance(first, list):          # [["translated", "zh-CN"]]
        return first[0], (first[1] if len(first) > 1 else None)
    if isinstance(data, dict) and "sentences" in data:
        return "".join(x.get("trans", "") for x in data["sentences"]), data.get("src")
    return str(first), None


def _guess_lang(text):
    """Rough script-based guess – only needed for the MyMemory fallback."""
    for ch in text:
        o = ord(ch)
        if 0x3040 <= o <= 0x30FF:
            return "ja"
        if 0xAC00 <= o <= 0xD7AF:
            return "ko"
        if 0x4E00 <= o <= 0x9FFF:
            return "zh-CN"
        if 0x0400 <= o <= 0x04FF:
            return "ru"
        if 0x0E00 <= o <= 0x0E7F:
            return "th"
        if 0x0600 <= o <= 0x06FF:
            return "ar"
    return "en"


async def _tr_mymemory(text, target):
    """Free MyMemory API – last fallback (needs a guessed source language)."""
    source = _guess_lang(text)
    if _same_language(source, target):
        return text, source
    session = await _tr_http()
    params = {"q": text[:500], "langpair": f"{source}|{target}"}
    if MYMEMORY_EMAIL:
        params["de"] = MYMEMORY_EMAIL
    async with session.get("https://api.mymemory.translated.net/get", params=params,
                           headers=_TR_HEADERS) as resp:
        if resp.status != 200:
            raise RuntimeError(f"mymemory HTTP {resp.status}")
        data = await resp.json(content_type=None)
    if str(data.get("responseStatus")) != "200":
        raise RuntimeError(f"mymemory: {data.get('responseDetails')}")
    return data["responseData"]["translatedText"], source


_DEEPL_TARGET = {"en": "EN-US", "pt": "PT-BR", "zh-CN": "ZH-HANS", "zh-TW": "ZH-HANT", "zh": "ZH"}
_DEEPL_SOURCE = {"ZH": "zh-CN"}


async def _tr_deepl(text, target):
    """Official DeepL API – most reliable. Only used when DEEPL_API_KEY is set."""
    if not DEEPL_API_KEY:
        raise RuntimeError("no DEEPL_API_KEY set")
    host = "api-free.deepl.com" if DEEPL_API_KEY.endswith(":fx") else "api.deepl.com"
    session = await _tr_http()
    payload = {"text": [text], "target_lang": _DEEPL_TARGET.get(target, target.split("-")[0].upper())}
    async with session.post(f"https://{host}/v2/translate", json=payload,
                            headers={"Authorization": f"DeepL-Auth-Key {DEEPL_API_KEY}"}) as resp:
        if resp.status != 200:
            raise RuntimeError(f"deepl HTTP {resp.status}: {(await resp.text())[:100]}")
        data = await resp.json(content_type=None)
    t = data["translations"][0]
    src = t.get("detected_source_language", "")
    return t["text"], _DEEPL_SOURCE.get(src, src.lower() or None)


_TR_PROVIDERS = [("DeepL", _tr_deepl), ("Google", _tr_google), ("Google (2)", _tr_google_dict),
                 ("MyMemory", _tr_mymemory)]
_tr_cooldown = {}          # provider name → time until which we skip it (after 429 / 403)
_tr_cache = {}             # (text, target) → (translated, source)
TR_COOLDOWN_SECONDS = 15 * 60


async def translate_text(text, target="en"):
    """Returns (translated_text, detected_source_language) or (None, None) on failure.
    Tries each provider in order until one works."""
    global _tr_last_error
    text = _clean_for_translation(text)
    if not _worth_translating(text):
        return None, None
    key = (text, target)
    if key in _tr_cache:
        return _tr_cache[key]
    errors = []
    now = time.time()
    for name, provider in _TR_PROVIDERS:
        if name == "DeepL" and not DEEPL_API_KEY:
            continue
        if _tr_cooldown.get(name, 0) > now:
            errors.append(f"{name}: paused (was blocked)")
            continue
        try:
            translated, source = await provider(text[:1800], target)
            if translated and translated.strip():
                if len(_tr_cache) > 300:
                    _tr_cache.clear()
                _tr_cache[key] = (translated.strip(), source)
                return _tr_cache[key]
            errors.append(f"{name}: empty answer")
        except Exception as e:
            msg = repr(e)
            if "429" in msg or "403" in msg:          # blocked / rate limited → skip it for a while
                _tr_cooldown[name] = now + TR_COOLDOWN_SECONDS
            errors.append(f"{name}: {msg}"[:150])
    _tr_last_error = " | ".join(errors)
    print(f"[translate] all providers failed: {_tr_last_error}")
    return None, None


def _same_language(source, target):
    return bool(source) and source.split("-")[0].lower() == target.split("-")[0].lower()


def _locale_to_lang(locale):
    """Discord client language → Google language code."""
    loc = str(locale or "en-US")
    if loc in ("zh-CN", "zh-TW"):
        return loc
    return loc.split("-")[0]


def _format_translation(translated, source, target):
    return f"-# 🌐 {lang_name(source)} → {lang_name(target)}\n{translated}"[:2000]


# ── 1) Right-click → Apps → Translate (only you see it) ─────
@bot.tree.context_menu(name="Translate")
async def translate_context_menu(interaction: discord.Interaction, message: discord.Message):
    target = _locale_to_lang(interaction.locale)
    if not message.content:
        return await interaction.response.send_message("ℹ️ That message has no text to translate.",
                                                       ephemeral=True)
    await interaction.response.defer(ephemeral=True, thinking=True)
    translated, source = await translate_text(message.clean_content, target)
    if not translated:
        return await interaction.followup.send(
            f"❌ Couldn't translate that right now – try again in a bit.\n-# {_tr_last_error[:300]}",
            ephemeral=True)
    if _same_language(source, target):
        return await interaction.followup.send(f"ℹ️ That message is already in {lang_name(target)}.",
                                               ephemeral=True)
    await interaction.followup.send(_format_translation(translated, source, target), ephemeral=True,
                                    allowed_mentions=discord.AllowedMentions.none())


# Make the right-click command show up (synced to each server so it appears instantly)
_tr_synced = False


@bot.listen("on_ready")
async def _translate_sync_commands():
    global _tr_synced
    if _tr_synced:
        return
    _tr_synced = True
    for guild in bot.guilds:
        try:
            bot.tree.copy_global_to(guild=guild)
            await bot.tree.sync(guild=guild)
        except discord.HTTPException as e:
            print(f"[translate] couldn't register the Translate command in {guild.name}: {e} "
                  f"(re-invite the bot with the 'applications.commands' scope)")


# ── 2) Flag reactions → translation by DM ────────────────────
_flag_done = {}   # (message_id, lang, user_id) → time, so toggling a flag doesn't send the DM again and again


@bot.listen("on_raw_reaction_add")
async def _translate_flag_reaction(payload):
    target = FLAG_LANGS.get(str(payload.emoji))
    if not target or (payload.member and payload.member.bot):
        return
    key = (payload.message_id, target, payload.user_id)
    now = time.time()
    if now - _flag_done.get(key, 0) < FLAG_NOTICE_DELETE_AFTER:
        return
    if len(_flag_done) > 500:  # keep memory small
        for k in [k for k, t in _flag_done.items() if now - t > FLAG_NOTICE_DELETE_AFTER]:
            _flag_done.pop(k, None)

    # Works in normal channels AND threads / forum posts (even ones the bot hasn't cached)
    try:
        message = await bot.get_partial_messageable(payload.channel_id).fetch_message(payload.message_id)
    except discord.HTTPException as e:
        print(f"[translate] flag {payload.emoji}: can't read message {payload.message_id} "
              f"in channel {payload.channel_id}: {e}")
        return
    if not message.content or message.author.id == bot.user.id:
        return

    translated, source = await translate_text(message.clean_content, target)
    if not translated:
        print(f"[translate] flag {payload.emoji} on {payload.message_id} failed: {_tr_last_error}")
        try:
            await message.reply("-# 🌐 Translation services are busy right now – try again in a minute.",
                                mention_author=False, allowed_mentions=discord.AllowedMentions.none(),
                                delete_after=30)
        except discord.HTTPException:
            pass
        return
    if _same_language(source, target):
        return
    _flag_done[key] = now
    sent = await rss_dm(payload.user_id,
                        f"{_format_translation(translated, source, target)[:1850]}\n-# ↩️ {message.jump_url}")
    notice = ("Check your DMs, I sent you the translation." if sent else
              "I can't send you a DM. Allow direct messages from this server, then react again.")
    notice = (await translate_text(notice, target))[0] or notice
    # Discord only allows "only you can see this" replies to buttons and commands, not to
    # reactions, so this is a normal ping that deletes itself.
    try:
        await message.channel.send(f"<@{payload.user_id}> 📬 {notice}", delete_after=FLAG_NOTICE_DELETE_AFTER,
                                   allowed_mentions=discord.AllowedMentions(users=[discord.Object(payload.user_id)]))
    except discord.HTTPException as e:
        print(f"[translate] flag {payload.emoji}: couldn't post in channel {payload.channel_id}: {e}")


# ── 3) Auto-translate chosen channels ────────────────────────
@bot.listen("on_message")
async def _translate_auto(message):
    if message.channel.id not in AUTO_TRANSLATE_CHANNEL_IDS:
        return
    if message.author.bot or not message.content or message.content.startswith("!"):
        return
    translated, source = await translate_text(message.clean_content, AUTO_TRANSLATE_TO)
    if not translated or _same_language(source, AUTO_TRANSLATE_TO):
        return
    if translated.casefold() == _clean_for_translation(message.clean_content).casefold():
        return  # nothing actually changed (names, "lol", etc.)
    try:
        await message.reply(_format_translation(translated, source, AUTO_TRANSLATE_TO), mention_author=False,
                            allowed_mentions=discord.AllowedMentions.none())
    except discord.HTTPException:
        pass



# ── !trtest – checks every translation service and shows what works ──
@bot.command(name="trtest")
async def translate_test(ctx, *, text: str = "rac不是disband了么 没拉点人过来么"):
    """Admins: !trtest [text]"""
    if not ctx.author.guild_permissions.administrator:
        return
    lines = [f"🧪 Testing translation of `{text[:100]}` → English",
             f"DeepL key: {'✅ set' if DEEPL_API_KEY else '❌ not set (DEEPL_API_KEY)'}"]
    _tr_cooldown.clear()
    for name, provider in _TR_PROVIDERS:
        if name == "DeepL" and not DEEPL_API_KEY:
            continue
        try:
            out, src = await provider(_clean_for_translation(text), "en")
            lines.append(f"✅ **{name}** ({src or '?'}): {out[:200]}")
        except Exception as e:
            lines.append(f"❌ **{name}**: `{e!r}`"[:300])
    await ctx.send("\n".join(lines), allowed_mentions=discord.AllowedMentions.none())


# =============================================================================
# HELP COMMAND  (!help / !commands)
# =============================================================================
# The function is called show_commands, not commands: that name would shadow
# `from discord.ext import commands`.
# =============================================================================


HELP_CATEGORIES = {
    "player": {
        "emoji": "📊",
        "label": "Player Stats",
        "desc": "Look up an individual account",
    },
    "scans": {
        "emoji": "🏆",
        "label": "Scan Leaderboards",
        "desc": "Merits, T4/T5 deads, mana",
    },
    "merits": {
        "emoji": "⚔️",
        "label": "Merit Leaderboards",
        "desc": "Troop types, healing, build, traded merits",
    },
    "war": {
        "emoji": "🆚",
        "label": "War & Groups",
        "desc": "Matchups, Sun vs Moon, duels",
    },
    "args": {
        "emoji": "🎛️",
        "label": "Arguments Guide",
        "desc": "Servers, time windows, counts, seasons",
    },
    "admin": {
        "emoji": "🔧",
        "label": "Admin",
        "desc": "Uploading data and managing exclusions",
    },
}


# Example server in the help texts: this season's first opponent
FOE = lb.SERVER_NAMES.get(SEASON_CONFIG[DEFAULT_SEASON]["matchups"][0][1][0], "all").lower()


def _help_embed(key, is_admin=False):
    cat = HELP_CATEGORIES[key]
    embed = discord.Embed(
        title=f"{cat['emoji']}  {cat['label']}",
        color=0x5865F2,
    )

    if key == "player":
        embed.description = (
            "**`!link <lord_id>`** — do this once. After that `!progress` "
            "needs no ID. `!unlink` to undo.\n\n"
            "**`!progress [lord_id]`**  ·  alias `!stats`\n"
            "Full profile: power, merits, T4/T5 deads, mana. Each "
            "stat shows the **total** on top and the **gain** for your chosen "
            "window underneath, both with server ranks. Troop-type merits, RSS "
            "healing and build stats appear too if a merits export exists for "
            "that player's server.\n\n"
            "```\n"
            "!progress                               you (after !link)\n"
            "!progress 7d                            you, last 7 days\n"
            "!progress @member                       a linked member\n"
            "!progress 11659353                      any account\n"
            "!progress 11659353 7d                   last 7 days\n"
            "!progress 11659353 on:2026-09-02        that day only\n"
            "!progress 11659353 2026-09-01..2026-09-04\n"
            "!progress 11659353 sos4                 a different season\n"
            "```\n"
            "**`!mana <lord_id>`**\n"
            "Mana gathered this season, with rank and a rough cash value."
        )

    elif key == "scans":
        embed.description = (
            "**Merits** and **T4/T5 deads** come from the daily export, updated twice a day "
            "(deads only track T4/T5). **Mana** comes from the scans, so it's as "
            "fresh as the last scan.\n\n"
            "**Daily export**\n"
            "`!topmerits` `!lowmerits`\n"
            "`!topdeads` `!lowdeads` — T4/T5 deads\n"
            "`!topefficiency` — merits per 1M power\n\n"
            "**From the scans**\n"
            "`!topmana`\n\n"
            "```\n"
            "!topmerits              top 10, server 375\n"
            f"!topmerits {FOE} 50      top 50 on {FOE.upper()}\n"
            "!topmerits all 20       every server with an export\n"
            f"!topdeads {FOE} 25 7d    last 7 days\n"
            "```\n"
            "*Short aliases: `!tm` `!td` `!ld` `!lm`*"
        )

    elif key == "merits":
        embed.description = (
            "Built from the daily merits export. Filtered to **≥50M power**. "
            "Add `all` to rank every server that has an export.\n\n"
            "**Troop types**\n"
            "`!topinf` / `!lowinf` — Infantry\n"
            "`!topcav` / `!lowcav` — Cavalry\n"
            "`!toparcher` / `!lowarcher` — Archer\n"
            "`!topmage` / `!lowmage` — Magic\n\n"
            "**Utility**\n"
            "`!toprssheal` / `!lowrssheal` — RSS healing (T4 + T5)\n"
            "`!topbuild` / `!lowbuild` — Build time\n"
            "`!topdest` / `!lowdest` — Destruction time\n\n"
            "**Merit quality**\n"
            "`!topreal` — merits earned against actual enemies\n"
            "`!toptraders` — total minus enemy merits, with traded %\n\n"
            "```\n"
            "!topinf 50\n"
            f"!toptraders {FOE} 25\n"
            f"!topmage {FOE} 7d\n"
            "```\n"
            "*A server only works here if its export has been uploaded.*"
        )

    elif key == "war":
        embed.description = (
            "**`!matchups`**  ·  aliases `!vs`, `!compare`\n"
            "Head-to-head: power change, combat, RSS healing spend, troop "
            "merits and merit quality. Sides with several kingdoms also get a "
            "per-kingdom breakdown.\n\n"
            "```\n"
            "!matchups                  our fight, current zone\n"
            "!matchups all              every fight, current zone\n"
            "!matchups z3               our fight in Zone 3\n"
            "!matchups final            Final Zone, camp vs camp\n"
            "!matchups nvr dice 1d      one kingdom each, yesterday\n"
            "!matchups nvr+45vv dice    custom sides\n"
            "```\n"
            "**`!report`**\n"
            "The daily report: yesterday's merits and power change for each "
            "pairing, plus our top merits and biggest power losses. Posted "
            "automatically every day once the daily export is in.\n\n"
            "**`!groupleaderboard`**  ·  aliases `!gl`, `!grouplb`\n"
            "Sun vs Moon player rankings.\n\n"
            "**`!groupstats`**\n"
            "Sun vs Moon team totals.\n\n"
            "**`!duel`** · **`!duel2`**\n"
            "The running 1v1 challenges.\n\n"
            "**`!allmana`**  ·  alias `!manarace`\n"
            "Mana race: servers ranked by mana gathered, who leads, "
            "and the money each gathered ($100 per 250M).\n"
            "```\n!allmana            all servers, season to date\n"
            "!allmana 375        only 375\n"
            "!allmana 7d 20      last 7 days, top 20\n```"
        )

    elif key == "args":
        embed.description = (
            "Most commands take the same arguments, **in any order**.\n\n"
            "**🌐 Server** — defaults to 375\n"
            "```\n"
            + "  ".join(s for s in season_servers() if int(s) > 100) + "\n"
            + "  ".join(lb.SERVER_NAMES.get(s, s).lower() for s in season_servers()) + "\n"
            "s60                           small server numbers (100 or less)\n"
            "all                           every server\n"
            "```\n"
            "**🔢 Count** — defaults to 10, max 100\n"
            "```\n"
            "!topmerits 50\n"
            "```\n"
            "**📅 Time window** — defaults to the whole season\n"
            "```\n"
            "1d  7d  14d                  last N days\n"
            "2w                           last N weeks\n"
            "2026-08-30                   since that date\n"
            "on:2026-09-02                that day only\n"
            "2026-09-01..2026-09-04       between two dates\n"
            "season                       explicit season-to-date\n"
            "```\n"
            "*`on:` and `..` also accept `@2026-09-02` and `:` as separators.*\n\n"
            "**🗂️ Season** — defaults to the current one\n"
            "```\n"
            "!progress 123456 sos4\n"
            "```\n"
            "⚠️ A single number of 100 or less is read as a **count**, so use `s60` or `dice`.\n"
            "⚠️ Windows snap to the nearest stored scan — the footer always "
            "shows the actual dates used.\n"
            "⚠️ `2026-09-02` means *since* that date. For that day alone, "
            "use `on:2026-09-02`."
        )

    elif key == "admin":
        if not is_admin:
            embed.description = (
                "🔒 These commands need the scan-admin role.\n\n"
                "Data is uploaded daily by the alliance leadership — the scan "
                "CSV and the merits export. Everything else reads from that."
            )
            return embed

        embed.description = (
            "**📥 Daily uploads** — attach the file to the message\n"
            "```\n"
            "!ingest sos3b             the scan CSV\n"
            "!ingestmerits             merits export — server read\n"
            "                          from the filename\n"
            f"!ingestmerits {FOE}        force a server\n"
            "!ingestmerits force       store a file that looks incomplete\n"
            "```\n"
            "Dates are read from the filename. Re-uploading the same date "
            "replaces it, so a bad upload is safe to redo.\n\n"
            "**🗂️ Managing stored data**\n"
            "```\n"
            "!scans sos3b              list stored scan dates\n"
            "!scans sos3b_s375         list 375 merits exports\n"
            "!unscan sos3b 2026-12-20  delete one day\n"
            "!backfill sos2            import old sheet tabs\n"
            "!resync                   force a cache refresh\n"
            "```\n"
            "**📰 Daily report & reminders**\n"
            "```\n"
            "!reportchannel #channel   where the daily report goes\n"
            "!reportchannel off        stop it\n"
            "```\n"
            "After 15:00 UTC the bot pings this role here if a server's merits "
            f"export for yesterday is missing, and Paradise if the newest scan is "
            f"{SCAN_REMINDER_AFTER_DAYS} or more days old.\n\n"
            "**🚫 Exclusions** — dead accounts, removed from every stat\n"
            "```\n"
            "!exclude 12345678 dead since July\n"
            "!unexclude 12345678\n"
            "!excluded\n"
            "```\n"
            "⚠️ Always export merits with the **season start** as the start "
            "date, or windows won't line up."
        )

    return embed


def _help_home(is_admin=False):
    embed = discord.Embed(
        title="📜  NVR Bot",
        description=(
            "Pick a category below, or use `!help <command>` for one command.\n\n"
            "**Quick start**\n"
            "```\n"
            "!progress 11659353        your stats\n"
            "!topmerits 50             top 50 on 375\n"
            f"!topmerits {FOE} 50        top 50 on {FOE.upper()}\n"
            "!matchups 1d              yesterday's war\n"
            "```"
        ),
        color=0x5865F2,
    )
    for key, cat in HELP_CATEGORIES.items():
        if key == "admin" and not is_admin:
            continue
        embed.add_field(
            name=f"{cat['emoji']} {cat['label']}",
            value=cat["desc"],
            inline=True,
        )
    embed.set_footer(text="Square brackets aren't typed — !topmerits 50, not !topmerits [50]")
    return embed


class HelpView(discord.ui.View):
    def __init__(self, author_id, is_admin, timeout=300):
        super().__init__(timeout=timeout)
        self.author_id = author_id
        self.is_admin = is_admin
        self.message = None

        options = [
            discord.SelectOption(
                label="Overview", value="home", emoji="📜",
                description="Back to the start",
            )
        ]
        for key, cat in HELP_CATEGORIES.items():
            if key == "admin" and not is_admin:
                continue
            options.append(
                discord.SelectOption(
                    label=cat["label"], value=key,
                    emoji=cat["emoji"], description=cat["desc"][:100],
                )
            )
        self.select.options = options

    async def interaction_check(self, interaction):
        if interaction.user.id != self.author_id:
            await interaction.response.send_message(
                "Run `!help` yourself to browse it.", ephemeral=True
            )
            return False
        return True

    async def on_timeout(self):
        self.clear_items()
        if self.message:
            try:
                await self.message.edit(view=self)
            except Exception:
                pass

    @discord.ui.select(placeholder="Choose a category…")
    async def select(self, interaction, select):
        value = select.values[0]
        embed = _help_home(self.is_admin) if value == "home" else _help_embed(value, self.is_admin)
        await interaction.response.edit_message(embed=embed, view=self)


# -----------------------------------------------------------------------------
# Per-command lookup: !help topmerits
# -----------------------------------------------------------------------------

COMMAND_HELP = {
    "link": ("🔗 !link <lord_id>", "Remember your account so `!progress` needs no ID. `!unlink` to undo."),
    "report": ("📰 !report", "Yesterday's war summary. Posted automatically once the daily export is in."),
    "progress": ("📊 !progress [lord_id] [window] [season]",
                 "Full profile with totals, window gains, ranks and merit "
                 "breakdown. No ID needed after `!link`.\n"
                 "`!progress` · `!progress 7d` · `!progress 11659353 7d`\n"
                 "`!progress 11659353 on:2026-09-02`"),
    "allmana": ("💧 !allmana [server] [window] [count]",
                "Mana race: servers ranked by mana gathered, with $ per server.\n"
                "`!allmana` · `!allmana 375` · `!allmana 7d 20`"),
    "mana": ("💧 !mana <lord_id> [season]",
             "Mana gathered this season, with rank."),
    "topmerits": ("🧠 !topmerits [server] [count] [window]",
                  f"Highest merit gains.\n`!topmerits {FOE} 50 7d`"),
    "topdeads": ("💀 !topdeads [server] [count] [window]",
                 f"Most T4/T5 units lost (only tracks T4/T5).\n`!topdeads {FOE} 25`"),
    "lowdeads": ("🔻 !lowdeads [server] [count] [window]",
                 "Fewest T4/T5 units lost — who isn't fighting."),
    "lowmerits": ("🔻 !lowmerits [server] [count] [window]",
                  "Lowest merit gains."),
    "topmana": ("💧 !topmana [server] [count] [window]", "Most mana gathered."),
    "topefficiency": ("📊 !topefficiency [server] [count] [window]",
                      "Merits per 1M power — who punches above their weight."),
    "toptraders": ("🤝 !toptraders [server] [count] [window]",
                   "Total merits minus enemy merits, with traded %."),
    "topreal": ("🎯 !topreal [server] [count] [window]",
                "Merits earned against actual enemies."),
    "topinf": ("⚔️ !topinf [server] [count] [window]", "Infantry merits."),
    "matchups": ("🆚 !matchups [side] [side] [window]",
                 "Head-to-head war comparison, combined or per kingdom.\n"
                 "`!matchups` · `!matchups z3` · `!matchups all` · `!matchups nvr dice 1d`"),
    "groupleaderboard": ("🏆 !gl [window]", "Sun vs Moon rankings."),
    "groupstats": ("📊 !groupstats [window]", "Sun vs Moon team totals.\n`!groupstats` · `!groupstats 7d`"),
    "duel_challenge": ("⚔️ !duel", "The running 1v1: Tinzy vs BaLaKaS."),
    "duel_xpp_raz": ("⚔️ !duel2", "The running 1v1: xpp vs raz."),
    "unlink": ("🔓 !unlink", "Forget the account you saved with `!link`."),
    "topcav": ("🐎 !topcav [server] [count] [window]", "Cavalry merits. `!lowcav` for the lowest."),
    "toparcher": ("🏹 !toparcher [server] [count] [window]", "Archer merits. `!lowarcher` for the lowest."),
    "topmage": ("🪄 !topmage [server] [count] [window]", "Magic merits. `!lowmage` for the lowest."),
    "toprssheal": ("🧪 !toprssheal [server] [count] [window]", "Mana spent on healing T4 and T5."),
    "topbuild": ("🔨 !topbuild [server] [count] [window]", "Build time. `!lowbuild` for the lowest."),
    "topdest": ("💥 !topdest [server] [count] [window]", "Destruction time. `!lowdest` for the lowest."),
    "excluded": ("🚫 !excluded", "Accounts excluded from all stats."),
    "scans": ("🗂️ !scans <dataset>", "Stored dates.\n`!scans sos3b` · `!scans sos3b_s375`"),
    "farmcheck": ("🌾 !farmcheck <farm_id>", "Look up a farm in the NVR Farms sheet."),
    "shellreset": ("🐚 !shellreset", "Clear today's shell builds and reactions. Officers only."),
}
for _key, _what in (("inf", "Infantry merits"), ("cav", "Cavalry merits"), ("archer", "Archer merits"),
                    ("mage", "Magic merits"), ("rssheal", "Mana spent on healing T4 and T5"),
                    ("build", "Build time"), ("dest", "Destruction time")):
    COMMAND_HELP[f"low{_key}"] = (f"🔻 !low{_key} [server] [count] [window]", f"{_what}, lowest first.")


@bot.command(name="commands", aliases=["help", "info", "guide"])
async def show_commands(ctx, query: str = None):
    """Browse the bot's commands."""
    if not await channel_allowed(ctx):
        return

    is_admin = any(
        r.id == SCAN_ADMIN_ROLE_ID for r in getattr(ctx.author, "roles", [])
    )

    # !help <command>
    if query:
        key = query.strip().lstrip("!").lower()
        entry = COMMAND_HELP.get(key)
        if entry is None:
            cmd = bot.get_command(key)
            if cmd:
                key = cmd.name
                entry = COMMAND_HELP.get(key)
        if entry:
            title, body = entry
            embed = discord.Embed(title=title, description=body, color=0x5865F2)
            embed.set_footer(text="!help for everything · !help args for argument syntax")
            await ctx.send(embed=embed)
            return
        # No entry of its own: the command's description. Broadcast commands stay hidden.
        cmd = bot.get_command(key)
        if cmd and cmd.help and cmd.cog_name != "SpyDetector":
            await ctx.send(embed=discord.Embed(title=f"!{cmd.name}", description=cmd.help[:4000], color=0x5865F2))
            return
        await ctx.send(
            f"❓ No help entry for `{query}`. Try `!help` to browse."
        )
        return

    view = HelpView(ctx.author.id, is_admin)
    message = await ctx.send(embed=_help_home(is_admin), view=view)
    view.message = message

bot.run(TOKEN)
