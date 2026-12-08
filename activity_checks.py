"""
activity_checks.py — DM-based checks with buttons + live dashboard.

Two kinds, same machinery (DMs, dashboard, reminders, export):
    !activitycheck @Role Title | details    attending / not attending / maybe
    !seasoncheck   @Role Title | details    staying / leaving or quitting / don't know yet

Loaded as a cog from main.py:
    await bot.load_extension("activity_checks")

These DMs carry no leak-tracing fingerprint (spydetect is not used here).

Requires: discord.py 2.x, members intent + message content intent (you already have both).
"""

import asyncio
import csv
import io
import sqlite3
from datetime import datetime, timezone

import discord
from discord.ext import commands, tasks

import db as pgdb

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------

import os
DB_PATH = os.getenv("ACTIVITY_DB_PATH", "/data/activity_checks.db")

# Where the live dashboard message gets posted (same log channel you already use)
DASHBOARD_CHANNEL_ID = 1544402126539591753

# Roles you are allowed to send checks to (keeps them from going to the whole server)
ALLOWED_ROLES = ["Test", "NVR Member", "NVR Sunrise", "NVR Sunset"]

STATUS_META = {
    # activity checks
    "yes":       ("✅", "Attending"),
    "no":        ("❌", "Not attending"),
    "maybe":     ("❔", "Maybe"),
    # next-season checks
    "stay":      ("✅", "I'm staying"),
    "leave":     ("👋", "I'm leaving/quitting"),
    "unsure":    ("❔", "I don't know yet"),
    # both
    "pending":   ("⏳", "No response yet"),
    "dm_failed": ("🚫", "DMs closed"),
}

# What each kind of check asks, and which answers it offers (in button order)
KINDS = {
    "activity": {
        "answers": ["yes", "no", "maybe"],
        "dm_title": "📋 Activity Check",
        "dash_title": "📊 Activity Check",
        "question": "Are you able to join?",
        "explain": None,
        "colours": {},
    },
    "season": {
        "answers": ["stay", "leave", "unsure"],
        "dm_title": "🗓️ Next Season",
        "dash_title": "🗓️ Next Season Check",
        "question": "Are you staying with us next season?",
        "explain": "Pick one below. You can change your answer any time.",
        "colours": {
            "stay": discord.Colour.green(),
            "leave": discord.Colour.red(),
            "unsure": discord.Colour.light_grey(),
        },
    },
}


def event_kind(event):
    try:
        return event["kind"] if event["kind"] in KINDS else "activity"
    except (IndexError, KeyError):
        return "activity"


# ---------------------------------------------------------------------------
# DATABASE
# ---------------------------------------------------------------------------

class ActivityDB:
    def __init__(self, path: str):
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._setup()

    def _setup(self):
        self.conn.executescript("""
            CREATE TABLE IF NOT EXISTS events (
                event_id   INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id   INTEGER NOT NULL,
                role_id    INTEGER,
                role_name  TEXT,
                title      TEXT NOT NULL,
                description TEXT,
                created_by INTEGER,
                created_at TEXT,
                dash_channel_id INTEGER,
                dash_message_id INTEGER,
                closed     INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS targets (
                event_id      INTEGER NOT NULL,
                user_id       INTEGER NOT NULL,
                user_name     TEXT,
                dm_message_id INTEGER,
                status        TEXT DEFAULT 'pending',
                responded_at  TEXT,
                PRIMARY KEY (event_id, user_id)
            );

            CREATE INDEX IF NOT EXISTS idx_targets_dm
                ON targets (dm_message_id);

            -- Every DM sent for a check (the first one and each reminder), so the
            -- buttons on an older DM keep working after a reminder was sent.
            CREATE TABLE IF NOT EXISTS dm_messages (
                dm_message_id INTEGER PRIMARY KEY,
                event_id      INTEGER NOT NULL,
                user_id       INTEGER NOT NULL
            );

            INSERT OR IGNORE INTO dm_messages (dm_message_id, event_id, user_id)
                SELECT dm_message_id, event_id, user_id FROM targets
                WHERE dm_message_id IS NOT NULL;
        """)
        cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(events)")}
        if "kind" not in cols:   # older databases: every existing check is an activity check
            self.conn.execute("ALTER TABLE events ADD COLUMN kind TEXT DEFAULT 'activity'")
        self.conn.commit()

    def _remember_dm(self, event_id, user_id, dm_message_id):
        if dm_message_id is not None:
            self.conn.execute(
                "INSERT OR IGNORE INTO dm_messages (dm_message_id, event_id, user_id) VALUES (?,?,?)",
                (dm_message_id, event_id, user_id),
            )

    # --- events -----------------------------------------------------------
    def create_event(self, guild_id, role_id, role_name, title, description, author_id,
                     kind="activity"):
        cur = self.conn.execute(
            "INSERT INTO events (guild_id, role_id, role_name, title, description, created_by,"
            " created_at, kind) VALUES (?,?,?,?,?,?,?,?)",
            (guild_id, role_id, role_name, title, description, author_id,
             datetime.now(timezone.utc).isoformat(timespec="seconds"), kind),
        )
        self.conn.commit()
        return cur.lastrowid

    def get_event(self, event_id):
        return self.conn.execute(
            "SELECT * FROM events WHERE event_id=?", (event_id,)
        ).fetchone()

    def set_dashboard(self, event_id, channel_id, message_id):
        self.conn.execute(
            "UPDATE events SET dash_channel_id=?, dash_message_id=? WHERE event_id=?",
            (channel_id, message_id, event_id),
        )
        self.conn.commit()

    def close_event(self, event_id):
        self.conn.execute("UPDATE events SET closed=1 WHERE event_id=?", (event_id,))
        self.conn.commit()

    def open_events(self, guild_id):
        return self.conn.execute(
            "SELECT * FROM events WHERE guild_id=? AND closed=0 ORDER BY event_id DESC",
            (guild_id,),
        ).fetchall()

    # --- targets ----------------------------------------------------------
    def add_target(self, event_id, user_id, user_name, dm_message_id, status="pending"):
        self.conn.execute(
            "INSERT OR REPLACE INTO targets (event_id, user_id, user_name, dm_message_id, status)"
            " VALUES (?,?,?,?,?)",
            (event_id, user_id, user_name, dm_message_id, status),
        )
        self._remember_dm(event_id, user_id, dm_message_id)
        self.conn.commit()

    def update_dm_message(self, event_id, user_id, dm_message_id):
        self.conn.execute(
            "UPDATE targets SET dm_message_id=? WHERE event_id=? AND user_id=?",
            (dm_message_id, event_id, user_id),
        )
        self._remember_dm(event_id, user_id, dm_message_id)
        self.conn.commit()

    def target_by_dm(self, dm_message_id):
        row = self.conn.execute(
            "SELECT t.* FROM dm_messages m JOIN targets t"
            " ON t.event_id = m.event_id AND t.user_id = m.user_id"
            " WHERE m.dm_message_id=?", (dm_message_id,)
        ).fetchone()
        if row:
            return row
        return self.conn.execute(
            "SELECT * FROM targets WHERE dm_message_id=?", (dm_message_id,)
        ).fetchone()

    def set_status(self, event_id, user_id, status):
        self.conn.execute(
            "UPDATE targets SET status=?, responded_at=? WHERE event_id=? AND user_id=?",
            (status, datetime.now(timezone.utc).isoformat(timespec="seconds"),
             event_id, user_id),
        )
        self.conn.commit()

    def targets(self, event_id, status=None):
        if status:
            return self.conn.execute(
                "SELECT * FROM targets WHERE event_id=? AND status=? ORDER BY user_name",
                (event_id, status),
            ).fetchall()
        return self.conn.execute(
            "SELECT * FROM targets WHERE event_id=? ORDER BY user_name", (event_id,)
        ).fetchall()

    def counts(self, event_id):
        rows = self.conn.execute(
            "SELECT status, COUNT(*) AS n FROM targets WHERE event_id=? GROUP BY status",
            (event_id,),
        ).fetchall()
        out = {k: 0 for k in STATUS_META}
        for r in rows:
            out[r["status"]] = r["n"]
        return out

    def response_history(self, guild_id=None, min_sent=3):
        """
        Per-user response record across all closed and open events.
 
        A blocked bot's DM still SUCCEEDS from our side — Discord accepts it and
        silently drops it — so blockers look identical to people who just never
        reply. Both land in 'pending'. This finds the people who have never once
        responded despite repeated checks.
        """
        sql = """
            SELECT
                t.user_id,
                MAX(t.user_name)                                       AS user_name,
                COUNT(*)                                               AS sent,
                SUM(CASE WHEN t.status NOT IN ('pending','dm_failed')
                         THEN 1 ELSE 0 END)                            AS answered,
                SUM(CASE WHEN t.status = 'pending'  THEN 1 ELSE 0 END)  AS pending,
                SUM(CASE WHEN t.status = 'dm_failed' THEN 1 ELSE 0 END) AS dm_failed,
                MAX(t.responded_at)                                     AS last_response
            FROM targets t
            JOIN events e ON e.event_id = t.event_id
        """
        params = []
        if guild_id is not None:
            sql += " WHERE e.guild_id = ?"
            params.append(guild_id)
        sql += """
            GROUP BY t.user_id
            HAVING sent >= ?
            ORDER BY answered ASC, sent DESC
        """
        params.append(min_sent)
        return self.conn.execute(sql, params).fetchall()

# ---------------------------------------------------------------------------
# THE BUTTONS (persistent view — survives bot restarts)
# ---------------------------------------------------------------------------

class ActivityView(discord.ui.View):
    def __init__(self, cog: "ActivityChecks"):
        super().__init__(timeout=None)   # timeout=None + fixed custom_id = persistent
        self.cog = cog

    @discord.ui.button(label="I'm in", emoji="✅",
                       style=discord.ButtonStyle.success,
                       custom_id="activitycheck:yes")
    async def yes(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.handle_response(interaction, "yes")

    @discord.ui.button(label="Can't make it", emoji="❌",
                       style=discord.ButtonStyle.danger,
                       custom_id="activitycheck:no")
    async def no(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.handle_response(interaction, "no")

    @discord.ui.button(label="Not sure", emoji="❔",
                       style=discord.ButtonStyle.secondary,
                       custom_id="activitycheck:maybe")
    async def maybe(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.handle_response(interaction, "maybe")


class SeasonView(discord.ui.View):
    """Buttons for !seasoncheck. Persistent, like ActivityView."""

    def __init__(self, cog: "ActivityChecks"):
        super().__init__(timeout=None)
        self.cog = cog

    @discord.ui.button(label="I'm staying", emoji="✅",
                       style=discord.ButtonStyle.success,
                       custom_id="seasoncheck:stay")
    async def stay(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.handle_response(interaction, "stay")

    @discord.ui.button(label="I'm leaving/quitting", emoji="👋",
                       style=discord.ButtonStyle.danger,
                       custom_id="seasoncheck:leave")
    async def leave(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.handle_response(interaction, "leave")

    @discord.ui.button(label="I don't know yet", emoji="❔",
                       style=discord.ButtonStyle.secondary,
                       custom_id="seasoncheck:unsure")
    async def unsure(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.handle_response(interaction, "unsure")


# ---------------------------------------------------------------------------
# THE COG
# ---------------------------------------------------------------------------

class ActivityChecks(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = ActivityDB(DB_PATH)
        self._locks = {}   # per-event lock so dashboard edits don't race

    async def cog_load(self):
        # Re-register the button views so clicks still work after a restart
        self.bot.add_view(ActivityView(self))
        self.bot.add_view(SeasonView(self))
        self._mirror_mark = None
        self.mirror_loop.start()

    async def cog_unload(self):
        self.mirror_loop.cancel()

    # -- copy for the NVR Stats website --------------------------------------
    # SQLite stays the source of truth. Every 2 minutes, if anything changed,
    # the events and answers are copied to Postgres (activity_events,
    # activity_targets) so the website's officer page can read them.

    def _mirror_fingerprint(self):
        e = self.db.conn.execute(
            "SELECT COUNT(*), COALESCE(MAX(event_id),0), COALESCE(SUM(closed),0) FROM events"
        ).fetchone()
        t = self.db.conn.execute(
            "SELECT COUNT(*), COALESCE(MAX(responded_at),''),"
            " SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END) FROM targets"
        ).fetchone()
        return tuple(e) + tuple(t)

    async def mirror_to_postgres(self, force=False):
        mark = self._mirror_fingerprint()
        if not force and mark == self._mirror_mark:
            return
        events = self.db.conn.execute(
            "SELECT event_id, guild_id, role_id, role_name, title, description, created_by,"
            " created_at, closed, kind FROM events"
        ).fetchall()
        targets = self.db.conn.execute(
            "SELECT event_id, user_id, user_name, status, responded_at FROM targets"
        ).fetchall()
        async with pgdb.pool().acquire() as conn:
            async with conn.transaction():
                await conn.execute("DELETE FROM activity_targets")
                await conn.execute("DELETE FROM activity_events")
                await conn.copy_records_to_table(
                    "activity_events",
                    records=[(r["event_id"], r["guild_id"], r["role_id"], r["role_name"],
                              r["title"], r["description"], r["created_by"], r["created_at"],
                              bool(r["closed"]), r["kind"] or "activity") for r in events],
                    columns=["event_id", "guild_id", "role_id", "role_name", "title",
                             "description", "created_by", "created_at", "closed", "kind"],
                )
                await conn.copy_records_to_table(
                    "activity_targets",
                    records=[(r["event_id"], r["user_id"], r["user_name"], r["status"],
                              r["responded_at"]) for r in targets],
                    columns=["event_id", "user_id", "user_name", "status", "responded_at"],
                )
        self._mirror_mark = mark

    @tasks.loop(minutes=2)
    async def mirror_loop(self):
        try:
            await self.mirror_to_postgres()
        except Exception as e:
            print(f"⚠️ Activity check copy to Postgres failed: {e}")

    def view_for(self, event):
        return SeasonView(self) if event_kind(event) == "season" else ActivityView(self)

    def _lock(self, event_id):
        return self._locks.setdefault(event_id, asyncio.Lock())

    # -- message building --------------------------------------------------

    def build_dm_embed(self, event, user_id, status="pending"):
        kind = KINDS[event_kind(event)]
        emoji, label = STATUS_META.get(status, STATUS_META["pending"])
        if status == "pending":
            colour = discord.Colour.blurple()
        else:
            colour = kind["colours"].get(status, discord.Colour.green())
        description = event["description"] or kind["question"]
        if kind["explain"]:
            description += "\n\n" + kind["explain"]
        e = discord.Embed(
            title=f"{kind['dm_title']} — {event['title']}",
            description=description,
            colour=colour,
        )
        e.add_field(name="Your answer", value=f"{emoji} **{label}**", inline=False)
        e.set_footer(text=f"Check #{event['event_id']} • You can change your answer any time")
        return e

    def build_dashboard_embed(self, event, guild):
        kind = KINDS[event_kind(event)]
        c = self.db.counts(event["event_id"])
        total = sum(c.values())
        answered = sum(c[s] for s in kind["answers"])

        e = discord.Embed(
            title=f"{kind['dash_title']} #{event['event_id']} — {event['title']}",
            description=event["description"] or "",
            colour=discord.Colour.dark_grey() if event["closed"] else discord.Colour.blurple(),
        )

        bar_len = 20
        filled = int(bar_len * answered / total) if total else 0
        e.add_field(
            name="Response rate",
            value=f"`{'█' * filled}{'░' * (bar_len - filled)}` **{answered}/{total}**"
                  f" ({answered / total * 100:.0f}%)" if total else "No targets",
            inline=False,
        )

        for status in kind["answers"]:
            emoji, label = STATUS_META[status]
            e.add_field(name=f"{emoji} {label}", value=str(c[status]), inline=True)

        for status in kind["answers"] + ["pending", "dm_failed"]:
            rows = self.db.targets(event["event_id"], status)
            if not rows:
                continue
            emoji, label = STATUS_META[status]
            e.add_field(
                name=f"{emoji} {label} ({len(rows)})",
                value=self._fmt_names(rows, guild),
                inline=False,
            )

        state = "CLOSED" if event["closed"] else "OPEN"
        e.set_footer(text=f"{state} • {event['role_name'] or 'custom list'} • updated")
        e.timestamp = datetime.now(timezone.utc)
        return e

    @staticmethod
    def _fmt_names(rows, guild):
        names = []
        for r in rows:
            member = guild.get_member(r["user_id"]) if guild else None
            names.append(member.display_name if member else (r["user_name"] or str(r["user_id"])))
        text = ", ".join(names)
        if len(text) > 1000:
            text = text[:990].rsplit(",", 1)[0] + f", … (+{len(names)} total)"
        return text or "—"

    # -- response handling -------------------------------------------------

    async def handle_response(self, interaction: discord.Interaction, answer: str):
        row = self.db.target_by_dm(interaction.message.id)
        if not row:
            await interaction.response.send_message(
                "This check is no longer tracked. Please ping an officer.",
            )
            return

        event = self.db.get_event(row["event_id"])
        if event is None:
            await interaction.response.send_message(
                "This check is no longer tracked. Please ping an officer.",
            )
            return
        if event["closed"]:
            await interaction.response.send_message(
                "⛔ This check has already been closed.",
            )
            return
        if answer not in KINDS[event_kind(event)]["answers"]:
            await interaction.response.send_message(
                "That button doesn't belong to this check. Please ping an officer.",
            )
            return

        self.db.set_status(event["event_id"], row["user_id"], answer)

        await interaction.response.edit_message(
            embed=self.build_dm_embed(event, row["user_id"], answer),
            view=self.view_for(event),
        )
        await self.refresh_dashboard(event["event_id"])

    async def refresh_dashboard(self, event_id):
        async with self._lock(event_id):
            event = self.db.get_event(event_id)
            if not event or not event["dash_message_id"]:
                return
            channel = self.bot.get_channel(event["dash_channel_id"])
            if channel is None:
                return
            guild = self.bot.get_guild(event["guild_id"])
            try:
                msg = channel.get_partial_message(event["dash_message_id"])
                await msg.edit(embed=self.build_dashboard_embed(event, guild))
            except discord.HTTPException:
                pass

    # -- commands ----------------------------------------------------------

    @commands.command(name="activitycheck", aliases=["ac"])
    @commands.has_permissions(administrator=True)
    async def activitycheck(self, ctx, role: discord.Role, *, text: str):
        """!activitycheck @Role Title | optional details"""
        await self._start_check(ctx, role, text, "activity")

    @commands.command(name="seasoncheck", aliases=["nextseason", "stayorgo"])
    @commands.has_permissions(administrator=True)
    async def seasoncheck(self, ctx, role: discord.Role, *, text: str = ""):
        """!seasoncheck @Role [Title | optional details] — staying / leaving or quitting / don't know yet"""
        await self._start_check(ctx, role, text or "Next season", "season")

    async def _start_check(self, ctx, role, text, kind):
        if role.is_default() or role.name not in ALLOWED_ROLES:
            await ctx.send(
                f"🚨 **OPSEC ALERT:** Checks are restricted to: `{', '.join(ALLOWED_ROLES)}`"
            )
            return

        title, _, description = text.partition("|")
        title, description = title.strip(), description.strip()
        if not title:
            title = "Next season" if kind == "season" else "Activity check"

        if not ctx.guild.chunked:
            await ctx.guild.chunk()

        members = [m for m in role.members if not m.bot]
        if not members:
            await ctx.send("That role has no non-bot members.")
            return

        event_id = self.db.create_event(
            ctx.guild.id, role.id, role.name, title, description, ctx.author.id, kind
        )
        event = self.db.get_event(event_id)
        noun = "next-season check" if kind == "season" else "activity check"

        status_msg = await ctx.send(f"Sending {noun} **#{event_id}** to {len(members)} members…")

        sent = failed = 0
        for member in members:
            try:
                dm = await member.send(
                    embed=self.build_dm_embed(event, member.id),
                    view=self.view_for(event),
                )
                self.db.add_target(event_id, member.id, member.name, dm.id, "pending")
                sent += 1
            except discord.HTTPException:   # DMs closed, or Discord refused this one
                self.db.add_target(event_id, member.id, member.name, None, "dm_failed")
                failed += 1
            await asyncio.sleep(0.6)   # gentle on the DM rate limit

        dash_channel = self.bot.get_channel(DASHBOARD_CHANNEL_ID) or ctx.channel
        dash = await dash_channel.send(embed=self.build_dashboard_embed(event, ctx.guild))
        self.db.set_dashboard(event_id, dash.channel.id, dash.id)

        await status_msg.edit(
            content=f"✅ {noun.capitalize()} **#{event_id}** sent to **{sent}** members "
                    f"({failed} had DMs closed).\nLive dashboard: {dash.jump_url}"
        )

    @commands.command(name="activitystatus", aliases=["acstatus"])
    @commands.has_permissions(administrator=True)
    async def activitystatus(self, ctx, event_id: int):
        """Post a fresh snapshot of a check."""
        event = self.db.get_event(event_id)
        if not event:
            await ctx.send("No activity check with that ID.")
            return
        await ctx.send(embed=self.build_dashboard_embed(event, ctx.guild))

    @commands.command(name="neverresponds", aliases=["silent", "noreply"])
    @commands.has_permissions(administrator=True)
    async def neverresponds(self, ctx, min_sent: int = 3):
        """
        Who has never answered an activity check.
 
            !neverresponds        people sent 3+ checks who never replied
            !neverresponds 5      raise the bar to 5
 
        Discord gives bots no way to detect a block — a blocked DM appears to
        send fine. So this infers it: repeated checks, zero responses, ever.
        """
        rows = self.db.response_history(ctx.guild.id, min_sent=max(1, min_sent))
        if not rows:
            await ctx.send(
                f"No one has been sent {min_sent}+ activity checks yet. "
                "Run a few more and try again."
            )
            return
 
        never = [r for r in rows if r["answered"] == 0]
        blocked_dms = [r for r in never if r["dm_failed"] > 0]
        silent = [r for r in never if r["dm_failed"] == 0]
        partial = [r for r in rows if 0 < r["answered"] < r["sent"]]
 
        def fmt(rows_):
            out = []
            for r in rows_:
                m = ctx.guild.get_member(r["user_id"])
                name = m.display_name if m else (r["user_name"] or str(r["user_id"]))
                out.append(f"`{r['sent']}×` {name}")
            text = "\n".join(out)
            if len(text) > 1000:
                keep = []
                size = 0
                for line in out:
                    if size + len(line) > 950:
                        break
                    keep.append(line)
                    size += len(line) + 1
                text = "\n".join(keep) + f"\n*…and {len(out) - len(keep)} more*"
            return text or "—"
 
        embed = discord.Embed(
            title="🔕 Activity check response history",
            description=(
                f"Everyone sent **{min_sent}+** checks. "
                f"{len(rows)} member(s) qualify.\n\n"
                "⚠️ Discord doesn't let bots detect blocks — a blocked DM looks "
                "like a successful one. These are inferred from behaviour, not "
                "confirmed."
            ),
            colour=discord.Colour.orange(),
        )
 
        if silent:
            embed.add_field(
                name=f"🤐 Never responded ({len(silent)})",
                value=fmt(silent) + "\n*Blocked the bot, notifications off, or inactive.*",
                inline=False,
            )
        if blocked_dms:
            embed.add_field(
                name=f"🚫 DMs closed & never responded ({len(blocked_dms)})",
                value=fmt(blocked_dms) + "\n*Confirmed unreachable by DM.*",
                inline=False,
            )
        if partial:
            embed.add_field(
                name=f"📉 Responds sometimes ({len(partial)})",
                value="\n".join(
                    f"`{r['answered']}/{r['sent']}` "
                    + ((ctx.guild.get_member(r['user_id']).display_name)
                       if ctx.guild.get_member(r["user_id"])
                       else (r["user_name"] or str(r["user_id"])))
                    for r in partial[:15]
                ) + (f"\n*…and {len(partial) - 15} more*" if len(partial) > 15 else ""),
                inline=False,
            )
        if not silent and not blocked_dms:
            embed.add_field(
                name="✅ Nobody is fully silent",
                value="Everyone sent that many checks has answered at least once.",
                inline=False,
            )
 
        embed.set_footer(
            text="`N×` = checks sent · reach silent members in a channel instead of DM"
        )
        await ctx.send(embed=embed)

    @commands.command(name="activitylist", aliases=["aclist"])
    @commands.has_permissions(administrator=True)
    async def activitylist(self, ctx):
        """List all open checks."""
        events = self.db.open_events(ctx.guild.id)
        if not events:
            await ctx.send("No open activity checks.")
            return
        lines = []
        for ev in events:
            c = self.db.counts(ev["event_id"])
            kind = event_kind(ev)
            tally = " ".join(f"{STATUS_META[s][0]}{c[s]}" for s in KINDS[kind]["answers"] + ["pending"])
            icon = "🗓️ " if kind == "season" else ""
            lines.append(f"{icon}**#{ev['event_id']}** — {ev['title']} ({tally})")
        await ctx.send("\n".join(lines))

    @commands.command(name="activitypending", aliases=["acpending"])
    @commands.has_permissions(administrator=True)
    async def activitypending(self, ctx, event_id: int):
        """Print pingable mentions for everyone who hasn't answered."""
        rows = self.db.targets(event_id, "pending")
        failed = self.db.targets(event_id, "dm_failed")
        if not rows and not failed:
            await ctx.send("Everyone has responded. 🎉")
            return
        out = ""
        if rows:
            out += f"**⏳ No response ({len(rows)}):**\n" + " ".join(f"<@{r['user_id']}>" for r in rows)
        if failed:
            out += f"\n\n**🚫 DMs closed ({len(failed)}):**\n" + " ".join(f"<@{r['user_id']}>" for r in failed)
        for chunk in [out[i:i + 1900] for i in range(0, len(out), 1900)]:
            await ctx.send(chunk)

    @commands.command(name="activityremind", aliases=["acremind"])
    @commands.has_permissions(administrator=True)
    async def activityremind(self, ctx, event_id: int):
        """Re-DM everyone who hasn't answered yet."""
        event = self.db.get_event(event_id)
        if not event or event["closed"]:
            await ctx.send("That check doesn't exist or is closed.")
            return

        pending = self.db.targets(event_id, "pending")
        if not pending:
            await ctx.send("Nobody left to remind.")
            return

        sent = 0
        for row in pending:
            member = ctx.guild.get_member(row["user_id"])
            if member is None:
                continue
            try:
                dm = await member.send(
                    content="⏰ **Reminder** — we still need your answer:",
                    embed=self.build_dm_embed(event, member.id),
                    view=self.view_for(event),
                )
                self.db.update_dm_message(event_id, member.id, dm.id)
                sent += 1
            except discord.Forbidden:
                self.db.set_status(event_id, member.id, "dm_failed")
            except discord.HTTPException as e:   # one failure shouldn't stop the rest
                print(f"[activity_checks] reminder to {member} failed: {e}")
            await asyncio.sleep(0.6)

        await self.refresh_dashboard(event_id)
        await ctx.send(f"Reminder sent to **{sent}** members.")

    @commands.command(name="activityclose", aliases=["acclose"])
    @commands.has_permissions(administrator=True)
    async def activityclose(self, ctx, event_id: int):
        """Close a check — buttons stop accepting answers."""
        event = self.db.get_event(event_id)
        if not event:
            await ctx.send("No activity check with that ID.")
            return
        self.db.close_event(event_id)
        await self.refresh_dashboard(event_id)
        c = self.db.counts(event_id)
        tally = " ".join(f"{STATUS_META[s][0]}{c[s]}"
                         for s in KINDS[event_kind(event)]["answers"] + ["pending", "dm_failed"])
        await ctx.send(f"🔒 Check **#{event_id}** closed. Final: {tally}")

    @commands.command(name="activityexport", aliases=["acexport"])
    @commands.has_permissions(administrator=True)
    async def activityexport(self, ctx, event_id: int):
        """Export the responses as a CSV."""
        rows = self.db.targets(event_id)
        if not rows:
            await ctx.send("Nothing to export.")
            return
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["user_id", "username", "display_name", "status", "answer", "responded_at"])
        for r in rows:
            m = ctx.guild.get_member(r["user_id"])
            label = STATUS_META.get(r["status"], ("", r["status"]))[1]
            w.writerow([r["user_id"], r["user_name"], m.display_name if m else "",
                        r["status"], label, r["responded_at"] or ""])
        buf.seek(0)
        await ctx.send(file=discord.File(io.BytesIO(buf.getvalue().encode()),
                                         filename=f"activity_check_{event_id}.csv"))

    # -- error handling ----------------------------------------------------

    @activitycheck.error
    @seasoncheck.error
    @activitystatus.error
    @activityremind.error
    @activityclose.error
    @neverresponds.error
    async def _err(self, ctx, error):
        if isinstance(error, commands.MissingPermissions):
            await ctx.send("You need administrator permissions for that.")
        elif isinstance(error, (commands.BadArgument, commands.MissingRequiredArgument)):
            await ctx.send(f"Bad usage: `{error}`")
        else:
            raise error


async def setup(bot):
    await bot.add_cog(ActivityChecks(bot))
