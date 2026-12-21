"""
web/auth.py: Discord login and access by Discord role.

Flow:
  1. /auth/discord sends the player to Discord (scope "identify": Discord only
     shares their user ID, name and avatar).
  2. /auth/callback gets their user ID, then looks up their roles in the NVR
     server with the bot's token.
  3. Access level from roles: admin (boss role) > officer > member > none.
  4. A random session token goes in an HttpOnly cookie; only its SHA-256 is
     stored (web_sessions). Roles are checked again every few minutes, so
     someone who loses the role is logged out on their next click.
Every login attempt, allowed or refused, goes in web_login_log.
"""

import hashlib
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

import aiohttp

import db
from web import config

API = "https://discord.com/api/v10"
SESSION_COOKIE = "nvr_session"
STATE_COOKIE = "nvr_oauth_state"

LEVELS = ("member", "officer", "admin")


class DiscordUnavailable(Exception):
    """Discord could not be reached or answered with an error."""


# ---------------------------------------------------------------------------
# Access levels
# ---------------------------------------------------------------------------

def level_from_roles(role_ids):
    roles = {int(r) for r in role_ids or []}
    if config.ROLE_ADMIN in roles:
        return "admin"
    if config.ROLE_OFFICER in roles:
        return "officer"
    if config.ROLE_MEMBER in roles:
        return "member"
    return None


def access_level(user_id, role_ids):
    """
    The level a user gets, or None if they may not log in. role_ids is None
    when they aren't in the NVR server at all.
    """
    if role_ids is None:
        return None
    level = level_from_roles(role_ids)
    if level and level_allowed(level):
        return level
    if int(user_id) in config.TESTER_IDS:
        return level or "member"      # tester: member access while the site is officers-only
    return None


def level_allowed(level):
    if level == "admin":
        return True
    if config.ACCESS == "members":
        return level in ("member", "officer")
    return level == "officer"


def is_officer(user):
    return bool(user) and user["level"] in ("officer", "admin")


def is_admin(user):
    return bool(user) and user["level"] == "admin"


# ---------------------------------------------------------------------------
# Discord API
# ---------------------------------------------------------------------------

_http = None
_guild_id = int(config.DISCORD_GUILD_ID) if config.DISCORD_GUILD_ID else None


def http():
    global _http
    if _http is None or _http.closed:
        _http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
    return _http


async def close_http():
    if _http is not None and not _http.closed:
        await _http.close()


def _bot_headers():
    return {"Authorization": f"Bot {config.DISCORD_BOT_TOKEN}"}


async def _get_json(url, headers):
    try:
        async with http().get(url, headers=headers) as r:
            if r.status == 404:
                return None
            if r.status >= 400:
                raise DiscordUnavailable(f"Discord answered {r.status} for {url.split('?')[0]}")
            return await r.json()
    except (aiohttp.ClientError, TimeoutError) as e:
        raise DiscordUnavailable(str(e)) from e


async def guild_id():
    """The NVR server: DISCORD_GUILD_ID, or the bot's server that has the member role."""
    global _guild_id
    if _guild_id:
        return _guild_id
    guilds = await _get_json(f"{API}/users/@me/guilds", _bot_headers()) or []
    for g in guilds:
        roles = await _get_json(f"{API}/guilds/{g['id']}/roles", _bot_headers()) or []
        if any(int(r["id"]) == config.ROLE_MEMBER for r in roles):
            _guild_id = int(g["id"])
            return _guild_id
    raise DiscordUnavailable("The bot is in no server that has the NVR member role.")


async def member_roles(user_id):
    """Role IDs of a user in the NVR server, or None if they are not in it."""
    gid = await guild_id()
    member = await _get_json(f"{API}/guilds/{gid}/members/{int(user_id)}", _bot_headers())
    if member is None:
        return None
    return [int(r) for r in member.get("roles", [])]


def authorize_url(state):
    return "https://discord.com/oauth2/authorize?" + urlencode({
        "client_id": config.DISCORD_CLIENT_ID,
        "response_type": "code",
        "redirect_uri": config.REDIRECT_URI,
        "scope": "identify",
        "state": state,
        "prompt": "none",
    })


async def user_from_code(code):
    """Swap the OAuth code for the Discord user (id, username, avatar)."""
    data = {
        "client_id": config.DISCORD_CLIENT_ID,
        "client_secret": config.DISCORD_CLIENT_SECRET,
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": config.REDIRECT_URI,
    }
    try:
        async with http().post(f"{API}/oauth2/token", data=data) as r:
            if r.status >= 400:
                raise DiscordUnavailable(f"Discord refused the login code ({r.status}).")
            token = (await r.json())["access_token"]
    except (aiohttp.ClientError, TimeoutError) as e:
        raise DiscordUnavailable(str(e)) from e
    me = await _get_json(f"{API}/users/@me", {"Authorization": f"Bearer {token}"})
    if not me:
        raise DiscordUnavailable("Discord did not return the user.")
    return {
        "id": int(me["id"]),
        "username": me.get("global_name") or me.get("username") or str(me["id"]),
        "avatar": me.get("avatar"),
    }


# ---------------------------------------------------------------------------
# Sessions (web_sessions) and the login log (web_login_log)
# ---------------------------------------------------------------------------

def _hash(token):
    return hashlib.sha256(token.encode()).hexdigest()


def new_state():
    return secrets.token_urlsafe(24)


async def _write(query, *args):
    """The only writes the website makes: its own session and log rows."""
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            await conn.execute("SET TRANSACTION READ WRITE")
            return await conn.execute(query, *args)


async def log_login(user, level, result):
    await _write(
        "INSERT INTO web_login_log (user_id, username, level, result) VALUES ($1, $2, $3, $4)",
        user["id"], user["username"], level, result,
    )


async def create_session(user, level):
    token = secrets.token_urlsafe(32)
    expires = datetime.now(timezone.utc) + timedelta(days=config.SESSION_DAYS)
    # Expired logins are of no use to anyone: clear them out while we are here
    await _write("DELETE FROM web_sessions WHERE expires_at < now()")
    await _write(
        """INSERT INTO web_sessions (token_hash, user_id, username, avatar, level, expires_at)
           VALUES ($1, $2, $3, $4, $5, $6)""",
        _hash(token), user["id"], user["username"], user.get("avatar"), level, expires,
    )
    return token


async def end_session(token):
    if token:
        await _write("DELETE FROM web_sessions WHERE token_hash = $1", _hash(token))


async def end_all_sessions():
    """Log out everyone (admin page, phase 3)."""
    return await _write("DELETE FROM web_sessions")


async def session_user(token):
    """
    The logged-in user for a session cookie, or None. Rechecks roles every
    ROLE_RECHECK_SECONDS; removes the session if access is gone.
    """
    if not token:
        return None
    async with db.pool().acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM web_sessions WHERE token_hash = $1 AND expires_at > now()",
            _hash(token),
        )
    if row is None:
        return None
    user = dict(row)
    age = (datetime.now(timezone.utc) - row["checked_at"]).total_seconds()
    if age < config.ROLE_RECHECK_SECONDS:
        return user

    try:
        roles = await member_roles(row["user_id"])
    except DiscordUnavailable:
        # Discord or the bot token is down: keep the session for a while
        return user if age < config.ROLE_CHECK_GRACE_SECONDS else None

    level = access_level(row["user_id"], roles)
    if not level:
        await end_session(token)
        return None
    await _write(
        "UPDATE web_sessions SET level = $2, checked_at = now() WHERE token_hash = $1",
        _hash(token), level,
    )
    user["level"] = level
    return user


async def linked_lord_id(user_id):
    """The lord ID the player linked with !link in Discord, if any."""
    async with db.pool().acquire() as conn:
        return await conn.fetchval(
            "SELECT lord_id FROM discord_links WHERE user_id = $1", int(user_id)
        )


def avatar_url(user):
    if user and user.get("avatar"):
        return f"https://cdn.discordapp.com/avatars/{user['user_id']}/{user['avatar']}.png?size=64"
    return None

