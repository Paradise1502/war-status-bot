"""
web/config.py: settings for the NVR Stats website, all from environment
variables (set them on the website's Railway service).
"""

import os


def _env(name, default=None):
    value = os.getenv(name)
    return value.strip() if value and value.strip() else default


# Database. WEB_DATABASE_URL is a read-only login (web/setup.sql); without it
# the bot's DATABASE_URL is used, and every connection is still opened
# read-only, so the website can never change bot data.
WEB_DB_LOGIN = bool(_env("WEB_DATABASE_URL"))
DATABASE_URL = _env("WEB_DATABASE_URL") or _env("DATABASE_URL")

# Discord login (Developer Portal > your bot's application > OAuth2)
DISCORD_CLIENT_ID = _env("DISCORD_CLIENT_ID")
DISCORD_CLIENT_SECRET = _env("DISCORD_CLIENT_SECRET")
# The bot's own token, only used to look up a member's roles.
DISCORD_BOT_TOKEN = _env("DISCORD_BOT_TOKEN") or _env("TOKEN")
# Optional: the NVR Discord server ID. Found automatically when left empty.
DISCORD_GUILD_ID = _env("DISCORD_GUILD_ID")

# Public address of the website, e.g. https://nvr-stats.up.railway.app
_railway_domain = _env("RAILWAY_PUBLIC_DOMAIN")
BASE_URL = (_env("WEB_BASE_URL")
            or (f"https://{_railway_domain}" if _railway_domain else "http://localhost:8000")).rstrip("/")
REDIRECT_URI = f"{BASE_URL}/auth/callback"
COOKIE_SECURE = BASE_URL.startswith("https://")

# Discord roles (NVR server)
ROLE_MEMBER = int(_env("WEB_ROLE_MEMBER", "1527800467353112716"))
ROLE_OFFICER = int(_env("WEB_ROLE_OFFICER", "1290174362472681472"))
ROLE_ADMIN = int(_env("WEB_ROLE_ADMIN", "1528211607556198482"))

# Who may log in: "officers" (officers + admin) or "members" (every NVR member).
ACCESS = (_env("WEB_ACCESS", "officers") or "officers").lower()

# Members who may test before the site opens to everyone: Discord user IDs,
# separated by commas or spaces. They get member access (no officer pages).
TESTER_IDS = {int(x) for x in (_env("WEB_TESTER_IDS", "") or "").replace(",", " ").split() if x.isdigit()}

SESSION_DAYS = 7               # a login lasts this long
ROLE_RECHECK_SECONDS = 300     # roles are checked again this often
ROLE_CHECK_GRACE_SECONDS = 3600  # if Discord can't be reached, keep a session this long

# Heavy results are kept until new data is ingested (checked every 20 s) or this many
# seconds pass. Scans arrive once a day, so a long time is safe.
CACHE_SECONDS = int(os.environ.get("WEB_CACHE_SECONDS", 6 * 3600))
# Scans kept in memory by db.get_scan in the website process (cells = rows x columns).
SCAN_CACHE_CELLS = int(os.environ.get("WEB_SCAN_CACHE_CELLS", 3_000_000))
# Seconds between checks for new data; when it arrives the main pages are rebuilt in
# the background, so the first visitor after a scan doesn't wait.
WARM_EVERY = int(os.environ.get("WEB_WARM_EVERY", 60))
MAX_PROGRESS_IDS = 20
