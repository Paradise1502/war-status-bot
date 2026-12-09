# War Status Bot

A Discord bot for running an alliance during a Call of Dragons season: war stats and leaderboards from daily scans and merits exports, head-to-head matchups, a daily report, shell build and ability tracking, an RSS selling queue, translation, activity checks and leak tracing.

## Files

| File | What it does |
| --- | --- |
| `main.py` | The bot: stats and leaderboards, matchups, daily report, war/shell channels, RSS queue, translator, help |
| `season_config.py` | Everything that changes between seasons (seasons, servers, Sun/Moon roster, mana rates). Shared by the bot and the website |
| `web/` | NVR Stats website (see below) |
| `db.py` | Postgres storage for scans and merits exports, exclusions, settings and `!link` |
| `lb.py` | Shared leaderboard engine: argument parsing, ranking, paged embeds |
| `dashboard.py` | Alliance ability dashboard and officer panel (cog) |
| `activity_checks.py` | DM checks with buttons and a live dashboard (cog): `!activitycheck` (attending / not / maybe) and `!seasoncheck` (staying / leaving or quitting / don't know yet) |
| `spydetect.py` | Fingerprinted broadcasts and leak attribution (cog) |

## Environment variables

| Name | Required | Purpose |
| --- | --- | --- |
| `TOKEN` | yes | Discord bot token |
| `DATABASE_URL` | yes | Postgres connection string |
| `CREDENTIALS_JSON` | yes | Google service-account JSON, for the older seasons kept in Google Sheets |
| `DATA_DIR` | no | Where the JSON state files go. Defaults to `/data` when it exists, else the working directory |
| `ACTIVITY_DB_PATH` | no | SQLite file for activity checks. Default `/data/activity_checks.db` |
| `DEEPL_API_KEY` | no | Makes translation more reliable (free DeepL key) |
| `WEB_URL` | no | The NVR Stats website; `!progress` links to the player page there. Defaults to the Railway address; set it empty to turn the link off |
| `MYMEMORY_EMAIL` | no | Raises the MyMemory translation fallback's free limit |
| `OPSEC_FINGERPRINT_SECRET` | no | Secret for broadcast fingerprints. Falls back to the built-in value; changing it changes every phrase, so older broadcasts can then only be traced with the old secret |

The bot needs the **Members** and **Message Content** privileged intents, and the `applications.commands` scope for the right-click **Translate** command.

## Where data lives

- **Postgres:** scans, merits exports, exclusions, `!link`, report settings
- **`DATA_DIR`:** `shell_state.json`, `rss_queue.json`, `dashboard_data.json`
- **`ACTIVITY_DB_PATH`:** activity checks

Use a persistent volume for `/data`, or everything in it resets on each deploy. If a JSON state file is ever unreadable, the bot keeps it as `<name>.corrupt-<time>` and starts fresh, so it can be recovered by hand.

## Daily workflow

- **Merits exports:** the export script posts each server's `.xlsx` (named like `375_2026-10-16_2026-10-20.xlsx`) through a webhook in the ingest channel, and the bot stores it automatically. By hand: attach the files to `!ingestmerits`. Always export with the season start as the start date.
- **Scans:** attach the CSV to `!ingest` (season defaults to the current one). A webhook post in the ingest channel with a file named `scan_<YYYY-MM-DD>.csv` (the PC's scan script) is ingested automatically into the current season.
- **Daily report:** goes to the channel set with `!reportchannel #channel` once each day's export is in (not before 10:00 UTC).
- **Reminders:** from 15:00 UTC, the bot pings `SCAN_REMINDER_USER_ID` once the newest scan is 3 days old (`SCAN_REMINDER_AFTER_DAYS`), and the scan admin role if yesterday's export is missing.

## New season

Steps 1 to 4 are in `season_config.py`, which the website reads too.

1. Add the season to `SEASON_SHEETS` (value `None` if it only lives in the database).
2. Add a block to `SEASON_CONFIG` with its label, start and end dates, home server and matchups.
3. Add any new servers to `ALL_SERVERS` and `SERVER_COLORS`.
4. Change `DEFAULT_SEASON`, and update `TEAM_ROSTER` and `DEAD_REQUIREMENTS` if they change.
5. Set `AUTOMATION_ENABLED = True` in `main.py` to turn the daily report and reminders back on.
6. On the export PC, turn the export back on: `Enable-ScheduledTask -TaskName "codexport"` in PowerShell.

Between seasons, set `AUTOMATION_ENABLED = False` and run `Disable-ScheduledTask -TaskName "codexport"`.

## NVR Stats website (`web/`)

A private website with the bot's data: Overview, every leaderboard, troop merits, Progress (compare lord IDs over any window), player pages with history charts ("My page" via `!link`), Sun vs Moon and Matchups, with CSV downloads. Officers also get Officer checks (activity and season checks, lowest deads and merits, people who never answer); the boss role gets the Login log with "Log out everyone". Login is with Discord, and access depends on Discord roles in the NVR server: the Officers role (or the boss role) while testing, every NVR member once `WEB_ACCESS=members` is set. The website only reads the bot's database; its only writes are its own logins (`web_sessions`) and the login log (`web_login_log`), tables the bot creates on startup. The bot also copies its activity checks (SQLite) into Postgres every 2 minutes (`activity_events`, `activity_targets`) for the Officer checks page; SQLite stays the source of truth.

It runs as a second Railway service from this repo, next to the bot:

1. **Discord Developer Portal** > the bot's application > OAuth2: add the redirect `https://<website address>/auth/callback`, and copy the Client ID and Client Secret.
2. **Railway** > the bot's project > New > GitHub Repo > this repo. Name the new service `nvr-web` (that name makes `start.py` start the website instead of the bot; or set `WEB_SERVICE=1`), then Settings > Networking > Generate Domain (free `*.up.railway.app` address).
3. Set the website service's variables:

| Name | Value |
| --- | --- |
| `DATABASE_URL` | Reference the Postgres service's `DATABASE_URL` (like the bot) |
| `DISCORD_CLIENT_ID` | From step 1 |
| `DISCORD_CLIENT_SECRET` | From step 1 |
| `DISCORD_BOT_TOKEN` | Reference the bot service's `TOKEN` (only used to read members' roles) |
| `WEB_ACCESS` | `officers` (default) or `members` |
| `WEB_TESTER_IDS` | Optional: Discord user IDs (comma-separated) who may log in as members while the site is officers-only |
| `WEB_BASE_URL` | Optional: only if the address isn't Railway's own domain |
| `WEB_DATABASE_URL` | Optional: a read-only login made with `web/setup.sql` |
| `DISCORD_GUILD_ID` | Optional: found automatically |

Every database connection the website opens is read-only, even with the bot's `DATABASE_URL`. `web/setup.sql` adds a separate read-only login on top, if wanted.

Run it locally from the repo root: `uvicorn web.app:app --reload` (needs `DATABASE_URL`).

## Commands

`!help` in a stats channel browses everything, and `!help <command>` explains one.

## Tests

Website checks (no database needed): `python -m unittest discover tests`
