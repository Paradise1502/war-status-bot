"""
web/data.py: reads the bot's data for the website.

Uses the bot's own code wherever it can: db.py to read scans and merits
exports, lb.py for gains and ranking (materialize_gains, rank_table), and
season_config.py for seasons, servers and mana rates. The window rules
(season to date, last N days, date ranges) follow main.py's
resolve_window_dates / get_merits_window exactly, so the website shows the
same numbers as the bot's commands.
"""

import asyncio
import time
from datetime import date, timedelta

import db
import lb
from season_config import (
    ALL_SERVERS, DEFAULT_SEASON, ID_COLUMN_MERITS, MANA_DOLLARS_PER_250M,
    MANA_PER_T4, MANA_PER_T5, SEASON_CONFIG, merits_dataset,
)
from web import config

lb.SERVER_NAMES.update(ALL_SERVERS)

MIN_POWER = 50_000_000          # the bot's MIN_POWER for team totals and ranks


def t45_deads(get):
    """T4 + T5 Deaths from the export. Felix 12-21: deads only track T4/T5."""
    return get("T4 Deaths") + get("T5 Deaths")


def healing_mana(t5, t4):
    """Mana spent healing, same rates as !toprssheal."""
    return int(t5 * MANA_PER_T5 + t4 * MANA_PER_T4)


def mana_dollars(amount):
    return round(amount / 250_000_000 * MANA_DOLLARS_PER_250M)


# ---------------------------------------------------------------------------
# Cache: results are kept until new data is ingested or CACHE_SECONDS pass
# ---------------------------------------------------------------------------

_cache = {}
_version = (0.0, None)          # (checked at, version string)


async def data_version():
    """Changes whenever a scan or export is ingested or deleted. Checked at most every 20 s."""
    global _version
    now = time.monotonic()
    if now - _version[0] < 20 and _version[1] is not None:
        return _version[1]
    async with db.pool().acquire() as conn:
        row = await conn.fetchrow("SELECT max(ingested_at)::text AS t, count(*) AS n FROM scan_meta")
    _version = (now, f"{row['t']}|{row['n']}")
    return _version[1]


_building = {}                  # (key, version) -> task, so visitors share one build


async def cached(key, fn):
    version = await data_version()
    now = time.monotonic()
    hit = _cache.get(key)
    if hit and hit[0] == version and now - hit[1] < config.CACHE_SECONDS:
        return hit[2]
    # When new data arrives, everyone opening the same page waits for one build
    # instead of each running the same heavy queries.
    job = _building.get((key, version))
    if job is None:
        job = _building[(key, version)] = asyncio.ensure_future(fn())
        job.add_done_callback(lambda _: _building.pop((key, version), None))
    value = await asyncio.shield(job)
    _cache[key] = (version, now, value)
    if len(_cache) > 1000:
        for k in sorted(_cache, key=lambda k: _cache[k][1])[:200]:
            _cache.pop(k, None)
    return value


# ---------------------------------------------------------------------------
# Seasons and servers
# ---------------------------------------------------------------------------

def season_cfg(season):
    cfg = SEASON_CONFIG.get(season, {})
    return {
        "key": season,
        "label": cfg.get("label", season.upper()),
        "start": cfg.get("start"),
        "end": cfg.get("end"),
        "home": cfg.get("home", "375"),
        "matchups": cfg.get("matchups", []),
        "zones": cfg.get("zones", []),
        "events": cfg.get("events", []),
    }


def season_servers(season):
    """Home server first, then every other server in the season's zones and matchups."""
    cfg = season_cfg(season)
    out = [cfg["home"]]
    pairs = list(cfg["matchups"]) + [f for z in cfg["zones"] for f in z.get("fights", [])]
    for ours, theirs in pairs:
        for s in list(ours) + list(theirs):
            if s not in out:
                out.append(s)
    return out


def season_zones(season):
    """The season's zones for the website: name, dates, fights and every server taking part.

    A zone without fights (the Final Zone) holds every server of the season.
    The window is the zone's own time frame; without dates it is the whole season.
    """
    out = []
    today = date.today()
    cfg = season_cfg(season)
    for z in cfg["zones"] + cfg["events"]:
        fights = [(list(a), list(b)) for a, b in z.get("fights", [])]
        servers = []
        for a, b in fights:
            servers += [s for s in a + b if s not in servers]
        if not servers:
            servers = season_servers(season)
        start, end = z.get("start"), z.get("end")
        merits_window = None
        if z.get("day"):
            # A one-day fight. Scans are taken just after midnight UTC, so the fight
            # day is the scan of that day to the scan of the next. Exports run up to
            # "yesterday", so for merits it's the export before to the day's export.
            start = end = day = z["day"]
            window, label = f"{day}..{day + timedelta(days=1)}", f"{day:%d %b}"
            merits_window = f"{day - timedelta(days=1)}..{day}"
        elif start and end:
            window, label = f"{start}..{end}", f"{start:%d %b} to {end:%d %b}"
            # An export is stored by its last day, so the export of the zone's first day
            # already holds that day's merits: count from the export the day before.
            merits_window = f"{start - timedelta(days=1)}..{end}"
        elif start:
            window, label = start.isoformat(), f"From {start:%d %b}"
            merits_window = (start - timedelta(days=1)).isoformat()
        else:
            window, label = "season", "Dates not set yet, so this shows the whole season"
        out.append({"name": z["name"], "start": start, "end": end, "fights": fights,
                    "servers": servers, "everyone": not fights, "window": window, "label": label,
                    "merits_window": merits_window or window, "event": bool(z.get("day")),
                    "upcoming": bool(start and start > today)})
    # Events slot in by date; zones without dates keep their place at the end
    out.sort(key=lambda z: z["start"] or date.max)
    for i, z in enumerate(out):
        z["index"] = i
    return out


def server_label(server):
    return lb.server_label(server) if server != "all" else "All servers"


async def seasons():
    """Seasons from SEASON_CONFIG, newest first, with how much data each has."""
    return await cached(("seasons",), _load_seasons)


async def _load_seasons():
    async with db.pool().acquire() as conn:
        rows = await conn.fetch(
            "SELECT season, count(*) AS n, min(scan_date) AS first, max(scan_date) AS last, "
            "max(ingested_at) AS updated FROM scan_meta GROUP BY season"
        )
    have = {r["season"]: r for r in rows}
    out = []
    for key in SEASON_CONFIG:
        cfg = season_cfg(key)
        scans = have.get(key)
        merits = have.get(merits_dataset(cfg["home"], key))
        cfg.update({
            "scans": scans["n"] if scans else 0,
            "first_scan": scans["first"] if scans else None,
            "last_scan": scans["last"] if scans else None,
            "last_export": merits["last"] if merits else None,
            "scan_updated": scans["updated"] if scans else None,
            "export_updated": merits["updated"] if merits else None,
        })
        out.append(cfg)
    out.sort(key=lambda c: c["start"] or date.min, reverse=True)
    return out


def pick_season(requested, season_list=None):
    """The requested season, else the default season if it has data, else the newest with data.

    season_list is seasons()'s result. Without it the default season is used.
    """
    if requested in SEASON_CONFIG:
        return requested
    if season_list:
        with_data = [s["key"] for s in season_list if s["scans"] or s["last_export"]]
        if DEFAULT_SEASON in with_data or not with_data:
            return DEFAULT_SEASON
        return with_data[0]
    return DEFAULT_SEASON


# ---------------------------------------------------------------------------
# Windows (same rules as the bot)
# ---------------------------------------------------------------------------

WINDOW_CHOICES = [
    ("season", "Season to date"),
    ("1d", "Last day"),
    ("3d", "Last 3 days"),
    ("7d", "Last 7 days"),
    ("14d", "Last 14 days"),
]


MAX_WINDOW_DAYS = 3650


def canonical_window(token):
    """
    One spelling per window, or None if the token is not a window. Cache keys use
    this, so "7d", "07d" and "7 days" share one entry instead of each filling the
    shared cache with its own copy of the same data.
    """
    token = (token or "").strip().lower()
    # Longest real token is "on:2026-09-01" or "2026-09-01...2026-09-04"; anything
    # longer is junk (and a huge digit run would make int() raise).
    if not token or len(token) > 30:
        return None
    parsed = lb.parse_window(token)
    if not parsed:
        return None
    kind, arg = parsed
    if kind == "season":
        return "season"
    if kind == "days":
        return f"{min(arg, MAX_WINDOW_DAYS)}d"
    if kind == "since":
        return arg.isoformat()
    if kind == "on":
        return f"on:{arg.isoformat()}"
    if kind == "range":
        return f"{arg[0].isoformat()}..{arg[1].isoformat()}"
    return None


def clean_window(window):
    """A window token the bot understands, in its one canonical spelling, or 'season'."""
    return canonical_window(window) or "season"


def window_from_form(window, date_from, date_to):
    """The page's window dropdown plus optional custom dates -> one canonical token."""
    if window == "custom" and date_from and date_to:
        token = canonical_window(f"{date_from}..{date_to}")
        if token:
            return token
    if window == "custom" and date_from:
        token = canonical_window(date_from)
        if token:
            return token
    return clean_window(window)


async def resolve_window_dates(dataset, window=None):
    """Port of main.resolve_window_dates: (base_date, end_date, label) or (None, None, reason)."""
    dates = await db.get_latest_dates(dataset, n=1)
    if not dates:
        return None, None, "No data stored yet."
    newest = dates[0]
    parsed = lb.parse_window(window) if window else None

    if parsed is None or parsed[0] == "season":
        oldest = await db.get_oldest_date(dataset)
        return oldest, newest, "Season to date"

    kind, arg = parsed
    if kind == "days":
        target, end_date = newest - timedelta(days=min(arg, MAX_WINDOW_DAYS)), newest
        label = f"Last {arg} day{'s' if arg != 1 else ''}"
    elif kind == "since":
        target, end_date = arg, newest
        label = f"Since {arg}"
    elif kind == "on":
        end_date = await db.nearest_date_on_or_before(dataset, arg)
        if end_date is None:
            return None, None, f"No data stored on or before {arg}."
        target = end_date - timedelta(days=1)
        label = f"On {end_date}"
    elif kind == "range":
        start, end = arg
        end_date = await db.nearest_date_on_or_before(dataset, end)
        if end_date is None:
            return None, None, f"No data stored on or before {end}."
        target = start
        label = f"{start} to {end}"
    else:
        return None, None, "Unrecognised window."

    base_date = await db.nearest_date_on_or_before(dataset, target)
    if base_date is None:
        base_date = await db.get_oldest_date(dataset)
        label += " (limited by available history)"
    if base_date is None or base_date == end_date:
        return None, None, f"Not enough history for that window: only {end_date} is stored."
    if kind in ("days", "since", "range"):
        label += f" · {base_date} to {end_date}"
    return base_date, end_date, label


async def exclusions():
    return await cached(("exclusions",), db.load_exclusions)


def strip_excluded(table, excluded, id_col):
    if not table or not excluded:
        return table
    lower = [str(h).strip().lower() for h in table[0]]
    try:
        idx = lower.index(id_col.strip().lower())
    except ValueError:
        return table
    return [table[0]] + [r for r in table[1:]
                         if idx >= len(r) or str(r[idx]).strip() not in excluded]


async def clean_scan(season, scan_date):
    """
    One stored scan without excluded players, kept once per scan date. Every window
    that uses that date shares this one table instead of holding its own copy, so
    the memory the cache can hold is bounded by the number of stored scans, not by
    how many different windows visitors ask for.
    """
    async def load():
        table = await db.get_scan(season, scan_date)
        return strip_excluded(table, await exclusions(), "lord_id") if table else table
    return await cached(("clean_scan", season, scan_date), load)


async def scan_window(season, window):
    """Scans for a window: dict(latest, prev, label, latest_title, prev_title) or dict(error)."""
    async def load():
        base, end, label = await resolve_window_dates(season, window)
        if base is None:
            return {"error": label}
        if base == end:
            return {"error": f"Only one scan so far ({end}). Gains need two scans."}
        latest = await clean_scan(season, end)
        prev = await clean_scan(season, base)
        if not latest or not prev:
            return {"error": "A scan for that window is missing."}
        return {
            "latest": latest,
            "prev": prev,
            "label": label,
            "latest_title": end.isoformat(),
            "prev_title": base.isoformat(),
        }
    return await cached(("scan_window", season, window), load)


async def merits_window(server, season, window, strict=False):
    """Port of main.get_merits_window: (table, label) or (None, reason).

    The bot falls back to season-to-date when a window has no data yet. strict
    turns that off: zones must not show numbers from before they started.
    """
    async def load():
        dataset = merits_dataset(server, season)
        parsed = lb.parse_window(window) if window else None
        dates = await db.get_latest_dates(dataset, n=1)
        if not dates:
            return None, f"No merits export stored for {lb.server_label(server)} this season."
        newest = dates[0]
        if parsed is None or parsed[0] == "season":
            data = await db.materialize_period(dataset, ID_COLUMN_MERITS, end_date=newest)
            label = f"Season to date · through {newest}"
        else:
            base, end, label = await resolve_window_dates(dataset, window)
            if base is None and strict:
                return None, label
            if base is None:
                data = await db.materialize_period(dataset, ID_COLUMN_MERITS, end_date=newest)
                label = f"Season to date · {label}"
            else:
                data = await db.materialize_period(dataset, ID_COLUMN_MERITS,
                                                   base_date=base, end_date=end)
        if data:
            data = strip_excluded(data, await exclusions(), ID_COLUMN_MERITS)
        return data, label
    return await cached(("merits_window", server, season, window, strict), load)


async def merits_stack(servers, season, window, strict=False):
    """Port of main.merits_tables: several servers' exports in one table, plus Tag and Server."""
    headers, rows, used, label = None, [], [], None
    for server in servers:
        data, lbl = await merits_window(server, season, window, strict)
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


# ---------------------------------------------------------------------------
# Overview
# ---------------------------------------------------------------------------

def _digits(s):
    return "".join(ch for ch in str(s) if ch.isdigit())


async def overview(season):
    async def load():
        cfg = season_cfg(season)
        home = cfg["home"]
        out = {"season": cfg, "scan": None, "merits": None, "scan_error": None, "merits_error": None}

        win = await scan_window(season, "season")
        if "error" in win:
            out["scan_error"] = win["error"]
        else:
            gains = lb.materialize_gains(win["latest"], win["prev"], id_col="lord_id")
            headers, rows = lb.as_dicts(gains)
            col = lambda *n: lb.find_col(headers, *n)
            c_srv, c_hp = col("home_server"), col("highest_power")
            sums = {"mana": 0}
            cols = {k: col(k) for k in sums}
            players = 0
            for r in rows:
                if _digits(r.get(c_srv, "")) != home or lb.to_int(r.get(c_hp, 0)) < MIN_POWER:
                    continue
                players += 1
                for k, c in cols.items():
                    if c:
                        sums[k] += lb.to_int(r.get(c, 0))
            top_mana, _ = lb.rank_table(gains, "mana", server=home, min_power=25_000_000, limit=10)
            out["scan"] = {
                "label": win["label"], "from": win["prev_title"], "to": win["latest_title"],
                "players": players, "sums": sums, "top_mana": top_mana,
            }

        data, label = await merits_window(home, season, "season")
        if data is None:
            out["merits_error"] = label
        else:
            headers, rows = lb.as_dicts(data)
            col = lambda *n: lb.find_col(headers, *n)
            c_hp = col("Historical Highest Power")
            c_total, c_enemy = col("Total Merits"), col("Enemy Merits")
            c_t5, c_t4 = col("T5 Healed"), col("T4 Healed")
            total = enemy = t5 = t4 = players = deads = 0
            for r in rows:
                if lb.to_int(r.get(c_hp, 0)) < MIN_POWER:
                    continue
                players += 1
                total += lb.to_int(r.get(c_total, 0))
                enemy += lb.to_int(r.get(c_enemy, 0))
                t5 += lb.to_int(r.get(c_t5, 0))
                t4 += lb.to_int(r.get(c_t4, 0))
                deads += lb.to_int(r.get(col("T4 Deaths"), 0)) + lb.to_int(r.get(col("T5 Deaths"), 0))
            merits_args = dict(id_col=ID_COLUMN_MERITS, name_col="Character Name",
                               power_col="Historical Highest Power", server_col=None,
                               min_power=MIN_POWER, limit=10)
            top_heal, _ = lb.rank_table(
                data, lambda get: healing_mana(get("T5 Healed"), get("T4 Healed")),
                drop_zero=True, **merits_args)
            top_merits, _ = lb.rank_table(data, "Total Merits", **merits_args)
            out["merits"] = {
                "label": label, "players": players, "total": total, "enemy": enemy,
                "heal_mana": healing_mana(t5, t4), "top_heal": top_heal,
                "deads": deads, "healed": t4 + t5, "top_merits": top_merits,
            }
        return out
    return await cached(("overview", season), load)


# ---------------------------------------------------------------------------
# Progress: several players side by side over a window
# ---------------------------------------------------------------------------

SCAN_ROWS = [
    # key, label, scan column
    ("mana", "Mana gathered", "mana"),
]

MERIT_ROWS = [
    # key, label, value spec (column name or callable)
    ("total", "Total merits", "Total Merits"),
    ("enemy", "Enemy merits", "Enemy Merits"),
    ("traded", "Traded merits", lambda get: max(0, get("Total Merits") - get("Enemy Merits"))),
    ("infantry", "Infantry merits", "Infantry Only"),
    ("cavalry", "Cavalry merits", "Cavalry Only"),
    ("archer", "Archer merits", "Marksman Only"),
    ("magic", "Magic merits", "Magic Only"),
    # Felix 12-21: deads from the export (T4+T5), scans can be days late
    ("deads", "T4/T5 deads", t45_deads),
    ("healed", "Units healed (resources)", lambda get: get("T4 Healed") + get("T5 Healed")),
    ("heal_mana", "Mana used (healing)", lambda get: healing_mana(get("T5 Healed"), get("T4 Healed"))),
    ("t5_healed", "T5 healed", "T5 Healed"),
    ("t4_healed", "T4 healed", "T4 Healed"),
    ("build", "Build time", "Build Time"),
    ("destroy", "Destruction", "Destruction Time"),
]


def parse_ids(text):
    """Lord IDs from free text: spaces, commas, new lines. Keeps order, drops repeats."""
    out = []
    for token in str(text or "").replace(",", " ").replace(";", " ").split():
        token = token.strip()
        if token.isdigit() and 4 <= len(token) <= 12 and token not in out:
            out.append(token)
    return out[:config.MAX_PROGRESS_IDS]


def _rank(values, target):
    """1-based rank of target in {id: value}, highest first."""
    ordered = sorted(values.items(), key=lambda kv: kv[1], reverse=True)
    return next((i for i, (k, _) in enumerate(ordered, 1) if k == target), None)


async def progress(season, window, ids, merits_win=None):
    async def load():
        result = {"players": [], "scan_label": None, "merits_label": None,
                  "scan_error": None, "rows": []}
        win = await scan_window(season, window)
        players = []

        latest_map, prev_map, headers = {}, {}, []
        if "error" in win:
            result["scan_error"] = win["error"]
        else:
            result["scan_label"] = win["label"]
            result["scan_dates"] = (win["prev_title"], win["latest_title"])
            headers, latest_rows = lb.as_dicts(win["latest"])
            _, prev_rows = lb.as_dicts(win["prev"])
            c_id = lb.find_col(headers, "lord_id")
            latest_map = {r.get(c_id, ""): r for r in latest_rows}
            prev_map = {r.get(c_id, ""): r for r in prev_rows}

        col = lambda *n: lb.find_col(headers, *n) if headers else None
        c_name, c_tag, c_srv = col("name"), col("alliance_tag", "alliance"), col("home_server")
        c_hp = col("highest_power")

        # Scan gains of everyone on a server, for ranks within that server
        server_gains = {}

        def gains_for(server):
            if server in server_gains:
                return server_gains[server]
            table = {}
            for lid, r in latest_map.items():
                if _digits(r.get(c_srv, "")) != server or lid not in prev_map:
                    continue
                p = prev_map[lid]
                g = {}
                for key, _, name in SCAN_ROWS:
                    c = col(name)
                    g[key] = max(0, lb.to_int(r.get(c, 0)) - lb.to_int(p.get(c, 0))) if c else 0
                table[lid] = g
            server_gains[server] = table
            return table

        merits_cache = {}

        async def merits_for(server):
            if server not in merits_cache:
                # merits_win = a zone's dates: no season-to-date fallback before it starts
                data, label = await merits_window(server, season, merits_win or window,
                                                  strict=merits_win is not None)
                merits_cache[server] = (data, label)
            return merits_cache[server]

        for lid in ids:
            p = {"id": lid, "found": False, "name": None, "alliance": "", "server": "",
                 "scan": {}, "scan_rank": {}, "merits": {}, "merits_rank": {}, "notes": [],
                 "scan_of": 0, "merits_of": 0}
            row = latest_map.get(lid)
            if row is not None:
                p.update(found=True, name=row.get(c_name) or "?", alliance=row.get(c_tag, ""),
                         server=_digits(row.get(c_srv, "")))
                p["power"] = lb.to_int(row.get(c_hp, 0)) if c_hp else 0
                base = prev_map.get(lid)
                if base is None:
                    p["notes"].append("Not in the earlier scan, so no scan gains for this window.")
                else:
                    p["power_change"] = p["power"] - lb.to_int(base.get(c_hp, 0))
                    table = gains_for(p["server"])
                    p["scan"] = table.get(lid, {})
                    p["scan_of"] = len(table)
                    for key, _, _ in SCAN_ROWS:
                        p["scan_rank"][key] = _rank({k: v[key] for k, v in table.items()}, lid)
            elif "error" not in win:
                p["notes"].append("Not in the latest scan.")

            server = p["server"] or season_cfg(season)["home"]
            data, label = await merits_for(server)
            if data:
                result["merits_label"] = result["merits_label"] or label
                mh, mrows = lb.as_dicts(data)
                mcol = lambda *n: lb.find_col(mh, *n)
                c_mid, c_mpow = mcol(ID_COLUMN_MERITS), mcol("Historical Highest Power")
                me = next((r for r in mrows if str(r.get(c_mid, "")).strip() == lid), None)
                if me is not None:
                    if not p["found"]:
                        p.update(found=True, name=me.get(mcol("Character Name")) or "?",
                                 server=server, power=lb.to_int(me.get(c_mpow, 0)))
                    pool = [r for r in mrows if lb.to_int(r.get(c_mpow, 0)) >= MIN_POWER]
                    if me not in pool:
                        pool.append(me)
                    p["merits_of"] = len(pool)
                    for key, _, spec in MERIT_ROWS:
                        def value(r, spec=spec):
                            get = lambda c: lb.to_int(r.get(mcol(c), 0))
                            return spec(get) if callable(spec) else get(spec)
                        p["merits"][key] = value(me)
                        p["merits_rank"][key] = _rank(
                            {str(r.get(c_mid, "")).strip(): value(r) for r in pool}, lid)
                else:
                    p["notes"].append(f"Not in the {lb.server_label(server)} merits export.")
            players.append(p)

        result["players"] = players
        return result
    return await cached(("progress", season, window, merits_win, tuple(ids)), load)


# ---------------------------------------------------------------------------
# Player search: by lord ID or name, in one season's scans and merits exports
# ---------------------------------------------------------------------------

def _like(text):
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


async def search_players(season, query, limit=12):
    """Players whose lord ID starts with, or whose name contains, query. Newest row per player."""
    q = str(query or "").strip()[:40]
    if len(q) < 2:
        return []
    digits = q.isdigit()
    async def load():
        async with db.pool().acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT DISTINCT ON (lord_id) lord_id, name, alliance, home_server, season, power
                FROM scans
                WHERE (season = $1 OR season LIKE $2)
                  AND (CASE WHEN $3 THEN lord_id LIKE $4 ELSE name ILIKE $5 END)
                ORDER BY lord_id, scan_date DESC
                LIMIT 300
                """,
                season, _like(season) + "\\_s%", digits, _like(q) + "%", "%" + _like(q) + "%")
        out = []
        for r in rows:
            server = r["home_server"] or (r["season"].split("_s")[-1] if "_s" in r["season"] else "")
            name = r["name"] or "?"
            low, ql = name.lower(), q.lower()
            score = (0 if r["lord_id"] == q or low == ql else 1 if low.startswith(ql) else 2)
            out.append({"lord_id": r["lord_id"], "name": name, "alliance": r["alliance"] or "",
                        "server": _digits(server), "power": r["power"] or 0, "score": score})
        out.sort(key=lambda e: (e["score"], -e["power"]))
        return out[:limit]
    return await cached(("search", season, q.lower()), load)


# ---------------------------------------------------------------------------
# Biggest movers since the previous scan / export
# ---------------------------------------------------------------------------

async def _last_two_scans(season):
    dates = await db.get_latest_dates(season, n=2)
    if len(dates) < 2:
        return {"error": "Needs two daily scans."}
    latest, prev = await db.get_scan(season, dates[0]), await db.get_scan(season, dates[1])
    if not latest or not prev:
        return {"error": "A scan is missing."}
    excluded = await exclusions()
    return {"latest": strip_excluded(latest, excluded, "lord_id"),
            "prev": strip_excluded(prev, excluded, "lord_id"),
            "latest_title": dates[0].isoformat(), "prev_title": dates[1].isoformat()}


async def movers(season, limit=5):
    async def load():
        home = season_cfg(season)["home"]
        out = {"scan": None, "merits": None, "scan_error": None, "merits_error": None}
        win = await _last_two_scans(season)
        if "error" in win:
            out["scan_error"] = win["error"]
        else:
            gains = lb.materialize_gains(win["latest"], win["prev"], id_col="lord_id")
            boards = {}
            for key, col in (("mana", "mana"),):
                boards[key], _ = lb.rank_table(gains, col, server=home, min_power=25_000_000,
                                               limit=limit, drop_zero=True)
            # Who left NVR's server, or joined it, between the two scans
            h, latest = lb.as_dicts(win["latest"])
            _, prev = lb.as_dicts(win["prev"])
            col = lambda *n: lb.find_col(h, *n)
            c_id, c_srv, c_hp, c_name, c_tag = (col("lord_id"), col("home_server"), col("highest_power"),
                                                 col("name"), col("alliance_tag"))
            def ours(rows):
                return {r.get(c_id, ""): r for r in rows
                        if _digits(r.get(c_srv, "")) == home and lb.to_int(r.get(c_hp, 0)) >= MIN_POWER}
            now, before = ours(latest), ours(prev)
            person = lambda r: {"lord_id": r.get(c_id, ""), "name": r.get(c_name) or "?",
                                "alliance": r.get(c_tag, ""), "power": lb.to_int(r.get(c_hp, 0))}
            left = sorted((person(r) for k, r in before.items() if k not in now), key=lambda e: -e["power"])
            joined = sorted((person(r) for k, r in now.items() if k not in before), key=lambda e: -e["power"])
            out["scan"] = {"label": f"{win['prev_title']} to {win['latest_title']}", "boards": boards,
                           "left": left, "joined": joined}
        dataset = merits_dataset(home, season)
        dates = await db.get_latest_dates(dataset, n=2)
        data = None
        if len(dates) < 2:
            out["merits_error"] = "Needs two merits exports."
        else:
            data = await db.materialize_period(dataset, ID_COLUMN_MERITS, base_date=dates[1], end_date=dates[0])
            if data:
                data = strip_excluded(data, await exclusions(), ID_COLUMN_MERITS)
            label = f"Exports {dates[1]} to {dates[0]}"
        if data:
            args = dict(id_col=ID_COLUMN_MERITS, name_col="Character Name",
                        power_col="Historical Highest Power", server_col=None,
                        min_power=MIN_POWER, limit=limit, drop_zero=True)
            top, _ = lb.rank_table(data, "Total Merits", **args)
            deads, _ = lb.rank_table(data, t45_deads, **args)
            out["merits"] = {"label": label, "top": top, "deads": deads}
        return out
    return await cached(("movers", season), load)
