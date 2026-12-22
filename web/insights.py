"""
web/insights.py: player pages, Sun vs Moon, matchups, officer checks and the
admin page. Same rules as the bot's !progress, !groupstats, !matchups and
!deadcheck, built on web/data.py.
"""

import db
import lb
from datetime import date, timedelta

from season_config import (
    DEAD_REQUIREMENTS, ID_COLUMN_MERITS, SEASON_CONFIG, TEAM_ROSTER, merits_dataset, zone_pairings,
)
from web import boards, data

MIN_POWER = data.MIN_POWER
_digits = data._digits


def team_of(lord_id):
    return TEAM_ROSTER.get(str(lord_id).strip())


def dead_requirement(highest_power):
    for threshold, req in DEAD_REQUIREMENTS:
        if highest_power >= threshold:
            return req
    return DEAD_REQUIREMENTS[-1][1] if DEAD_REQUIREMENTS else None


# ---------------------------------------------------------------------------
# Player page
# ---------------------------------------------------------------------------

SCAN_HISTORY = [
    # key, label, column
    ("power", "Highest power", "highest_power"),
    ("mana", "Mana gathered", "mana"),
]


async def player(season, lord_id):
    """Everything about one player this season: identity, history and board ranks."""
    async def load():
        lord = str(lord_id).strip()
        out = {"id": lord, "found": False, "team": team_of(lord), "scan_history": [],
               "merits_history": [], "ranks": [], "name": None, "alliance": "", "server": ""}

        async with db.pool().acquire() as conn:
            rows = await conn.fetch(
                "SELECT scan_date, data FROM scans WHERE season = $1 AND lord_id = $2 "
                "ORDER BY scan_date", season, lord)
        if rows:
            last = rows[-1]["data"]
            out.update(found=True, name=last.get("name") or "?",
                       alliance=last.get("alliance_tag", ""), server=_digits(last.get("home_server", "")),
                       power=lb.to_int(last.get("power")), highest_power=lb.to_int(last.get("highest_power")))
            for r in rows:
                d = r["data"]
                out["scan_history"].append(
                    {"date": r["scan_date"], **{k: lb.to_int(d.get(c)) for k, _, c in SCAN_HISTORY}})

        server = out["server"] or data.season_cfg(season)["home"]
        async with db.pool().acquire() as conn:
            mrows = await conn.fetch(
                "SELECT scan_date, data FROM scans WHERE season = $1 AND lord_id = $2 "
                "ORDER BY scan_date", merits_dataset(server, season), lord)
        for r in mrows:
            d = {k.strip(): v for k, v in r["data"].items()}
            get = lambda c: lb.to_int(d.get(c))
            out["merits_history"].append({
                "date": r["scan_date"], "merits": get("Total Merits"), "traded": data.traded_merits(get),
                "heal_mana": data.healing_mana(get("T5 Healed"), get("T4 Healed")),
                "deads": get("T4 Deaths") + get("T5 Deaths"),
                "healed": get("T4 Healed") + get("T5 Healed"),
            })
            if not out["found"]:
                out.update(found=True, name=d.get("Character Name") or "?", server=server,
                           highest_power=get("Historical Highest Power"))

        if not out["found"]:
            return out

        # Rank on every board, season to date, within the player's server. Only real
        # accounts count (50M+ highest power), so farms don't pad the numbers (Felix 12-09).
        for b in boards.BOARDS:
            res = await boards.run(b, season, "season", server, top=True, min_power=MIN_POWER)
            if "entries" not in res:
                continue
            pos = next((i for i, e in enumerate(res["entries"], 1) if e["lord_id"] == lord), None)
            if pos:
                ents = res["entries"]
                me = ents[pos - 1]["value"]
                row = {"board": b, "rank": pos, "of": res["total"], "value": me}
                # The gap to the player one place up, or the lead over the one below for #1
                if pos > 1:
                    row["gap"] = max(0, ents[pos - 2]["value"] - me)
                    row["gap_name"] = ents[pos - 2]["name"]
                elif len(ents) > 1:
                    row["lead"] = max(0, me - ents[1]["value"])
                    row["lead_name"] = ents[1]["name"]
                out["ranks"].append(row)

        out["dead_req"] = dead_requirement(out.get("highest_power", 0)) if DEAD_REQUIREMENTS else None
        if out["dead_req"] and out["merits_history"]:
            out["season_deads"] = out["merits_history"][-1]["deads"]  # export counts from season start
        return out
    return await data.cached(("player", season, str(lord_id)), load)


# The numbers at the top of the player page: (key, label, source history, history key).
# Scan stats are season totals, so a season's figure is last minus first; merits exports
# are already counted from the season start.
HEADLINE = [
    ("mana", "Mana gathered", "scan_history", "mana"),
    ("heal_mana", "Mana used on healing", "merits_history", "heal_mana"),
    ("merits", "Merits", "merits_history", "merits"),
    ("deads", "T4/T5 deads", "merits_history", "deads"),
]


def _season_value(hist, key, source, upto=None):
    """Season-to-date value from a history list, optionally only up to a date."""
    rows = [r for r in hist if upto is None or r["date"] <= upto]
    if not rows:
        return None
    if source == "merits_history":
        return rows[-1][key]
    return max(0, rows[-1][key] - hist[0][key]) if len(hist) > 1 else None


def _recent(hist, key, source):
    """Gain since the previous data point, and over the last 7 days."""
    if len(hist) < 2 and not (source == "merits_history" and hist):
        return {}
    last = hist[-1]
    out = {"since": last["date"]}
    prev = hist[-2] if len(hist) > 1 else None
    out["last"] = last[key] - prev[key] if prev else last[key]
    out["last_from"] = prev["date"] if prev else None
    week_ago = last["date"].toordinal() - 7
    base = next((r for r in reversed(hist) if r["date"].toordinal() <= week_ago), None)
    if base is None and source == "merits_history":
        out["week"] = last[key]            # the export counts from the season start
    else:
        base = base or hist[0]
        out["week"] = last[key] - base[key]
    out["last"], out["week"] = max(0, out["last"]), max(0, out["week"])
    return out


def _daily(hist, key):
    """[(date, gain since the previous point)] for bar charts."""
    return [(b["date"], max(0, b[key] - a[key])) for a, b in zip(hist, hist[1:])]


async def player_extras(season, lord_id, info):
    """What sits around the player's numbers: recent gains, per-zone progress,
    last season at the same point, and a summary to paste into Discord."""
    async def load():
        lord = str(lord_id)
        out = {"headline": [], "zones": [], "last_season": None}
        for key, label, src, hkey in HEADLINE:
            hist = info[src]
            out["headline"].append({"key": key, "label": label,
                                    "value": _season_value(hist, hkey, src),
                                    "recent": _recent(hist, hkey, src)})

        # Per zone: the same numbers as the Progress page, in each zone's time frame
        today = date.today()
        for z in data.season_zones(season):
            if not z["start"] or z["upcoming"]:
                out["zones"].append({"name": z["name"], "label": z["label"], "upcoming": z["upcoming"], "start": z["start"],
                                     "stats": None})
                continue
            prog = await data.progress(season, z["window"], [lord], z["merits_window"])
            p = prog["players"][0] if prog["players"] else {}
            stats = {
                "merits": p.get("merits", {}).get("total"),
                "deads": p.get("merits", {}).get("deads"),
                "healed": p.get("merits", {}).get("healed"), "mana": p.get("scan", {}).get("mana"),
                "heal_mana": p.get("merits", {}).get("heal_mana"),
            }
            ranks = {"merits": p.get("merits_rank", {}).get("total")}
            out["zones"].append({"name": z["name"], "label": z["label"], "upcoming": False,
                                 "live": not z["end"] or z["end"] >= today, "stats": stats, "ranks": ranks,
                                 "merits_of": p.get("merits_of"), "scan_of": p.get("scan_of")})

        # Last season at the same point: the season before this one where the player has data,
        # compared after the same number of days since each season's first scan.
        keys = [s["key"] for s in await data.seasons()]
        have = await player_seasons(lord)
        earlier = [k for k in keys[keys.index(season) + 1:] if k in have] if season in keys else []
        hist = info["scan_history"] or info["merits_history"]
        if earlier and hist:
            prev_key = earlier[0]
            prev = await player(prev_key, lord)
            day = (hist[-1]["date"] - hist[0]["date"]).days
            rows = []
            for key, label, src, hkey in HEADLINE:
                ph = prev.get(src) or []
                if not ph:
                    continue
                cutoff = date.fromordinal(ph[0]["date"].toordinal() + day)
                then, now = _season_value(ph, hkey, src, upto=cutoff), _season_value(info[src], hkey, src)
                if then is None or now is None:
                    continue
                rows.append({"label": label, "now": now, "then": then,
                             "change": (now - then) / then * 100 if then else None})
            if rows:
                out["last_season"] = {"label": data.season_cfg(prev_key)["label"], "day": day + 1, "rows": rows}

        out["discord"] = _discord_summary(season, info, out)
        return out
    return await data.cached(("player_extras", season, str(lord_id)), load)


def _discord_summary(season, info, extras):
    """Plain text for Discord: name, season, headline numbers and best ranks."""
    fmt = lb.fmt
    lines = [f"**{('[' + info['alliance'] + '] ') if info.get('alliance') else ''}{info['name']}**"
             f" · {data.season_cfg(season)['label']} · {info['id']}"]
    for h in extras["headline"]:
        if h["value"] is None:
            continue
        extra = f" (+{fmt(h['recent']['week'])} in 7 days)" if h["recent"].get("week") else ""
        lines.append(f"{h['label']}: {fmt(h['value'])}{extra}")
    best = sorted(info["ranks"], key=lambda r: r["rank"])[:3]
    if best:
        lines.append("Best ranks: " + ", ".join(f"#{r['rank']} {r['board']['title']}" for r in best))
    return "\n".join(lines)


# Rows of the side-by-side compare: (key, label, source history, history key).
COMPARE_ROWS = [
    ("merits", "Merits", "merits_history", "merits"),
    ("traded", "Traded merits", "merits_history", "traded"),
    ("deads", "T4/T5 deads", "merits_history", "deads"),
    ("healed", "Units healed (resources)", "merits_history", "healed"),
    ("mana", "Mana gathered", "scan_history", "mana"),
    ("heal_mana", "Mana used on healing", "merits_history", "heal_mana"),
]


async def compare(season, a, b):
    """Two players side by side: season totals, last 7 days, ranks and daily gains."""
    pa, pb = await player(season, a), await player(season, b)
    out = {"a": pa, "b": pb, "rows": [], "ranks": [], "wins": [0, 0]}
    if not (pa.get("found") and pb.get("found")):
        return out

    def row(label, va, vb, key=None, week=None):
        win = None
        if key != "traded" and va is not None and vb is not None and va != vb:  # trading more isn't "ahead"
            win = 0 if va > vb else 1
            out["wins"][win] += 1
        total = (va or 0) + (vb or 0)
        out["rows"].append({"key": key, "label": label, "a": va, "b": vb, "win": win,
                            "share": 50 if not total else round(100 * (va or 0) / total, 1),
                            "week": week})

    row("Highest power", pa.get("highest_power"), pb.get("highest_power"), key="power")
    for key, label, src, hkey in COMPARE_ROWS:
        wa, wb = _recent(pa[src], hkey, src), _recent(pb[src], hkey, src)
        row(label, _season_value(pa[src], hkey, src), _season_value(pb[src], hkey, src), key=key,
            week=(wa.get("week"), wb.get("week")) if wa or wb else None)

    ra = {r["board"]["key"]: r for r in pa["ranks"]}
    rb = {r["board"]["key"]: r for r in pb["ranks"]}
    for bd in boards.BOARDS:
        x, y = ra.get(bd["key"]), rb.get(bd["key"])
        if x or y:
            out["ranks"].append({"title": bd["title"], "a": x and x["rank"], "b": y and y["rank"],
                                 "same_server": pa["server"] == pb["server"]})

    out["daily"] = []
    for key, label, src, hkey in COMPARE_ROWS:
        out["daily"].append((label, _daily(pa[src], hkey), _daily(pb[src], hkey)))
    return out


# ---------------------------------------------------------------------------
# Sun vs Moon
# ---------------------------------------------------------------------------

TEAMS = ("Sun", "Moon")


async def teams(season, window):
    async def load():
        win = await data.scan_window(season, window)
        out = {"error": win.get("error"), "label": win.get("label"), "teams": {}, "missing": []}
        stats = {t: {"players": [], "power": 0, "deads": 0, "healed": 0, "mana": 0,
                     "merits": 0, "traded": 0, "heal_mana": 0} for t in TEAMS}

        # Merits for the window from NVR's export (like !groupstats)
        home = data.season_cfg(season)["home"]
        mdata, mlabel = await data.merits_window(home, season, window)
        mrows = {}
        if mdata:
            mh, rows = lb.as_dicts(mdata)
            c_id = lb.find_col(mh, ID_COLUMN_MERITS)
            mrows = {str(r.get(c_id, "")).strip(): r for r in rows}
        out["merits_label"] = mlabel if mdata else None

        def mget(lid, col):
            r = mrows.get(lid)
            if not r:
                return 0
            c = lb.find_col(list(r.keys()), col)
            return lb.to_int(r.get(c, 0)) if c else 0

        seen = set()
        if "error" not in win:
            h, latest = lb.as_dicts(win["latest"])
            _, prev = lb.as_dicts(win["prev"])
            col = lambda *n: lb.find_col(h, *n)
            c_id = col("lord_id")
            prev_map = {r.get(c_id, ""): r for r in prev}
            cols = {"mana": col("mana")}  # deads + healed come from the export (Felix 12-21)
            for r in latest:
                lid = r.get(c_id, "")
                team = TEAM_ROSTER.get(lid)
                if not team or lid not in prev_map:
                    continue
                seen.add(lid)
                p = prev_map[lid]
                g = {k: max(0, lb.to_int(r.get(c, 0)) - lb.to_int(p.get(c, 0))) if c else 0
                     for k, c in cols.items()}
                entry = {"lord_id": lid, "name": r.get(col("name"), "?"),
                         "alliance": r.get(col("alliance_tag"), ""),
                         "power": lb.to_int(r.get(col("highest_power"), 0)), **g,
                         "merits": mget(lid, "Total Merits"), "traded": data.traded_merits(lambda c: mget(lid, c)),
                         "deads": mget(lid, "T4 Deaths") + mget(lid, "T5 Deaths"),
                         "healed": mget(lid, "T4 Healed") + mget(lid, "T5 Healed"),
                         "heal_mana": data.healing_mana(mget(lid, "T5 Healed"), mget(lid, "T4 Healed"))}
                s = stats[team]
                s["players"].append(entry)
                for k in ("power", "deads", "healed", "mana", "merits", "traded", "heal_mana"):
                    s[k] += entry[k]

        for t in TEAMS:
            s = stats[t]
            s["count"] = len(s["players"])
            s["roster"] = sum(1 for v in TEAM_ROSTER.values() if v == t)
            s["efficiency"] = (s["merits"] / s["power"] * 100) if s["power"] else 0
            s["top_merits"] = sorted(s["players"], key=lambda e: e["merits"], reverse=True)[:10]
            s["top_mana"] = sorted(s["players"], key=lambda e: e["mana"], reverse=True)[:10]
            s["players"].sort(key=lambda e: e["power"], reverse=True)
        out["teams"] = stats
        if "error" not in win:
            out["missing"] = sorted(lid for lid in TEAM_ROSTER if lid not in seen)
        return out
    return await data.cached(("teams", season, window), load)


# ---------------------------------------------------------------------------
# Zones: every alliance fights in every zone, with its own pairings and dates
# ---------------------------------------------------------------------------

SIDE_STATS = ["power", "deads", "healed", "mana", "merits", "traded", "heal_mana"]


async def server_stats(season, window, merits_window=None):
    """Totals per server for a window, players with 50M+ highest power (like !matchups).

    Mana is a scan gain; everything else comes from each server's export.
    Returns (per_server, scan_window, merits_label).
    """
    async def load():
        win = await data.scan_window(season, window)
        per_server = {}
        if "error" not in win:
            h, latest = lb.as_dicts(win["latest"])
            _, prev = lb.as_dicts(win["prev"])
            col = lambda *n: lb.find_col(h, *n)
            c_id, c_srv, c_hp = col("lord_id"), col("home_server"), col("highest_power")
            prev_map = {r.get(c_id, ""): r for r in prev}
            cols = {"mana": col("mana")}
            for r in latest:
                srv = _digits(r.get(c_srv, ""))
                hp = lb.to_int(r.get(c_hp, 0))
                base = prev_map.get(r.get(c_id, ""))
                if hp < MIN_POWER or base is None:
                    continue
                s = per_server.setdefault(srv, {k: 0 for k in SIDE_STATS} | {"players": 0})
                s["players"] += 1
                s["power"] += hp
                for k, c in cols.items():
                    if c:
                        s[k] += max(0, lb.to_int(r.get(c, 0)) - lb.to_int(base.get(c, 0)))

        merits_label = None
        for srv in data.season_servers(season):
            mdata, mlabel = await data.merits_window(srv, season, merits_window or window, strict=True)
            s = per_server.setdefault(srv, {k: 0 for k in SIDE_STATS} | {"players": 0})
            s["has_export"] = bool(mdata)
            if not mdata:
                continue
            merits_label = merits_label or mlabel
            mh, rows = lb.as_dicts(mdata)
            col = lambda *n: lb.find_col(mh, *n)
            c_hp = col("Historical Highest Power")
            # Deads (T4+T5 only), healing, power and players come from the export:
            # every server has one, and scans can be days late. Healed = healed with resources (no free
            # heals), as Felix chose. Only mana gathered is scan-only.
            x = {"deads": 0, "healed": 0, "power": 0, "players": 0}
            for r in rows:
                hp = lb.to_int(r.get(c_hp, 0))
                if hp < MIN_POWER:
                    continue
                get = lambda c: lb.to_int(r.get(col(c), 0))
                s["merits"] += get("Total Merits")
                s["traded"] += data.traded_merits(get)
                s["heal_mana"] += data.healing_mana(get("T5 Healed"), get("T4 Healed"))
                x["deads"] += get("T4 Deaths") + get("T5 Deaths")
                x["healed"] += get("T4 Healed") + get("T5 Healed")
                x["power"] += hp
                x["players"] += 1
            s.update(x)
        return per_server, win, merits_label
    return await data.cached(("server_stats", season, window, merits_window), load)


def _side(per_server, servers):
    total = {k: 0 for k in SIDE_STATS} | {"players": 0}
    for srv in servers:
        for k in total:
            total[k] += per_server.get(srv, {}).get(k, 0)
    return {"servers": [{"id": s, "tag": lb.SERVER_NAMES.get(s, s), **per_server.get(s, {})} for s in servers],
            "tags": [lb.SERVER_NAMES.get(s, s) for s in servers], **total}


def _zone_table(per_server, servers):
    """One row per alliance in the zone, best merits first; servers with no data are left out."""
    rows = [_side(per_server, [s]) for s in servers]
    rows = [r for r in rows if r["players"] or r["servers"][0].get("has_export")]
    return sorted(rows, key=lambda e: e["merits"], reverse=True)


async def zones_summary(season):
    """Every zone with its fights' side totals, for the Overview cards."""
    out = []
    for z in data.season_zones(season):
        per_server, win, _ = await server_stats(season, z["window"], z["merits_window"])
        fights = [{"a": _side(per_server, a), "b": _side(per_server, b)} for a, b in z["fights"]]
        everyone = _zone_table(per_server, z["servers"])
        # On the day one zone ends and the next begins, only the one with numbers goes on top
        live = bool(z["start"] and z["end"] and z["start"] <= date.today() <= z["end"]
                    and any(r["merits"] for r in everyone))
        front = [{"a": _side(per_server, a), "b": _side(per_server, b)} for a, b in zone_pairings(season, z)] if live else []
        out.append({**z, "fights_stats": fights, "front": front, "table": everyone, "error": win.get("error")})
    return out


async def zone_detail(season, zone):
    """One zone: its fights, every alliance in it, top players and day-by-day trends."""
    if zone.get("upcoming"):
        return await zone_preview(season, zone)
    per_server, win, merits_label = await server_stats(season, zone["window"], zone["merits_window"])
    out = {"error": win.get("error"), "label": win.get("label"), "merits_label": merits_label,
           "scan_missing": "error" in win,
           # Mana gathered is the only scan number left, and scans can be days late
           "mana_asof": date.fromisoformat(win["latest_title"]) if "error" not in win else None}
    if out["scan_missing"] and zone["start"] and not zone.get("upcoming"):
        newest = await db.get_latest_dates(season, n=1)
        if newest and newest[0] <= zone["start"]:
            # The zone's baseline scan is in, but nothing newer yet: say what's missing
            out["error"] = (f"No scan since {newest[0]:%d %b} yet, so mana gathered shows — "
                            f"until a newer scan is uploaded. Everything else comes "
                            f"from the exports and is up to date.")
    out["fights"] = [{"a": _side(per_server, a), "b": _side(per_server, b)} for a, b in zone["fights"]]
    out["table"] = _zone_table(per_server, zone["servers"])
    out["top_merits"] = await _top_merits(zone["servers"], season, zone["merits_window"], limit=10)
    out["top_heal"] = await _top_merits(zone["servers"], season, zone["merits_window"], limit=10,
                                        value=lambda get: data.healing_mana(get("T5 Healed"), get("T4 Healed")))
    out["trends"] = []
    for a, b in ([] if zone["event"] else zone["fights"]):   # one day: no day-by-day chart
        t = await zone_trends(season, a, b)
        def keep(rows, lag=0):
            # Only the zone's dates, counted from the zone's first day. Exports are
            # stored by their last day, so merits count from the export the day before.
            first = zone["start"] and zone["start"] - timedelta(days=lag)
            rows = [r for r in rows if (not first or r[0] >= first)
                    and (not zone["end"] or r[0] <= zone["end"])]
            if not rows or not first:
                return rows
            d0, a0, b0 = rows[0]
            rows = [(d, max(0, x - a0), max(0, y - b0)) for d, x, y in rows]
            return rows[1:] if lag and len(rows) > 1 else rows
        out["trends"].append({"merits": keep(t.get("merits", []), lag=1)})
    out["result"] = await zone_result(season, zone, per_server, out)
    return out


async def zone_preview(season, zone):
    """A zone that hasn't started: how both sides have done this season so far, and the last time they met."""
    per_server, win, _ = await server_stats(season, "season", "season")
    earlier = [z for z in data.season_zones(season) if z["start"] and not z["upcoming"]]
    fights = []
    for a, b in zone_pairings(season, zone):
        fight = {"a": _side(per_server, a), "b": _side(per_server, b), "last": None,
                 "top_a": await _top_merits(a, season, "season", limit=3),
                 "top_b": await _top_merits(b, season, "season", limit=3)}
        for z in reversed(earlier):
            if {frozenset(a), frozenset(b)} in [{frozenset(x), frozenset(y)} for x, y in z["fights"]]:
                then, _, _ = await server_stats(season, z["window"], z["merits_window"])
                fight["last"] = {"name": z["name"], "label": z["label"], "index": z["index"],
                                 "a": _side(then, a)["merits"], "b": _side(then, b)["merits"]}
                break
        fights.append(fight)
    return {"preview": True, "fights": fights, "table": [], "trends": [], "result": None,
            "scan_missing": "error" in win,
            "mana_asof": date.fromisoformat(win["latest_title"]) if "error" not in win else None}


# Categories a side can win in a zone result (deads, power and traded merits aren't "won").
RESULT_STATS = [("merits", "Merits"),
                ("healed", "Units healed (resources)"), ("mana", "Mana gathered"), ("heal_mana", "Mana used")]


async def zone_result(season, zone, per_server, detail):
    """
    The zone's result card: per fight, who leads on merits, by how much, how many categories each side won, and each side's top 3.
    A zone where everyone fights is shown camp vs camp when the season names camps.
    """
    if zone.get("upcoming") or not detail.get("table"):
        return None
    pairs = zone_pairings(season, zone)
    fights = []
    for a_servers, b_servers in pairs:
        a, b = _side(per_server, a_servers), _side(per_server, b_servers)
        # Merits only when both sides have exports, else the side without one "loses"
        key = "merits"
        hi, lo = max(a[key], b[key]), min(a[key], b[key])
        winner = None if a[key] == b[key] else ("a" if a[key] > b[key] else "b")
        won_a = sum(1 for k, _ in RESULT_STATS if a[k] > b[k])
        won_b = sum(1 for k, _ in RESULT_STATS if b[k] > a[k])
        fights.append({
            "a": a, "b": b, "key": key, "winner": winner,
            "margin": round(100 * (hi - lo) / lo) if lo else None,
            "won_a": won_a, "won_b": won_b,
            "top_a": await _top_merits(a_servers, season, zone["merits_window"], limit=3),
            "top_b": await _top_merits(b_servers, season, zone["merits_window"], limit=3),
        })
    finished = await _zone_finished(season, zone)
    return {"fights": fights, "finished": finished, "alliances": detail["table"][:3],
            "text": _result_text(season, zone, fights, detail["table"][:3], finished)}


async def _zone_finished(season, zone):
    """Over once the exports of its last day are in, or two days later if one never arrives."""
    end, today = zone.get("end"), date.today()
    if not end or today <= end:
        return False
    if today > end + timedelta(days=2):
        return True
    for srv in zone["servers"]:
        newest = await db.get_latest_dates(data.merits_dataset(srv, season), n=1)
        if newest and newest[0] < end:
            return False
    return True


def _result_text(season, zone, fights, podium, finished):
    """The card as plain text for Discord."""
    label = SEASON_CONFIG.get(season, {}).get("label", season.upper())
    dates = f" ({zone['label']})" if zone.get("start") else ""
    head = f"**{label} · {zone['name']} {'result' if finished else 'so far'}**{dates}"
    lines = [head]
    for f in fights:
        a, b = " + ".join(f["a"]["tags"]), " + ".join(f["b"]["tags"])
        what = "merits"
        va, vb = lb.fmt(int(f["a"][f["key"]])), lb.fmt(int(f["b"][f["key"]]))
        if f["winner"]:
            win = a if f["winner"] == "a" else b
            verb = "win" if finished else "lead"
            margin = f" (+{f['margin']}%)" if f["margin"] is not None else ""
            lines.append(f"⚔️ {a} vs {b}: **{win} {verb}** on {what}, {va} to {vb}{margin} · "
                         f"categories {f['won_a']}–{f['won_b']}")
        else:
            lines.append(f"⚔️ {a} vs {b}: even on {what}, {va} to {vb}")
        for side, top in ((a, f["top_a"]), (b, f["top_b"])):
            if top:
                lines.append(f"   {side} top: " + ", ".join(f"{e['name']} {lb.fmt(int(e['value']))}" for e in top))
    if podium and not fights:
        lines.append("Top alliances by merits: " + ", ".join(
            f"{i}. {r['tags'][0]} {lb.fmt(int(r['merits']))}" for i, r in enumerate(podium, 1)))
    return "\n".join(lines)


async def _top_merits(servers, season, window, limit=5, value="Total Merits"):
    """Top merits (or another export value) across a side's servers (50M+ highest power)."""
    table, _, _ = await data.merits_stack(list(servers), season, window, strict=True)
    if table is None:
        return []
    entries, _ = lb.rank_table(
        table, value, drop_zero=value != "Total Merits", id_col=ID_COLUMN_MERITS, name_col="Character Name",
        alliance_col="Tag", power_col="Historical Highest Power", server_col=None,
        min_power=MIN_POWER, limit=limit, extra_cols={"server": "Server", "total": "Total Merits"})
    return entries



def _filled_days(by_day, ours, theirs):
    """[(day, ours, theirs)] from {day: {server: season total}}. A server without an
    export that day, or with an incomplete one, keeps its last number: season totals
    only go up, so a drop is always a gap in the data."""
    last, out = {}, []
    for d in sorted(by_day):
        for server, total in by_day[d].items():
            last[server] = max(total, last.get(server, 0))
        out.append((d, sum(last.get(s, 0) for s in ours), sum(last.get(s, 0) for s in theirs)))
    return out


# An export cell as a number, inside the database
NUM_SQL = "COALESCE(NULLIF(regexp_replace({}, '[^0-9]', '', 'g'), '')::numeric, 0)"


async def zone_trends(season, ours, theirs):
    """Day-by-day totals for both sides of a zone (players with 50M+ highest power).

    merits: season-to-date merits from each server's export, on the days exports exist.
    """
    async def load():
        sides = {"ours": [str(s) for s in ours], "theirs": [str(s) for s in theirs]}
        every = sides["ours"] + sides["theirs"]
        # Summed in the database: pulling every player row of every day over the
        # network made this the slowest part of the site.
        async with db.pool().acquire() as conn:
            merit_rows = await conn.fetch(
                f"""
                SELECT season, scan_date, sum(COALESCE(merits, 0)) AS m
                FROM scans WHERE season = ANY($1::text[])
                  AND {NUM_SQL.format("data->>'Historical Highest Power'")} >= $2
                GROUP BY season, scan_date
                """, [merits_dataset(s, season) for s in every], MIN_POWER)
        by_day = {}
        for r in merit_rows:
            by_day.setdefault(r["scan_date"], {})[r["season"].split("_s")[-1]] = int(r["m"] or 0)
        return {"merits": _filled_days(by_day, sides["ours"], sides["theirs"])}
    return await data.cached(("zone_trends", season, tuple(ours), tuple(theirs)), load)


def _day_gains(by_day, server, start):
    """[(day, gained)] for one server from {day: {server: season total}}. An incomplete export
    counts as no gain, the next full one catches up. The first export only counts when it is
    the season's first day, else it holds many days at once."""
    out, last = [], None
    for d in sorted(by_day):
        total = by_day[d].get(server)
        if total is None:
            continue
        if last is None:
            if d == start:
                out.append((d, total))
            last = total
            continue
        out.append((d, max(0, total - last)))
        last = max(last, total)
    return out


async def trading(season, server):
    """Traded merits (total minus enemy) of one server or "all": per day, the top traders,
    and every alliance side by side. Players with 50M+ highest power."""
    async def load():
        servers = data.season_servers(season)
        num = lambda c: NUM_SQL.format(f"data->>'{c}'")
        async with db.pool().acquire() as conn:
            found = await conn.fetch(
                f"""
                SELECT season, scan_date, sum(greatest({num("Total Merits")} - {num("Enemy Merits")}, 0)) AS m
                FROM scans WHERE season = ANY($1::text[]) AND {num("Historical Highest Power")} >= $2
                  AND NOT lord_id = ANY($3::text[])
                GROUP BY season, scan_date
                """, [merits_dataset(s, season) for s in servers], MIN_POWER, [str(x) for x in await data.exclusions()])
        by_day = {}
        for r in found:
            by_day.setdefault(r["scan_date"], {})[r["season"].split("_s")[-1]] = int(r["m"] or 0)
        per_server, _, label = await server_stats(season, "season", "season")
        start = data.season_cfg(season)["start"]
        days, rows = {}, []
        for s in servers:
            gains = _day_gains(by_day, s, start)
            side = _side(per_server, [s])
            if not side["merits"]:
                continue
            rows.append({"id": s, "merits": side["merits"], "traded": side["traded"],
                         "best": max(gains, key=lambda g: g[1], default=None)})
            if server in ("all", s):
                for d, gained in gains:
                    days[d] = days.get(d, 0) + gained
        rows.sort(key=lambda r: r["traded"], reverse=True)
        picked = [r for r in rows if server in ("all", r["id"])]
        traders = await _top_merits([r["id"] for r in picked], season, "season", limit=100_000,
                                    value=data.traded_merits) if picked else []
        traded = sum(r["traded"] for r in picked)
        days = sorted(days.items())
        return {"label": label, "rows": rows, "days": days, "traders": traders[:10], "traded": traded,
                "merits": sum(r["merits"] for r in picked), "best": max(days, key=lambda g: g[1], default=None),
                "top10": sum(e["value"] for e in traders[:10]) / traded * 100 if traded else 0, "count": len(traders)}
    return await data.cached(("trading", season, server), load)


TEAM_RANK_STATS = [("merits", "Merits"), ("traded", "Traded merits"),
                   ("deads", "T4/T5 deads"), ("healed", "Units healed (resources)"), ("mana", "Mana gathered"),
                   ("heal_mana", "Mana used on healing")]


async def team_ranks(season, lord_id):
    """The player's rank on each stat within their own team (Sun or Moon), season to date."""
    team = team_of(lord_id)
    if not team:
        return None
    info = await teams(season, "season")
    players = info["teams"].get(team, {}).get("players", [])
    me = next((p for p in players if p["lord_id"] == str(lord_id)), None)
    if me is None:
        return {"team": team, "rows": [], "of": len(players)}
    rows = []
    for key, label in TEAM_RANK_STATS:
        ordered = sorted(players, key=lambda p: p[key], reverse=True)
        rank = next(i for i, p in enumerate(ordered, 1) if p["lord_id"] == me["lord_id"])
        rows.append({"key": key, "label": label, "value": me[key], "rank": rank})
    return {"team": team, "rows": rows, "of": len(players)}


async def player_seasons(lord_id):
    """Season keys where a lord ID appears in a scan or a merits export, newest first."""
    async with db.pool().acquire() as conn:
        rows = await conn.fetch("SELECT DISTINCT season FROM scans WHERE lord_id = $1", str(lord_id))
    found = set()
    for r in rows:
        key = r["season"].split("_s")[0]
        if key in data.SEASON_CONFIG:
            found.add(key)
    return found


# ---------------------------------------------------------------------------
# Officer checks
# ---------------------------------------------------------------------------

STATUS_LABELS = {
    "yes": "Attending", "no": "Not attending", "maybe": "Maybe",
    "stay": "Staying", "leave": "Leaving or quitting", "unsure": "Don't know yet",
    "pending": "No response yet", "dm_failed": "DMs closed",
}


async def activity_checks():
    async with db.pool().acquire() as conn:
        try:
            events = await conn.fetch(
                "SELECT e.*, "
                " (SELECT count(*) FROM activity_targets t WHERE t.event_id = e.event_id) AS sent,"
                " (SELECT count(*) FROM activity_targets t WHERE t.event_id = e.event_id"
                "   AND t.status NOT IN ('pending','dm_failed')) AS answered "
                "FROM activity_events e ORDER BY e.event_id DESC LIMIT 50")
        except Exception:
            return None
    return [dict(e) for e in events]


async def activity_check(event_id):
    async with db.pool().acquire() as conn:
        event = await conn.fetchrow("SELECT * FROM activity_events WHERE event_id = $1", event_id)
        if not event:
            return None
        targets = await conn.fetch(
            "SELECT * FROM activity_targets WHERE event_id = $1 ORDER BY user_name", event_id)
    groups = {}
    for t in targets:
        groups.setdefault(t["status"] or "pending", []).append(dict(t))
    order = (["stay", "leave", "unsure"] if event["kind"] == "season" else ["yes", "no", "maybe"]) \
        + ["pending", "dm_failed"]
    return {"event": dict(event), "groups": [(s, STATUS_LABELS.get(s, s), groups.get(s, []))
                                             for s in order if s in groups or s in order[:3]]}


async def never_responds(min_sent=3):
    """Like !neverresponds: people who got several checks and never answered one."""
    async with db.pool().acquire() as conn:
        try:
            rows = await conn.fetch(
                """SELECT t.user_id, max(t.user_name) AS user_name, count(*) AS sent,
                          sum(CASE WHEN t.status NOT IN ('pending','dm_failed') THEN 1 ELSE 0 END) AS answered,
                          sum(CASE WHEN t.status = 'dm_failed' THEN 1 ELSE 0 END) AS dm_failed,
                          max(t.responded_at) AS last_response
                   FROM activity_targets t GROUP BY t.user_id
                   HAVING count(*) >= $1 AND sum(CASE WHEN t.status NOT IN ('pending','dm_failed')
                                                  THEN 1 ELSE 0 END) = 0
                   ORDER BY count(*) DESC, max(t.user_name)""", min_sent)
        except Exception:
            return []
    return [dict(r) for r in rows]


async def behind(season):
    """Who is behind this season in NVR (50M+): dead requirement if set, else lowest deads and merits."""
    async def load():
        home = data.season_cfg(season)["home"]
        out = {"requirement": bool(DEAD_REQUIREMENTS), "deads": [], "merits": [], "error": None}
        # T4/T5 deads from the export, like the Deads leaderboard (Felix 12-21)
        res = await boards.run(boards.get("deads"), season, "season", home, top=False, min_power=MIN_POWER)
        if "error" in res:
            out["error"] = res["error"]
        else:
            entries = res["entries"]
            if DEAD_REQUIREMENTS:
                for e in entries:
                    req = dead_requirement(e["power"])
                    e["required"] = req
                    e["pct"] = (e["value"] / req * 100) if req else 0
                out["deads"] = sorted([e for e in entries if e["pct"] < 100], key=lambda e: e["pct"])
            else:
                out["deads"] = entries[:25]
        b = boards.get("merits")
        res = await boards.run(b, season, "season", home, top=False, min_power=MIN_POWER)
        out["merits"] = res.get("entries", [])[:25]
        out["merits_error"] = res.get("error")
        return out
    return await data.cached(("behind", season), load)


# ---------------------------------------------------------------------------
# Admin
# ---------------------------------------------------------------------------

async def login_log(limit=300):
    async with db.pool().acquire() as conn:
        rows = await conn.fetch("SELECT * FROM web_login_log ORDER BY at DESC LIMIT $1", limit)
        sessions = await conn.fetch(
            "SELECT user_id, username, level, created_at, checked_at, expires_at FROM web_sessions "
            "WHERE expires_at > now() ORDER BY checked_at DESC")
        summary = await conn.fetch(
            "SELECT user_id, max(username) AS username, count(*) AS logins, max(at) AS last "
            "FROM web_login_log WHERE result = 'allowed' GROUP BY user_id ORDER BY max(at) DESC")
    return [dict(r) for r in rows], [dict(s) for s in sessions], [dict(s) for s in summary]

