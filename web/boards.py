"""
web/boards.py: every leaderboard the bot has, as data for the website.

A board with a command matches that bot command: same source, same value,
same minimum power. Scan boards rank gains between two daily scans; merits boards read
the in-game merits exports.
"""

import lb
from season_config import ID_COLUMN_MERITS
from web import data


def _efficiency(get):
    power = get("Historical Highest Power")
    return round(get("Total Merits") / (power / 1_000_000)) if power else 0


def _heal_mana(get):
    return data.healing_mana(get("T5 Healed"), get("T4 Healed"))


# Dividing by almost no mana gives absurd numbers (up to 43,725,646% on last season's exports)
MIN_MANA_USED = 10_000_000


def _merits_per_mana(get):
    mana = _heal_mana(get)
    return 100 * get("Total Merits") / mana if mana >= MIN_MANA_USED else None


BOARDS = [
    # Merits
    dict(key="merits", group="Merits", title="Merits", command="!topmerits",
         source="merits", value="Total Merits", min_power=25_000_000),
    dict(key="enemy", group="Merits", title="Enemy merits", command="!topreal",
         source="merits", value="Enemy Merits"),
    dict(key="traded", group="Merits", title="Traded merits", command="!toptraders",
         source="merits", value=data.traded_merits, drop_zero=True, single_server=True,
         extras={"total": "Total Merits"},
         note="Total merits minus enemy merits."),
    dict(key="efficiency", group="Merits", title="Merits per 1M power", command="!topefficiency",
         source="merits", value=_efficiency),
    # Troop merits
    dict(key="infantry", group="Troop merits", title="Infantry merits", command="!topinf",
         source="merits", value="Infantry Only"),
    dict(key="cavalry", group="Troop merits", title="Cavalry merits", command="!topcav",
         source="merits", value="Cavalry Only"),
    dict(key="archer", group="Troop merits", title="Archer merits", command="!toparcher",
         source="merits", value="Marksman Only"),
    dict(key="magic", group="Troop merits", title="Magic merits", command="!topmage",
         source="merits", value="Magic Only"),
    # Mana
    dict(key="mana", group="Mana", title="Mana gathered", command="!topmana",
         source="scan", value="mana", min_power=25_000_000),
    dict(key="manaused", group="Mana", title="Mana used (healing)", command="!toprssheal",
         source="merits", value=_heal_mana, unit="mana",
         extras={"t5": "T5 Healed", "t4": "T4 Healed"},
         note="T5 healed x 60 + T4 healed x 15."),
    dict(key="manaratio", group="Mana", title="Merits to mana used", unit="%",
         source="merits", value=_merits_per_mana,
         extras={"merits": "Total Merits", "mana": _heal_mana},
         note="Merits divided by mana used on healing: a high % means many merits for little mana. "
              "Players who used less than 10M mana aren't ranked."),
    # Combat (Felix 12-21: no kills or scan heals; deads from the export, T4/T5 only)
    dict(key="deads", group="Combat", title="T4/T5 deads", command="!topdeads",
         source="merits", value=data.t45_deads, min_power=25_000_000,
         extras={"t5": "T5 Deaths", "t4": "T4 Deaths"},
         note="Only tracks T4 and T5 deaths, from the daily export."),
    # Building
    dict(key="build", group="Building", title="Build time", command="!topbuild",
         source="merits", value="Build Time"),
    dict(key="destroy", group="Building", title="Destruction", command="!topdest",
         source="merits", value="Destruction Time"),
]

BY_KEY = {b["key"]: b for b in BOARDS}
DEFAULT_MIN_POWER = 50_000_000


def groups():
    out = {}
    for b in BOARDS:
        out.setdefault(b["group"], []).append(b)
    return out


def get(key):
    return BY_KEY.get(key) or BY_KEY["merits"]


async def run(board, season, window, server, top=True, min_power=None):
    """
    Rank a board. Returns dict(entries, total, label, dates) or dict(error).
    entries holds every eligible player (the page shows the first N).
    The finished ranking is cached, so switching back and forth between boards
    does not rank the same table again.
    """
    min_power = board.get("min_power", DEFAULT_MIN_POWER) if min_power is None else min_power
    home = data.season_cfg(season)["home"]
    if board.get("single_server") and server == "all":
        server = home
    return await data.cached(("board", board["key"], season, window, server, top, min_power),
                             lambda: _rank(board, season, window, server, top, min_power))


async def _rank(board, season, window, server, top, min_power):

    if board["source"] == "scan":
        win = await data.scan_window(season, window)
        if "error" in win:
            return {"error": win["error"]}
        gains = lb.materialize_gains(win["latest"], win["prev"], id_col="lord_id")
        extras = dict(board.get("extras", {}), server="home_server")
        try:
            entries, total = lb.rank_table(
                gains, board["value"], server=None if server == "all" else server,
                min_power=min_power, top=top, limit=100_000, extra_cols=extras,
                drop_zero=board.get("drop_zero", False))
        except ValueError as e:
            return {"error": str(e)}
        return {"entries": entries, "total": total, "label": win["label"],
                "dates": f"Scans {win['prev_title']} to {win['latest_title']}"}

    servers = data.season_servers(season) if server == "all" else [server]
    table, used, label = await data.merits_stack(servers, season, window)
    if table is None:
        return {"error": label}
    extras = dict(board.get("extras", {}), server="Server")
    try:
        entries, total = lb.rank_table(
            table, board["value"], id_col=ID_COLUMN_MERITS, name_col="Character Name",
            alliance_col="Tag", power_col="Historical Highest Power", server_col=None,
            min_power=min_power, top=top, limit=100_000, extra_cols=extras,
            drop_zero=board.get("drop_zero", False))
    except ValueError as e:
        return {"error": str(e)}
    return {"entries": entries, "total": total, "label": label,
            "dates": "Merits exports: " + ", ".join(lb.server_label(s) for s in used)}
