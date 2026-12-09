"""
season_config.py: everything that changes between seasons, in one place.

Shared by the bot (main.py) and the NVR Stats website (web/), so both always
use the same seasons, servers, teams and mana rates. Next season: add a block
to SEASON_CONFIG, change DEFAULT_SEASON, update TEAM_ROSTER if needed.

Only plain data and small pure functions here: no Discord, no database.
"""

from datetime import date

# Season sheet
SEASON_SHEETS = {
    "sos3": "NxW - SoS3",
    "sos4": "NxW - SoS4",
    "farms": "NVR Farms",
    "sos7": "EvG - SoS7",
    "sos2": "NVR - SoS2",
    "statue": "NVR - SoS2 Statue",
    # No Google Sheet — this season lives only in the database (!ingest sos8)
    "sos8": None,
    # SoS3, Dec 2026. "sos3" is already the old NxW sheet, hence "sos3b".
    "sos3b": None,
}


DEFAULT_SEASON = "sos3b"

# =============================================================================
# SEASON CONFIG
# =============================================================================
# Everything that changes between seasons lives here. Next season you add one
# entry and change DEFAULT_SEASON. You do not touch any command code.
# =============================================================================

# Every server you've ever encountered. Add new opponents here as you meet them.
# lb.py has its own copy for defaults; this merges into it.
ALL_SERVERS = {
    # SoS3 (Dec 2026). Summoners (us): 375, 345, 320, 719. Hunters: 60, 620, 269, 283.
    # 60 is 100 or less, so in commands it's typed as DICE or s60.
    "375": "NVR",
    "345": "45VV",
    "320": "EVG",
    "719": "DL19",
    "60":  "DICE",
    "620": "PGD",
    "269": "TWSK",
    "283": "RFF",
    # SoS8
    "509": "-I-",
    "221": "21SW",
    "249": "WB",
    "357": "YSS",
    "701": "HOT",
    # earlier seasons — kept so old data still shows names
    "756": "SAB",
    "341": "NW:E",
    "5":   "OMG",
}

SERVER_COLORS = {
    # SoS3 — our side: blues and greens
    "375": 0x3498DB,
    "345": 0x1ABC9C,
    "320": 0x2ECC71,
    "719": 0x27AE60,
    # SoS3 — their side: reds and oranges
    "60":  0xE74C3C,
    "620": 0xC0392B,
    "269": 0xE67E22,
    "283": 0xD35400,
    # earlier seasons
    "509": 0x16A085,
    "221": 0x58D68D,
    "249": 0x229954,
    "357": 0xEC7063,
    "701": 0xA93226,
    "756": 0xE67E22,
    "341": 0x9B59B6,
    "5":   0xF1C40F,
}

SEASON_CONFIG = {
    "sos2": {
        "label":   "SoS2",
        "start":   date(2026, 8, 28),
        "home":    "375",
        # War pairings. Each side is a list, so alliances of multiple servers work.
        "matchups": [
            (["375"], ["357"]),
            (["756"], ["341"]),
            (["5"],   ["320"]),
        ],
        # Website zone pages (Felix 2026-12-09).
        "zones": [
            {"name": "Zone 2", "start": None, "end": None, "fights": [
                (["5"],   ["357"]),     # OMG vs YSS
                (["375"], ["320"]),     # NVR vs EVG
                (["756"], ["341"]),     # SAB vs NW:E
            ]},
            {"name": "Zone 3", "start": None, "end": None, "fights": [
                (["375"], ["357"]),     # NVR vs YSS (the others had no Zone 3 fight)
            ]},
            {"name": "Final zone", "start": None, "end": None, "fights": []},
        ],
    },

    "sos8": {
        "label": "SoS8",
        "start": date(2026, 10, 16),
        "end":   date(2026, 11, 23),
        "home":  "375",
        "matchups": [
            (["375", "509"], ["357"]),          # NVR + -I-  vs  YSS
            (["221", "249"], ["283", "701"]),   # 21SW + WB  vs  RFF + HOT
        ],
        # Zone dates = the Pass unlock days (Felix's schedule). Zone 3 was a free zone
        # with no fights, so it isn't listed.
        "zones": [
            {"name": "Zone 2", "start": date(2026, 10, 22), "end": date(2026, 10, 29), "fights": [
                (["375", "509"], ["357"]),          # NVR + -I-  vs  YSS
                (["221", "249"], ["283", "701"]),   # 21SW + WB  vs  RFF + HOT
            ]},
            {"name": "Zone 4", "start": date(2026, 11, 5), "end": date(2026, 11, 12), "fights": [
                (["375", "509"], ["283", "701"]),   # NVR + -I-  vs  RFF + HOT
                (["221", "249"], ["357"]),          # 21SW + WB  vs  YSS
            ]},
            {"name": "Final zone", "start": date(2026, 11, 12), "end": date(2026, 11, 23), "fights": []},
        ],
    },

    "sos3b": {
        "label": "SoS3",
        "start": date(2026, 12, 11),
        "end":   date(2027, 1, 18),
        "home":  "375",
        # Our fronts (NVR + 45VV), then the whole camp for the Final Zone.
        "matchups": [
            (["375", "345"], ["60", "620"]),                        # Zone 2: NVR + 45VV  vs  DICE + PGD
            (["375", "345"], ["269", "283"]),                       # Zone 3: NVR + 45VV  vs  TWSK + RFF
            (["375", "345", "320", "719"], ["60", "620", "269", "283"]),  # Final Zone: Summoners vs Hunters
        ],
        # Website zone pages (Felix 2026-12-09): every alliance fights in every zone,
        # each zone has its own pairings and time frame. A zone without fights
        # (the Final Zone) is everyone in the season. start/end = the zone's dates;
        # None means "not set yet" and the page uses the whole season.
        # The two camps, for the Final Zone in !matchups (everyone fights there).
        "camps": (["375", "345", "320", "719"], ["60", "620", "269", "283"]),  # Summoners vs Hunters
        "zones": [
            {"name": "Zone 2", "start": date(2026, 12, 18), "end": date(2026, 12, 24), "fights": [
                (["375", "345"], ["60", "620"]),    # NVR + 45VV  vs  DICE + PGD
                (["269", "283"], ["320", "719"]),   # TWSK + RFF  vs  EVG + DL19
            ]},
            {"name": "Zone 3", "start": date(2026, 12, 24), "end": date(2027, 1, 1), "fights": [
                (["375", "345"], ["269", "283"]),   # NVR + 45VV  vs  TWSK + RFF
                (["320", "719"], ["60", "620"]),    # EVG + DL19  vs  DICE + PGD
            ]},
            {"name": "Final zone", "start": date(2027, 1, 1), "end": date(2027, 1, 18), "fights": []},
        ],
        # One-day fights shown on the website next to the zones (the bot ignores
        # them). "day" is the UTC date of the fight; its numbers are that day's gains.
        "events": [
            {"name": "Statue fight", "day": date(2026, 12, 16), "fights": [
                (["375", "345"], ["269", "283"]),   # NVR + 45VV  vs  TWSK + RFF
                (["320", "719"], ["60", "620"]),    # EVG + DL19  vs  DICE + PGD
            ]},
        ],
    },

    # ---- Next season: copy the block above, change the values ----------------
}

# Season dead requirement, by highest power. Empty = no requirement this
# season: !deadcheck and the % lines are switched off. SoS2 used:
#     (200_000_000, 5_600_000), (150_000_000, 3_100_000), (0, 1_600_000)
DEAD_REQUIREMENTS = []


# Sun / Moon teams for !groupstats, !groupleaderboard. SoS3 roster, built
# 8 Dec 2026 from NVR! members >=50M power in that day's scan, plus The Captain
# (NVR3): everyone already on a team kept it, 34 leavers removed, 26 new members
# split so both teams have 76 players and even power, top-20 power and merits.
TEAM_ROSTER = {
    # --- Sun (76) ---
    "4446697": "Sun", "1268188": "Sun", "11403527": "Sun", "3668102": "Sun",
    "1652362": "Sun", "11288601": "Sun", "11537218": "Sun", "4562030": "Sun",
    "18243189": "Sun", "10674190": "Sun", "1185328": "Sun", "14920281": "Sun",
    "8617664": "Sun", "6248716": "Sun", "5471825": "Sun", "3452794": "Sun",
    "1301820": "Sun", "15727504": "Sun", "1799282": "Sun", "3830433": "Sun",
    "3521913": "Sun", "3383792": "Sun", "12907861": "Sun", "14893533": "Sun",
    "11371644": "Sun", "14625955": "Sun", "2424373": "Sun", "11142165": "Sun",
    "2217685": "Sun", "10857378": "Sun", "2751627": "Sun", "8448916": "Sun",
    "5081381": "Sun", "11312335": "Sun", "1442822": "Sun", "12861502": "Sun",
    "1191528": "Sun", "8365897": "Sun", "8872102": "Sun", "12913373": "Sun",
    "4358226": "Sun", "3665158": "Sun", "6554196": "Sun", "8879511": "Sun",
    "3005418": "Sun", "5798781": "Sun", "12867862": "Sun", "1475373": "Sun",
    "8344083": "Sun", "7871135": "Sun", "15719441": "Sun", "12909862": "Sun",
    "12391559": "Sun", "3704863": "Sun", "10026132": "Sun", "12049853": "Sun",
    "14892554": "Sun", "15406991": "Sun", "11648388": "Sun", "12049278": "Sun",
    "12426797": "Sun", "15996144": "Sun", "11042149": "Sun", "3446240": "Sun",
    "10403218": "Sun", "20898300": "Sun", "11851349": "Sun", "12451416": "Sun",
    "11306195": "Sun", "11434627": "Sun", "11939697": "Sun", "3453241": "Sun",
    "14249731": "Sun", "16457327": "Sun", "18032877": "Sun", "12411922": "Sun",
    # --- Moon (76) ---
    "1209648": "Moon", "6853139": "Moon", "2554608": "Moon", "8981467": "Moon",
    "14685384": "Moon", "3021274": "Moon", "2122130": "Moon", "2360876": "Moon",
    "2771301": "Moon", "10794959": "Moon", "2069785": "Moon", "4019235": "Moon",
    "15384392": "Moon", "4849796": "Moon", "2176073": "Moon", "5752614": "Moon",
    "5605513": "Moon", "3730372": "Moon", "1890674": "Moon", "767323": "Moon",
    "4862278": "Moon", "1178290": "Moon", "17409364": "Moon", "1177445": "Moon",
    "3041269": "Moon", "1355903": "Moon", "6409636": "Moon", "14239577": "Moon",
    "12121490": "Moon", "2411806": "Moon", "3600529": "Moon", "11659353": "Moon",
    "1421566": "Moon", "1379913": "Moon", "16007668": "Moon", "3569766": "Moon",
    "93496": "Moon", "3884083": "Moon", "11372964": "Moon", "6126502": "Moon",
    "1480794": "Moon", "11487055": "Moon", "1358230": "Moon", "3409065": "Moon",
    "15168167": "Moon", "10878570": "Moon", "9076185": "Moon", "12239902": "Moon",
    "11018782": "Moon", "11095809": "Moon", "7979635": "Moon", "9394143": "Moon",
    "3937721": "Moon", "20773329": "Moon", "10758342": "Moon", "1248841": "Moon",
    "15203473": "Moon", "11498431": "Moon", "7514081": "Moon", "2102190": "Moon",
    "8654500": "Moon", "2899559": "Moon", "11516385": "Moon", "2355170": "Moon",
    "12993192": "Moon", "11529501": "Moon", "15985931": "Moon", "124604": "Moon",
    "12581309": "Moon", "12672252": "Moon", "1191427": "Moon", "7298996": "Moon",
    "11597010": "Moon", "3550420": "Moon", "11491223": "Moon", "5751068": "Moon",
}


# Mana cost of healing, at max healing-cost reduction.
# 1M T5 troops ~ 66M mana, 1M T4 troops ~ 16M mana
MANA_PER_T5 = 60.0     # mana per single T5 unit healed
MANA_PER_T4 = 15.0     # mana per single T4 unit healed

MANA_DOLLARS_PER_250M = 100   # same rate as !mana: $100 per 250M mana

# Merits exports (the in-game export tool's .xlsx files)
ID_COLUMN_MERITS = "Character ID"

# Exports uploaded before datasets were season-scoped are stored as plain
# s375 / s357 / s5. They belong to this season.
LEGACY_MERITS_SEASON = "sos2"


def zone_key(name):
    """'Zone 2' -> 'z2', 'Final zone' -> 'final': what players type in !matchups."""
    n = str(name).lower().replace(" ", "")
    if n.startswith("final"):
        return "final"
    return "z" + n.replace("zone", "")


def find_zone(season, token):
    """The zone a typed token names (z2, zone2, final, fz), or None."""
    t = str(token).lower().replace(" ", "")
    if t in ("fz", "finalzone"):
        t = "final"
    if t.startswith("zone"):
        t = "z" + t[4:]
    for zone in SEASON_CONFIG.get(season, {}).get("zones", []):
        if zone_key(zone["name"]) == t:
            return zone
    return None


def current_zone(season, day=None):
    """
    The zone running on `day` (today by default): the last zone that has started,
    or the first zone if none has started yet. None if the season has no zones.
    """
    zones = SEASON_CONFIG.get(season, {}).get("zones", [])
    if not zones:
        return None
    day = day or date.today()
    started = [z for z in zones if z.get("start") and z["start"] <= day]
    return started[-1] if started else zones[0]


def zone_pairings(season, zone):
    """
    The pairings to compare for a zone: its fights, or for a zone where everyone
    fights (no fights listed) the two camps, if the season names them.
    """
    if zone is None:
        return list(SEASON_CONFIG.get(season, {}).get("matchups", []))
    if zone.get("fights"):
        return [(list(a), list(b)) for a, b in zone["fights"]]
    camps = SEASON_CONFIG.get(season, {}).get("camps")
    return [(list(camps[0]), list(camps[1]))] if camps else []


def merits_dataset(server, season=None):
    """
    Dataset key for a server's merits export in a given season.

        sos2 (legacy) -> s375
        sos8          -> sos8_s375

    Keeping seasons separate stops a window from subtracting one season's
    export from another's.
    """
    season = (season or DEFAULT_SEASON).lower()
    if season == LEGACY_MERITS_SEASON:
        return f"s{server}"
    return f"{season}_s{server}"
