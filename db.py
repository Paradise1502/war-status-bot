"""
db.py — Postgres storage for daily scans.

Design note:
    Each row is stored as JSONB keyed by the CSV's own header names, alongside
    the header list for that scan (in scan_meta). This lets get_scan() rebuild
    the exact list-of-lists shape gspread returns ([headers, row, row, ...]),
    so existing commands that do headers.index("lord_id") keep working with no
    changes. A few hot fields (power/merits/units_dead) are also pulled out into
    real columns so you can query them directly without digging into the JSON.
"""

import csv
import io
import json
import os
import re
from collections import OrderedDict
from datetime import date, timedelta

import openpyxl

import asyncpg

import lb

DATABASE_URL = os.getenv("DATABASE_URL")

_pool = None

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS scan_meta (
    season      TEXT        NOT NULL,
    scan_date   DATE        NOT NULL,
    headers     JSONB       NOT NULL,
    row_count   INTEGER     NOT NULL DEFAULT 0,
    source_file TEXT,
    ingested_by TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (season, scan_date)
);

CREATE TABLE IF NOT EXISTS scans (
    season      TEXT   NOT NULL,
    scan_date   DATE   NOT NULL,
    lord_id     TEXT   NOT NULL,
    row_idx     INTEGER NOT NULL,
    name        TEXT,
    alliance    TEXT,
    home_server TEXT,
    power       BIGINT,
    merits      BIGINT,
    units_dead  BIGINT,
    data        JSONB  NOT NULL,
    PRIMARY KEY (season, scan_date, lord_id)
);

CREATE INDEX IF NOT EXISTS scans_season_date_idx
    ON scans (season, scan_date);
CREATE INDEX IF NOT EXISTS scans_lord_history_idx
    ON scans (season, lord_id, scan_date DESC);
CREATE INDEX IF NOT EXISTS scans_server_idx
    ON scans (season, scan_date, home_server);
"""


async def _init_connection(conn):
    """
    JSONB codec in binary format. Binary is required because ingest uses
    COPY (copy_records_to_table), which cannot use text-format encoders.
    The leading \x01 byte is Postgres's jsonb format version marker.
    """
    await conn.set_type_codec(
        "jsonb",
        encoder=lambda value: b"\x01" + json.dumps(value).encode("utf-8"),
        decoder=lambda value: json.loads(value[1:].decode("utf-8")),
        schema="pg_catalog",
        format="binary",
    )


async def init_db():
    """Create the pool and ensure tables exist. Call once on bot startup."""
    global _pool
    if _pool is not None:
        return _pool

    if not DATABASE_URL:
        raise RuntimeError(
            "DATABASE_URL is not set. In Railway, add a PostgreSQL service and "
            "reference its DATABASE_URL variable from the bot service."
        )

    _pool = await asyncpg.create_pool(
        DATABASE_URL,
        min_size=1,
        max_size=5,
        init=_init_connection,
        command_timeout=60,
    )

    async with _pool.acquire() as conn:
        await conn.execute(SCHEMA)

    return _pool


async def init_pool_only(url=None, max_size=5, server_settings=None):
    """
    Create the pool without creating tables. For the NVR Stats website, which
    connects with a read-only login that may not create anything.
    """
    global _pool
    if _pool is not None:
        return _pool
    url = url or DATABASE_URL
    if not url:
        raise RuntimeError("No database URL is set.")
    _pool = await asyncpg.create_pool(
        url, min_size=1, max_size=max_size,
        init=_init_connection, command_timeout=60,
        server_settings=server_settings,
    )
    return _pool


def pool():
    if _pool is None:
        raise RuntimeError("init_db() has not been called yet.")
    return _pool


async def close_db():
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


# ---------------------------------------------------------------------------
# Parsing helpers
# ---------------------------------------------------------------------------

def to_int(val):
    """Tolerant int parser. Handles '1,234', '1 234', '-', '', None."""
    if val is None:
        return 0
    s = str(val).replace("\u00A0", "").replace(",", "").replace(" ", "").strip()
    if s in ("", "-"):
        return 0
    try:
        return int(s)
    except ValueError:
        # Fall back to digits only (handles '21.734.811' style EU formatting)
        digits = "".join(ch for ch in s if ch.isdigit() or ch == "-")
        try:
            return int(digits) if digits not in ("", "-") else 0
        except ValueError:
            return 0


def parse_scan_csv(raw: bytes):
    """
    Parse raw CSV bytes into (headers, rows) where rows is a list of lists.

    Handles UTF-8 BOM, latin-1 fallback, and comma/semicolon/tab delimiters.
    Values are kept as strings — exactly like gspread's get_all_values() —
    so downstream parsing behaviour is identical.
    """
    for encoding in ("utf-8-sig", "utf-8", "latin-1"):
        try:
            text = raw.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    else:
        raise ValueError("Could not decode the file as text — is it really a CSV?")

    sample = text[:8192]
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters=",;\t")
    except csv.Error:
        dialect = csv.excel  # default to comma

    reader = csv.reader(io.StringIO(text), dialect)
    rows = [r for r in reader if any(str(c).strip() for c in r)]

    if not rows:
        raise ValueError("The CSV appears to be empty.")

    headers = [str(h).strip() for h in rows[0]]
    if not any(headers):
        raise ValueError("The first row of the CSV has no usable column headers.")

    return headers, rows[1:]


def find_header(headers, *candidates, contains=None):
    """
    Locate a column index by exact name (case-insensitive), then by substring.
    Returns None if nothing matches — callers decide whether that's fatal.
    """
    lowered = [h.strip().lower() for h in headers]
    for cand in candidates:
        c = cand.strip().lower()
        if c in lowered:
            return lowered.index(c)
    needle = (contains or candidates[0]).strip().lower()
    for i, h in enumerate(lowered):
        if needle in h:
            return i
    return None


def date_from_filename(filename: str):
    """Pull a YYYY-MM-DD (or YYYY_MM_DD / YYYYMMDD) date out of a filename."""
    if not filename:
        return None
    m = re.search(r"(20\d{2})[-_]?(\d{2})[-_]?(\d{2})", filename)
    if not m:
        return None
    try:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Ingest
# ---------------------------------------------------------------------------

async def ingest_scan(season, scan_date, headers, rows,
                      source_file=None, ingested_by=None, id_column=None, force=False):
    """
    Store one day's scan. Idempotent: re-ingesting the same (season, date)
    replaces that day cleanly, so a bad upload is fixable by just doing it again.

    A file with less than half the players of the stored day (or, for a new day,
    of the day before) is refused as broken, unless force is set.

    Returns a dict summarising what happened.
    """
    if id_column:
        lowered = [h.strip().lower() for h in headers]
        target = id_column.strip().lower()
        id_idx = lowered.index(target) if target in lowered else None
    else:
        id_idx = find_header(headers, "lord_id", "id", contains="lord_id")

    if id_idx is None:
        raise ValueError(
            f"No '{id_column or 'lord_id'}' column found. "
            f"Headers were: {', '.join(headers[:12])}"
        )

    name_idx   = find_header(headers, "name", contains="name")
    alli_idx   = find_header(headers, "alliance", "alliance_tag", contains="alliance")
    server_idx = find_header(headers, "home_server", contains="server")
    power_idx  = find_header(headers, "highest_power", "power", contains="power")
    merits_idx = find_header(headers, "merits", contains="merits")
    dead_idx   = find_header(headers, "units_dead", contains="units_dead")

    def cell(row, idx):
        if idx is None or idx >= len(row):
            return ""
        return str(row[idx]).strip()

    records = {}
    skipped = 0

    for i, row in enumerate(rows):
        lid = cell(row, id_idx)
        if not lid:
            skipped += 1
            continue

        # Pad short rows so the JSON always has every header key
        payload = {h: (str(row[j]).strip() if j < len(row) else "")
                   for j, h in enumerate(headers)}

        # Dict keyed on lord_id => later duplicates win, matching the
        # "keep last occurrence" behaviour your prev_map already relies on.
        records[lid] = (
            season, scan_date, lid, i,
            cell(row, name_idx) or None,
            cell(row, alli_idx) or None,
            cell(row, server_idx) or None,
            to_int(cell(row, power_idx)),
            to_int(cell(row, merits_idx)),
            to_int(cell(row, dead_idx)),
            payload,
        )

    duplicates = len(
        [r for r in rows if cell(r, id_idx)]
    ) - len(records)

    if not records:
        raise ValueError("No rows with a valid lord_id were found in this file.")

    async with pool().acquire() as conn:
        async with conn.transaction():
            replaced = await conn.fetchval(
                "SELECT row_count FROM scan_meta WHERE season = $1 AND scan_date = $2",
                season, scan_date,
            )
            usual = await conn.fetchval(
                "SELECT row_count FROM scan_meta WHERE season = $1 AND scan_date <= $2 "
                "ORDER BY scan_date DESC LIMIT 1",
                season, scan_date,
            )
            if usual and len(records) < usual / 2 and not force:
                raise ValueError(
                    f"Only {len(records):,} players, but {usual:,} are stored for that day or "
                    f"the one before. The file looks incomplete, so nothing was changed. "
                    f"If it's right, upload it by hand with `force` at the end."
                )
            await conn.execute(
                "DELETE FROM scans WHERE season = $1 AND scan_date = $2",
                season, scan_date,
            )
            await conn.copy_records_to_table(
                "scans",
                records=list(records.values()),
                columns=[
                    "season", "scan_date", "lord_id", "row_idx", "name",
                    "alliance", "home_server", "power", "merits",
                    "units_dead", "data",
                ],
            )
            await conn.execute(
                """
                INSERT INTO scan_meta
                    (season, scan_date, headers, row_count, source_file, ingested_by)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (season, scan_date) DO UPDATE SET
                    headers     = EXCLUDED.headers,
                    row_count   = EXCLUDED.row_count,
                    source_file = EXCLUDED.source_file,
                    ingested_by = EXCLUDED.ingested_by,
                    ingested_at = now()
                """,
                season, scan_date, headers, len(records), source_file, ingested_by,
            )

    return {
        "rows": len(records),
        "skipped_no_id": skipped,
        "duplicate_ids": duplicates,
        "replaced": replaced,
        "columns": len(headers),
    }


# ---------------------------------------------------------------------------
# Retrieval
# ---------------------------------------------------------------------------

async def list_scan_dates(season, limit=None):
    """Most recent first."""
    q = """
        SELECT scan_date, row_count, ingested_at
        FROM scan_meta WHERE season = $1
        ORDER BY scan_date DESC
    """
    if limit:
        q += f" LIMIT {int(limit)}"
    async with pool().acquire() as conn:
        return await conn.fetch(q, season)


async def has_scan(season, scan_date):
    """True if a scan already exists for this dataset and date."""
    async with pool().acquire() as conn:
        return await conn.fetchval(
            "SELECT 1 FROM scan_meta WHERE season = $1 AND scan_date = $2",
            season, scan_date,
        ) is not None


# Recently read scans, so commands that read the same day several times (the
# daily report, !matchups) don't fetch and decode it from Postgres each time.
# An entry is only used while the scan's ingested_at is unchanged, so a
# re-upload is picked up immediately. Capped by cell count to bound memory.
_scan_cache = OrderedDict()        # (season, scan_date) -> (ingested_at, cells, table)
SCAN_CACHE_MAX_CELLS = 600_000


def _copy_table(table):
    return [list(r) for r in table]


async def get_scan(season, scan_date):
    """
    Return one scan as [headers, row, row, ...] — the same shape gspread's
    get_all_values() returns, so existing command code works unchanged.
    Every call returns a fresh copy, so callers may modify it freely.
    """
    key = (season, scan_date)
    async with pool().acquire() as conn:
        meta = await conn.fetchrow(
            "SELECT headers, ingested_at FROM scan_meta WHERE season = $1 AND scan_date = $2",
            season, scan_date,
        )
        if meta is None:
            _scan_cache.pop(key, None)
            return None
        hit = _scan_cache.get(key)
        if hit is not None and hit[0] == meta["ingested_at"]:
            _scan_cache.move_to_end(key)
            return _copy_table(hit[2])
        headers = meta["headers"]
        rows = await conn.fetch(
            """
            SELECT data FROM scans
            WHERE season = $1 AND scan_date = $2
            ORDER BY row_idx
            """,
            season, scan_date,
        )

    out = [headers]
    for r in rows:
        d = r["data"]
        out.append([d.get(h, "") for h in headers])

    cells = len(out) * max(len(headers), 1)
    _scan_cache.pop(key, None)
    if cells <= SCAN_CACHE_MAX_CELLS:
        _scan_cache[key] = (meta["ingested_at"], cells, out)
        while sum(v[1] for v in _scan_cache.values()) > SCAN_CACHE_MAX_CELLS:
            _scan_cache.popitem(last=False)
        return _copy_table(out)
    return out


async def get_latest_dates(season, n=2):
    """The n most recent scan dates for a season, newest first."""
    async with pool().acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT scan_date FROM scan_meta
            WHERE season = $1 ORDER BY scan_date DESC LIMIT $2
            """,
            season, n,
        )
    return [r["scan_date"] for r in rows]


async def get_oldest_date(season):
    async with pool().acquire() as conn:
        return await conn.fetchval(
            "SELECT MIN(scan_date) FROM scan_meta WHERE season = $1", season
        )


async def nearest_date_on_or_before(season, target):
    """Useful for arbitrary windows: '7 days ago' may not be an exact scan day."""
    async with pool().acquire() as conn:
        return await conn.fetchval(
            """
            SELECT MAX(scan_date) FROM scan_meta
            WHERE season = $1 AND scan_date <= $2
            """,
            season, target,
        )


MAX_WINDOW_DAYS = 3650


def is_merits_dataset(dataset):
    """True for a server's merits export (s375, sos8_s375), False for scans (sos8)."""
    return re.fullmatch(r"(?:.+_)?s\d+", str(dataset)) is not None


async def resolve_window_dates(dataset, window=None, arrow="→"):
    """
    Which two stored dates a window means: (base_date, end_date, label), or
    (None, None, reason). Shared by the bot and the website.

    An export is stored by its last day, so the export of a window's first day
    already holds that day's merits: for exports a start date counts from the
    export of the day before. A scan is taken as its day begins, so a start date
    is that day's scan.

    For exports, (None, end_date, label) means the window reaches back to the
    season's first day: the export of end_date is the whole answer.
    """
    dates = await get_latest_dates(dataset, n=1)
    if not dates:
        return None, None, "No data stored yet."
    newest = dates[0]
    exports = is_merits_dataset(dataset)
    first_day_back = timedelta(days=1 if exports else 0)

    parsed = lb.parse_window(window) if window else None
    if parsed is None or parsed[0] == "season":
        return await get_oldest_date(dataset), newest, "Season to date"

    kind, arg = parsed
    end_date = newest
    if kind == "days":
        target = newest - timedelta(days=min(arg, MAX_WINDOW_DAYS))
        label = f"Last {arg} day{'s' if arg != 1 else ''}"
    elif kind == "since":
        target = arg - first_day_back
        label = f"Since {arg}"
    elif kind == "on":
        # What was generated ON that day: that day minus the day before.
        end_date = await nearest_date_on_or_before(dataset, arg)
        if end_date is None:
            return None, None, f"No data stored on or before {arg}."
        target = end_date - timedelta(days=1)
        label = f"On {end_date}"
    else:   # range
        start, end = arg
        end_date = await nearest_date_on_or_before(dataset, end)
        if end_date is None:
            return None, None, f"No data stored on or before {end}."
        target = start - first_day_back
        label = f"{start} {arrow} {end}"

    if exports and target >= end_date:
        return None, None, f"Nothing exported for that window yet: the newest export is {end_date}."

    base_date = await nearest_date_on_or_before(dataset, target)
    if base_date is None and exports:
        season_first = await get_period_start(dataset, end_date)
        if season_first and target < season_first:
            return None, end_date, _with_dates(label, season_first, end_date, arrow, kind)
    if base_date is None:
        base_date = await get_oldest_date(dataset)
        label += " (limited by available history)"
    if base_date is None or base_date == end_date:
        return None, None, f"Not enough history for that window: only {end_date} is stored."

    # The days covered: an export window starts the day after its base export
    return base_date, end_date, _with_dates(label, base_date + first_day_back, end_date, arrow, kind)


def _with_dates(label, first, last, arrow, kind):
    """The label plus the days really used, where they differ from what was asked for."""
    if kind == "on" or label.endswith(str(last)):
        return label
    if str(first) in label:
        return f"{label} · through {last}"
    return f"{label} · {last}" if first == last else f"{label} · {first} {arrow} {last}"


async def get_period_start(dataset, period_end):
    """First day a stored export counts from."""
    async with pool().acquire() as conn:
        return await conn.fetchval(
            "SELECT period_start FROM scan_meta WHERE season = $1 AND scan_date = $2",
            dataset, period_end,
        )


async def delete_scan(season, scan_date):
    async with pool().acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "DELETE FROM scans WHERE season = $1 AND scan_date = $2",
                season, scan_date,
            )
            return await conn.execute(
                "DELETE FROM scan_meta WHERE season = $1 AND scan_date = $2",
                season, scan_date,
            )


# ---------------------------------------------------------------------------
# Example of what the DB unlocks — direct SQL deltas, any window you like
# ---------------------------------------------------------------------------

async def dead_gains(season, from_date, to_date, min_power=0, server=None, limit=10):
    """
    Dead-unit gains between two arbitrary dates, for players present in both.
    This is the kind of query that's simply impossible with the overwrite-a-tab
    setup — it's why keeping every day is worth it.
    """
    async with pool().acquire() as conn:
        return await conn.fetch(
            """
            SELECT
                b.lord_id,
                b.name,
                b.alliance,
                b.power,
                GREATEST(b.units_dead - a.units_dead, 0) AS gain
            FROM scans a
            JOIN scans b
              ON a.season = b.season AND a.lord_id = b.lord_id
            WHERE a.season = $1
              AND a.scan_date = $2
              AND b.scan_date = $3
              AND b.power >= $4
              AND ($5::text IS NULL OR b.home_server = $5)
            ORDER BY gain DESC
            LIMIT $6
            """,
            season, from_date, to_date, min_power, server, limit,
        )

# =============================================================================
# db.py ADDITIONS — paste at the end of db.py
# =============================================================================
# The 375 export is a CUMULATIVE range (season start -> today), not a snapshot.
# So we record both ends of the period, and gains for a window are computed by
# subtracting an earlier file from the latest one.
#
# Also adds XLSX parsing, since the in-game tool exports .xlsx not .csv.
#
# Requires: openpyxl  (add to requirements.txt)
# =============================================================================



# -----------------------------------------------------------------------------
# Schema upgrade — safe to run repeatedly
# -----------------------------------------------------------------------------

PERIOD_SCHEMA = """
ALTER TABLE scan_meta ADD COLUMN IF NOT EXISTS period_start DATE;
ALTER TABLE scan_meta ADD COLUMN IF NOT EXISTS period_end   DATE;
UPDATE scan_meta
   SET period_start = COALESCE(period_start, scan_date),
       period_end   = COALESCE(period_end,   scan_date);
"""


async def upgrade_schema():
    """Call once on startup, after init_db()."""
    async with pool().acquire() as conn:
        await conn.execute(PERIOD_SCHEMA)


# -----------------------------------------------------------------------------
# XLSX parsing
# -----------------------------------------------------------------------------

def parse_scan_xlsx(raw: bytes, sheet_name=None):
    """
    Parse raw .xlsx bytes into (headers, rows), all values as strings —
    matching parse_scan_csv so downstream handling is identical.
    """
    wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
    ws = wb[sheet_name] if sheet_name else wb.worksheets[0]

    rows_iter = ws.iter_rows(values_only=True)
    try:
        header_row = next(rows_iter)
    except StopIteration:
        raise ValueError("The spreadsheet is empty.")

    headers = [str(h).strip() if h is not None else "" for h in header_row]
    if not any(headers):
        raise ValueError("The first row has no usable column headers.")

    rows = []
    for r in rows_iter:
        if not any(c is not None and str(c).strip() for c in r):
            continue
        rows.append([str(c).strip() if c is not None else "" for c in r])

    wb.close()
    return headers, rows


def parse_scan_file(raw: bytes, filename: str):
    """Dispatch to the right parser based on file extension."""
    lower = (filename or "").lower()
    if lower.endswith((".xlsx", ".xlsm")):
        return parse_scan_xlsx(raw)
    return parse_scan_csv(raw)


def date_range_from_filename(filename: str):
    """
    Pull a start and end date out of a filename like
    '375_2026-08-28_2026-09-02.xlsx'. Returns (start, end), either may be None.
    """
    if not filename:
        return None, None
    found = re.findall(r"(20\d{2})[-_](\d{2})[-_](\d{2})", filename)
    parsed = []
    for y, m, d in found:
        try:
            parsed.append(date(int(y), int(m), int(d)))
        except ValueError:
            continue
    if len(parsed) >= 2:
        return parsed[0], parsed[1]
    if len(parsed) == 1:
        return None, parsed[0]
    return None, None


# -----------------------------------------------------------------------------
# Period-aware ingest
# -----------------------------------------------------------------------------

async def ingest_period(season, period_start, period_end, headers, rows,
                        id_column, source_file=None, ingested_by=None, force=False):
    """
    Store a cumulative period export. Keyed on period_end (stored as scan_date),
    so one file per day slots in naturally.
    """
    result = await ingest_scan(
        season=season,
        scan_date=period_end,
        headers=headers,
        rows=rows,
        source_file=source_file,
        ingested_by=ingested_by,
        id_column=id_column,
        force=force,
    )

    async with pool().acquire() as conn:
        await conn.execute(
            """
            UPDATE scan_meta SET period_start = $3, period_end = $2
            WHERE season = $1 AND scan_date = $2
            """,
            season, period_end, period_start,
        )

    result["period_start"] = period_start
    result["period_end"] = period_end
    return result


async def get_period_starts(season):
    """Distinct period_start values seen for a dataset — used to spot mistakes."""
    async with pool().acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT DISTINCT period_start FROM scan_meta
            WHERE season = $1 AND period_start IS NOT NULL
            """,
            season,
        )
    return [r["period_start"] for r in rows]


# -----------------------------------------------------------------------------
# Materialising a window
# -----------------------------------------------------------------------------
# Columns that are absolute values rather than accumulating gains — these are
# never subtracted when computing a window.
# -----------------------------------------------------------------------------

ABSOLUTE_COLUMNS_375 = {
    "rank",
    "character id",
    "character name",
    "current power",
    "historical highest power",
}


async def materialize_period(season, id_column, base_date=None, end_date=None,
                             absolute_columns=None):
    """
    Return [headers, row, row, ...] for a dataset — the same shape gspread
    produces, so existing command code works unchanged.

    base_date=None  -> the raw latest file (i.e. season-to-date totals)
    base_date=<d>   -> latest MINUS the file from <d>, giving gains for the window

    Players present in the latest file but not the base are returned as-is
    (they joined mid-window, so their gains are their whole total).
    """
    absolute = absolute_columns if absolute_columns is not None else ABSOLUTE_COLUMNS_375

    if end_date is None:
        dates = await get_latest_dates(season, n=1)
        if not dates:
            return None
        end_date = dates[0]

    latest = await get_scan(season, end_date)
    if latest is None:
        return None
    if base_date is None or base_date == end_date:
        return latest

    base = await get_scan(season, base_date)
    if base is None:
        return latest

    headers = latest[0]
    lower = [h.strip().lower() for h in headers]

    try:
        id_idx = lower.index(id_column.strip().lower())
    except ValueError:
        return latest

    base_map = {str(r[id_idx]).strip(): r for r in base[1:]}

    out = [headers]
    for row in latest[1:]:
        rid = str(row[id_idx]).strip()
        prev = base_map.get(rid)
        if prev is None:
            out.append(list(row))
            continue

        new_row = []
        for i, val in enumerate(row):
            if lower[i] in absolute:
                new_row.append(val)
                continue
            gain = to_int(val) - to_int(prev[i] if i < len(prev) else 0)
            new_row.append(str(max(0, gain)))
        out.append(new_row)

    return out


EXCLUSIONS_SCHEMA = """
CREATE TABLE IF NOT EXISTS excluded_ids (
    lord_id   TEXT PRIMARY KEY,
    reason    TEXT,
    added_by  TEXT,
    added_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""
 
 
async def ensure_exclusions_table():
    async with pool().acquire() as conn:
        await conn.execute(EXCLUSIONS_SCHEMA)
 
 
async def add_exclusion(lord_id, reason=None, added_by=None):
    async with pool().acquire() as conn:
        await conn.execute(
            """
            INSERT INTO excluded_ids (lord_id, reason, added_by)
            VALUES ($1, $2, $3)
            ON CONFLICT (lord_id) DO UPDATE SET
                reason   = EXCLUDED.reason,
                added_by = EXCLUDED.added_by,
                added_at = now()
            """,
            str(lord_id).strip(), reason, added_by,
        )
 
 
async def remove_exclusion(lord_id):
    async with pool().acquire() as conn:
        result = await conn.execute(
            "DELETE FROM excluded_ids WHERE lord_id = $1", str(lord_id).strip()
        )
    return result.endswith("1")
 
 
async def list_exclusions():
    async with pool().acquire() as conn:
        return await conn.fetch(
            "SELECT lord_id, reason, added_by, added_at FROM excluded_ids "
            "ORDER BY added_at DESC"
        )
 
 
async def load_exclusions():
    """Returns a set of excluded lord_ids."""
    async with pool().acquire() as conn:
        rows = await conn.fetch("SELECT lord_id FROM excluded_ids")
    return {r["lord_id"] for r in rows}


# ---------------------------------------------------------------------------
# Bot state (small settings that must survive restarts) and Discord links
# ---------------------------------------------------------------------------

STATE_SCHEMA = """
CREATE TABLE IF NOT EXISTS bot_state (
    key        TEXT PRIMARY KEY,
    value      TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS discord_links (
    user_id   BIGINT PRIMARY KEY,
    lord_id   TEXT NOT NULL,
    linked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Broadcast DMs (spydetect.py) that still have to delete themselves.
CREATE TABLE IF NOT EXISTS broadcast_deletes (
    message_id BIGINT PRIMARY KEY,
    channel_id BIGINT NOT NULL,
    delete_at  TIMESTAMPTZ NOT NULL
);
-- NVR Stats website (web/): logins and the login log. The bot creates them
-- because the website's database login may only read.
CREATE TABLE IF NOT EXISTS web_sessions (
    token_hash TEXT PRIMARY KEY,
    user_id    BIGINT NOT NULL,
    username   TEXT,
    avatar     TEXT,
    level      TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Copy of the activity checks (SQLite) for the website, refreshed by the bot.
CREATE TABLE IF NOT EXISTS activity_events (
    event_id    BIGINT PRIMARY KEY,
    guild_id    BIGINT,
    role_id     BIGINT,
    role_name   TEXT,
    title       TEXT,
    description TEXT,
    created_by  BIGINT,
    created_at  TEXT,
    closed      BOOLEAN NOT NULL DEFAULT FALSE,
    kind        TEXT NOT NULL DEFAULT 'activity'
);
CREATE TABLE IF NOT EXISTS activity_targets (
    event_id     BIGINT NOT NULL,
    user_id      BIGINT NOT NULL,
    user_name    TEXT,
    status       TEXT,
    responded_at TEXT,
    PRIMARY KEY (event_id, user_id)
);
CREATE TABLE IF NOT EXISTS web_login_log (
    id       BIGSERIAL PRIMARY KEY,
    user_id  BIGINT NOT NULL,
    username TEXT,
    level    TEXT,
    result   TEXT NOT NULL,
    at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


async def ensure_state_tables():
    async with pool().acquire() as conn:
        await conn.execute(STATE_SCHEMA)


async def get_state(key):
    async with pool().acquire() as conn:
        return await conn.fetchval("SELECT value FROM bot_state WHERE key = $1", key)


async def set_state(key, value):
    async with pool().acquire() as conn:
        await conn.execute(
            """
            INSERT INTO bot_state (key, value) VALUES ($1, $2)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()
            """,
            key, None if value is None else str(value),
        )


async def add_broadcast_delete(channel_id, message_id, delete_at):
    async with pool().acquire() as conn:
        await conn.execute(
            "INSERT INTO broadcast_deletes (message_id, channel_id, delete_at) VALUES ($1, $2, $3) "
            "ON CONFLICT (message_id) DO NOTHING",
            message_id, channel_id, delete_at,
        )


async def due_broadcast_deletes():
    async with pool().acquire() as conn:
        return await conn.fetch(
            "SELECT message_id, channel_id, delete_at FROM broadcast_deletes "
            "WHERE delete_at <= now() ORDER BY delete_at"
        )


async def remove_broadcast_delete(message_id):
    async with pool().acquire() as conn:
        await conn.execute("DELETE FROM broadcast_deletes WHERE message_id = $1", message_id)


async def set_link(user_id, lord_id):
    async with pool().acquire() as conn:
        await conn.execute(
            """
            INSERT INTO discord_links (user_id, lord_id) VALUES ($1, $2)
            ON CONFLICT (user_id) DO UPDATE SET lord_id = EXCLUDED.lord_id, linked_at = now()
            """,
            int(user_id), str(lord_id),
        )


async def get_link(user_id):
    async with pool().acquire() as conn:
        return await conn.fetchval(
            "SELECT lord_id FROM discord_links WHERE user_id = $1", int(user_id)
        )


async def remove_link(user_id):
    async with pool().acquire() as conn:
        result = await conn.execute("DELETE FROM discord_links WHERE user_id = $1", int(user_id))
    return result.endswith("1")
