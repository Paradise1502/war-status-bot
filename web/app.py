"""
web/app.py: the NVR Stats website.

Run locally:   uvicorn web.app:app --reload        (from the repo root)
On Railway:    uvicorn web.app:app --host 0.0.0.0 --port $PORT

Every page except the login pages needs a Discord login with the right role
(see web/auth.py). The website only reads bot data; its only writes are its
own login sessions and login log.
"""

import asyncio
import csv
import hashlib
import io
import logging
import re
import time
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

import db
import lb
from season_config import SERVER_COLORS
from web import auth, boards, charts, config, data, insights

log = logging.getLogger("nvr-web")
HERE = Path(__file__).parent


@asynccontextmanager
async def lifespan(app):
    if not config.WEB_DB_LOGIN:
        log.warning("WEB_DATABASE_URL is not set: the website uses the bot's own database "
                    "login. Run web/setup.sql and set WEB_DATABASE_URL for a read-only login.")
    # Every connection starts read-only; auth._write opts in for its own tables.
    await db.init_pool_only(config.DATABASE_URL,
                            server_settings={"default_transaction_read_only": "on"})
    db.SCAN_CACHE_MAX_CELLS = config.SCAN_CACHE_CELLS
    warmer = asyncio.create_task(_keep_warm())
    yield
    warmer.cancel()
    await auth.close_http()
    await db.close_db()


async def _warm_once():
    """Build what the busiest pages need for the default season, so visitors hit the cache."""
    season = data.pick_season(None, await data.seasons())
    window = data.window_from_form(None, None, None)
    await data.overview(season)
    await insights.zones_summary(season)
    await data.movers(season)
    for zone in data.season_zones(season):
        await insights.zone_detail(season, zone)
    # Every board for every server (and all servers), so switching boards and
    # servers on the leaderboard page is served from the cache.
    for server in [*data.season_servers(season), "all"]:
        for board in boards.BOARDS:
            await boards.run(board, season, window, server)
            await asyncio.sleep(0)
    await insights.teams(season, window)


async def _keep_warm():
    """Warm the cache at start, whenever new data arrives, and before it expires."""
    warmed_version, warmed_at = None, 0.0
    while True:
        try:
            version = await data.data_version()
            if version != warmed_version or time.monotonic() - warmed_at > config.CACHE_SECONDS * 0.9:
                started = time.monotonic()
                await _warm_once()
                warmed_version, warmed_at = version, time.monotonic()
                log.info("cache warmed in %.1f s", warmed_at - started)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("cache warm failed")
        await asyncio.sleep(config.WARM_EVERY)


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
class CachedStatic(StaticFiles):
    """Static files the browser keeps for a day instead of asking again on every page."""
    async def get_response(self, path, scope):
        response = await super().get_response(path, scope)
        if response.status_code in (200, 304):
            response.headers["Cache-Control"] = "public, max-age=86400"
        return response


app.mount("/static", CachedStatic(directory=HERE / "static"), name="static")
templates = Jinja2Templates(directory=HERE / "templates")


def asset(name):
    """Static file address that changes with the file's content, so browsers never mix a new page with an old stylesheet."""
    return f"/static/{name}?v={hashlib.md5((HERE / 'static' / name).read_bytes()).hexdigest()[:8]}"


templates.env.globals.update(css_url=asset("site.css"), js_url=asset("site.js"))


# ---------------------------------------------------------------------------
# Formatting helpers for templates
# ---------------------------------------------------------------------------

def fmt(n):
    if n is None:
        return "–"
    return lb.fmt(int(n))


def nice_dates(text):
    """'2026-12-20' -> '20 Dec' anywhere in a label."""
    return re.sub(r"\d{4}-\d\d-\d\d", lambda m: f"{date.fromisoformat(m[0]):%d %b}", str(text or ""))


def full(n):
    return "–" if n is None else f"{int(n):,}"


def signed(n):
    if n is None:
        return "–"
    return ("+" if n > 0 else "") + lb.fmt(int(n))


def ago(when):
    """'5 min ago', '3 h ago', '2 days ago' for a timezone-aware datetime."""
    if not when:
        return ""
    from datetime import datetime, timezone
    mins = int((datetime.now(timezone.utc) - when).total_seconds() // 60)
    if mins < 60:
        return f"{max(mins, 1)} min ago"
    if mins < 48 * 60:
        return f"{mins // 60} h ago"
    return f"{mins // 1440} days ago"


def recent(when, hours=36):
    """True when when is within the last `hours` hours."""
    from datetime import datetime, timezone
    return bool(when) and (datetime.now(timezone.utc) - when).total_seconds() < hours * 3600


def server_color(server):
    """A server's colour on the site: our home server is gold, every other server
    gets its Discord colour, softened a quarter of the way toward the text colour
    so it reads well on the dark panels."""
    s = str(server or "")
    if s == data.season_cfg(data.DEFAULT_SEASON)["home"]:
        return "#d9ae5a"
    raw = SERVER_COLORS.get(s)
    if raw is None:
        return "#b5aa95"
    r, g, b = (raw >> 16) & 255, (raw >> 8) & 255, raw & 255
    tr, tg, tb = 0xf1, 0xe9, 0xd8
    mix = lambda c, t: round(c + (t - c) * 0.25)
    return f"#{mix(r, tr):02x}{mix(g, tg):02x}{mix(b, tb):02x}"


templates.env.filters.update(fmt=fmt, full=full, nice_dates=nice_dates, signed=signed, ago=ago, recent=recent,
                             server_color=server_color,
                             dollars=lambda n: f"${data.mana_dollars(n or 0):,}",
                             server=lambda s: lb.server_label(str(s)) if s else "")


@app.middleware("http")
async def security_headers(request: Request, call_next):
    try:
        response = await call_next(request)
    except Exception:
        # Without this, a crash is answered outside this middleware, without the
        # headers below. The details stay in the log, never in the page.
        log.exception("unhandled error on %s", request.url.path)
        response = PlainTextResponse("Something went wrong. Try again in a minute.", status_code=500)
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "same-origin"
    response.headers["X-Robots-Tag"] = "noindex, nofollow"
    # Only this site's own script files (no inline scripts), Google Fonts and Discord
    # avatars may load; no framing; forms may only post back to this site.
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; script-src 'self'; form-action 'self'; "
        "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
        "font-src 'self' https://fonts.gstatic.com; img-src 'self' data: https://cdn.discordapp.com; "
        "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; object-src 'none'")
    if config.COOKIE_SECURE:
        response.headers["Strict-Transport-Security"] = "max-age=31536000"
    if not request.url.path.startswith("/static"):
        response.headers["Cache-Control"] = "no-store"
    return response


# ---------------------------------------------------------------------------
# Login guard
# ---------------------------------------------------------------------------

async def current_user(request: Request):
    try:
        return await auth.session_user(request.cookies.get(auth.SESSION_COOKIE))
    except Exception:
        log.exception("session check failed")
        return None


def to_login():
    response = RedirectResponse("/login", status_code=303)
    response.delete_cookie(auth.SESSION_COOKIE)
    return response


class LoginNeeded(Exception):
    pass


@app.exception_handler(LoginNeeded)
async def login_needed(request, exc):
    return to_login()


async def need_user(request):
    """The logged-in user; anyone else is sent to the login page."""
    user = await current_user(request)
    if not user:
        raise LoginNeeded
    return user


def page(request, name, user, active, **ctx):
    return templates.TemplateResponse(request, name, {
        "user": user, "active": active, "avatar": auth.avatar_url(user),
        "is_officer": auth.is_officer(user), "is_admin": auth.is_admin(user), **ctx,
    })


async def season_context(request):
    season_list = await data.seasons()
    season = data.pick_season(request.query_params.get("season"), season_list)
    window = data.window_from_form(request.query_params.get("window"),
                                   request.query_params.get("from"),
                                   request.query_params.get("to"))
    return {
        "season": season,
        "seasons": season_list,
        "window": window,
        "window_choice": request.query_params.get("window") or "season",
        "window_choices": data.WINDOW_CHOICES,
        "date_from": request.query_params.get("from") or "",
        "date_to": request.query_params.get("to") or "",
    }


def _csv_safe(value):
    """Player names come from the game: one starting with = + - @ would run as a
    formula when the file is opened in Excel or Sheets, so it gets a leading '."""
    if isinstance(value, str) and value[:1] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + value
    return value


def csv_response(filename, header, rows):
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(header)
    writer.writerows([[_csv_safe(v) for v in row] for row in rows])
    return Response(buf.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="{filename}"'})


# ---------------------------------------------------------------------------
# Login pages
# ---------------------------------------------------------------------------

@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    if await current_user(request):
        return RedirectResponse("/", status_code=303)
    return templates.TemplateResponse(request, "login.html", {
        "error": request.query_params.get("error"),
        "access": config.ACCESS,
        "configured": bool(config.DISCORD_CLIENT_ID and config.DISCORD_CLIENT_SECRET
                           and config.DISCORD_BOT_TOKEN),
    })


@app.get("/auth/discord")
async def auth_start():
    state = auth.new_state()
    response = RedirectResponse(auth.authorize_url(state), status_code=303)
    response.set_cookie(auth.STATE_COOKIE, state, max_age=600, httponly=True,
                        secure=config.COOKIE_SECURE, samesite="lax")
    return response


@app.get("/auth/callback")
async def auth_callback(request: Request, code: str = "", state: str = "", error: str = ""):
    expected = request.cookies.get(auth.STATE_COOKIE)
    if error or not code:
        return RedirectResponse("/login?error=cancelled", status_code=303)
    if not expected or state != expected:
        return RedirectResponse("/login?error=expired", status_code=303)

    try:
        user = await auth.user_from_code(code)
        roles = await auth.member_roles(user["id"])
    except auth.DiscordUnavailable:
        log.exception("Discord login failed")
        return RedirectResponse("/login?error=discord", status_code=303)

    level = auth.access_level(user["id"], roles)
    if not level:
        role_level = auth.level_from_roles(roles) if roles is not None else None
        await auth.log_login(user, role_level, "refused")
        response = RedirectResponse(f"/no-access?level={role_level or 'none'}", status_code=303)
        response.delete_cookie(auth.STATE_COOKIE)
        return response

    # A new login replaces this browser's old one: end the old session too, so a
    # copied old cookie stops working now instead of after 7 days.
    await auth.end_session(request.cookies.get(auth.SESSION_COOKIE))
    token = await auth.create_session(user, level)
    await auth.log_login(user, level, "allowed")
    response = RedirectResponse("/", status_code=303)
    response.delete_cookie(auth.STATE_COOKIE)
    response.set_cookie(auth.SESSION_COOKIE, token, max_age=config.SESSION_DAYS * 86400,
                        httponly=True, secure=config.COOKIE_SECURE, samesite="lax")
    return response


@app.get("/no-access", response_class=HTMLResponse)
async def no_access(request: Request):
    return templates.TemplateResponse(request, "no_access.html", {
        "level": request.query_params.get("level"), "access": config.ACCESS,
    })


def cross_site(request):
    """True when the browser says this request came from another website. Login
    cookies are SameSite=Lax already; this also covers sibling subdomains."""
    site = request.headers.get("sec-fetch-site")
    if site:
        return site not in ("same-origin", "none")
    # Older browsers without Sec-Fetch-Site: compare the Origin header instead
    origin = request.headers.get("origin")
    return bool(origin) and origin != "null" and origin.rstrip("/") != config.BASE_URL


@app.post("/logout")
async def logout(request: Request):
    if cross_site(request):
        return RedirectResponse("/", status_code=303)
    await auth.end_session(request.cookies.get(auth.SESSION_COOKIE))
    return to_login()


@app.get("/healthz", response_class=PlainTextResponse)
async def healthz():
    async with db.pool().acquire() as conn:
        await conn.fetchval("SELECT 1")
    return "ok"


# ---------------------------------------------------------------------------
# Data pages
# ---------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse)
async def overview_page(request: Request):
    user = await need_user(request)
    ctx = await season_context(request)
    info = await data.overview(ctx["season"])
    cfg = info["season"]
    today = date.today()
    day = total_days = None
    if cfg["start"] and cfg["end"]:
        total_days = (cfg["end"] - cfg["start"]).days + 1
        day = min(max((today - cfg["start"]).days + 1, 0), total_days)
    zones = await insights.zones_summary(ctx["season"])
    moves = await data.movers(ctx["season"])
    return page(request, "overview.html", user, "overview", info=info, zones=zones, moves=moves,
                day=day, total_days=total_days, today=today, **ctx)


@app.get("/leaderboards", response_class=HTMLResponse)
async def leaderboards_page(request: Request):
    user = await need_user(request)
    ctx = await season_context(request)
    q = request.query_params
    board = boards.get(q.get("board", "merits"))
    servers = data.season_servers(ctx["season"])
    server = q.get("server") or servers[0]
    if server != "all" and server not in servers:
        server = servers[0]
    top = q.get("order", "top") != "low"
    try:
        limit = max(10, min(int(q.get("n", 25)), 200))
    except ValueError:
        limit = 25
    result = await boards.run(board, ctx["season"], ctx["window"], server, top=top)

    if q.get("format") == "csv" and "entries" in result:
        extras = [k for k in board.get("extras", {})]
        rows = [[i, e["lord_id"], e["name"], e["alliance"], e.get("server", ""), e["power"],
                 e["value"], *[e.get(k, 0) for k in extras]]
                for i, e in enumerate(result["entries"], 1)]
        return csv_response(f"nvr_{board['key']}_{ctx['season']}_{server}.csv",
                            ["rank", "lord_id", "name", "alliance", "server", "power",
                             board["title"], *extras], rows)

    shown = result.get("entries", [])[:limit]
    top_value = max((e["value"] for e in shown), default=0) or 1
    # Always mark the player's own row; mark our server's players only when the
    # board mixes servers (on NVR's own board that would mark every row).
    me_id = await auth.linked_lord_id(user["user_id"])
    home = data.season_cfg(ctx["season"])["home"]
    return page(request, "leaderboards.html", user, "leaderboards",
                board=board, groups=boards.groups(), result=result, shown=shown,
                top_value=top_value, server=server, servers=servers, top=top, limit=limit,
                me_id=str(me_id) if me_id else None, mark_home=home if server == "all" else None,
                **ctx)


@app.get("/progress", response_class=HTMLResponse)
async def progress_page(request: Request):
    user = await need_user(request)
    ctx = await season_context(request)
    q = request.query_params
    linked = await auth.linked_lord_id(user["user_id"])
    ids_text = q.get("ids")
    if ids_text is None:
        ids_text = linked or ""
    ids = data.parse_ids(ids_text)
    result = await data.progress(ctx["season"], ctx["window"], ids) if ids else None
    if result:
        for p in result["players"]:
            p["team"] = insights.team_of(p["id"])

    if q.get("format") == "csv" and result:
        header = ["lord_id", "name", "alliance", "server", "highest_power", "power_change"]
        header += [label for _, label, _ in data.SCAN_ROWS] + [label for _, label, _ in data.MERIT_ROWS]
        rows = []
        for p in result["players"]:
            rows.append([p["id"], p["name"] or "", p["alliance"], p["server"],
                         p.get("power", ""), p.get("power_change", "")]
                        + [p["scan"].get(k, "") for k, _, _ in data.SCAN_ROWS]
                        + [p["merits"].get(k, "") for k, _, _ in data.MERIT_ROWS])
        return csv_response(f"nvr_progress_{ctx['season']}.csv", header, rows)

    return page(request, "progress.html", user, "progress", ids_text=ids_text, ids=ids,
                linked=linked, result=result, scan_rows=data.SCAN_ROWS,
                merit_rows=data.MERIT_ROWS, max_ids=config.MAX_PROGRESS_IDS, **ctx)



@app.get("/me")
async def my_page(request: Request):
    user = await need_user(request)
    linked = await auth.linked_lord_id(user["user_id"])
    if not linked:
        return RedirectResponse("/progress?nolink=1", status_code=303)
    return RedirectResponse(f"/player/{linked}", status_code=303)


@app.get("/player/{lord_id}", response_class=HTMLResponse)
async def player_page(request: Request, lord_id: str):
    user = await need_user(request)
    ctx = await season_context(request)
    lord_id = "".join(ch for ch in lord_id if ch.isdigit())[:12]
    info = await insights.player(ctx["season"], lord_id) if lord_id else {"found": False, "id": lord_id}
    chart_list, extras = [], None
    if info.get("found"):
        hist, mh = info["scan_history"], info["merits_history"]
        # Power is a level, so it is a line; everything else is what was gained each
        # day, so quiet days and big fight days stand out. The best day is lit.
        for key, label, h in (("merits", "Merits", mh), ("deads", "T4/T5 deads", mh),
                              ("heal_mana", "Mana used", mh), ("healed", "Units healed (resources)", mh),
                              ("mana", "Mana gathered", hist)):
            days = insights._daily(h, key)
            if key == "merits" and mh and not days:
                days = [(mh[0]["date"], mh[0]["merits"])]
            chart_list.append((f"{label} per day", charts.bar_chart(days, label=f"{label} per day")))
        chart_list.append(("Highest power", charts.line_chart(
            [(r["date"], r["power"]) for r in hist], label="Highest power")))
        extras = await insights.player_extras(ctx["season"], lord_id, info)
    linked = await auth.linked_lord_id(user["user_id"])
    elsewhere = []
    if not info.get("found") and lord_id:
        have = await insights.player_seasons(lord_id)
        elsewhere = [s for s in ctx["seasons"] if s["key"] in have]
    team = await insights.team_ranks(ctx["season"], lord_id) if info.get("found") else None
    return page(request, "player.html", user, "me" if linked == lord_id else "player",
                info=info, charts=chart_list, extras=extras, elsewhere=elsewhere, team=team, **ctx)


@app.get("/compare", response_class=HTMLResponse)
async def compare_page(request: Request):
    user = await need_user(request)
    ctx = await season_context(request)
    q = request.query_params
    clean = lambda v: "".join(ch for ch in (v or "") if ch.isdigit())[:12]
    linked = await auth.linked_lord_id(user["user_id"])
    a = clean(q.get("a")) or (str(linked) if linked else "")
    b = clean(q.get("b"))
    result, daily = None, []
    if a and b:
        result = await insights.compare(ctx["season"], a, b)
        for label, da, db_ in result.get("daily", []):
            daily.append((label, charts.duel_bars(da, db_, label=f"{label} per day")))
    return page(request, "compare.html", user, "compare", a=a, b=b, result=result, daily=daily, **ctx)


@app.get("/api/search")
async def search_api(request: Request):
    user = await current_user(request)
    if not user:
        return JSONResponse({"error": "login"}, status_code=401)
    season = data.pick_season(request.query_params.get("season"), await data.seasons())
    found = await data.search_players(season, request.query_params.get("q", ""))
    return JSONResponse([{k: e[k] for k in ("lord_id", "name", "alliance", "server")} for e in found])


@app.get("/teams", response_class=HTMLResponse)
async def teams_page(request: Request):
    user = await need_user(request)
    ctx = await season_context(request)
    info = await insights.teams(ctx["season"], ctx["window"])
    if request.query_params.get("format") == "csv":
        rows = [[t, p["lord_id"], p["name"], p["alliance"], p["power"], p["merits"], p["traded"],
                 p["deads"], p["healed"], p["mana"], p["heal_mana"]]
                for t in info["teams"] for p in info["teams"][t]["players"]]  # empty when no scans
        return csv_response(f"nvr_sun_moon_{ctx['season']}.csv",
                            ["team", "lord_id", "name", "alliance", "highest_power", "merits", "traded_merits",
                             "t4_t5_deads", "units_healed_resources", "mana_gathered", "mana_used"], rows)
    return page(request, "teams.html", user, "teams", info=info, **ctx)


@app.get("/trading", response_class=HTMLResponse)
async def trading_page(request: Request):
    user = await need_user(request)
    ctx = await season_context(request)
    servers = data.season_servers(ctx["season"])
    server = request.query_params.get("server")
    if server != "all" and server not in servers:
        server = data.season_cfg(ctx["season"])["home"]
    info = await insights.trading(ctx["season"], server)
    chart = charts.with_phone(charts.bar_chart, info["days"], width=1160, height=220, label="Traded merits per day")
    return page(request, "trading.html", user, "trading", info=info, chart=chart, server=server, servers=servers, **ctx)


@app.get("/zones", response_class=HTMLResponse)
async def zones_page(request: Request):
    user = await need_user(request)
    ctx = await season_context(request)
    zones = data.season_zones(ctx["season"])
    try:
        zone_index = int(request.query_params.get("zone", "-1"))
    except ValueError:
        zone_index = -1
    if not 0 <= zone_index < len(zones):
        # Default: the zone being fought now (the last one that has started), else the first
        started = [z for z in zones if z["start"] and not z["upcoming"]]
        zone_index = started[-1]["index"] if started else 0
    zone = zones[zone_index] if zones else None
    detail, trend_charts = None, []
    if zone:
        detail = await insights.zone_detail(ctx["season"], zone)
        for (a, b), t in zip(zone["fights"], detail["trends"]):
            label = " vs ".join(" · ".join(lb.SERVER_NAMES.get(s, s) for s in side) for side in (a, b))
            trend_charts.append((label, charts.with_phone(charts.duel_chart, t["merits"], width=560, label=f"Merits by day, {label}")))
    return page(request, "zones.html", user, "zones", zones=zones, zone=zone, detail=detail,
                zone_index=zone_index, trend_charts=trend_charts,
                result_stats=len(insights.RESULT_STATS), **ctx)


@app.get("/matchups")
async def matchups_page(request: Request):
    # Old address, kept for bookmarks
    return RedirectResponse(f"/zones?{request.url.query}", status_code=303)


def forbidden(request, user):
    log.warning("refused %s for %s (%s, level %s)", request.url.path, user["username"],
                user["user_id"], user["level"])
    return page(request, "forbidden.html", user, "", season=data.pick_season(None))


@app.get("/officer", response_class=HTMLResponse)
async def officer_page(request: Request):
    user = await need_user(request)
    if not auth.is_officer(user):
        return forbidden(request, user)
    ctx = await season_context(request)
    checks = await insights.activity_checks()
    selected = None
    try:
        event_id = int(request.query_params.get("check", "0"))
    except ValueError:
        event_id = 0
    if checks and not event_id:
        event_id = checks[0]["event_id"]
    if event_id:
        selected = await insights.activity_check(event_id)
    return page(request, "officer.html", user, "officer", checks=checks, selected=selected,
                silent=await insights.never_responds(),
                behind=await insights.behind(ctx["season"]), **ctx)


@app.get("/admin", response_class=HTMLResponse)
async def admin_page(request: Request):
    user = await need_user(request)
    if not auth.is_admin(user):
        return forbidden(request, user)
    log_rows, sessions, people = await insights.login_log()
    return page(request, "admin.html", user, "admin", log_rows=log_rows, sessions=sessions,
                people=people, done=request.query_params.get("done"),
                season=data.pick_season(None))


@app.post("/admin/logout-all")
async def admin_logout_all(request: Request):
    user = await need_user(request)
    if not auth.is_admin(user) or cross_site(request):
        return RedirectResponse("/", status_code=303)
    log.warning("log out everyone, by %s (%s)", user["username"], user["user_id"])
    await auth.end_all_sessions()
    # Ends the admin's own session too: they log in again with Discord
    return to_login()
