"""
web/app.py: the NVR Stats website.

Run locally:   uvicorn web.app:app --reload        (from the repo root)
On Railway:    uvicorn web.app:app --host 0.0.0.0 --port $PORT

Every page except the login pages needs a Discord login with the right role
(see web/auth.py). The website only reads bot data; its only writes are its
own login sessions and login log.
"""

import csv
import io
import logging
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

import db
import lb
from web import auth, boards, config, data

log = logging.getLogger("nvr-web")
HERE = Path(__file__).parent


@asynccontextmanager
async def lifespan(app):
    # Every connection starts read-only; auth._write opts in for its own tables.
    await db.init_pool_only(config.DATABASE_URL,
                            server_settings={"default_transaction_read_only": "on"})
    yield
    await auth.close_http()
    await db.close_db()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")
templates = Jinja2Templates(directory=HERE / "templates")


# ---------------------------------------------------------------------------
# Formatting helpers for templates
# ---------------------------------------------------------------------------

def fmt(n):
    if n is None:
        return "–"
    return lb.fmt(int(n))


def full(n):
    return "–" if n is None else f"{int(n):,}"


def signed(n):
    if n is None:
        return "–"
    return ("+" if n > 0 else "") + lb.fmt(int(n))


templates.env.filters.update(fmt=fmt, full=full, signed=signed,
                             dollars=lambda n: f"${data.mana_dollars(n or 0):,}",
                             server=lambda s: lb.server_label(str(s)) if s else "")


@app.middleware("http")
async def security_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "same-origin"
    response.headers["X-Robots-Tag"] = "noindex, nofollow"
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


def page(request, name, user, active, **ctx):
    return templates.TemplateResponse(request, name, {
        "user": user, "active": active, "avatar": auth.avatar_url(user),
        "is_officer": auth.is_officer(user), "is_admin": auth.is_admin(user), **ctx,
    })


async def season_context(request):
    season = data.pick_season(request.query_params.get("season"))
    window = data.window_from_form(request.query_params.get("window"),
                                   request.query_params.get("from"),
                                   request.query_params.get("to"))
    return {
        "season": season,
        "seasons": await data.seasons(),
        "window": window,
        "window_choice": request.query_params.get("window") or "season",
        "window_choices": data.WINDOW_CHOICES,
        "date_from": request.query_params.get("from") or "",
        "date_to": request.query_params.get("to") or "",
    }


def csv_response(filename, header, rows):
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(header)
    writer.writerows(rows)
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

    level = auth.level_from_roles(roles) if roles is not None else None
    if not level or not auth.level_allowed(level):
        await auth.log_login(user, level, "refused")
        response = RedirectResponse(f"/no-access?level={level or 'none'}", status_code=303)
        response.delete_cookie(auth.STATE_COOKIE)
        return response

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


@app.post("/logout")
async def logout(request: Request):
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
    user = await current_user(request)
    if not user:
        return to_login()
    ctx = await season_context(request)
    info = await data.overview(ctx["season"])
    cfg = info["season"]
    today = date.today()
    day = total_days = None
    if cfg["start"] and cfg["end"]:
        total_days = (cfg["end"] - cfg["start"]).days + 1
        day = min(max((today - cfg["start"]).days + 1, 0), total_days)
    return page(request, "overview.html", user, "overview", info=info,
                day=day, total_days=total_days, **ctx)


@app.get("/leaderboards", response_class=HTMLResponse)
async def leaderboards_page(request: Request):
    user = await current_user(request)
    if not user:
        return to_login()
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
    active = "troops" if board["group"] == "Troop merits" else "leaderboards"
    return page(request, "leaderboards.html", user, active,
                board=board, groups=boards.groups(), result=result, shown=shown,
                top_value=top_value, server=server, servers=servers, top=top, limit=limit,
                **ctx)


@app.get("/progress", response_class=HTMLResponse)
async def progress_page(request: Request):
    user = await current_user(request)
    if not user:
        return to_login()
    ctx = await season_context(request)
    q = request.query_params
    linked = await auth.linked_lord_id(user["user_id"])
    ids_text = q.get("ids")
    if ids_text is None:
        ids_text = linked or ""
    ids = data.parse_ids(ids_text)
    result = await data.progress(ctx["season"], ctx["window"], ids) if ids else None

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

