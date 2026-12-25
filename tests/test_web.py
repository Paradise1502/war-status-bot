"""
Checks for the website's risky little rules: time windows, who may log in,
the CSV formula guard and the shared cache. No database or Discord needed.

Run from the repo root:  python -m unittest discover tests
"""

import asyncio
import jinja2
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

import db
import lb
from web import app, auth, boards, config, data, insights


class Windows(unittest.TestCase):
    def test_one_spelling_per_window(self):
        self.assertEqual(data.canonical_window("7d"), "7d")
        self.assertEqual(data.canonical_window(" 7D "), "7d")
        self.assertEqual(data.canonical_window("season"), "season")
        self.assertEqual(data.canonical_window("2026-12-20..2026-12-18"), "2026-12-18..2026-12-20")

    def test_junk_falls_back_to_season(self):
        for junk in (None, "", "drop table", "9" * 40, "2026-13-40"):
            self.assertEqual(data.clean_window(junk), "season", junk)

    def test_custom_dates(self):
        self.assertEqual(data.window_from_form("custom", "2026-12-18", "2026-12-24"), "2026-12-18..2026-12-24")
        self.assertEqual(data.window_from_form("custom", "2026-12-18", ""), "2026-12-18")
        self.assertEqual(data.window_from_form("custom", "", ""), "season")


class Events(unittest.TestCase):
    def test_one_day_fight_windows(self):
        cfg = {"zones": [{"name": "Zone 2", "start": date(2026, 12, 18), "end": date(2026, 12, 24)}],
               "events": [{"name": "Statue fight", "day": date(2026, 12, 16), "fights": [(["375"], ["283"])]}]}
        with mock.patch.object(data, "season_cfg", lambda s: {**cfg, "matchups": []}), \
             mock.patch.object(data, "season_servers", lambda s: ["375", "283"]):
            zones = data.season_zones("x")
        fight = zones[0]
        self.assertEqual([z["name"] for z in zones], ["Statue fight", "Zone 2"])  # sorted by date
        self.assertEqual(fight["window"], "2026-12-16..2026-12-17")          # scans: that day to the next
        self.assertEqual(fight["merits_window"], "2026-12-16..2026-12-16")   # exports: that day alone
        self.assertEqual(zones[1]["window"], "2026-12-18..2026-12-24")
        self.assertEqual(zones[1]["merits_window"], "2026-12-18..2026-12-24")


class WindowDates(unittest.TestCase):
    """Which stored files a window uses (db.resolve_window_dates, bot and website)."""

    def resolve(self, dataset, window, stored=range(11, 21), season_first=date(2026, 12, 11)):
        dates = [date(2026, 12, d) for d in stored]

        async def before(_, target):
            return max((d for d in dates if d <= target), default=None)
        with mock.patch.object(db, "get_latest_dates", mock.AsyncMock(return_value=[dates[-1]])), \
             mock.patch.object(db, "get_oldest_date", mock.AsyncMock(return_value=dates[0])), \
             mock.patch.object(db, "get_period_start", mock.AsyncMock(return_value=season_first)), \
             mock.patch.object(db, "nearest_date_on_or_before", before):
            base, end, label = asyncio.run(db.resolve_window_dates(dataset, window))
        return base and base.day, end and end.day, label

    def test_exports_count_the_first_day(self):
        self.assertEqual(self.resolve("sos3b_s375", "2026-12-18..2026-12-24")[:2], (17, 20))
        self.assertEqual(self.resolve("sos3b_s375", "2026-12-18")[:2], (17, 20))
        self.assertEqual(self.resolve("sos3b_s375", "2026-12-16..2026-12-16")[:2], (15, 16))
        self.assertEqual(self.resolve("sos3b_s375", "1d"), (19, 20, "Last 1 day · 2026-12-20"))

    def test_scans_start_on_their_own_day(self):
        self.assertEqual(self.resolve("sos3b", "2026-12-18..2026-12-24")[:2], (18, 20))

    def test_window_from_the_season_start_is_the_whole_export(self):
        self.assertEqual(self.resolve("sos3b_s375", "2026-12-11")[:2], (None, 20))
        self.assertEqual(self.resolve("sos3b_s375", "30d")[:2], (None, 20))
        # The first stored export is late: the days before it are unknown
        self.assertEqual(self.resolve("sos3b_s375", "2026-12-12", stored=(13, 14))[:2], (13, 14))

    def test_zone_without_an_export_yet(self):
        self.assertEqual(self.resolve("sos3b_s375", "2026-12-21..2027-01-01")[:2], (None, None))


class CommandArguments(unittest.TestCase):
    def parse(self, *args):
        with mock.patch.dict(lb.SERVER_NAMES, {"60": "DICE", "375": "NVR"}):
            opts, _ = lb.parse_args(args, ["sos8"], "sos8")
        return opts["server"], opts["limit"]

    def test_small_server_numbers(self):
        self.assertEqual(self.parse("60", "50"), ("60", 50))
        self.assertEqual(self.parse("50", "60"), ("60", 50))
        self.assertEqual(self.parse("60"), ("375", 60))          # alone it's a count
        self.assertEqual(self.parse("375", "60"), ("375", 60))
        self.assertEqual(self.parse("dice", "60"), ("60", 60))


class ZoneFinished(unittest.TestCase):
    def finished(self, today, newest):
        zone = {"end": date(2026, 12, 24), "servers": ["375"]}
        fake = mock.Mock(wraps=date)
        fake.today.return_value = today
        with mock.patch.object(insights, "date", fake), \
             mock.patch.object(db, "get_latest_dates", mock.AsyncMock(return_value=[newest])):
            return asyncio.run(insights._zone_finished("sos3b", zone))

    def test_waits_for_the_last_export(self):
        self.assertFalse(self.finished(date(2026, 12, 24), date(2026, 12, 24)))   # last day still running
        self.assertFalse(self.finished(date(2026, 12, 25), date(2026, 12, 23)))   # its export isn't in yet
        self.assertTrue(self.finished(date(2026, 12, 25), date(2026, 12, 24)))
        self.assertTrue(self.finished(date(2026, 12, 27), date(2026, 12, 23)))    # never arrived: don't wait forever


class DiscordSlow(unittest.TestCase):
    def test_timeout_counts_as_discord_down(self):
        class Slow:
            def get(self, *a, **k): return self
            async def __aenter__(self): raise TimeoutError
            async def __aexit__(self, *a): pass
        with mock.patch.object(auth, "http", Slow), self.assertRaises(auth.DiscordUnavailable):
            asyncio.run(auth._get_json("https://discord.test", {}))


class Pages(unittest.TestCase):
    def test_progress_still_reads_merits(self):
        # A parameter once shadowed data.merits_window inside progress() and broke Progress
        async def run():
            with mock.patch.object(data, "data_version", mock.AsyncMock(return_value="v")), \
                 mock.patch.object(data, "scan_window", mock.AsyncMock(return_value={"error": "none"})), \
                 mock.patch.object(data, "merits_window", mock.AsyncMock(return_value=(None, None))) as mw:
                data._cache.clear()
                await data.progress("sos8", "season", ["1234567"], "2026-12-15..2026-12-16")
            return mw
        mw = asyncio.run(run())
        self.assertTrue(mw.called)
        self.assertEqual(mw.call_args.args[2], "2026-12-15..2026-12-16")


class ZoneMerits(unittest.TestCase):
    def test_zone_before_start_shows_no_merits(self):
        # Only the season's first export exists: a zone window can't resolve. The bot's
        # season-to-date fallback must not leak into zones (strict), but stays elsewhere.
        async def run(strict):
            with mock.patch.object(data, "data_version", mock.AsyncMock(return_value="v")), \
                 mock.patch.object(data.db, "get_latest_dates", mock.AsyncMock(return_value=[date(2026, 12, 11)])), \
                 mock.patch.object(data, "resolve_window_dates", mock.AsyncMock(return_value=(None, None, "Not enough history"))), \
                 mock.patch.object(data.db, "materialize_period", mock.AsyncMock(return_value=[["Lord ID"], ["1"]])), \
                 mock.patch.object(data, "exclusions", mock.AsyncMock(return_value=set())):
                data._cache.clear()
                return await data.merits_window("375", "sos3b", "2026-12-18..2026-12-24", strict=strict)
        self.assertIsNone(asyncio.run(run(True))[0])
        self.assertIsNotNone(asyncio.run(run(False))[0])


class ZoneCurrentPower(unittest.TestCase):
    def test_shows_how_far_each_side_is_down(self):
        side = {"merits": 736, "deads": 0, "healed": 0, "heal_mana": 32, "power": 100, "power_now": 75}
        # Importing the page runs its body, so let page-only names be blank here
        env = app.templates.env.overlay(undefined=jinja2.ChainableUndefined)
        page = env.from_string('{% from "zones.html" import duel_rows %}{{ duel_rows(s, s) }}').render(s=side)
        self.assertEqual(page.count("25 down · 25%"), 2)


class ZoneStatsFromExports(unittest.TestCase):
    def test_deads_power_without_a_scan(self):
        from web import insights
        table = [["Historical Highest Power", "Total Merits", "Enemy Merits", "T4 Deaths", "T5 Deaths",
                  "T4 Healed", "T5 Healed", "Current Power"],
                 [60_000_000, 10, 8, 1, 2, 3, 4, 45_000_000],
                 [10_000_000, 99, 99, 99, 99, 99, 99, 99]]  # under 50M: left out
        async def run():
            with mock.patch.object(data, "data_version", mock.AsyncMock(return_value="v")), \
                 mock.patch.object(data, "scan_window", mock.AsyncMock(return_value={"error": "no scan"})), \
                 mock.patch.object(data, "season_servers", lambda s: ["375"]), \
                 mock.patch.object(data, "merits_window", mock.AsyncMock(return_value=(table, "w"))):
                data._cache.clear()
                return await insights.server_stats("sos3b", "2026-12-18..2026-12-24")
        s = asyncio.run(run())[0]["375"]
        self.assertEqual((s["deads"], s["healed"], s["power"], s["players"], s["merits"], s["power_now"]),
                         (3, 7, 60_000_000, 1, 10, 45_000_000))


class ZonePreview(unittest.TestCase):
    def test_upcoming_zone_shows_the_season_and_the_last_meeting(self):
        us, them = ["375", "345"], ["269", "283"]
        zone = lambda i, name, upcoming, fights: {"index": i, "name": name, "label": name, "start": date(2026, 12, 16),
                                                  "upcoming": upcoming, "fights": fights, "window": name, "merits_window": name}
        zones = [zone(0, "Statue", False, [(them, us)]), zone(1, "Zone 2", False, [(us, ["60", "620"])]),
                 zone(2, "Zone 3", True, [(us, them)])]
        async def stats(season, window, merits_window=None):
            per = {"season": {"375": {"merits": 9, "players": 1}}, "Statue": {"375": {"merits": 2}, "269": {"merits": 5}}}
            return per[window], {"error": "no scan"}, None
        with mock.patch.object(data, "season_zones", lambda s: zones), \
             mock.patch.object(insights, "server_stats", stats), \
             mock.patch.object(insights, "_top_merits", mock.AsyncMock(return_value=[])):
            fight = asyncio.run(insights.zone_detail("sos3b", zones[2]))["fights"][0]
        self.assertEqual((fight["a"]["merits"], fight["b"]["merits"]), (9, 0))
        self.assertEqual((fight["last"]["name"], fight["last"]["a"], fight["last"]["b"]), ("Statue", 2, 5))

    def test_first_day_of_a_zone_still_shows_the_preview(self):
        zone = {"index": 0, "start": date.today(), "end": date.today(), "upcoming": False, "servers": ["375"],
                "window": "w", "merits_window": "w"}
        with mock.patch.object(insights, "server_stats", mock.AsyncMock(return_value=({}, {}, None))), \
             mock.patch.object(insights, "zone_preview", mock.AsyncMock(return_value="preview")):
            self.assertEqual(asyncio.run(insights.zone_detail("sos3b", zone)), "preview")


class ZoneChart(unittest.TestCase):
    def test_a_late_or_incomplete_export_is_not_a_drop(self):
        d1, d2, d3 = date(2026, 12, 18), date(2026, 12, 19), date(2026, 12, 20)
        by_day = {d1: {"375": 10, "60": 20, "620": 5}, d2: {"375": 15, "60": 3}, d3: {"375": 18, "60": 30, "620": 9}}
        self.assertEqual(insights._filled_days(by_day, ["375"], ["60", "620"]),
                         [(d1, 10, 25), (d2, 15, 25), (d3, 18, 39)])


class StaticFiles(unittest.TestCase):
    def test_stylesheet_address_follows_its_content(self):
        # Browsers keep static files for a day: a changed file needs a new address
        with mock.patch.object(app, "HERE", Path(tempfile.mkdtemp())):
            (app.HERE / "static").mkdir()
            css = app.HERE / "static" / "site.css"
            css.write_text("a{}")
            first = app.asset("site.css")
            self.assertEqual(first, app.asset("site.css"))
            css.write_text("b{}")
            self.assertNotEqual(first, app.asset("site.css"))


class Dates(unittest.TestCase):
    def test_labels_read_like_dates(self):
        self.assertEqual(app.nice_dates("Last 7 days · 2026-12-14 → 2026-12-20"), "Last 7 days · 14 Dec → 20 Dec")
        self.assertEqual(app.nice_dates(None), "")


class Ids(unittest.TestCase):
    def test_parse_ids(self):
        self.assertEqual(data.parse_ids("10794959, 4446697;10794959\n12 abc"), ["10794959", "4446697"])
        self.assertEqual(len(data.parse_ids(" ".join(str(10000 + i) for i in range(50)))),
                         config.MAX_PROGRESS_IDS)


class Access(unittest.TestCase):
    def roles(self, *r):
        return [str(x) for x in r]

    def test_officers_only(self):
        with mock.patch.object(config, "ACCESS", "officers"), mock.patch.object(config, "TESTER_IDS", {42}):
            self.assertEqual(auth.access_level(1, self.roles(config.ROLE_ADMIN)), "admin")
            self.assertEqual(auth.access_level(1, self.roles(config.ROLE_OFFICER)), "officer")
            self.assertIsNone(auth.access_level(1, self.roles(config.ROLE_MEMBER)))
            self.assertEqual(auth.access_level(42, self.roles(config.ROLE_MEMBER)), "member")  # tester
            self.assertIsNone(auth.access_level(42, None))  # not in the server at all
            self.assertIsNone(auth.access_level(1, []))

    def test_open_to_members(self):
        with mock.patch.object(config, "ACCESS", "members"):
            self.assertEqual(auth.access_level(1, self.roles(config.ROLE_MEMBER)), "member")
            self.assertIsNone(auth.access_level(1, self.roles(123)))


class Csv(unittest.TestCase):
    def test_formula_guard(self):
        self.assertEqual(app._csv_safe("=HYPERLINK(1)"), "'=HYPERLINK(1)")
        self.assertEqual(app._csv_safe("-5"), "'-5")
        self.assertEqual(app._csv_safe("Blink"), "Blink")
        self.assertEqual(app._csv_safe(-5), -5)


class MeritsToMana(unittest.TestCase):
    def test_ranking(self):
        head = ["Character ID", "Character Name", "Historical Highest Power", "Total Merits", "T5 Healed", "T4 Healed"]
        rows = [["1", "Frugal", "60000000", "2000000", "200000", "0"],     # 2M merits on 12M mana
                ["2", "Spender", "60000000", "2000000", "2000000", "0"],   # 2M on 120M
                ["3", "No merits", "60000000", "0", "200000", "0"],
                ["4", "No mana", "60000000", "9000000", "0", "1"]]         # would be 60,000,000%
        with mock.patch.object(data, "merits_stack", mock.AsyncMock(return_value=([head] + rows, ["375"], ""))):
            board = boards.get("manaratio")
            res = asyncio.run(boards._rank(board, "sos3b", "season", "375", True, 0))
        self.assertEqual([(e["name"], app.board_value(e["value"], board)) for e in res["entries"]],
                         [("Frugal", "16.67%"), ("Spender", "1.67%"), ("No merits", "0.00%")])
        self.assertEqual((res["entries"][0]["merits"], res["entries"][0]["mana"]), (2_000_000, 12_000_000))


class SeasonTotal(unittest.TestCase):
    def test_counts_the_whole_season(self):
        rows = {"375": {"merits": 5, "players": 1}, "60": {"merits": 9, "players": 1}}
        stats = mock.AsyncMock(return_value=(rows, {}, "Season to date"))
        with mock.patch.object(insights, "server_stats", stats):
            total = asyncio.run(insights.season_total("sos3b"))
        stats.assert_awaited_once_with("sos3b", "season", "season")
        self.assertEqual([r["servers"][0]["id"] for r in total["table"]], ["60", "375"])  # best merits first


class DiscordCard(unittest.TestCase):
    INFO = {"id": "1", "name": "Dana O'Neil", "server": "375", "highest_power": 100_000_000, "ranks": [],
            "scan_history": [{"date": date(2026, 12, 20)}], "merits_history": []}

    def test_ratio_and_troop_split(self):
        info = {**self.INFO, "ranks": [{"rank": 3, "board": {"key": "efficiency"}}],
                "merits_history": [{"date": date(2026, 12, 22), "merits": 10_000_000, "deads": 0, "heal_mana": 0}],
                "troops": {"infantry": 7_500_000, "cavalry": 0, "archer": 0, "magic": 2_500_000}}
        card = insights._discord_card("sos3b", info)
        self.assertEqual(card["boxes"][1], {"label": "Merit ratio", "value": "10.0%", "rank": 3})  # Felix's own example
        self.assertEqual([t["share"] for t in card["troops"]], [75, 0, 0, 25])
        self.assertIn("22 Dec 2026", card["sub"])

    def test_player_without_an_export(self):
        card = insights._discord_card("sos3b", self.INFO)
        self.assertEqual([b["value"] for b in card["boxes"]], [lb.fmt(100_000_000), "–", "–", "–"])
        self.assertEqual({t["share"] for t in card["troops"]}, {0})
        self.assertIn("20 Dec 2026", card["sub"])


class Cache(unittest.TestCase):
    def test_visitors_share_one_build(self):
        calls = 0

        async def build():
            nonlocal calls
            calls += 1
            await asyncio.sleep(0.05)
            return "page"

        async def run():
            with mock.patch.object(data, "data_version", mock.AsyncMock(return_value="v1")):
                data._cache.clear()
                results = await asyncio.gather(*[data.cached(("test",), build) for _ in range(10)])
                again = await data.cached(("test",), build)
            return results, again

        results, again = asyncio.run(run())
        self.assertEqual(results, ["page"] * 10)
        self.assertEqual(again, "page")
        self.assertEqual(calls, 1)


if __name__ == "__main__":
    unittest.main()


def test_daily_spreads_scan_gaps():
    from datetime import date
    from web import insights
    hist = [{"date": date(2026, 12, 20), "mana": 0}, {"date": date(2026, 12, 24), "mana": 400},
            {"date": date(2026, 12, 25), "mana": 450}]
    assert insights._daily(hist, "mana") == [
        (date(2026, 12, 21), 100), (date(2026, 12, 22), 100), (date(2026, 12, 23), 100),
        (date(2026, 12, 24), 100), (date(2026, 12, 25), 50)]
