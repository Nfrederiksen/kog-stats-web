"""Render isolated fixture data without changing any published game."""

import json
import runpy
import shutil
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class GameCentreTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.data = self.root / "docs/data"
        (self.data / "30-31/playbyplay").mkdir(parents=True)
        (self.root / "site").mkdir()
        for name in ("render.py", "stories.json", "layout.html", "colors.html"):
            shutil.copy(ROOT / "site" / name, self.root / "site")
        self.save("seasons", [{"key": "30-31", "label": "2030-31"}])
        self.fixture = {
            "matchId": 901,
            "opponent": "Visitors",
            "location": "Home court",
            "homeOrAway": "home",
            "tipoff": "2030-10-10T18:00:00+02:00",
            "status": "upcoming",
        }

    def save(self, name, data):
        (self.data / (name + ".json")).write_text(json.dumps(data))

    def render(self, games):
        self.save("30-31/kog_schedule", games)
        runpy.run_path(str(self.root / "site/render.py"))
        return (self.root / "docs/index.html").read_text()

    def test_season_boundaries(self):
        page = self.render([self.fixture])
        self.assertIn("Game 01", page)
        self.assertIn("2030–31", page)
        self.assertNotIn("Latest result", page)
        self.assertIn("docs/data/30-31/opponent_colors.json", page)
        page = self.render(
            [
                dict(
                    self.fixture,
                    status="played",
                    kogScore=65,
                    opponentScore=61,
                    result="win",
                    pointDiff=4,
                )
            ]
        )
        self.assertIn("Season complete", page)
        self.assertIn("KOG won by 4 points", page)
        self.assertIn("Play-by-play is unavailable", page)
        self.assertNotIn("Coach debrief", page)

    def test_game_without_editorial_and_return_fixture_scout(self):
        first = dict(
            self.fixture,
            status="played",
            kogScore=3,
            opponentScore=2,
            result="win",
            pointDiff=1,
        )
        second = dict(self.fixture, matchId=902, tipoff="2031-02-01T18:00:00+01:00")
        self.save(
            "30-31/playbyplay/game_901",
            dict(
                first,
                rosters={"KOG": {"00": "A Player"}, "Opponent": {"9": "B Player"}},
                events=[
                    [1, "3-0", "00", "KOG", "3p"],
                    [2, "3-2", "9", "Opponent", "2p"],
                ],
            ),
        )
        page = self.render([first, second])
        self.assertIn("KOG won by 1 point.", page)
        self.assertIn('data-player="0,KOG,00"', page)
        self.assertIn("Game totals", page)
        self.assertNotIn("Coach debrief", page)
        self.assertIn("Game 02", page)
        scout = {
            "seasonKey": "30-31",
            "opponent": "Visitors",
            "summary": "First scout",
            "players": [],
            "plan": [],
            "source": "Test",
        }
        self.save(
            "opponent_scouts", [scout, dict(scout, matchId=902, summary="Return scout")]
        )
        page = self.render([first, second])
        matchup = page.split('id="scout"')[1].split("</section>")[0]
        self.assertIn("Return scout", matchup)
        recap = page.split('id="g0"')[1].split("</section>")[0]
        self.assertIn("First scout", recap)
        self.assertNotIn("Return scout", recap)

    def test_archive_has_its_own_games_colors_and_emp_timeline(self):
        self.save(
            "seasons",
            [
                {"key": "30-31", "label": "2030-31"},
                {
                    "key": "29-30",
                    "label": "2029-30",
                    "record": "1W-0L",
                    "gamesPlayed": 1,
                    "gamesScheduled": 1,
                },
            ],
        )
        (self.data / "29-30/playbyplay").mkdir(parents=True)
        game = dict(
            self.fixture,
            matchId=800,
            homeOrAway="away",
            opponent="Past team",
            tipoff="2029-12-01T18:00:00+01:00",
            status="played",
            kogScore=3,
            opponentScore=2,
            result="win",
            pointDiff=1,
        )
        self.save("29-30/kog_schedule", [game])
        self.save(
            "29-30/playbyplay/game_800",
            dict(
                game,
                timeline=[
                    {"kind": "period"},
                    {
                        "period": 1,
                        "kind": "score",
                        "side": "Opponent",
                        "player": "One",
                        "playerNumber": "8",
                        "score": "0-1",
                        "rawType": 106,
                    },
                    {
                        "period": 2,
                        "kind": "score",
                        "side": "Opponent",
                        "player": "Two",
                        "playerNumber": "8",
                        "score": "0-2",
                        "rawType": 106,
                    },
                    {
                        "period": 3,
                        "kind": "foul",
                        "side": "Opponent",
                        "player": "Three",
                        "playerNumber": "",
                        "score": "0-2",
                        "rawType": 111,
                    },
                    {
                        "period": 4,
                        "kind": "score",
                        "side": "KOG",
                        "player": "Shooter",
                        "playerNumber": "00",
                        "score": "3-2",
                        "rawType": 103,
                    },
                ],
            ),
        )
        home = self.render([self.fixture])
        archive = (self.root / "docs/season-29-30.html").read_text()
        self.assertIn('href="season-29-30.html"', home)
        self.assertNotIn("Past team", home)
        self.assertIn('data-season="29-30" aria-current="page"', archive)
        self.assertIn('href="legacy.html#season=29-30"', archive)
        self.assertIn("docs/data/29-30/opponent_colors.json", archive)
        self.assertIn("2029–30 Wrapped", archive)
        self.assertIn('href="#played" data-tab="games"', archive)
        log = json.JSONDecoder().raw_decode(archive.split("const DATA=")[1])[0]["logs"][
            0
        ]
        self.assertEqual(log["events"][-1], [4, "2-3", "00", "KOG", "3p"])
        self.assertEqual(
            set(log["rosters"]["Opponent"].values()), {"One", "Two", "Three"}
        )
        self.assertEqual(len({event[2] for event in log["events"][:3]}), 3)
