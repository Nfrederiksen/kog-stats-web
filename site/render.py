"""Build the mobile game centre from the same feeds as legacy.html."""

import collections
import datetime as dt
import json
from html import escape
from pathlib import Path
from urllib.parse import quote

project = Path(__file__).resolve().parent
docs = project.parent / "docs"


def load(key, default=None):
    path = docs / "data" / (key + ".json")
    if not path.exists() and default is not None:
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def img(p):
    return "assets/" + p + ".png"


seasons = load("seasons")
current = seasons[0]["key"]
pages = {
    s["key"]: "./" if s["key"] == current else f"season-{s['key']}.html"
    for s in seasons
}


def emp_ledger(game, source):
    """Adapt Legacy's KOG-first EMP timeline without changing its published data."""
    actions = {103: "3p", 104: "2p", 106: "Mål", 108: "Timeout", 109: "P", 111: "U"}
    rosters = {"KOG": {}, "Opponent": {}}
    participants = {"KOG": [], "Opponent": []}
    events = []
    ids = {}

    def player_key(side, number, name):
        if not name:
            return ""
        # A jersey can be missing or shared. Only its numeric part is shown.
        identity = (side, name)
        if identity not in ids:
            key = (
                number
                if number and number not in rosters[side]
                else f"{number}:{len(rosters[side])}"
            )
            ids[identity] = key
            rosters[side][key] = name
        return ids[identity]

    for e in source["timeline"]:
        if e["kind"] == "period":
            continue
        side = e["side"]
        number = player_key(side, e["playerNumber"], e["player"])
        score = e["score"]
        if game["homeOrAway"] == "away":
            score = "-".join(reversed(score.split("-")))
        events.append([e["period"], score, number, side, actions[e["rawType"]]])

    # Some participants appear in the official lineup without any events.
    summary = project.parent / "data/processed" / f"game_{game['matchId']}_summary.json"
    if summary.exists() and game.get("opponentTeamId"):
        for team in json.loads(summary.read_text())["teamStats"]:
            side = "Opponent" if team["teamId"] == game["opponentTeamId"] else "KOG"
            for m in team["roster"]:
                if m["type"] == "player" and (m["played"] or m["starter"]):
                    participants[side].append(player_key(side, m["number"], m["name"]))
    if events:
        final = events[-1][1].split("-")
        expected = [game["kogScore"], game["opponentScore"]]
        if game["homeOrAway"] == "away":
            expected.reverse()
        assert list(map(int, final)) == expected, game["matchId"]
    return {
        "matchId": game["matchId"],
        "opponent": game["opponent"],
        "homeOrAway": game["homeOrAway"],
        "events": events,
        "rosters": rosters,
        "participants": participants,
    }


def season_tabs(selected):
    links = []
    for item in seasons:
        key = item["key"]
        active = ' aria-current="page"' if key == selected else ""
        record = item.get("record", "").replace("-", " · ")
        links.append(
            f'<a href="{pages[key]}" data-season="{key}"{active}><b>{item["label"].replace("-", "–")}</b><small>{record}</small></a>'
        )
    return (
        '<div class="season-tabs" role="group" aria-label="Choose season">'
        + "".join(links)
        + "</div>"
    )


def season_select(selected, view):
    options = []
    for item in seasons:
        key = item["key"]
        active = " selected" if key == selected else ""
        destination = (
            "played"
            if view == "games"
            and item.get("gamesPlayed")
            and item.get("gamesPlayed") == item.get("gamesScheduled")
            else view
        )
        options.append(
            f'<option value="{pages[key]}#{destination}"{active}>{item["label"].replace("-", "–")}</option>'
        )
    return (
        '<select class="season-select" aria-label="Choose season">'
        + "".join(options)
        + "</select>"
    )


def render(season):
    key_now = season["key"]
    legacy = "legacy.html#season=" + key_now
    label_now = season["label"].replace("-", "–")
    S = load(key_now + "/kog_schedule")
    P = sorted(load(key_now + "/kog_players", []), key=lambda p: -p["totalPoints"])
    G = [g for g in S if g["status"] == "played"]
    U = [g for g in S if g["status"] == "upcoming"]

    def ledger(g):
        d = load(f"{key_now}/playbyplay/game_{g['matchId']}", {})
        if d:
            assert (
                d["matchId"] == g["matchId"] and d["homeOrAway"] == g["homeOrAway"]
            ), g["matchId"]
        if d.get("timeline"):
            return emp_ledger(g, d)
        if d.get("rosters") and d.get("events"):
            return {**d, "opponent": g["opponent"]}
        return {
            "rosters": {"KOG": {}, "Opponent": {}},
            "events": [],
            "opponent": g["opponent"],
        }

    D = [ledger(g) for g in G]
    logged = sum(bool(d["events"]) for d in D)
    partial = logged < len(G)
    wrapped_label = "2025–26" if key_now == current and U else label_now

    def coverage():
        if not partial:
            return
        total = sum(p["totalPoints"] for p in P)
        scored = sum(g["kogScore"] for g in G)
        note = (
            f" Player totals add up to {total} points, while game scores total {scored}."
            if P and total != scored
            else ""
        )
        add(
            f'<p class="coverage">Play-by-play covers {logged} of {len(G)} games. Player records and runs use available logs.{note}</p>'
        )

    def game_target(i):
        return ("play" if D[i]["events"] else "g") + str(i)

    R = {r["matchId"]: r for r in load("game_reviews", []) if r["seasonKey"] == key_now}
    scouts = [r for r in load("opponent_scouts", []) if r["seasonKey"] == key_now]

    def scout(g):
        # Older opponent-only scouts belong to the first meeting.
        for r in scouts:
            if r.get("matchId") == g["matchId"] and r["opponent"] == g["opponent"]:
                return r
        first = next(x for x in S if x["opponent"] == g["opponent"])
        if first == g:
            return next(
                (
                    r
                    for r in scouts
                    if not r.get("matchId") and r["opponent"] == g["opponent"]
                ),
                None,
            )

    def story(g):
        margin = abs(g["pointDiff"])
        result = "won" if g["result"] == "win" else "lost"
        text = (
            f"KOG {result} by {margin} point{'s' if margin != 1 else ''}."
            if margin
            else "The teams finished level."
        )
        return stories.get(
            str(g["matchId"]),
            [
                f"{short(g)} · {date(g)}",
                text,
            ],
        )

    stories = json.loads((project / "stories.json").read_text())
    out = [
        (project / "layout.html")
        .read_text()
        .replace("Game centre</title>", f"{label_now} · Game centre</title>")
    ]

    def add(s):
        out.append(s)

    def page(key, nav, back=""):
        if key == "home":
            add(
                f'<section id="home" data-tab="home"><header><a href="#home"><img src="{img("team-logo")}" alt=""><span><strong>Kungsholmen OG</strong><span class="cap a">{label_now}</span></span></a><a href="{legacy}" class="legacy">Legacy ↗</a></header>'
            )
            add(season_tabs(key_now))
            return
        picker = (
            season_select(key_now, key)
            if not back or key in ("heat", "colors")
            else f'<span class="cap a">{wrapped_label if key == "wrapped" else label_now}</span>'
        )
        add(
            f'<section id="{key}" data-tab="{nav}"><header>'
            + (
                f'<a href="#{back}" class="a">{("Schedule" if back == "games" else "Results" if back == "played" else back.title())}</a>'
                if back
                else f'<a href="#home"><img src="{img("team-logo")}" alt=""> <strong>Kungsholmen OG</strong></a>'
            )
            + picker
            + "</header>"
        )

    def end(close=""):
        add(
            f'<footer>KOG · {label_now} <a href="{legacy}" class="legacy">Legacy ↗</a></footer>{close}</section>'
        )

    def head(title, link="", label=""):
        add(
            f'<div class="row head"><h2>{title}</h2>'
            + (f'<a class="link" href="#{link}">{label}</a>' if link else "")
            + "</div>"
        )

    def nums(items):
        add(
            '<div class="nums">'
            + "".join(
                f'<div><div class="num">{v}</div><small>{k}</small></div>'
                for k, v in items
            )
            + "</div>"
        )

    def short(g):
        name = g["opponent"].replace("KFUM ", "")
        if name == "Kungsholmen NY":
            return "KNY"
        return name.split(" ")[0]

    def date(g):
        return (
            dt.datetime.fromisoformat(g["tipoff"])
            .strftime("%a %d %b")
            .replace(" 0", " ")
        )

    def res(g):
        return (
            ('<span class="mint">W' if g["result"] == "win" else '<span class="red">L')
            + "</span> &nbsp;"
            + str(g["kogScore"])
            + "–"
            + str(g["opponentScore"])
        )

    def line(url, left, right, sub=""):
        add(
            f'<a href="#{url}" class="line"><span>{left}<small>{sub}</small></span><b>{right}</b></a>'
        )

    def hero():
        if not U:
            add(
                f'<div class="hero finale"><div class="cap">Season complete · {len(G)} games</div><h1>{label_now} Wrapped</h1><div class="actions"><a href="#wrapped">Highlights ▶</a><a href="#played">All games →</a></div></div>'
            )
            return
        g = U[0]
        add(
            f"""<div class="hero"><svg width="270" height="300" viewBox="0 0 270 300" fill="none" stroke="#f4dcff" stroke-width="1.7"><path d="M12 12H258V288H12Z M83 12V112H187V12 M12 267H258 M110 33H160 M25 12V79 A111 111 0 0 0 245 79 V12"/><circle cx="135" cy="112" r="32"/><circle cx="135" cy="44" r="9"/><circle cx="135" cy="267" r="31"/></svg><div class="row cap"><span>Up next &nbsp; / &nbsp; {g["homeOrAway"]}</span><span>Game {len(G) + 1:02}</span></div><h1>{g["opponent"]}</h1><p><b>{date(g)} &nbsp; · &nbsp; {g["tipoff"][11:16]}</b></p><p>{g["location"]}</p><div class="actions"><a href="#scout">View matchup</a><a href="#games">📅 Schedule</a></div></div>"""
        )

    def margin_chart():
        if not G:
            return
        add(
            '<div class="margins"><div class="row"><h3>Point margin</h3><small>All games · KOG</small></div><div class="bars">'
        )
        scale = 66 / max(1, max(abs(g["pointDiff"]) for g in G))
        for i, g in enumerate(G):
            v = g["pointDiff"]
            add(
                f'<a href="#{game_target(i)}" class="{"plus" if v > 0 else "minus"}" style="--h:{abs(v) * scale}px" aria-label="{short(g)}, {v:+} points, open game"><i></i><b>{v:+}</b><small>{short(g)[:3].upper()}</small></a>'
            )
        add("</div></div>")

    def box(d, side):
        b = collections.defaultdict(lambda: [0] * 5)
        for n in d.get("participants", d.get("starters", {})).get(side, []):
            b[n]
        for e in d["events"]:
            if len(e) != 5 or e[3] != side or not e[2]:
                continue
            row = b[e[2]]
            t = e[4]
            if t in ["2p", "3p", "Mål"]:
                row[["2p", "3p", "Mål"].index(t)] += 1
                row[4] += {"2p": 2, "3p": 3, "Mål": 1}[t]
            if t in ["P", "DI", "T", "FL", "U"]:
                row[3] += 1
        return {
            d["rosters"][side][n]: v for n, v in b.items() if n in d["rosters"][side]
        }

    def trophy():
        return """<svg class="cup" viewBox="0 0 160 148" aria-hidden="true" fill="none" stroke-linejoin="round" stroke-linecap="round">
     <path fill="#fff" opacity=".12" d="M22 133L40 86L3 77L44 65L13 18L62 46L78 3L97 39L148 16L121 60L157 65L120 89L156 121L109 113L100 146L72 119Z"/>
     <path stroke="#8ffcd6" stroke-width="3" d="M16 101l16 -7M27 107l11 -6M121 35l12 -14M131 40l13 -9"/>
     <path fill="#fff4b0" d="M28 27l3 10 10 3-10 3-3 10-3-10-10-3 10-3zm111 49 3 10 11 4-11 3-3 11-3-11-10-3 10-4zM52 5l2 7 7 2-7 2-2 7-2-7-7-2 7-2Z"/>
     <g transform="rotate(10 86 83)" stroke="#211934" stroke-width="3.3">
     <path d="M67 70H34Q37 98 68 100M100 70H133Q131 98 99 100" stroke-width="10"/>
     <path d="M67 70H34Q37 98 68 100M100 70H133Q131 98 99 100" stroke="#ffd060" stroke-width="4"/>
     <path fill="#ffb434" d="M51 62Q51 96 76 103V113L61 120V128H108V120L92 113V103Q117 97 117 62Z"/>
     <path fill="#e7712d" stroke="none" d="M97 66H115Q113 95 87 101L89 114L105 122H92L80 116L82 98Z"/>
     <path stroke="#fff4af" stroke-width="5" d="M62 75Q64 86 74 94M79 107v5"/>
     <path fill="#343047" d="M56 123H112L117 139H51Z"/>
     <path fill="#ffcd5b" d="M70 127h28v8H70Z" stroke-width="1.8"/>
     <circle cx="84" cy="45" r="32" fill="#ff9e38"/>
     <path d="M54 50Q89 71 111 30Q119 64 91 75Q63 80 54 50" fill="#ed6028" stroke="none"/>
     <path d="M55 32Q84 36 109 64M73 16Q63 41 83 76M53 53Q76 48 89 14M100 73Q83 45 115 38" stroke-width="2.8"/>
     <path d="M62 28Q67 21 78 19" stroke="#ffe59b" stroke-width="4.3"/>
     <path fill="#ffe170" d="M48 61Q84 69 120 61L119 72Q84 80 49 72Z"/>
     <path fill="#fff4ad" stroke="none" d="M84 79l3 6 6 1-5 5 1 6-5-3-6 3 1-6-4-5 6-1z"/>
     </g></svg>"""

    def jersey(number):
        number = number.partition(":")[0]
        # Back numbers use the actual game jersey, including any leading zero.
        return f"""<svg class="record-kit" viewBox="0 0 115 114" aria-hidden="true" fill="none" stroke-linejoin="round" stroke-linecap="round">
     <path d="M6 97L19 61L3 50L23 45L9 19L45 31L59 3L73 28L103 10L92 34L114 42L101 61L113 95L85 86L79 112L56 98L29 110L30 91Z" fill="#fff" opacity=".17"/>
     <path fill="#ffef98" d="M16 18l2 6 7 3-7 2-2 7-2-7-7-2 7-3ZM97 63l3 9 9 3-9 3-3 9-3-9-9-3 9-3Z"/>
     <g transform="rotate(11 61 55)" stroke="#171529" stroke-width="3">
     <path fill="#202437" d="M26 25L47 14L74 14L95 25Q87 44 100 54L94 77L97 99Q62 108 25 99L28 75L21 54Q34 42 26 25Z" transform="translate(-2 3)"/>
     <path fill="#455060" d="M27 23L46 14H75L94 23Q87 44 100 53L94 75L97 97Q61 106 25 97L28 75L21 53Q34 42 27 23Z"/>
     <path d="M28 24Q35 44 22 53L30 76L27 96L47 99L35 91L42 87L32 80L40 82L33 63L41 70L34 50L42 31L40 19ZM77 97L92 80L85 83L94 57L88 60L92 48L98 54L92 75L95 96Z" stroke="none" fill="#252c40"/>
     <path d="M39 27L48 35L77 30L68 38L87 29L82 21L72 25L53 27L45 21ZM41 78L68 87L53 87L75 94L49 90Z" fill="#738097" stroke="none"/>
     <path d="M43 15Q60 33 78 15L74 13Q60 17 47 13Z" fill="#1e2238"/>
     <path d="M44 15Q60 31 77 15M30 23Q38 44 25 54L31 74L29 95M91 23Q83 44 96 54L90 74L93 95" stroke="white" stroke-width="2.2"/>
     <path d="M29 52L35 74L33 96M92 52L86 74L89 95" stroke="#e0e6f4" stroke-width="1.6"/>
     <path d="M41 92Q59 99 85 91" stroke="#171529" stroke-width="1.6"/>
     <text x="58" y="74" font-size="32" font-weight="400" style="font-family:KOGCompactV2,sans-serif" fill="#fff" stroke-width="3.5" paint-order="stroke" text-anchor="middle">{number}</text>
     </g></svg>"""

    def season_summary():
        if not G:
            add("<p>Season stats will appear after the first game.</p>")
            return
        wins = sum(g["result"] == "win" for g in G)
        nums(
            [
                ("Record", f"{wins}–{len(G) - wins}"),
                ("Pts / game", format(sum(g["kogScore"] for g in G) / len(G), ".1f")),
                ("Allowed", format(sum(g["opponentScore"] for g in G) / len(G), ".1f")),
            ]
        )

    def season_highs():
        games = []
        for i, (game, log) in enumerate(zip(G, D)):
            roster = log["rosters"]["KOG"]
            stats = box(log, "KOG")
            if log["events"]:
                assert sum(row[4] for row in stats.values()) == game["kogScore"]
            run = best = 0
            quarters = collections.Counter()
            for event in log["events"]:
                if len(event) != 5:
                    continue
                period, _, _, side, key = event
                value = {"2p": 2, "3p": 3, "Mål": 1}.get(key, 0)
                if not value:
                    continue
                if side != "KOG":
                    run = 0
                    continue
                quarters[period] += value
                run += value
                best = max(best, run)
            if "KOG" in log.get("printedPeriods", {}):
                quarters = dict(enumerate(log["printedPeriods"]["KOG"], 1))
            games.append(
                {
                    "index": i,
                    "score": game["kogScore"],
                    "margin": game["pointDiff"],
                    "scorers": sum(row[4] > 0 for row in stats.values()),
                    "run": best,
                    "threes": sum(row[1] for row in stats.values()),
                    "quarters": quarters,
                    "players": [
                        (n, name, stats[name])
                        for n, name in roster.items()
                        if name in stats
                    ],
                }
            )
        return games

    highs = season_highs()

    def team_high(field):
        return max(highs, key=lambda game: game[field])["index"]

    def player_highs(field):
        results = [
            (row[field], g["index"], n, name)
            for g in highs
            for n, name, row in g["players"]
        ]
        high = max((v for v, *_ in results), default=0)
        return [r for r in results if r[0] == high and high > 0]

    def against(i):
        return f"vs {short(G[i])} · {date(G[i])[4:]}"

    def record_banner(i, label):
        g = G[i]
        margin = f"<span>+{g['pointDiff']}</span>" if g["pointDiff"] > 0 else ""
        add(
            f'<a href="#g{i}" class="record-card team-high"><div><h3>{label}</h3><div class="high-score">{g["kogScore"]} – {g["opponentScore"]} {margin}</div><small>{against(i)}</small></div>{trophy()}</a>'
        )

    def home_records():
        if not G:
            return
        add(
            '<div class="season-highs"><div class="row"><h2>Season records</h2><small>Single game</small></div>'
        )
        top, win = team_high("score"), team_high("margin")
        if top == win and G[win]["pointDiff"] > 0:
            record_banner(top, "Highest score & biggest win")
        else:
            record_banner(top, "Highest score")
            if G[win]["pointDiff"] > 0:
                record_banner(win, "Biggest win")
        add('<div class="player-highs">')
        for field, label, style in [
            (4, "Most points", "points"),
            (1, "Most threes", "threes"),
        ]:
            for value, i, n, name in player_highs(field):
                add(
                    f'<button class="record-card {style}" data-player="{i},KOG,{n}" aria-haspopup="dialog"><span class="high-title">{label}</span><span class="high-value">{value}{jersey(n)}</span><b>{name}</b><small>{against(i)}</small></button>'
                )
        add('</div><div class="team-extras">')
        for metric, label, icon, suffix in [
            ("run", "Best scoring run", "🔥", "–0"),
            ("scorers", "Most players to score", "🤝", ""),
        ]:
            i = team_high(metric)
            if not highs[i][metric]:
                continue
            target = (
                f'href="#play{i}" data-show-run'
                if metric == "run"
                else f'href="#box{i}"'
            )
            add(
                f'<a {target}><span class="high-icon" aria-hidden="true">{icon}</span><span>{label}<small>{against(i)}</small></span><b>{highs[i][metric]}{suffix}</b><span class="arrow" aria-hidden="true">›</span></a>'
            )
        add("</div></div>")

    page("home", "home")
    add('<div class="home-layout"><div>')
    hero()
    if G:
        i = len(G) - 1
        g = G[i]
        head("Latest result" if U else "Final game", f"g{i}", "Game recap")
        color = "mint" if g["result"] == "win" else "red"
        add(
            f'<a href="#g{i}" class="box"><div class="cap row"><span class="{color}">Final &nbsp; / &nbsp; {g["result"]}</span><span>{date(g)[4:]}</span></div>'
        )
        add(
            f'<div class="score"><span>KOG</span>{g["kogScore"]} <em>–</em> {g["opponentScore"]}<span>{short(g)}</span></div>'
        )
        add(f"<p>{story(g)[1]}</p></a>")
        if D[i]["events"]:
            add(
                f'<div class="actions"><a href="#play{i}">▶ Play-by-play</a><a href="#box{i}">Box score</a></div>'
            )
    add("</div><div>")
    head("Season so far" if U else "Season recap", "team", "Team stats")
    season_summary()
    coverage()
    home_records()
    add("</div><div>")
    margin_chart()
    add("</div><div>")
    if P:
        head("Top scorers", "players", "All players")
    for i, p in enumerate(P[:3]):
        line(
            "p" + str(i),
            p["name"],
            str(p["totalPoints"]) + " pts",
            str(p["gamesPlayed"]) + " games",
        )
    add("</div></div>")

    def archive():
        if not U:
            return
        add(
            f'<a href="#wrapped" class="feature"><div><div class="cap a">From the archive</div><h2>2025–26 Wrapped</h2></div><img loading="lazy" src="{img("team-art/max")}" alt=""></a>'
        )

    archive()
    add('<a class="line" href="#colors">Opponent jersey colors <span>›</span></a>')
    for item in load("kog_links", []):
        if item["url"].startswith("https://"):
            add(
                f'<a class="line" href="{escape(item["url"])}">{escape(item["label"])} <span>↗</span></a>'
            )
    end()

    def scout_text(sc):
        return (
            "<p>"
            + sc["summary"]
            + "</p>"
            + "".join(
                "<h3>"
                + x["name"]
                + "</h3><small>"
                + x["stat"]
                + "</small><p>"
                + x["note"]
                + "</p>"
                for x in sc["players"]
            )
            + "<h3>Game plan</h3><ul>"
            + "".join("<li>" + item + "</li>" for item in sc["plan"])
            + "</ul><small>"
            + sc["source"]
            + "</small>"
        )

    def schedule_tabs(played):
        if not U and played:
            add(f'<div class="row"><h1>Results</h1><small>{len(G)} games</small></div>')
            if partial:
                coverage()
            return
        add(
            '<h1>Schedule</h1><div class="pills schedule-tabs">'
            + "".join(
                f'<a href="#{key}" class="{"sel" if active else ""}">{label} &nbsp;{n}</a>'
                for key, label, n, active in [
                    ("games", "Upcoming", len(U), not played),
                    ("played", "Played", len(G), played),
                ]
            )
            + "</div>"
        )

    def datechip(g):
        t = dt.datetime.fromisoformat(g["tipoff"])
        return f'<span class="datechip"><small>{t:%a}</small><b>{t:%d}</b></span>'

    def venue(g):
        return g["homeOrAway"].title() + " · " + g["location"]

    page("games", "games")
    schedule_tabs(False)
    if not U:
        add("<p>No upcoming games.</p>")
    month = ""
    for j, g in enumerate(U):
        t = dt.datetime.fromisoformat(g["tipoff"])
        if month != t.month:
            add(f'<div class="month cap">{t:%B %Y}</div>')
            month = t.month
        link = "scout" if not j else "fixture" + str(j)
        add(
            f'<a class="fixture {"soon" if not j else ""}" href="#{link}">{datechip(g)}<span><b>{g["opponent"]}</b><small>{venue(g)}</small></span><b>{t:%H:%M}</b></a>'
        )
    end()
    page("played", "games")
    schedule_tabs(True)
    if not G:
        add("<p>No games played yet.</p>")
    margin_chart()
    for i in reversed(range(len(G))):
        g = G[i]
        replay = (
            f'<a href="#play{i}" aria-label="{short(g)} play-by-play" class="playlink">▶ Plays</a>'
            if D[i]["events"]
            else '<small class="no-log">Score only</small>'
        )
        add(
            f'<div class="past"><a href="#g{i}" class="fixture">{datechip(g)}<span>{short(g)}<small>{date(g)[4:]} · {g["homeOrAway"].title()}</small></span><b>{res(g)}</b></a>{replay}</div>'
        )
    end()

    def tools_for(g):
        t = dt.datetime.fromisoformat(g["tipoff"]).astimezone(dt.UTC)
        name = "KOG vs " + g["opponent"]
        ics = "\r\n".join(
            [
                "BEGIN:VCALENDAR",
                "VERSION:2.0",
                "PRODID:-//KOG//Schedule//EN",
                "BEGIN:VEVENT",
                f"UID:{g['matchId']}@kog-stats-web",
                f"DTSTAMP:{t:%Y%m%dT%H%M%SZ}",
                f"DTSTART:{t:%Y%m%dT%H%M%SZ}",
                "SUMMARY:" + name,
                "LOCATION:" + g["location"],
                "END:VEVENT",
                "END:VCALENDAR",
                "",
            ]
        )
        add(
            f'<div class="actions"><a href="data:text/calendar;charset=utf-8,{quote(ics)}" download="KOG-{g["matchId"]}.ics">📅 Add to calendar</a><a href="https://www.google.com/maps/search/?api=1&amp;query={quote(g["location"] + ", Sweden")}" target="_blank" rel="noopener">📍 Directions</a></div>'
        )

    for j, g in enumerate(U):
        page("fixture" + str(j) if j else "scout", "games", "games")
        add(
            f'<div class="cap a">{g["homeOrAway"]} · Game {len(G) + j + 1}</div><h1 class="plain">{g["opponent"]}</h1><p>{date(g)} {g["tipoff"][:4]} · {g["tipoff"][11:16]}<br>{g["location"]}</p>'
        )
        tools_for(g)
        report = scout(g)
        if report:
            head("Game plan")
            add(scout_text(report))
        for i in reversed(range(len(G))):
            prev = G[i]
            if prev["opponent"] != g["opponent"]:
                continue
            head("Last meeting")
            line("g" + str(i), "KOG vs " + short(g), res(prev), date(prev))
            if D[i]["events"]:
                add(f'<a class="link" href="#play{i}">▶ Watch the scoring sequence</a>')
                leaders = sorted(
                    box(D[i], "Opponent").items(), key=lambda pair: -pair[1][4]
                )[:2]
                if leaders:
                    add('<div class="box"><h3>Leading scorers · ' + short(g) + "</h3>")
                    for name, row in leaders:
                        line("box" + str(i), name, str(row[4]) + " pts")
                    add("</div>")
            old = scout(prev)
            if old:
                add(
                    "<details><summary>Previous game plan · "
                    + date(prev)
                    + "</summary>"
                    + scout_text(old)
                    + "</details>"
                )
            break
        end()

    def table(titles, rows):
        add(
            "<table><thead><tr>"
            + "".join("<th>" + t + "</th>" for t in titles)
            + "</tr></thead><tbody>"
            + "".join(
                "<tr>" + "".join("<td>" + str(c) + "</td>" for c in r) + "</tr>"
                for r in rows
            )
            + "</tbody></table>"
        )

    def chart(items):
        add(
            '<div class="chart">'
            + "".join(
                f'<a href="#g{i}">{v if v != None else "–"}<i style="height:{max(2, 4 * (v or 0))}px;opacity:{1 if v != None else 0.2}"></i><small>{short(G[i])[:3].upper()}</small></a>'
                for i, v in enumerate(items)
            )
            + "</div>"
        )

    rankings = [
        ("players", "totalPoints", "Points"),
        ("ppg", "pointsPerGame", "Per game"),
        ("threes", "threePointsMade", "Threes"),
        ("fouls", "foulsMade", "Fouls"),
    ]
    player_stats = {
        "gamesPlayed": ("GP", "Games played"),
        "pointsPerGame": ("PPG", "Points per game"),
        "totalPoints": ("PTS", "Points"),
        "twoPointsMade": ("2PM", "Two-pointers made"),
        "threePointsMade": ("3PM", "Three-pointers made"),
        "freeThrowsMade": ("FTM", "Free throws made"),
        "foulsMade": ("Fouls", "Fouls committed"),
        "fieldGoalsMade": ("FGM", "Field goals made"),
    }

    def shooting(p):
        totals = {**p, "twoPointsMade": p["fieldGoalsMade"] - p["threePointsMade"]}
        # Partial season overrides include all-game three totals but some fields
        # only cover logged games. Never subtract totals from different samples.
        if (
            partial
            and 2 * p["fieldGoalsMade"] + p["threePointsMade"] + p["freeThrowsMade"]
            != p["totalPoints"]
        ):
            for field in ("twoPointsMade", "freeThrowsMade", "fieldGoalsMade"):
                totals[field] = "–"
        return totals

    def player_rankings(rank, metric, title):
        page(rank, "players")
        add(
            '<div class="row"><h1>Players</h1><a class="link" href="#heat">🔥 Heatmap</a></div>'
        )
        add(
            f'<p>{len(P)} players · {len(G)} games</p><div class="pills rank-tabs" role="group" aria-label="Rank players by">'
        )
        for key, _, label in rankings:
            active = ' class="sel" aria-current="page"' if key == rank else ""
            add(f'<a href="#{key}"{active}>{label}</a>')
        add("</div>")
        if partial:
            add(
                f'<a href="#team" class="partial-link">Partial shooting stats · {logged}/{len(G)} logs · Details →</a>'
            )
        # Keep the selected ranking visible alongside games and scoring average on phones.
        first = [
            "gamesPlayed",
            "pointsPerGame",
            "totalPoints" if rank == "ppg" else metric,
        ]
        columns = first + [key for key in player_stats if key not in first]
        add(
            f'<div class="stat-scroll" role="region" aria-label="Player statistics. Scroll sideways for more columns." tabindex="0"><table aria-label="Season totals ranked by {title.lower()}">'
        )
        add('<thead><tr><th scope="col"><div class="stat-controls">Player')
        for step, label, path in [
            (-1, "Previous columns", "M15 5L8 12L15 19"),
            (1, "More columns", "M9 5L16 12L9 19"),
        ]:
            add(
                f'<button type="button" data-step="{step}" aria-label="{label}"><svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="{path}"/></svg></button>'
            )
        add("</div></th>")
        for key in columns:
            label, description = player_stats[key]
            sort = ' aria-sort="descending" class="ranked"' if key == metric else ""
            arrow = '<span aria-hidden="true">↓</span>' if key == metric else ""
            add(
                f'<th scope="col" title="{description}" aria-label="{description}"{sort}>{label}{arrow}</th>'
            )
        add("</tr></thead><tbody>")
        for j, p in sorted(enumerate(P), key=lambda x: -x[1][metric]):
            totals = shooting(p)
            totals["pointsPerGame"] = format(p["pointsPerGame"], ".1f")
            add(
                f'<tr><th scope="row"><a href="#p{j}">{p["name"]}<small>#{p["number"]}</small></a></th>'
            )
            for key in columns:
                style = ' class="ranked"' if key == metric else ""
                add(f"<td{style}>{totals[key]}</td>")
            add("</tr>")
        add("</tbody></table>")
        end("</div>")

    for ranking in rankings:
        player_rankings(*ranking)
    for i, p in enumerate(P):
        page("p" + str(i), "players", "players")
        name = p["name"]
        add(
            f'<div class="cap a">KOG &nbsp; / &nbsp; #{p["number"]}</div><h1 class="plain">{name}</h1>'
        )
        nums(
            [
                ("Points", p["totalPoints"]),
                ("Games", p["gamesPlayed"]),
                ("Pts / game", p["pointsPerGame"]),
            ]
        )
        values = [box(d, "KOG").get(name, [None])[-1] for d in D]
        if G and all(d["events"] for d in D):
            assert sum(v or 0 for v in values) == p["totalPoints"], name
        add('<div class="box"><h3>Points by game</h3>')
        chart(values)
        add('<p class="tiny">A dash means no recorded action or start.</p></div>')
        head("Season totals")
        if partial:
            coverage()
        totals = shooting(p)
        table(
            ["Twos made", "Threes made", "FT made", "Fouls"],
            [
                [
                    totals[k]
                    for k in (
                        "twoPointsMade",
                        "threePointsMade",
                        "freeThrowsMade",
                        "foulsMade",
                    )
                ]
            ],
        )
        head("Game log")
        for j in reversed(range(len(G))):
            if values[j] != None:
                line("g" + str(j), short(G[j]), str(values[j]) + " pts", date(G[j]))
        end()

    def game_heading(i, mode):
        g = G[i]
        page(mode + str(i), "games", "played")
        if mode == "play":
            out[-1] = (
                out[-1]
                .replace(
                    label_now, f"{date(g)} · Final {g['kogScore']}–{g['opponentScore']}"
                )
                .replace('class="cap a"', 'class="tiny"')
            )
        else:
            add(
                f'<div class="row cap"><span>{date(g)} · {g["homeOrAway"]}</span><span class="{"red" if g["pointDiff"] < 0 else "mint"}">Final · {g["result"]} {g["pointDiff"]:+}</span></div>'
            )
            add(
                f'<div class="score spread"><span>KOG</span>{g["kogScore"]} <em>–</em> {g["opponentScore"]}<span>{short(g)}</span></div>'
            )
        if not D[i]["events"]:
            add(
                '<p class="coverage">Final score only. No play log or box score is available.</p>'
            )
            return
        add(
            '<div class="pills gametabs">'
            + "".join(
                f'<a href="#{tag}{i}" class="{"sel" if mode == tag else ""}">{name}</a>'
                for tag, name in [
                    ("g", "Recap"),
                    ("play", "Play-by-play"),
                    ("box", "Box score"),
                ]
            )
            + "</div>"
        )

    def player_button(i, side, n, name):
        return f'<button type="button" class="player-name" data-player="{i},{side},{n}">{name}</button>'

    def play_page(i, g, d):
        game_heading(i, "play")
        title, words = story(g)
        if not d["events"]:
            add("<p>Play-by-play is unavailable for this game.</p>")
            end()
            return
        add(
            f'<div class="headline"><h2>{title}</h2><p>{words}</p></div><div class="flow" data-index="{i}"></div>'
        )
        end()

    def boxes(i, g, d):
        game_heading(i, "box")
        if not d["events"]:
            add("<p>Box score unavailable.</p>")
            end()
            return
        add(
            '<p class="tiny">Tap a name for their plays by quarter.</p><div class="legend">🏀 2PT &nbsp; 🎯 3PT &nbsp; 🎫 FT &nbsp; 🥊 Foul</div>'
        )
        for side in ["KOG", "Opponent"]:
            numbers = {name: n for n, name in d["rosters"][side].items()}
            B = box(d, side)
            head("KOG" if side == "KOG" else g["opponent"])
            table(
                ["Player", "2M", "3M", "FT", "F", "PTS"],
                [
                    [player_button(i, side, numbers[name], name), *v]
                    for name, v in sorted(B.items(), key=lambda x: -x[1][-1])
                ]
                + [["Team", *[sum(v[k] for v in B.values()) for k in range(5)]]],
            )
        add('<p class="tiny">Players with a recorded appearance or action.</p>')
        if any(e[-1] == "U" for e in d["events"]):
            add(
                '<p class="tiny">This box score includes unsportsmanlike fouls. The season feed counts personal fouls.</p>'
            )
        end()

    def heatmap():
        page("heat", "players", "players")
        coverage()
        add(
            f'<h1>Scoring heatmap</h1><p>Points by game · Tap a score for the player’s actions.</p><div class="key"><span>– No entry</span><span>0 Played</span><span>Low <i></i> High</span></div><div class="matrix" style="--games:{len(G)}"><table><thead><tr><th>Player</th>'
        )
        for i, g in enumerate(G):
            add(
                f'<th><a href="#{game_target(i)}" aria-label="{g["opponent"]}">{short(g)[:3].upper()}</a></th>'
            )
        add("</tr></thead><tbody>")
        first_names = collections.Counter(p["name"].split()[0] for p in P)
        for j, p in enumerate(P):
            name = p["name"]
            first = name.split()[0]
            label = (
                first if first_names[first] == 1 else f"{first} {name.split()[-1][0]}."
            )
            add(f'<tr><td><a href="#p{j}" aria-label="{name}">{label}</a></td>')
            for i, d in enumerate(D):
                v = box(d, "KOG").get(name, [None])[-1]
                if v is None:
                    add("<td>–</td>")
                    continue
                n = next(
                    n for n, player in d["rosters"]["KOG"].items() if player == name
                )
                c = ["#292838", "#3a2d5a", "#56408c", "#7854b9", "#b495ff", "#e1cbff"][
                    0 if v == 0 else min(5, 1 + (v - 1) // 5)
                ]
                add(
                    f'<td><button data-player="{i},KOG,{n}" aria-label="{name}, {short(G[i])}, {v} points" style="background:{c};color:{"#151021" if v > 15 else "white"}">{v}</button></td>'
                )
            add("</tr>")
        add(
            '</tbody></table></div><p class="tiny">A dash means no recorded action or start. It does not confirm absence.</p>'
        )
        end()

    heatmap()
    for i, (g, d) in enumerate(zip(G, D)):
        play_page(i, g, d)
        boxes(i, g, d)
        game_heading(i, "g")
        r = R.get(g["matchId"])
        if r and r.get("swing"):
            add(
                f'<div class="box"><div class="cap a">The swing</div><h2 class="plain">{r["swing"]}</h2><p>{r["swingDetail"]}</p></div>'
            )
        else:
            add("<p>" + (r["summary"] if r else story(g)[1]) + "</p>")
        if d["events"]:
            a, b = box(d, "KOG"), box(d, "Opponent")
            assert (
                sum(t[-1] for t in a.values()) == g["kogScore"]
                and sum(t[-1] for t in b.values()) == g["opponentScore"]
            )
            periods = range(
                1, max([4] + [e[0] for e in d["events"] if len(e) == 5]) + 1
            )
            q = [
                [
                    sum(
                        {"2p": 2, "3p": 3, "Mål": 1}.get(e[4], 0)
                        for e in d["events"]
                        if len(e) == 5 and e[0] == k and e[3] == side
                    )
                    for k in periods
                ]
                for side in ["KOG", "Opponent"]
            ]
            for j, side in enumerate(["KOG", "Opponent"]):
                if side in d.get("printedPeriods", {}):
                    printed = d["printedPeriods"][side]
                    assert len(printed) == len(periods) and sum(printed) == sum(q[j]), (
                        g["matchId"]
                    )
                    q[j] = printed
            table(
                ["", *[f"Q{k}" if k <= 4 else f"OT{k - 4}" for k in periods], "Final"],
                [[t, *v, sum(v)] for t, v in zip(["KOG", short(g)], q)],
            )
            if d.get("periodNote"):
                add(f'<p class="tiny">Printed quarters shown. {d["periodNote"]}</p>')
            head("Where the points came from")
            if r and r.get("shotSummary"):
                add(f"<p>{r['shotSummary']}</p>")
            add('<div class="swing" aria-label="KOG point margin by shot type">')
            margins = [
                (sum(v[j] for v in a.values()) - sum(v[j] for v in b.values())) * pts
                for j, pts in enumerate([2, 3, 1])
            ]
            assert sum(margins) == g["pointDiff"]
            scale = 49 / max(1, *map(abs, margins))
            for t, v in zip(["Twos", "Threes", "Free throws"], margins):
                add(
                    f'<div><span>{t}</span><i class="{"a" if v > 0 else "red"}" style="--x:{50 + min(0, v) * scale}%;--w:{abs(v) * scale}%"></i><b>{v:+}</b></div>'
                )
            add("</div><h3>Game totals</h3>")
            rows = []
            for j, t in enumerate(
                ["Twos made", "Threes made", "FT made", "Fouls", "Players*"]
            ):
                x, y = [
                    sum(v[j] for v in B.values()) if j < 4 else len(B) for B in [a, b]
                ]
                rows.append([t, x, y, f"{x - y:+}" if x != y else "0"])
            table(["Stat", "KOG", short(g), "KOG diff"], rows)
            add('<p class="tiny">* Players with a recorded appearance or action.</p>')
        if r:
            add(
                "<details><summary>Coach debrief</summary>"
                + "".join(
                    "<h3>"
                    + v["title"]
                    + "</h3><small>"
                    + v["stat"]
                    + "</small><p>"
                    + v["note"]
                    + "</p>"
                    for v in r["highlights"]
                )
                + "<h3>Next practice</h3>"
                + "".join("<p>" + v + "</p>" for v in r["takeaways"])
                + "</details>"
            )
        report = scout(g)
        if report:
            add(
                "<details><summary>Original game plan</summary>"
                + scout_text(report)
                + "</details>"
            )
        end()
    page("team", "team")
    add(
        f'<div class="row"><h1>Team stats</h1><a class="link" href="#colors">Jersey colors</a></div><p>{label_now} · {len(G)} of {len(S)} games</p>'
    )
    season_summary()
    coverage()
    if G:
        close_games = [i for i, g in enumerate(G) if abs(g["pointDiff"]) <= 2]
        totals = [sum(g[field] for g in G) for field in ("kogScore", "opponentScore")]
        add(
            f'<div class="box"><div class="cap a">Season story</div><h2 class="plain">{totals[0]} points scored · {totals[1]} allowed</h2>'
        )
        if close_games:
            add("<p>Games decided by two points or fewer</p>")
        for j in close_games:
            line("g" + str(j), short(G[j]), res(G[j]))
        add("</div>")
    margin_chart()
    line("heat", "🔥 Scoring heatmap", f"{len(P)} players")
    if G:
        head("Season records")
    for field, unit in [(4, "pts"), (1, "threes"), (0, "twos"), (2, "free throws")]:
        for value, i, n, name in player_highs(field):
            line(f"box{i}", name, f"{value} {unit}", against(i))
    for key, label in [
        ("score", "Highest score"),
        ("margin", "Biggest win"),
        ("threes", "Most team threes"),
        ("scorers", "Most scorers"),
        ("run", "Best scoring run"),
    ]:
        if not G:
            break
        i = team_high(key)
        if not highs[i][key]:
            continue
        if key == "margin" and G[i]["pointDiff"] <= 0:
            continue
        value = highs[i][key]
        stat = {
            "score": f"{value} pts",
            "margin": f"+{value}",
            "run": f"{value}–0",
        }.get(key, str(value))
        line(
            f"g{i}"
            if key in ["margin", "score"]
            else f"play{i}"
            if key == "run"
            else f"box{i}",
            label,
            stat,
            against(i),
        )
    if any(g["quarters"] for g in highs):
        points, i, period = max(
            (v, g["index"], q) for g in highs for q, v in g["quarters"].items()
        )
        line(
            f"g{i}",
            "Highest-scoring quarter",
            f"{points} pts",
            f"Q{period} · {against(i)}",
        )
    if U:
        archive()
    else:
        add(f'<a class="line" href="#wrapped">{label_now} Wrapped <span>▶</span></a>')
    end()
    page("colors", "team", "team")
    add((project / "colors.html").read_text().replace("SEASON_KEY", key_now))
    end()
    page("wrapped", "team", "team")
    slides = [
        (
            "20 PTS",
            "Max Landgren",
            "Season high in a single game",
            "max",
            "vs Kungsholmen NY · 9 Nov 2025",
        ),
        (
            "17 THREES",
            "Fares Cherif",
            "Made from beyond the arc",
            "fares",
            "10 games · 80 points",
        ),
        (
            "148 PTS",
            "Anton Jensen Wennberg",
            "16 games in KOG colours",
            "anton",
            "9.2 points per game",
        ),
    ]
    if wrapped_label != "2025–26":
        slides = []

        def portrait(name):
            art = name.split()[0].lower()
            return art if (docs / "assets/team-art" / (art + ".png")).exists() else None

        if P:
            p = P[0]
            slides.append(
                (
                    f"{p['totalPoints']} PTS",
                    p["name"],
                    "Season scoring leader",
                    portrait(p["name"]),
                    f"{p['gamesPlayed']} games · {p['pointsPerGame']} points per game",
                )
            )
        if player_highs(4):
            value, i, _, name = player_highs(4)[0]
            slides.append(
                (
                    f"{value} PTS",
                    name,
                    "Single-game high in available logs",
                    portrait(name),
                    against(i),
                )
            )
        if G:
            g = G[team_high("score")]
            slides.append(
                (
                    f"{g['kogScore']} PTS",
                    "Kungsholmen OG",
                    "Highest team score",
                    None,
                    f"vs {g['opponent']} · {date(g)}",
                )
            )
        if not slides:
            slides.append(
                ("KOG", label_now, "Season highlights", None, "No results yet")
            )
    add('<div class="stories" aria-live="polite">')
    for j, (headline, name, caption, art, stat) in enumerate(slides):
        image = img("team-art/" + art) if art else img("team-logo")
        add(
            f'<div class="story" {"" if j == 0 else "hidden"}><div class="cap">KOG &nbsp; / &nbsp; {wrapped_label} Wrapped</div><h1>{headline}</h1><h2>{name}</h2><p>{caption}</p><img loading="lazy" alt="{name}" src="{image}"><b>{stat}</b></div>'
        )
    add(
        '</div><div class="progress"><i class="lit"></i>'
        + "<i></i>" * (len(slides) - 1)
        + '</div><div class="row story-controls"><button id="prev" disabled>Previous</button><button id="next">Next</button></div>'
    )
    end()
    add("</main><nav>")
    for name, path in [
        ("Home", "M3 10 L12 3 21 10V21H15V14H9V21H3Z"),
        ("Games", "M3 5H21V21H3Z M3 10H21 M8 3V7 M16 3V7 M8 15H11"),
        ("Players", "M5 21V19Q5 14 12 14T19 19V21 M8 7a4 4 0 1 0 8 0a4 4 0 1 0 -8 0"),
        ("Team", "M4 20V12H7V20Z M11 20V4H14V20Z M18 20V9H21V20Z"),
    ]:
        target = "played" if name == "Games" and not U else name.lower()
        add(
            f'<a href="#{target}" data-tab="{name.lower()}"><svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.85" stroke-linejoin="round" stroke-linecap="round"><path d="{path}"/></svg>{"Schedule" if name == "Games" else name}</a>'
        )
    payload = json.dumps(
        {
            "games": G,
            "logs": D,
            "players": P,
            "season": key_now,
            "opponents": sorted({g["opponent"] for g in S}),
        },
        ensure_ascii=False,
    ).replace("<", r"\u003c")
    add('</nav><dialog id="quick" aria-labelledby="player-title"></dialog>')
    add("<script>const DATA=" + payload + ";</script>")
    for script in ["navigation", "colors", "plays"]:
        add(f'<script src="ui/{script}.js"></script>')
    add("</body></html>")
    filename = "index.html" if key_now == current else pages[key_now]
    (docs / filename).write_text("\n".join(out) + "\n", encoding="utf-8")


for season in seasons:
    render(season)
