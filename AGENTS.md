# KOG Stats Web — Agent Handoff

## Purpose and publishing

This repository is the static Kungsholmen OG basketball stats site. The public
site is GitHub Pages, served from `docs/`; the site fetches JSON from
`docs/data/`. Work on the current branch, verify the rendered data, then commit
and push to `main` when the user asks for a live update.

The `Update Stats` GitHub Actions workflow runs on every push to `main`. It
rebuilds generated data and can create a follow-up `chore: refresh stats`
commit. A Pages deployment then publishes the site. Before pushing after a
long-running change, fetch/rebase on `origin/main` to account for that bot
commit.

## V20 and data ownership

Read [GAME_DAY.md](GAME_DAY.md) and [DATA.md](DATA.md) for the actual workflow and source files. [ROADMAP.md](ROADMAP.md) separates planned automation from commands that work today. Keep these documents current.

- Preserve the approved V20 mobile design, timeline illustrations, player emoji summaries, schedule, season records, heatmap and Wrapped archive. Keep the Legacy switch available until the owner asks to retire it.
- Edit `site/render.py` and its templates, and `docs/ui/` for the browser code, styles and sprite assets. The original site lives in `docs/legacy.html`. The builder generates `docs/index.html` for the latest season and `docs/season-<key>.html` for earlier seasons. Rebuild and commit every affected page. Keep the two designs on the same season when switching between them. Preserve published season colors when updating games.
- Read the current season and schedule every time. Never hard-code the latest result, next game or season totals. Derive numerical displays from validated game data. Coach and scouting content must remain optional.
- Keep opponent colors in the season file. Default to red with white trim. White and light jerseys get black trim and numbers. Preserve KOG branding, front underscores for single digits, and plain back numbers.
- Treat manual ledgers as source files. For now cumulative PDF player overrides still require explicit updates. Do not treat the planned PDF import command as available.
- Preserve unrelated work. Check git status and origin first. Use a clean checkout when the local tree is dirty or stale.

## Usual requests

“Prep the next card” means the pre-game scout (i). Find the fixture in the schedule and analyze the opponent PDFs provided, normally under `/mnt/c/Users/NicholasFrederiksen/Downloads/BASKET_TEAM_OPP_REPORTS/` in WSL. Ask for the PDFs and location if none are usable. Deduplicate matches by ID. Include sample size, key scorers, trends, roster uncertainty and actionable priorities. Use the exact season and opponent plus numeric matchId so a rematch keeps the earlier game plan. Verify the matchup and Legacy card.

“Update the game” means the full stats, play-by-play, diff (d), and candid coach debrief (k). Ask for the official game sheet and its location if missing. Additional user observations need attribution. Distinguish observed events from suggestions. Include concrete weaknesses and practical improvements. Keep any existing pre-game report. V20 shows these in the matchup and recap. Legacy uses the card icons.

## Adding a completed 2026–27 game from a PDF protocol

1. Find the correct row and match ID in `data/schedule_26-27.csv`. Enter the
   official home and away final scores; do not reverse them for an away KOG
   game.
2. Read the protocol's roster totals and action ledger. Preserve leading-zero
   jersey numbers as strings (for example, `"00"`). Reconcile the protocol:
   player points must total the KOG score and player fouls must total the KOG
   team-foul total.
3. Add the match ID to `data/manual_stats_26-27.json` and update every affected
   cumulative row in `data/overrides_26-27.json`. Add a row for any new player.
   `fieldGoalsMade` includes both made 2s and made 3s. Validate each row with:
   `totalPoints = freeThrowsMade + 2 × (fieldGoalsMade - threePointsMade) + 3 × threePointsMade`.
   Recalculate `pointsPerGame` from `totalPoints / gamesPlayed`.
4. Add `docs/data/26-27/playbyplay/game_<matchId>.json` when the PDF records
   the action ledger. Use the existing Skuru/Tumba files as the exact compact
   schema. Event forms are `[period, score, playerNumber, "KOG" | "Opponent",
   action]` plus `["start", period]`. Supported protocol actions are `2p`,
   `3p`, `Mål` (made free throw), `P`, `T`, `DI`, and `Timeout`.
   Map the protocol's home team to `Opponent` or `KOG` according to the actual
   fixture—not merely by `Lag A`/`Lag B`. Include rosters and the note that PDF
   protocols record event order and score but may not record game clocks.
5. Add an evidence-led, constructive KOG review to `docs/data/game_reviews.json`.
   Match both `seasonKey: "26-27"` and the numeric `matchId`. Use only facts
   the protocol supports (made baskets, free throws, fouls, scores and quarter
   splits). State the data limits: protocols do not supply misses, rebounds,
   turnovers or minutes.
6. Run `python3 scripts/build_stats.py`. This marks manual games as having
   stats and regenerates all season feeds.

For a PDF with no action ledger, still add the score and player totals, but do
not invent play-by-play or possession metrics.

## Coach reports and scouting

Post-game reviews should be frank and constructive: identify a
concrete strength, quote the supporting stat, and turn it into a practical
next-game takeaway. The Tumba review is a useful model: it credits the 32–32
second half and 16–14 fourth quarter while accurately recording the 55–68 loss.

For a pre-game scout, add one object to `docs/data/opponent_scouts.json` with
the exact opponent text used in the schedule and numeric `matchId`. State the sample size and dates,
flag roster/jersey uncertainty, and avoid claims beyond the supplied reports.
The Tumba scout demonstrates a three-game sample; the Skuru scout demonstrates
a one-game sample. Keep coach advice specific and actionable.

## Profixio EMP-feed workflow

When a valid EMP URL is available, append it to the appropriate
`data/sources_XX-YY.txt` file and run:

```bash
python3 scripts/update_stats.py
```

It downloads uncached feeds to `data/raw/`, writes summaries to
`data/processed/`, and runs the builder. It deliberately skips an existing
`data/raw/game_<id>.json`; do not delete or replace historical raw feeds merely
because a signed URL has expired. `python3 scripts/build_stats.py` is the
offline deterministic rebuild command when all needed raw data is already
present.

## Verification and safe handoff

Before committing a content update, run a fresh rebuild and inspect the output:

```bash
python3 scripts/build_stats.py
jq -e . docs/data/26-27/kog_schedule.json >/dev/null
jq -e . docs/data/26-27/kog_players.json >/dev/null
jq -e . docs/data/game_reviews.json >/dev/null
python3 -m unittest discover -s tests
git diff --check
```

For a new manual ledger, also programmatically total its scoring and fouls and
compare them to the PDF final score and team-foul totals. Confirm the final
event shows the official final score and all four periods are present.

Keep changes narrowly scoped. This repo can have user-owned untracked raw or
processed files; never delete, reset, or stage them automatically. If the main
checkout is dirty, use a clean worktree for the task. In the final handoff,
state the result, source used, verification performed, commit hash, and whether
the Pages deployment completed.
