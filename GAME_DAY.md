# KOG game day

Use the current checkout of main. Read the latest season in `docs/data/seasons.json`. In the paths below, substitute its key for `26-27` when the season changes.

## Once per season

Choose the season on Home, then open **Team → Jersey colors**. Tap a swatch to change the opponent’s primary color. The change previews immediately on that browser and carries through every game against that opponent. **Reset preview** goes back to published colors. New opponents start red with white panels. White and light colors use black panels, trim and numbers.

To share changes, expand **Publish for everyone**, select **Copy colors**, then **Edit on GitHub**. Sign in with repository write access. Replace the whole JSON file with the copied text, review and commit to main. Alternatively paste into `docs/data/26-27/opponent_colors.json` in your checkout and publish normally. Check in a fresh browser after deployment. A visitor can only change their own preview.

## Before tipoff

1. Check the match ID, opponent, date and home or away in `data/schedule_26-27.csv`. Edit that row for a schedule change.
2. To request a scout, provide the opponent’s previous PDFs and say “Prep the next card.” You can also write it yourself in `docs/data/opponent_scouts.json`. Use the numeric match ID for a return game. Earlier plans stay with the original match.
3. Rebuild and check **Schedule → Upcoming → View matchup**. Without a report, the schedule, calendar, directions and previous meeting still work.

## After the game

For agent help, provide the official PDF and any firsthand context. Ask for the game, player totals, timeline, diff and candid coach debrief.

Without an agent, choose the available source.

| Available input | Action |
| --- | --- |
| Final score only | Enter home and away scores in the schedule. The site can publish a result before detailed stats arrive. |
| PDF score sheet | Enter the result, player totals and event log manually as described in [DATA.md](DATA.md). A reusable PDF importer is still planned. |
| Valid EMP feed | Add its URL to the season sources file. Run `python3 scripts/update_stats.py`. Check warnings and confirm the match was fetched. Check cumulative overrides before mixing feeds with manually entered games. |

A report is optional. Add a review in `docs/data/game_reviews.json` whenever ready. A short timeline headline and recap can be added in `site/stories.json`.

## Verify and publish

```sh
python3 scripts/build_stats.py
python3 -m unittest discover -s tests
git diff --check
git status --short
python3 -m http.server 8000 --directory docs --bind 127.0.0.1
```

Check the [local site](http://127.0.0.1:8000/). Verify the next fixture, score order, both team totals, player totals, last play, season records and Legacy link. Stop the server with Ctrl+C.

Stage only the relevant source files and rebuilt outputs including `docs/index.html` and any changed `docs/season-*.html` pages. Review the staged diff, commit and push to main. Check **Actions → Update Stats**, then the Pages deployment for the newest commit. Check [Home](https://nfrederiksen.github.io/kog-stats-web/) and [Legacy](https://nfrederiksen.github.io/kog-stats-web/legacy.html) after deployment.
