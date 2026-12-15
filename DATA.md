# Data reference

The current season is the first configured season with a schedule. The examples below use 26-27.

| Source | Ownership |
| --- | --- |
| `data/schedule_26-27.csv` | Numeric fixture ID, KOG home or away, opponent, local tipoff, venue, home score, away score |
| `data/manual_stats_26-27.json` | Numeric match IDs with manually recorded statistics, each once |
| `data/overrides_26-27.json` | Full cumulative player totals for manually maintained rows. These replace matching generated totals |
| `docs/data/26-27/playbyplay/game_<matchId>.json` | Manual event ledger for a PDF game. Preserve it as a source |
| `data/sources_26-27.txt`, when available | One configured EMP URL per line. Downloaded JSON is cached in `data/raw/` |
| `docs/data/opponent_scouts.json` | Game plans keyed by seasonKey, exact opponent and numeric matchId. Older entries without matchId belong to the first meeting |
| `docs/data/game_reviews.json` | Optional reviews keyed by seasonKey and numeric matchId |
| `site/stories.json` | Optional match ID to [headline, short recap] for V20 |
| `docs/data/26-27/opponent_colors.json` | Exact scheduled opponent name to six-digit hex, e.g. `{"Skuru Basket":"#ffffff"}`. Unassigned teams default to red |
| `data/links.txt` | External links |

## PDF entry and corrections

1. Match the official protocol number to the schedule. Record scores in home–away order even for KOG away games. Confirm both teams’ player totals, fouls, period sums and final score.
2. For detailed stats add the ID once to `manual_stats`. In `overrides`, update appearances, points, made baskets, made threes, made free throws and fouls from the sheet. Use the latest confirmed jersey as a string including leading zeros. Preserve each game’s actual jersey in its roster. Verify participation from the sheet where possible.
3. Calculate 2PM as FGM minus 3PM. Points equal 2 × 2PM + 3 × 3PM + FTM. PPG is total points divided by appearances rounded to one decimal. Compare all cumulative player points to the sum of KOG scores for games with complete player data.
4. Copy the structure of an existing manual ledger. Preserve rosters, starters and ordered events. A period start is `["start",1]`. An example event is `[1,"2-0","00","KOG","2p"]`. The string score is home–away. The team is KOG or Opponent. Keep the actual team mapping. Actions include 2p, 3p, Mål (made free throw), P, T, DI, FL and Timeout. Never add invented clocks or substitutions.
5. Where the printed periods disagree with event placement, preserve the log. Optional `printedPeriods` by side and `periodNote` document the discrepancy. Totals must agree. See match 32726857.
6. For a correction, subtract the prior contribution before applying the replacement. Update the roster, starters, events, affected totals and editorial copy together. Preserve confirmed corrections such as Axel Forsberg #13 replacing Lucas #10 against Tumba in match 32726822. Rebuild and check both designs.

The diff is KOG minus opponent for made twos, threes, free throws, fouls and recorded participants. The participation count uses starters and players with actions. The score sheet may omit players who entered without recording an action.

## Generated files and new seasons

The builder writes `docs/index.html`, `docs/data/seasons.json`, `kog_links.json`, season `kog_schedule.json`, `kog_players.json`, `last_updated.json` and EMP-derived logs. Manual game ledgers are inputs. The builder also writes `docs/season-<key>.html` for each earlier season. The V20 renderer converts the published EMP timeline to the compact event format in memory, using the processed lineup to include appearances without actions. EMP scores are KOG-first, while manual ledgers store home–away. The original source files stay intact. The four games without logs in 2023–24 keep their finals. That season’s player totals sum to 991 and the team scored 984. Preserve the discrepancy until the source can be checked.

Add the new season first in `SEASONS` in `scripts/build_stats.py` with its correct KOG team ID, create the schedule CSV, and create `docs/data/<season>/opponent_colors.json` containing `{}`. Add manual files or EMP sources as needed. Check an empty season before importing the first game. Preserve previous seasons and their colors.
