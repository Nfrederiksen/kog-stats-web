# KOG roadmap

## Shipped

- V20 is the default mobile game centre. Home, Schedule, Players and Team support season switching. Both PDF and EMP games have interactive timelines where logs exist. Legacy retains the original design. The comparison switch is manual.
- Both builds use the season feeds. The schedule, latest result, player rankings, heatmap, margins, season records and game views update on rebuild. Reports are optional.
- Each opponent has one jersey color per season. Browser previews are local. Maintainers can publish the season file through GitHub.

## Next steps

1. Build a reusable PDF importer. Test against the available protocols, including away games, leading zeros, corrections and conflicting period markers. Reject or flag unresolved discrepancies before writing.
2. Make validated per-game records the source for cumulative player totals. Capture confirmed participation separately from events. Reimporting a match must replace its prior contribution. Reconcile with existing overrides before retiring them.
3. Add a simple Windows import, verification and publishing workflow with a review step. Keep coach reports and scouting optional.
4. Reconcile the 2023–24 scoring discrepancy and fill the four missing logs if the official protocols become available.
