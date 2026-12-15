# Kungsholmen OG stats

[Game centre](https://nfrederiksen.github.io/kog-stats-web/) · [Legacy site](https://nfrederiksen.github.io/kog-stats-web/legacy.html) · [Jersey colors](https://nfrederiksen.github.io/kog-stats-web/#colors)

GitHub Pages serves `docs/` from `main`. V20 is the mobile-first home page. Pick a season from the Home buttons or the year menu on Schedule, Players and Team. The Legacy button opens the same season in the original design. Both use the same published basketball data. The switch is manual and collects no comparison analytics.

## Run locally

Use Python 3.12 with the Europe/Stockholm time zone available. From a current checkout run

```sh
python3 scripts/build_stats.py
python3 -m unittest discover -s tests
python3 -m http.server 8000 --directory docs --bind 127.0.0.1
```

Open [localhost](http://127.0.0.1:8000/). Use HTTP so both designs can fetch their data. No npm build or AI service is required.

## Maintain the site

- [Game day](GAME_DAY.md) covers scores, scouts, updates and publishing.
- [Data reference](DATA.md) describes the sources, corrections and season rollover.
- [Agent instructions](AGENTS.md) define repeatable tasks and verification.
- [Roadmap](ROADMAP.md) separates shipped features from future automation.

Edit `site/render.py`, the templates in `site/` and the browser assets in `docs/ui/`. Running `python3 site/render.py` regenerates `docs/index.html` and the archived `docs/season-*.html` pages from the existing published feeds. Running the full builder first regenerates those feeds and then the page. The static HTML embeds game data so the main views do not depend on a sequence of live API requests. The browser reads the season jersey configuration separately.

`python3 scripts/update_stats.py` fetches missing configured EMP feeds and runs the same builder. It skips cached matches. Neither script reads PDFs. A push to main runs Update Stats and can create a follow-up refresh commit. Check the final Pages deployment and the live site.
