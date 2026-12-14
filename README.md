# Scratch Forum Scraper (filesystem only)

No site, no frontend, no Render, no Turso, no database at all.
This repo is only the scraper + its local UI.

## Storage layout

```
C:/db/counter.txt
C:/db/<category-id>/<topic-id>/<post-id>.jsonl
```

`counter.txt` holds the live total posts indexed (one integer, updated
as posts are written, atomically replaced so other programs can read it
any time — e.g. a phone notification). On start the total resumes from
`counter.txt`; if it is missing/unreadable it is seeded once by counting
the post files already on disk. The UI shows it as **Total posts**, and
"Count files on disk" rewrites it from a full recount.

Example: `C:/db/7/42/100.jsonl` — one JSON object on one line per post
(id, category/topic, title, author, body_text, body_bbcode, body_html, dates,
position, url, scraped_at). Default root is `C:/db` on Windows,
`./db` elsewhere; override with `--db-root` or `DB_ROOT`.

Resume is by existing files: a topic folder already holding
`replies + 1` post files is skipped with no network request, and
existing post files are never overwritten. Stop any time (UI Stop,
Ctrl+C, kill it) and start again to continue.

> **Warning: millions of files are slow.** The full forum is ~8.2M
> posts, so ~8.2M files plus ~750k topic folders. Listing, backing up,
> antivirus scans and the UI's "Count files on disk" will crawl, and
> each tiny file still costs a filesystem block. Use a fast SSD, keep
> the folder out of antivirus real-time scanning and sync tools
> (OneDrive/Dropbox), and expect directory operations to get slower
> as topic folders fill. This layout is simple and crash-safe, not fast.

## Run (Windows)

Docker (UI at http://localhost:8010, data in `C:/db`):

```powershell
docker compose up --build
```

Single binary (no Python needed after building):

```powershell
py -m pip install pyinstaller
py build_scraper.py
dist\scratch-forum-scraper.exe
```

Plain Python, UI or headless:

```powershell
py scraper_ui.py                  # UI + autostart, localhost:8010
py scraper.py --rps 10   # 50% CPU default, queue 5000
py scraper.py --category 7 --max-topics 100
py scraper.py --mode latest
py scraper.py --count             # count existing files (slow)
```

## UI

Dark app-like dashboard: live cards (posts written, posts/s = new
files only, req/s, skipped existing, topics, categories, errors),
posts/s + req/s chart, category progress table, logs/errors, and
controls — Start/Stop, req/s (applies live), workers, mode
(backfill/latest), categories, max topics, DB root, proxies.
Workers/DB root/mode/categories apply on next Start.

HTTP 401/521 from Scratch usually means the IP (e.g. a VPN exit) is
blocked; the scraper backs off 60s instead of hammering. Change VPN
server/country or turn the VPN off, or set proxies in the UI /
`PROXY_URLS` (comma/semicolon separated `http://host:port`).

## Tests

```powershell
py -m unittest discover -s tests -v
```
