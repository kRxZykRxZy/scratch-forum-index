# Scratch Forum Scraper (SQLite per category)

No site, no Render, no Turso. Scraper + local UI + Colab notebook.

## Storage

```
C:/db/counter.txt
C:/db/<category-id>.db      e.g. C:/db/7.db — 39 files total
```

One SQLite DB per category (WAL mode): `posts` table (id, topic_id,
author, body_text, **body_bbcode**, body_html, created/edited dates,
position, url, topic title/author, scraped_at), `topics`, `meta`,
indexes on `(topic_id, position)`, `author`, `created_at`, and an
FTS5 full-text index over body_text+body_bbcode (`--no-fts` / `FTS=0`
to skip it for faster flushes). Query example:

```sql
SELECT id, author, body_bbcode FROM posts WHERE topic_id = 42 ORDER BY position;
SELECT p.id FROM posts_fts f JOIN posts p ON p.id = f.rowid
 WHERE posts_fts MATCH 'scratchblocks';
```

`counter.txt` is the live total (one integer, atomically replaced),
resumed on start, seeded from the DBs if missing. Resume is by post
ids already in the DB: complete topics are skipped with no request.
**Legacy migration:** old `C:/db/<category>/<topic>/<post>.jsonl`
folders are auto-imported into `<category>.db` on start / `--count` /
`--migrate` (batched, originals kept, folder marked
`.migrated-to-sqlite`). You can delete the old folders after checking.

## RAM cache (5GB) + proxies

Posts accumulate in a **5GB RAM cache** and flush into SQLite (one
transaction per category) **only at 5GB**, on **Flush cache to disk**,
or safety flush on Stop/finish. Never periodic — except Colab mode
(below). Crash before flush loses cached posts; they re-scrape next
run and counter.txt may overcount until "Count posts in DB" repairs it.

Proxies rotate per request with per-proxy health/backoff; direct is
fallback. `PROXY_URLS=http://host1:port;http://host2:port`, UI box, or
`--proxies`. Public keyless proxies opt-in only (`PUBLIC_PROXIES=1`).
**cors.lol needs an API key:** set `CORS_LOL_API_KEY=clol_live_…`
(env / Docker / Colab secret) or paste it into the UI password field.
That alone adds `api.cors.lol` to the rotation (other public proxies
stay off), sent as the `X-API-Key` header per cors.lol docs. The key
is never echoed in the UI/logs/stats — only "key set" is shown. Never
commit it. Free tier is ~30 req/min / 1,000 req/day, so it is a
fallback in the rotation, not a primary route at high req/s.

**Geonix free proxies (auto-fetch):** tick **Geonix free proxies** in
the UI, set `GEONIX_PROXIES=1`, or pass `--geonix-proxies`. It parses
the free.geonix.com HTTP / HTTPS / SOCKS5 listing pages, TCP-health-
checks candidates, puts up to `GEONIX_LIMIT` (default 100) reachable
ones into the same health/cooldown rotation (SOCKS5 is native stdlib,
no pip installs), and refreshes every `GEONIX_REFRESH_SECONDS`
(default 900). Manual/public/cors.lol proxies stay in rotation
alongside; unticking removes only the Geonix group. Free proxies are
run by strangers, die fast, and can see unencrypted traffic — the
scraper only sends public forum GETs, but never route logged-in or
private traffic through them.

## Run (Windows)

```powershell
docker compose up --build        # UI localhost:8010, data C:/db
py build_scraper.py              # single binary -> dist\scratch-forum-scraper.exe
py scraper_ui.py                 # UI + autostart
py scraper.py --rps 10           # headless, 50% CPU, queue 5000
py scraper.py --migrate          # legacy JSONL -> SQLite, then count
py scraper.py --count
```

## Colab mode (Google Drive)

Open **`Scratch_Forum_Scraper_Colab.ipynb`** in Colab and run the cells:
mount Drive → clone → count → scrape.

- DBs + counter live at `/content/drive/MyDrive/scratch-forum-db`
  (`<category>.db` + `counter.txt`). Mounting Drive at startup **pulls**
  them; resume is automatic.
- **Auto flush/upload every 5 minutes**: RAM cache → SQLite on Drive,
  WAL-checkpointed, counter.txt flushed. A disconnect loses at most
  ~5 min of cached posts. Cache capped at 1GB RAM in Colab.
- Manual equivalent: `python3 scraper.py --colab --rps 10`
  (`COLAB=1` env also works; `--auto-flush-seconds N` overrides).
- 401/521 = Colab IP blocked: wait, lower `--rps`, or `--proxies ...`.
  Don't run two sessions on the same Drive folder at once.

## UI

Dark app-like dashboard: total/counter, RAM cache + flush state,
posts/s + req/s chart, proxy table, category progress, logs/errors;
Start/Stop, Flush, live req/s / cache / proxies, workers, CPU %,
queue, mode, categories, DB root.

## Tests

```powershell
py -m unittest discover -s tests -v
```
