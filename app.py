#!/usr/bin/env python3
"""Run the Scratch Forum Index website.

Local:  python3 app.py            -> http://localhost:8000
Render: start command `python3 app.py`, PORT is provided by Render.
Optional env: TURSO_DATABASE_URL, TURSO_AUTH_TOKEN, SCRAPE_ON_START=1,
SCRAPE_INTERVAL_MINUTES=30, SCRAPE_RPS=10, CACHE_MB=100.
"""
from __future__ import annotations


import signal
import threading

from forum_index import cpp_hot
from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG
from forum_index.db import Database
from forum_index.scraper import Scraper, prepare_multiprocessing
from forum_index.web import App, serve


def main() -> None:
    # Optional C++ hot components: Render build compiles them
    # (render.yaml buildCommand) so the binary is present at
    # start; this background build is the local/fallback path.
    # The site serves immediately on the Python fallback meanwhile,
    # and the cache upgrades to C++ once the library appears.
    threading.Thread(target=cpp_hot.ensure_built, daemon=True,
                     name="cpp-hot-build").start()
    db = Database(CONFIG)
    db.init_schema()
    cache = LatestPostsCache(CONFIG.cache_max_bytes, CONFIG.cache_body_chars)
    app = App(db, cache, scraper_factory=lambda **kw: Scraper(db, cache, **kw))

    # Cache warm-up pages ~60k posts from Turso: on 0.1 CPU that
    # blocked the port for minutes (100% CPU, nothing loading).
    # Serve first; warm in background, site reads DB meanwhile.
    def _warm():
        try:
            loaded = app.refresh_cache()
            print(f"cache: {loaded} latest posts loaded (backend: {db.backend})")
        except Exception as exc:
            print(f"cache warm-up failed (site still starts): {exc}")
    threading.Thread(target=_warm, daemon=True, name="cache-warm").start()

    # Lifecycle (default when scraping is enabled): backfill everything,
    # wait REINDEX_INTERVAL_MINUTES, reindex from the newest end for new
    # topics/posts, wait, loop forever. Non-blocking background thread;
    # the website serves cache/Turso only and never waits on the scraper.
    mode = getattr(CONFIG, "scrape_mode", "lifecycle")
    if getattr(CONFIG, "site_only", False) or mode == "off":
        print("SITE-ONLY: scraper disabled, reading Turso/JSONPad, 100MB cache")
    elif mode == "latest" and not CONFIG.lifecycle_enabled:
        print("SCRAPE_MODE=latest: periodic latest scrape")
        app.trigger_scrape("latest")
    else:
        # Default first run: full backfill, keep running continuously,
        # resume from checkpoints after restart/sleep (watchdog), then
        # wait + recheck loop. SCRAPE_MODE=backfill means the same.
        print(f"SCRAPE_MODE={mode}: backfill -> wait -> reindex -> loop "
              f"(reindex every {CONFIG.reindex_interval_minutes} min)")
        app.start_lifecycle()
        app.start_watchdog()

    server = serve(app, CONFIG.host, CONFIG.port)
    print(f"Scratch Forum Index listening on http://{CONFIG.host}:{CONFIG.port}")

    def shutdown(signum, _frame):
        # Render sends SIGTERM on deploy/sleep: flush buffered rows to
        # Turso before exiting instead of losing up to a minute.
        print(f"signal {signum}: flushing write buffer, shutting down")
        app.stop_lifecycle()
        try:
            db.flush_buffer(reason="shutdown")
        except Exception as exc:
            print(f"shutdown flush failed: {exc}")
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("stopped")
    finally:
        try:
            db.close()  # final flush + stop timer
        except Exception as exc:
            print(f"final flush failed: {exc}")


if __name__ == "__main__":
    prepare_multiprocessing()
    main()
