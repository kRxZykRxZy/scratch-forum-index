#!/usr/bin/env python3
"""Run the Scratch Forum Index website.

Local:  python3 app.py            -> http://localhost:8000
Render: start command `python3 app.py`, PORT is provided by Render.
Optional env: TURSO_DATABASE_URL, TURSO_AUTH_TOKEN, SCRAPE_ON_START=1,
SCRAPE_INTERVAL_MINUTES=30, SCRAPE_RPS=5, CACHE_SIZE=10000.
"""
from __future__ import annotations

import threading
import time

from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG
from forum_index.db import Database
from forum_index.scraper import Scraper
from forum_index.web import App, serve


def main() -> None:
    db = Database(CONFIG)
    db.init_schema()
    cache = LatestPostsCache(CONFIG.cache_size, CONFIG.cache_body_chars)
    app = App(db, cache, scraper_factory=lambda rps=None: Scraper(db, cache, rps=rps))

    try:
        loaded = app.refresh_cache()
        print(f"cache: {loaded} latest posts loaded (backend: {db.backend})")
    except Exception as exc:
        print(f"cache warm-up failed (site still starts): {exc}")

    if CONFIG.scrape_on_start:
        print("SCRAPE_ON_START=1: starting a latest scrape in the background")
        app.trigger_scrape()

    if CONFIG.scrape_interval_minutes > 0:
        def loop():
            while True:
                time.sleep(CONFIG.scrape_interval_minutes * 60)
                app.trigger_scrape()

        threading.Thread(target=loop, daemon=True).start()
        print(f"auto-scrape every {CONFIG.scrape_interval_minutes} minutes")

    server = serve(app, CONFIG.host, CONFIG.port)
    print(f"Scratch Forum Index listening on http://{CONFIG.host}:{CONFIG.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("stopped")


if __name__ == "__main__":
    main()
