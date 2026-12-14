#!/usr/bin/env python3
"""Scraper CLI.

  python3 scraper.py sample              tiny polite test run
  python3 scraper.py latest              refresh newest posts everywhere
  python3 scraper.py latest --topics 25 --category 7
  python3 scraper.py backfill            full resumable crawl
  python3 scraper.py backfill --max-category-pages 2
  python3 scraper.py reset-cursors       forget backfill checkpoints
  python3 scraper.py stats               print index stats

Env: TURSO_DATABASE_URL + TURSO_AUTH_TOKEN for Turso, else local SQLite.
SCRAPE_RPS (default 10, max 50) is the TOTAL rate across all workers.
SCRAPE_CPU_FRACTION (default 1.0) of cores run as fetch/parse worker
processes during backfill, dropping to
SCRAPE_CPU_FRACTION_AFTER_BACKFILL (default 0.7) for reindex/latest;
WRITE_CONCURRENCY caps concurrent Turso write pipelines.
"""
from __future__ import annotations

import argparse
import json
import os
# Local scraper (not Render): 100% CPU, lifecycle, writes Turso
# secondaries + JSONPad. Env/.env/embedded defaults still supply
# credentials; these switches override site-only .env values.
os.environ.setdefault("SITE_ONLY", "0")
os.environ["SITE_ONLY"] = "0"
os.environ.setdefault("PUBLIC_PROXIES", "1")
os.environ.setdefault("SCRAPE_CPU_FRACTION", "1.0")
os.environ.setdefault("SCRAPE_CPU_FRACTION_AFTER_BACKFILL", "1.0")

from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG
from forum_index.db import Database
from forum_index.scraper import (Scraper, handle_multiprocessing_helper,
                                 prepare_multiprocessing, stats_json)


def main() -> None:
    # Frozen binary: spawn/resource-tracker children re-exec this
    # exe with helper argv -- intercept before argparse sees it as
    # the mode ("invalid choice: 'from multiprocessing...'").
    if handle_multiprocessing_helper():
        return
    prepare_multiprocessing()
    ap = argparse.ArgumentParser(description="Scratch forum scraper")
    ap.add_argument("mode", nargs="?", default="lifecycle", choices=["sample", "latest", "backfill", "reindex", "lifecycle",
                                     "reset-cursors", "stats"])
    ap.add_argument("--topics", type=int, default=10,
                    help="latest mode: topics refreshed per category")
    ap.add_argument("--category", type=int, action="append", default=None,
                    help="limit to category id (repeatable)")
    ap.add_argument("--max-category-pages", type=int, default=None,
                    help="backfill: stop after N topic-list pages per category")
    ap.add_argument("--rps", type=float, default=None,
                    help="total requests/second across workers (max 10)")
    ap.add_argument("--workers", type=int, default=None,
                    help="parallel fetch workers (default SCRAPE_WORKERS=8)")
    ap.add_argument("--write-concurrency", type=int, default=None,
                    help="concurrent Turso write pipelines "
                         "(default WRITE_CONCURRENCY=4)")
    args = ap.parse_args()

    db = Database(CONFIG)
    db.init_schema()
    print(f"backend: {db.backend}")

    if args.mode == "stats":
        print(json.dumps(db.stats(), indent=2, default=str))
        print("write buffer:", json.dumps(db.buffer_stats(), default=str))
        return
    if args.mode == "reset-cursors":
        Scraper(db).reset_cursors()
        print("backfill cursors cleared")
        return

    cache = LatestPostsCache(CONFIG.cache_max_bytes, CONFIG.cache_body_chars)

    def make_scraper(mode):
        # 100% CPU until backfill finishes, 70% after (config).
        fraction = (CONFIG.scrape_cpu_fraction if mode == "backfill"
                    else CONFIG.scrape_cpu_fraction_after_backfill)
        if CONFIG.scrape_cpu_fraction <= 0:
            fraction = 0.0
        return Scraper(db, cache, rps=args.rps, workers=args.workers,
                       write_concurrency=args.write_concurrency,
                       cpu_fraction=fraction, cpu_mode=mode)

    scraper = make_scraper(
        "backfill" if args.mode in ("backfill", "lifecycle") else args.mode)
    try:
        if args.mode == "sample":
            stats = scraper.run_sample()
        elif args.mode == "reindex":
            stats = scraper.run_reindex()
        elif args.mode == "lifecycle":
            # backfill (100% CPU) -> wait -> reindex (70%) -> loop.
            # Write timeouts retry/resume, never crash the loop.
            import time as _time
            attempt = 0
            while True:
                try:
                    scraper.run_backfill()
                    if scraper.backfill_status()["complete"]:
                        break
                except Exception as exc:
                    print(f"backfill failed, will resume: {exc}",
                          flush=True)
                _time.sleep(min(60, 5 * (attempt + 1)))
                attempt += 1
            scraper.close()
            scraper = make_scraper("reindex")
            while True:
                _time.sleep(CONFIG.reindex_interval_minutes * 60)
                attempt = 0
                while True:
                    try:
                        stats = scraper.run_reindex()
                        break
                    except Exception as exc:
                        print(f"reindex failed, will resume: {exc}",
                              flush=True)
                        _time.sleep(min(60, 5 * (attempt + 1)))
                        attempt += 1
                print("reindex done:", stats_json(stats), flush=True)
        elif args.mode == "latest":
            stats = scraper.run_latest(max_topics_per_category=args.topics,
                                       category_ids=args.category)
        else:
            stats = scraper.run_backfill(
                max_category_pages=args.max_category_pages,
                category_ids=args.category)
        print("done:", stats_json(stats))
        print("index:", json.dumps(db.stats(), default=str))
    except KeyboardInterrupt:
        scraper.stop()
        try:
            db.flush_buffer(reason="shutdown")
        except Exception as exc:
            print(f"shutdown flush failed: {exc}")
        print("interrupted — cursors are checkpointed, re-run to resume")
        return
    finally:
        scraper.close()  # stop worker processes
        # Buffered rows flush at run end (record_run); close() is the
        # belt-and-braces final flush + timer stop on every exit path.
        try:
            db.close()
        except Exception as exc:
            print(f"final flush failed: {exc}")


if __name__ == "__main__":
    main()
