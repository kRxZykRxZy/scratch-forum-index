#!/usr/bin/env python3
"""Local scraper web UI with site-admin parity + live controls.

  python3 scraper_ui.py  -> http://localhost:8010

The scraper runs IN-PROCESS (thread + worker processes) sharing one
Database + latest-posts cache with this UI, so buffer/flush/cache/
proxy/http stats are the real live values (the old subprocess design
showed a second process's empty buffer) and controls apply live:
req/s (shared limiter), workers, flush timing/slices, proxies,
start/stop/restart per mode, flush now, recount, cache refresh,
reset cursors. Processes/CPU fraction apply on restart (reported as
pending). No auth: local only, do not expose publicly.
"""
from __future__ import annotations

import collections
import json
import os
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

os.environ["SITE_ONLY"] = "0"
os.environ.setdefault("PUBLIC_PROXIES", "1")

from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG
from forum_index.db import Database, utcnow
from forum_index.scraper import (ProxyPool, Scraper,
                                 handle_multiprocessing_helper,
                                 prepare_multiprocessing)

MODES = ("lifecycle", "backfill", "latest", "reindex", "sample")

# Editable config: name -> (default-from, min, max, kind)
def _defaults() -> dict:
    return {
        "rps": CONFIG.scrape_rps,
        "workers": CONFIG.scrape_workers,
        "processes": CONFIG.scrape_processes,  # 0 = auto from CPU %
        "cpu_fraction": max(CONFIG.scrape_cpu_fraction, 1.0)
        if os.environ.get("SCRAPE_CPU_FRACTION") else 1.0,
        "cpu_fraction_after_backfill": 1.0,
        "threads_per_process": CONFIG.scrape_threads_per_process,
        "write_concurrency": CONFIG.write_concurrency,
        "queue_size": CONFIG.scrape_queue_size,
        "http_connections": CONFIG.scrape_http_connections,
        "prefetch_pages": CONFIG.scrape_prefetch_pages,
        "flush_seconds": CONFIG.db_flush_seconds,
        "flush_slice_rows": CONFIG.db_flush_slice_rows,
        "buffer_max_mb": round(CONFIG.db_buffer_max_bytes / 1e6, 1),
        "reindex_interval_minutes": CONFIG.reindex_interval_minutes,
        "public_proxies": os.environ.get(
            "PUBLIC_PROXIES", "1").lower() in ("1", "true", "yes"),
        "proxy_urls": os.environ.get("PROXY_URLS", ""),
    }


RANGES = {  # name: (min, max)
    "rps": (0.2, 100.0), "workers": (1, 128), "processes": (0, 64),
    "cpu_fraction": (0.0, 1.0), "cpu_fraction_after_backfill": (0.0, 1.0),
    "threads_per_process": (0, 64), "write_concurrency": (1, 32),
    "queue_size": (4, 1024), "http_connections": (1, 512),
    "prefetch_pages": (0, 4096), "flush_seconds": (0, 3600),
    "flush_slice_rows": (50, 20000), "buffer_max_mb": (1, 512),
    "reindex_interval_minutes": (1, 1440),
}


class Controller:
    def __init__(self, db=None, cache=None, scraper_factory=None):
        self.logs = collections.deque(maxlen=1000)
        self.db = db if db is not None else Database(CONFIG)
        self.cache = cache if cache is not None else LatestPostsCache(
            CONFIG.cache_max_bytes, CONFIG.cache_body_chars)
        self._factory = scraper_factory or (
            lambda **kw: Scraper(self.db, self.cache, log=self.log, **kw))
        self.config = _defaults()
        self.db_error = ""
        try:
            self.db.init_schema()
        except Exception as exc:  # bad Turso pair: stay up, show error
            self.db_error = str(exc)
            self.log(f"Turso init failed, scraper not started: {exc}")
        # Admin-persisted req/s (same keys as site admin).
        try:
            if self.db.get_state("admin_rps_version", "") == "3":
                saved = self.db.get_state("admin_rps", "")
                if saved:
                    self.config["rps"] = max(0.2, min(float(saved), 100.0))
        except Exception:
            pass
        self.proxies = ProxyPool(self.config["proxy_urls"],
                                 self.config["public_proxies"])
        self.scraper = None
        self.thread = None
        self.mode = ""
        self.phase = "idle"
        self.started_at = ""
        self.last_error = ""
        self.cycles = 0
        self.retry_attempt = 0
        self.next_run_at = ""
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._stats_cache = (0.0, None)

    def log(self, message) -> None:
        line = f"{datetime.now(timezone.utc):%H:%M:%S} {message}"
        self.logs.append(line)
        print(line, flush=True)

    @property
    def running(self) -> bool:
        return bool(self.thread and self.thread.is_alive())

    # -- lifecycle ----------------------------------------------------
    def _make_scraper(self, mode: str):
        cfg = self.config
        fraction = (cfg["cpu_fraction"] if mode in ("backfill", "lifecycle")
                    else cfg["cpu_fraction_after_backfill"])
        return self._factory(
            rps=cfg["rps"], workers=cfg["workers"],
            write_concurrency=cfg["write_concurrency"],
            queue_size=cfg["queue_size"], cpu_fraction=fraction,
            cpu_mode="backfill" if mode in ("backfill", "lifecycle")
            else mode,
            processes=cfg["processes"] or None,
            threads_per_process=cfg["threads_per_process"] or None)

    def start(self, mode: str = "lifecycle") -> dict:
        if mode not in MODES:
            return {"ok": False, "error": f"unknown mode {mode!r}"}
        with self._lock:
            if self.running:
                return {"ok": False, "error": f"already running {self.mode}"}
            if self.db_error:
                # Retry init: user may have fixed .env pairs.
                try:
                    self.db.init_schema()
                    self.db_error = ""
                except Exception as exc:
                    self.db_error = str(exc)
                    return {"ok": False, "error": self.db_error}
            self._stop.clear()
            self.mode = mode
            self.phase = mode
            self.started_at = utcnow()
            self.last_error = ""
            self.thread = threading.Thread(
                target=self._run, args=(mode,), daemon=True,
                name=f"scraper-{mode}")
            self.thread.start()
        self.log(f"started {mode}")
        return {"ok": True, "mode": mode}

    def _run(self, mode: str) -> None:
        try:
            if mode == "lifecycle":
                self._lifecycle()
            else:
                self.scraper = self._make_scraper(mode)
                self._apply_live(self.scraper)
                fn = getattr(self.scraper, f"run_{mode}")
                stats = fn()
                self.log(f"{mode} done: pages={stats.pages} "
                         f"topics={stats.topics} posts={stats.posts} "
                         f"errors={stats.errors}")
        except Exception as exc:
            self.last_error = str(exc)
            self.log(f"{mode} failed: {exc}")
        finally:
            if self.scraper is not None:
                try:
                    self.scraper.close()
                except Exception:
                    pass
            self.phase = "idle"
            self.next_run_at = ""
            try:
                self.db.request_flush_async(reason="scraper-stop")
            except Exception:
                pass

    def _lifecycle(self) -> None:
        attempt = 0
        while not self._stop.is_set():
            self.phase = "backfill"
            self.scraper = self._make_scraper("backfill")
            self._apply_live(self.scraper)
            try:
                self.scraper.run_backfill()
                if self.scraper.backfill_status()["complete"]:
                    break
                if self._stop.is_set():
                    return
                raise RuntimeError("backfill incomplete, resuming")
            except Exception as exc:
                if self._stop.is_set():
                    return
                self.last_error = str(exc)
                self.retry_attempt = attempt + 1
                self.log(f"backfill failed, will resume: {exc}")
                self.scraper.close()
                if self._stop.wait(min(60, 5 * (attempt + 1))):
                    return
                attempt += 1
        self.scraper.close()
        while not self._stop.is_set():
            wait = self.config["reindex_interval_minutes"] * 60
            self.phase = "waiting"
            self.next_run_at = datetime.fromtimestamp(
                time.time() + wait, timezone.utc).strftime(
                    "%Y-%m-%d %H:%M:%S")
            if self._stop.wait(wait):
                return
            self.phase = "reindex"
            self.next_run_at = ""
            self.scraper = self._make_scraper("reindex")
            self._apply_live(self.scraper)
            try:
                stats = self.scraper.run_reindex()
                self.cycles += 1
                self.log(f"reindex done: posts={stats.posts} "
                         f"errors={stats.errors}")
            except Exception as exc:
                self.last_error = str(exc)
                self.log(f"reindex failed: {exc}")
            finally:
                self.scraper.close()

    def _apply_live(self, scraper) -> None:
        cfg = self.config
        scraper.apply_config({
            "rps": cfg["rps"], "workers": cfg["workers"],
            "threads_per_process": cfg["threads_per_process"] or None,
            "queue_size": cfg["queue_size"],
            "write_concurrency": cfg["write_concurrency"],
            "http_connections": cfg["http_connections"],
            "prefetch_pages": cfg["prefetch_pages"],
            "proxy_urls": cfg["proxy_urls"],
            "public_proxies": cfg["public_proxies"]})
        self.proxies = scraper.fetcher.proxies

    def stop(self) -> dict:
        self._stop.set()
        if self.scraper is not None:
            self.scraper.stop()
        self.log("stop requested (in-flight pages drain, then flush)")
        return {"ok": True, "running": self.running}

    def restart(self, mode: str = "") -> dict:
        mode = mode or self.mode or "lifecycle"

        def _again():
            self.stop()
            if self.thread:
                self.thread.join(timeout=120)
            self.start(mode)
        threading.Thread(target=_again, daemon=True).start()
        return {"ok": True, "restarting": mode}

    # -- controls -------------------------------------------------------
    def control(self, body: dict) -> dict:
        action = str(body.get("action", ""))
        try:
            if action == "start":
                return self.start(str(body.get("mode", "lifecycle")))
            if action == "stop" or action == "pause":
                return self.stop()
            if action == "restart":
                return self.restart(str(body.get("mode", "")))
            if action == "flush":
                return {"ok": True, "db_buffer":
                        self.db.request_flush_async(reason="scraper-ui")}
            if action == "recount":
                return {"ok": True,
                        "posts_count": self.db.refresh_posts_count()}
            if action == "cache_refresh":
                return {"ok": True, "cached_posts": self.refresh_cache()}
            if action == "reset_cursors":
                if body.get("confirm") is not True:
                    return {"ok": False,
                            "error": "reset needs confirm=true"}
                if self.running:
                    return {"ok": False,
                            "error": "stop the scraper before reset"}
                self.db.flush_buffer(reason="reset-cursors")
                Scraper(self.db, cpu_fraction=0, processes=1,
                        log=self.log).reset_cursors()
                self._stats_cache = (0.0, None)
                self.log("backfill cursors cleared")
                return {"ok": True}
            return {"ok": False, "error": f"unknown action {action!r}"}
        except Exception as exc:
            self.last_error = str(exc)
            return {"ok": False, "error": str(exc)}

    def refresh_cache(self) -> int:
        try:
            self.db.request_flush_async(reason="cache_refresh")
        except Exception:
            pass
        fresh = LatestPostsCache(self.cache.max_bytes,
                                 self.cache.body_chars)
        offset = 0
        while True:
            posts = self.db.latest_posts_page(limit=5000, offset=offset)
            if not posts:
                break
            retained = fresh.add(posts)
            offset += len(posts)
            if retained == 0 or len(posts) < 5000:
                break
        fresh_ids = {int(p["id"]) for p in fresh.snapshot()}
        missing = [p for p in self.cache.snapshot()
                   if int(p["id"]) not in fresh_ids]
        if missing:
            fresh.add(missing)
        return self.cache.adopt(fresh, refreshed_at=utcnow())

    def apply_config(self, body: dict) -> dict:
        applied, pending, errors = {}, {}, {}
        for key, value in body.items():
            if key in RANGES:
                try:
                    num = float(value)
                except (TypeError, ValueError):
                    errors[key] = "not a number"
                    continue
                lo, hi = RANGES[key]
                num = max(lo, min(num, hi))
                self.config[key] = (num if key in (
                    "rps", "cpu_fraction", "cpu_fraction_after_backfill",
                    "flush_seconds", "buffer_max_mb") else int(num))
            elif key == "public_proxies":
                self.config[key] = bool(value)
            elif key == "proxy_urls":
                self.config[key] = str(value or "")
            else:
                errors[key] = "unknown setting"
        cfg = self.config
        # DB flush knobs: live on the shared Database.
        self.db.flush_seconds = float(cfg["flush_seconds"])
        self.db.flush_slice_rows = int(cfg["flush_slice_rows"])
        self.db.buffer_max_bytes = int(cfg["buffer_max_mb"] * 1e6)
        self.db.write_concurrency = int(cfg["write_concurrency"])
        try:
            self.db._flush_deadline = time.monotonic() + max(
                1.0, self.db.flush_seconds)
            self.db._flush_wake.set()
        except Exception:
            pass
        applied.update({k: cfg[k] for k in (
            "flush_seconds", "flush_slice_rows", "buffer_max_mb",
            "reindex_interval_minutes")})
        # Proxies: live pool (also the running scraper's, same object
        # after _apply_live; mp workers restart to pick them up).
        stats = self.proxies.reconfigure(cfg["proxy_urls"],
                                         cfg["public_proxies"])
        applied["proxies"] = {"configured": stats["configured"],
                              "public_enabled": stats["public_enabled"]}
        if self.scraper is not None and self.running:
            result = self.scraper.apply_config(cfg)
            applied.update(result["applied"])
            pending.update(result["pending_restart"])
        else:
            applied.update({k: cfg[k] for k in (
                "rps", "workers", "threads_per_process", "queue_size",
                "write_concurrency", "http_connections",
                "prefetch_pages")})
            pending.update({k: cfg[k] for k in (
                "processes", "cpu_fraction",
                "cpu_fraction_after_backfill")})
        if "rps" in body:  # persist like site admin
            try:
                self.db.set_state("admin_rps", str(cfg["rps"]),
                                  immediate=True)
                self.db.set_state("admin_rps_version", "3",
                                  immediate=True)
                applied["rps_persisted"] = True
            except Exception as exc:
                errors["rps_persist"] = str(exc)
        self.log(f"config applied {applied} pending {pending}")
        return {"ok": not errors, "applied": applied,
                "pending_restart": pending, "errors": errors,
                "config": self.public_config()}

    def public_config(self) -> dict:
        cfg = dict(self.config)
        urls = [u for u in cfg.pop("proxy_urls").replace(
            ";", ",").replace("\n", ",").split(",") if u.strip()]
        cfg["proxy_urls_count"] = len(urls)  # never echo credentials
        return cfg

    # -- stats (admin parity) ------------------------------------------
    def _db_snapshot(self) -> dict:
        now = time.monotonic()
        at, value = self._stats_cache
        if value is not None and now - at < 5:
            return value
        snap = {"stats": {}, "categories": [], "checkpoints": {},
                "recent_runs": [], "state": {}, "error": ""}
        try:
            snap["stats"] = self.db.stats()
        except Exception as exc:
            snap["error"] = str(exc)
        try:
            cats = self.db.categories()
            cursors = self.db.get_states(
                [f"category_page:{c['id']}" for c in cats])
            by_cat = (snap["stats"].get("posts_count") or {}).get(
                "by_category") or {}
            snap["categories"] = [{
                "id": c["id"], "name": c.get("name"),
                "group": c.get("group_name"),
                "checkpoint": cursors.get(f"category_page:{c['id']}", ""),
                "posts": by_cat.get(str(c["id"])),
            } for c in cats]
            done = sum(1 for c in snap["categories"]
                       if c["checkpoint"] == "done")
            snap["checkpoints"] = {
                "categories_total": len(cats), "categories_done": done,
                "percent": round(100 * done / len(cats), 1) if cats else 0,
                "cursors": cursors}
        except Exception as exc:
            snap["error"] = snap["error"] or str(exc)
        try:
            runs, state = self.db.query_many([
                ("SELECT * FROM scrape_runs ORDER BY id DESC LIMIT 10", []),
                ("SELECT key, value FROM scrape_state "
                 "WHERE key NOT LIKE 'topic_page:%' LIMIT 100", [])])
            snap["recent_runs"] = runs
            snap["state"] = {r["key"]: r["value"] for r in state}
            snap["state"].update(self.db.buffered_states())
        except Exception:
            pass
        try:
            rows = self.db.query(
                "SELECT COUNT(*) AS n FROM scrape_state "
                "WHERE key LIKE 'topic_page:%'")
            snap["checkpoints"]["topic_cursors"] = int(rows[0]["n"])
        except Exception:
            snap["checkpoints"]["topic_cursors"] = None
        self._stats_cache = (now, snap)
        return snap

    def api(self) -> dict:
        snap = self._db_snapshot()
        stats = snap["stats"]
        try:
            buffer = self.db.buffer_stats()
        except Exception as exc:
            buffer = {"error": str(exc)}
        try:
            pps = self.db.posts_per_second() or 0
        except Exception:
            pps = 0
        scraper_status = (self.scraper.status()
                          if self.scraper is not None else None)
        proxies = (scraper_status["proxies"] if scraper_status
                   else self.proxies.stats())
        errors = [e for e in (self.db_error, self.last_error,
                              snap["error"], stats.get("stats_error"),
                              buffer.get("last_flush_error"),
                              (stats.get("posts_count") or {}).get("error"))
                  if e]
        return {
            "ok": True, "running": self.running, "mode": self.mode,
            "phase": self.phase, "started_at": self.started_at,
            "next_run_at": self.next_run_at, "cycles": self.cycles,
            "retry_attempt": self.retry_attempt,
            "db_error": self.db_error, "last_error": self.last_error,
            "errors": errors,
            "posts": stats.get("posts"), "pps": round(float(pps), 2),
            "buffered": buffer.get("buffered_total"),
            "stats": stats, "categories": snap["categories"],
            "checkpoints": snap["checkpoints"],
            "recent_runs": snap["recent_runs"], "state": snap["state"],
            "db_buffer": buffer,
            "cache": self.cache.stats(),
            "proxies": proxies,
            "scraper": scraper_status,
            "turso_rollover": (self.db.rollover_stats()
                               if hasattr(self.db, "rollover_stats")
                               else {}),
            "config": self.public_config(),
            "logs": list(self.logs)[-200:],
        }


PAGE = """<!doctype html><html><head><meta charset=utf-8>
<meta name=viewport content="width=device-width,initial-scale=1">
<title>Scratch Forum Scraper</title><style>
body{font-family:system-ui;background:#0b0e1a;color:#eee;margin:0;padding:16px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px}
.card{background:#151a2e;border:1px solid #26304f;border-radius:12px;padding:12px;margin:10px 0}
.big{font-size:26px;font-weight:800}.muted{color:#9aa7c7;font-size:12px}
button{background:#2563eb;color:#fff;border:0;border-radius:8px;padding:8px 12px;margin:2px;cursor:pointer}
button.alt{background:#334155}button.danger{background:#b91c1c}button.warn{background:#b45309}
input,select,textarea{background:#0b0e1a;color:#eee;border:1px solid #334155;border-radius:6px;padding:6px;width:110px}
label{display:inline-block;margin:4px 8px 4px 0;font-size:13px;color:#cbd5e1}
table{border-collapse:collapse;width:100%;font-size:13px}td,th{padding:4px 8px;border-bottom:1px solid #26304f;text-align:left}
pre{white-space:pre-wrap;max-height:300px;overflow:auto;font-size:12px}
.err{color:#f87171}.ok{color:#4ade80}details{margin:8px 0}
</style></head><body>
<h1>Scratch Forum Scraper</h1><div id=err class=err></div>
<div class=grid id=cards></div>
<div class=card><h3>Controls</h3>
<select id=mode><option>lifecycle</option><option>backfill</option>
<option>latest</option><option>reindex</option><option>sample</option></select>
<button onclick="ctl('start')">Start</button>
<button class=warn onclick="ctl('stop')">Stop / pause</button>
<button class=alt onclick="ctl('restart')">Restart</button>
<button class=alt onclick="ctl('flush')">Flush now</button>
<button class=alt onclick="ctl('recount')">Recount</button>
<button class=alt onclick="ctl('cache_refresh')">Refresh cache</button>
<button class=danger onclick="resetCursors()">Reset cursors</button>
<span id=notice class=ok></span></div>
<div class=card><h3>Live config</h3><div id=cfg></div>
<label>proxy URLs (comma/line, credentials never shown back)<br>
<textarea id=proxy_urls rows=3 style="width:90%"></textarea></label>
<label><input type=checkbox id=public_proxies style="width:auto"> public proxies</label>
<button onclick="applyCfg()">Apply live</button>
<span class=muted>req/s, workers, flush, proxies apply now;
processes/CPU apply on restart.</span></div>
<div class=card><h3>Buffer / flush</h3><div id=buffer></div></div>
<div class=card><h3>Cache / proxies / HTTP / CPU</h3><div id=detail></div></div>
<div class=card><h3>Categories + checkpoints</h3><div id=cats></div></div>
<div class=card><h3>Recent runs</h3><div id=runs></div></div>
<div class=card><h3>Errors</h3><div id=errors class=err></div></div>
<div class=card><h3>Logs</h3><pre id=logs></pre></div>
<details><summary>Raw JSON</summary><pre id=raw></pre></details>
<script>
const FIELDS=[["rps","req/s"],["workers","workers"],["processes","processes (0=auto)"],
["cpu_fraction","CPU fraction"],["cpu_fraction_after_backfill","CPU after backfill"],
["threads_per_process","threads/process"],["write_concurrency","write concurrency"],
["queue_size","queue size"],["http_connections","HTTP connections"],
["prefetch_pages","prefetch pages"],["flush_seconds","flush seconds"],
["flush_slice_rows","flush slice rows"],["buffer_max_mb","buffer cap MB"],
["reindex_interval_minutes","reindex interval min"]];
cfg.innerHTML=FIELDS.map(([k,l])=>`<label>${l}<br><input id=c_${k} type=number step=any></label>`).join('');
let cfgLoaded=false;
const fmt=n=>n==null?'—':Number(n).toLocaleString();
async function post(path,body){let r=await fetch(path,{method:'POST',
 headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
 let d=await r.json(); notice.textContent=JSON.stringify(d).slice(0,300); refresh(); return d}
const ctl=a=>post('/api/control',{action:a,mode:mode.value});
const resetCursors=()=>{if(confirm('Clear all backfill cursors?'))
 post('/api/control',{action:'reset_cursors',confirm:true})};
function applyCfg(){let b={public_proxies:public_proxies.checked};
 for(let[k]of FIELDS)b[k]=Number(document.getElementById('c_'+k).value);
 if(proxy_urls.value.trim())b.proxy_urls=proxy_urls.value;
 post('/api/config',b)}
async function refresh(){try{let d=await(await fetch('/api')).json();
 err.textContent=d.db_error?('DB ERROR: '+d.db_error):'';
 let s=d.stats||{},b=d.db_buffer||{},c=d.cache||{},p=d.proxies||{},sc=d.scraper||{};
 cards.innerHTML=[["Posts",fmt(d.posts)],["Posts/s",d.pps],
  ["Status",(d.running?d.mode+' / '+d.phase:'idle')],
  ["Topics / categories",fmt(s.topics)+' / '+fmt(s.categories)],
  ["Buffered",fmt(b.buffered_total)],["Cache",fmt(c.cached_posts)+' posts'],
  ["Req/s",sc.rps??d.config.rps],["Measured req/s",sc.rps_measured??'—'],
  ["Backfill",(d.checkpoints.categories_done??'—')+'/'+
   (d.checkpoints.categories_total??'—')+' cats'],
  ["Proxies",p.healthy+'/'+p.configured+' healthy']]
  .map(([k,v])=>`<div class=card><div class=muted>${k}</div><div class=big>${v}</div></div>`).join('');
 buffer.innerHTML=`${fmt(b.buffered_posts)} posts · ${fmt(b.buffered_topics)} topics · `+
  `${fmt(b.buffered_categories)} categories · ${fmt(b.buffered_states)} checkpoints · `+
  `~${((b.buffer_approx_bytes||0)/1e6).toFixed(1)}/${fmt((b.buffer_max_bytes||0)/1e6)} MB<br>`+
  `flushing=${b.flushing} progress=${JSON.stringify(b.flush_progress||{})}<br>`+
  `last flush ${b.last_flush_at||'—'} (${b.last_flush_reason||''}, ${fmt(b.last_flush_rows)} rows) · `+
  `next ${b.next_flush_at||'—'} (in ${b.seconds_until_flush??'—'}s) · `+
  `${fmt(b.flush_count)} flushes · ${fmt(b.flushed_rows_total)} rows written · `+
  `queued ${b.flush_queued_requests??0} · slice ${fmt(b.flush_slice_rows)} · `+
  `write concurrency ${b.write_concurrency}`;
 detail.innerHTML=`cache ~${(c.cache_mb??0).toFixed(1)}/${c.cache_budget_mb} MB · `+
  `${c.cache_index} · refreshed ${c.cache_refreshed_at||'—'}<br>`+
  `proxies ok=${p.ok} fail=${p.fail} public=${p.public_enabled} `+
  (p.proxies||[]).map(x=>`${x.host||'?'}:${x.port||''} ok=${x.ok} fail=${x.fail} backoff=${x.backoff_s}s`).join(' · ')+
  `<br>CPU ${sc.cpu_fraction??'—'} of ${sc.cpu_cores??'—'} cores · `+
  `${sc.scrape_processes??'—'} processes x ${sc.scrape_threads_per_process??'—'} threads · `+
  `multiprocess=${sc.scrape_multiprocess} pool=${JSON.stringify(sc.pool)}<br>`+
  `run ${JSON.stringify(sc.run_stats||{})} queue depth ${sc.write_queue_depth??'—'}<br>`+
  `HTTP ${JSON.stringify((sc.http||{}))}<br>Turso ${JSON.stringify(d.turso_rollover)}`;
 cats.innerHTML='<table><tr><th>ID</th><th>Category</th><th>Group</th>'+
  '<th>Checkpoint</th><th>Posts</th></tr>'+(d.categories||[]).map(x=>
  `<tr><td>${x.id}</td><td>${x.name||''}</td><td>${x.group||''}</td>`+
  `<td>${x.checkpoint||'—'}</td><td>${fmt(x.posts)}</td></tr>`).join('')+
  `</table><div class=muted>topic cursors ${fmt(d.checkpoints.topic_cursors)} · `+
  `state ${JSON.stringify(d.state)}</div>`;
 runs.innerHTML=(d.recent_runs||[]).map(r=>`<div>${r.mode} · ${r.finished_at||'running'} · `+
  `${fmt(r.pages)} pages · ${fmt(r.topics)} topics · ${fmt(r.posts)} posts · ${fmt(r.errors)} errors</div>`).join('')||'none';
 errors.textContent=(d.errors||[]).join('\\n')||'none';
 logs.textContent=(d.logs||[]).join('\\n');
 raw.textContent=JSON.stringify(d,null,1).slice(0,20000);
 if(!cfgLoaded){cfgLoaded=true;for(let[k]of FIELDS)
   document.getElementById('c_'+k).value=d.config[k];
   public_proxies.checked=!!d.config.public_proxies}
}catch(e){err.textContent=String(e)}}
refresh();setInterval(refresh,2000);
</script></body></html>"""


def make_handler(controller: Controller):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, body: bytes, content_type: str):
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path.split("?")[0] == "/api":
                self._send(json.dumps(controller.api(),
                                      default=str).encode(),
                           "application/json")
            else:
                self._send(PAGE.encode(), "text/html")

        def do_POST(self):
            try:
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length) or b"{}")
            except Exception:
                body = {}
            path = self.path.split("?")[0]
            if path == "/api/config":
                result = controller.apply_config(body)
            elif path == "/api/control":
                result = controller.control(body)
            elif path == "/start":  # backwards compat
                result = controller.start(
                    str(body.get("mode", "lifecycle")))
            elif path == "/stop":
                result = controller.stop()
            else:
                result = {"ok": False, "error": "unknown path"}
            self._send(json.dumps(result, default=str).encode(),
                       "application/json")

    return Handler


def main() -> None:
    if handle_multiprocessing_helper():
        return
    prepare_multiprocessing()
    controller = Controller()
    port = int(os.environ.get("SCRAPER_UI_PORT", "8010"))
    print(f"scraper UI http://localhost:{port}", flush=True)
    if os.environ.get("SCRAPER_AUTOSTART", "1") == "1" \
            and not controller.db_error:
        controller.start(os.environ.get("SCRAPE_MODE", "lifecycle")
                         if os.environ.get("SCRAPE_MODE") in MODES
                         else "lifecycle")
    ThreadingHTTPServer(("0.0.0.0", port),
                        make_handler(controller)).serve_forever()


if __name__ == "__main__":
    main()
