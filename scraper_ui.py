#!/usr/bin/env python3
"""Local scraper web UI: stats/start/stop/rate/logs.
  python3 scraper_ui.py  -> http://localhost:8010
Runs ./dist/scratch-forum-scraper(.exe) if present else scraper.py.
"""
from __future__ import annotations
import collections, json, os, subprocess, sys, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
ROOT = Path(__file__).resolve().parent
os.environ["SITE_ONLY"] = "0"
from forum_index.config import CONFIG
from forum_index.db import Database
from forum_index.scraper import ProxyPool
proxies = ProxyPool()
logs = collections.deque(maxlen=500); proc = None; lock = threading.Lock()
db = Database(CONFIG)
db_error = ""
try:
    db.init_schema()
except Exception as e:
    # Never crash-loop Docker on a bad Turso pair (e.g. 404
    # "auth role not found" = token for a different database):
    # stay up, show the error in the UI/logs, don't autostart.
    # Fix .env URL/token pairs, then restart / press Start.
    db_error = str(e)
    logs.append(f"Turso init failed, scraper not started: {e}")
    print(logs[-1], flush=True)

def cmd():
    for p in [ROOT/"dist"/"scratch-forum-scraper.exe", ROOT/"dist"/"scratch-forum-scraper", Path("/usr/local/bin/scratch-forum-scraper")]:
        if p.exists(): return [str(p), "lifecycle"]
    return [sys.executable, str(ROOT/"scraper.py"), "lifecycle"]

def start():
    global proc
    with lock:
        if proc and proc.poll() is None: return False
        proc = subprocess.Popen(cmd(), cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        def pump():
            for line in proc.stdout: logs.append(line.rstrip())
        threading.Thread(target=pump, daemon=True).start(); return True

def stop():
    global proc
    with lock:
        if proc and proc.poll() is None: proc.terminate(); return True
        return False

PAGE = """<!doctype html><title>Scraper</title><body style="font-family:system-ui;background:#0b0e1a;color:#eee;padding:20px">
<h1>Scratch Forum Scraper</h1><div id=s>loading</div>
<button onclick="fetch('/start',{method:'POST'}).then(r)">Start</button>
<button onclick="fetch('/stop',{method:'POST'}).then(r)">Stop</button>
<pre id=l style="white-space:pre-wrap"></pre>
<script>async function r(){let d=await(await fetch('/api')).json();
s.textContent=(d.db_error?('DB ERROR: '+d.db_error+' '):'')+`running=${d.running} posts=${d.posts} pps=${d.pps} buffered=${d.buffered} proxies=${d.proxies.configured} healthy=${d.proxies.healthy} ok=${d.proxies.ok} fail=${d.proxies.fail}`;
l.textContent=d.logs.join('\\n')} r(); setInterval(r,2000)</script>"""

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        if self.path == "/api":
            try: st = db.stats(); buf = db.buffer_stats()
            except Exception as e: st, buf = {"posts": str(e)}, {}
            try: pps = db.posts_per_second()
            except Exception: pps = 0
            body = json.dumps({"running": bool(proc and proc.poll() is None),
                "db_error": db_error,
                "posts": st.get("posts"), "pps": pps,
                "buffered": buf.get("buffered_total"), "proxies": proxies.stats(), "logs": list(logs)[-100:]}).encode()
            ct = "application/json"
        else: body, ct = PAGE.encode(), "text/html"
        self.send_response(200); self.send_header("Content-Type", ct)
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def do_POST(self):
        ok = start() if self.path == "/start" else stop() if self.path == "/stop" else False
        body = json.dumps({"ok": ok}).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)

if __name__ == "__main__":
    port = int(os.environ.get("SCRAPER_UI_PORT", "8010"))
    print(f"scraper UI http://localhost:{port}")
    if os.environ.get("SCRAPER_AUTOSTART", "1") == "1" and not db_error: start()
    ThreadingHTTPServer(("0.0.0.0", port), H).serve_forever()
