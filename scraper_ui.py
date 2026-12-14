"""Clean dark app-like UI for the filesystem scraper (stdlib only)."""
from __future__ import annotations

import argparse
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from scraper import Config, Scraper, default_db_root

PAGE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Scratch Forum Scraper</title><style>
*{box-sizing:border-box}body{margin:0;font:14px/1.45 system-ui,Segoe UI,sans-serif;
background:#0b0e14;color:#e6e9f0}header{position:sticky;top:0;z-index:2;
display:flex;gap:12px;align-items:center;padding:14px 20px;
background:rgba(11,14,20,.92);backdrop-filter:blur(8px);
border-bottom:1px solid #1e2534}h1{font-size:17px;margin:0}
.dot{width:10px;height:10px;border-radius:50%;background:#5b6474}
.dot.on{background:#34d399;box-shadow:0 0 10px #34d39988}
main{max-width:1180px;margin:auto;padding:18px;display:grid;gap:14px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(165px,1fr));gap:12px}
.card{background:#121722;border:1px solid #1e2534;border-radius:14px;padding:16px}
.card h2{font-size:12px;text-transform:uppercase;letter-spacing:.08em;
color:#8b94a7;margin:0 0 10px}.big{font-size:28px;font-weight:700}
.sub{color:#8b94a7;font-size:12px;margin-top:4px;word-break:break-all}
button{background:#2563eb;color:#fff;border:0;border-radius:9px;
padding:9px 16px;font-weight:600;cursor:pointer}button:hover{background:#1d4ed8}
button.ghost{background:#1c2333;color:#e6e9f0}button.danger{background:#b91c1c}
.row{display:flex;gap:9px;flex-wrap:wrap;align-items:end}
label{display:grid;gap:4px;color:#8b94a7;font-size:12px}
input,select,textarea{background:#0b0e14;color:#e6e9f0;border:1px solid #2a3348;
border-radius:8px;padding:8px 10px;min-width:90px}input.wide{min-width:230px}
textarea{min-width:260px;font:12px ui-monospace,Consolas,monospace}
table{width:100%;border-collapse:collapse}td,th{padding:6px 8px;text-align:left;
border-bottom:1px solid #1e2534}th{color:#8b94a7;font-size:12px}
pre{margin:0;max-height:240px;overflow:auto;white-space:pre-wrap;
font:12px ui-monospace,Consolas,monospace;color:#aeb8cc}
.warn{border-color:#7c2d12;background:#1c120c;color:#fdba74}
canvas{width:100%;height:110px;display:block}
.bar{height:8px;background:#1c2333;border-radius:99px;overflow:hidden}
.bar i{display:block;height:100%;background:#34d399;width:0;transition:width .4s}
</style></head><body>
<header><span class="dot" id="dot"></span><h1>Scratch Forum Scraper</h1>
<span class="sub" id="phase">idle</span><span style="flex:1"></span>
<button id="start">Start</button>
<button class="ghost" id="flush">Flush cache to disk</button>
<button class="danger" id="stop">Stop</button>
</header><main>
<div class="card warn"><b>RAM cache first, disk on flush.</b> Posts are
held in a <b>5GB RAM cache</b> and flushed into SQLite
(<code id="layout"></code>, one DB per category) ONLY when the cache hits 5GB, you press
<b>Flush cache to disk</b> (safety flush on Stop/finish) — then it empties and
scraping continues. A crash before a flush loses cached posts (re-scraped
next run). Live total is in <code>counter.txt</code> in the DB root.
39 category DBs with topic/author/date indexes + FTS5 search.
Legacy JSONL folders auto-migrate into SQLite on start.</div>
<section class="grid" id="stats"></section>
<section class="card"><h2>Posts / second (new posts) &amp; requests / second</h2>
<canvas id="chart" width="1000" height="220"></canvas>
<div class="sub"><span style="color:#34d399">— posts/s</span>
<span style="color:#60a5fa">— req/s</span></div></section>
<section class="card"><h2>Controls</h2><div class="row">
<label>Req/s (live)<input id="rps" type="number" step="0.5" min="0.1"></label>
<label>Workers (0 = auto)<input id="workers" type="number" min="0" max="256"></label>
<label>CPU %<input id="cpu" type="number" min="5" max="100"></label>
<label>Queue<input id="queue" type="number" min="8"></label>
<label>Mode<select id="mode"><option>backfill</option><option>latest</option>
</select></label>
<label>Categories (blank = all)<input id="categories" placeholder="5,6,7"></label>
<label>Max topics (0 = ∞)<input id="max_topics" type="number" min="0"></label>
<label>DB root<input id="db_root" class="wide"></label>
<label>RAM cache total MB<input id="cache_mb" type="number" min="1"></label>
<label>Flush at MB<input id="cache_flush_mb" type="number" min="1"></label>
<label>Proxies (one per line, rotation)<textarea id="proxies" rows="3"
placeholder="http://host:port"></textarea></label>
<label>Public proxies<input id="public_proxies" type="checkbox"></label>
<label>Geonix free proxies (auto-fetch)<input id="geonix_proxies" type="checkbox"></label>
<label>Geonix limit<input id="geonix_limit" type="number" min="1" max="1000"></label>
<label>cors.lol API key<input id="cors_lol_api_key" type="password"
autocomplete="off" placeholder="clol_live_… (blank = keep)"></label>
<button id="apply">Apply</button>
<button class="ghost" id="count">Count posts in DB + migrate legacy</button>
</div><div class="sub">Req/s, cache size, flush threshold and proxies apply
instantly (rotation with per-proxy cooldown; direct is fallback when all
proxies cool down). Workers / DB root / mode / categories apply on next
Start. Proxy credentials are never shown back. Public proxies are keyless
and unreliable — off unless ticked. Setting a cors.lol API key (or CORS_LOL_API_KEY env) adds cors.lol to the rotation on its own, sent as the X-API-Key header; the key is never shown back.
Geonix auto-fetches free.geonix.com HTTP/HTTPS/SOCKS5 proxies, TCP-health-checks
them into the rotation and refreshes every 15 min (GEONIX_PROXIES=1 env also
works). Free proxies are run by strangers and die fast — health/cooldown
rotation + direct fallback handle that; never send logged-in traffic via them.</div>
</section>
<section class="card"><h2>RAM cache</h2>
<div class="bar"><i id="cachebar"></i></div><div class="sub" id="cachetext"></div>
</section>
<section class="card"><h2>Proxies (rotation)</h2>
<div class="sub" id="geonix_status"></div>
<table><thead><tr><th>Proxy</th><th>Source</th><th>Kind</th><th>Country</th><th>OK</th><th>Failed</th>
<th>Cooldown</th><th>Last error</th></tr></thead><tbody id="proxies_t"></tbody>
</table><div class="sub" id="proxies_none"></div></section>
<section class="card"><h2>Progress</h2>
<div class="bar"><i id="catbar"></i></div><div class="sub" id="cattext"></div>
<table><thead><tr><th>Category</th><th>Name</th><th>Topics seen</th>
<th>Forum posts</th><th>Done</th></tr></thead><tbody id="cats"></tbody></table>
</section>
<section class="card"><h2>Logs</h2><pre id="logs"></pre></section>
<section class="card"><h2>Errors</h2><pre id="errors"></pre></section>
</main><script>
const $=id=>document.getElementById(id), hist=[];
const fmt=n=>(n??0).toLocaleString();
async function post(path,body){await fetch(path,{method:'POST',
headers:{'Content-Type':'application/json'},body:JSON.stringify(body||{})});tick()}
$('start').onclick=()=>post('/api/control',{action:'start'});
$('flush').onclick=()=>post('/api/control',{action:'flush'});
$('stop').onclick=()=>post('/api/control',{action:'stop'});
$('count').onclick=()=>post('/api/control',{action:'count'});
$('apply').onclick=()=>post('/api/config',{rps:+$('rps').value,
workers:+$('workers').value,cpu_fraction:+$('cpu').value/100,
queue_size:+$('queue').value,mode:$('mode').value,
categories:$('categories').value,max_topics:+$('max_topics').value,
db_root:$('db_root').value,proxies:$('proxies').value,
public_proxies:$('public_proxies').checked,
geonix_proxies:$('geonix_proxies').checked,
geonix_limit:+$('geonix_limit').value,
cors_lol_api_key:$('cors_lol_api_key').value,
cache_mb:+$('cache_mb').value,cache_flush_mb:+$('cache_flush_mb').value});
let filled=false;
function card(t,v,s){return `<div class="card"><h2>${t}</h2>
<div class="big">${v}</div><div class="sub">${s||''}</div></div>`}
function draw(){const c=$('chart'),x=c.getContext('2d');
x.clearRect(0,0,c.width,c.height);if(hist.length<2)return;
const max=Math.max(1,...hist.flatMap(h=>[h[0],h[1]]));
[['#34d399',0],['#60a5fa',1]].forEach(([col,i])=>{x.strokeStyle=col;
x.lineWidth=3;x.beginPath();hist.forEach((h,j)=>{
const px=j/(119)*c.width,py=c.height-8-(h[i]/max)*(c.height-20);
j?x.lineTo(px,py):x.moveTo(px,py)});x.stroke()})}
async function tick(){try{const s=await(await fetch('/api')).json();
$('dot').className='dot'+(s.running?' on':'');
$('phase').textContent=s.phase+(s.current_category?
` · category ${s.current_category}`:'')+(s.current_topic?
` · topic ${s.current_topic}`:'');
$('layout').textContent=s.config.db_root+'/<category>.db';
if(!filled){filled=true;$('rps').value=s.config.rps;
$('workers').value=s.config.workers;$('cpu').value=Math.round(s.config.cpu_fraction*100);$('queue').value=s.config.queue_size;$('mode').value=s.config.mode;
$('categories').value=(s.config.categories||[]).join(',');
$('max_topics').value=s.config.max_topics;$('db_root').value=s.config.db_root;
$('cache_mb').value=s.config.cache_mb;$('cache_flush_mb').value=s.config.cache_flush_mb;
$('public_proxies').checked=!!s.config.public_proxies;
$('geonix_proxies').checked=!!s.config.geonix_proxies;
$('geonix_limit').value=s.config.geonix_limit;
$('cors_lol_api_key').placeholder=s.config.cors_lol_api_key_set?'key set (hidden) — blank = keep':'clol_live_…'}
hist.push([s.posts_per_second,s.measured_rps]);if(hist.length>120)hist.shift();
draw();
const disk=s.disk_count?fmt(s.disk_count.posts)+' posts in SQLite':'not counted';
$('stats').innerHTML=[
card('Total posts',fmt(s.counter_total),s.counter_path+' · live counter'),
card('Posts cached',fmt(s.posts_written),'this run · '+disk),
card('RAM cache',s.cache_mb+' / '+s.cache_cap_mb+' MB',
fmt(s.cache_posts)+' posts in RAM'+(s.cache_flushing?
' · FLUSHING '+fmt(s.cache_flushing_posts)+' posts ('+s.cache_flushing_mb+' MB)':'')),
card('Flushed to disk',fmt(s.posts_flushed),
s.cache_flush_count+' flushes'+(s.last_flush_at?' · last '+s.last_flush_at+
' ('+s.last_flush_reason+', '+fmt(s.last_flush_posts)+' posts, '+
s.last_flush_seconds+'s)':'')+(s.cache_flush_errors?' · '+s.cache_flush_errors+' errors kept in cache':'')),
card('Posts / second',s.posts_per_second,'new posts into cache'),
card('Requests / second',s.measured_rps,fmt(s.requests)+' total'),
card('Skipped existing',fmt(s.posts_skipped_existing),'resume by DB post ids'),
card('Topics done',fmt(s.topics_done),fmt(s.topics_seen)+' seen · '+
fmt(s.topics_skipped_complete)+' already complete'),
card('Categories',fmt(s.categories_done)+' / '+fmt(s.categories_total),''),
card('Errors',fmt(s.request_errors),(s.blocked_for_seconds?('blocked '+s.blocked_for_seconds+'s · streak '+s.block_streak+' · '):'')+(s.last_error||'')),
card('Queue',fmt(s.queue_depth),'max '+fmt(s.config.queue_size)+' · '+s.config.effective_workers+' workers · '+Math.round(s.config.cpu_fraction*100)+'% CPU'),
card('DB root',s.config.db_root,'<category>.db · SQLite per category')
].join('');
$('cachebar').style.width=Math.min(100,s.cache_percent)+'%';
$('cachetext').textContent=s.cache_mb+' MB cached + '+s.cache_flushing_mb+
' MB flushing of '+s.cache_cap_mb+' MB total · flushes at '+
s.cache_flush_at_mb+' MB or Flush button · '+fmt(s.cache_posts)+' posts in RAM';
const gx=s.geonix||{};
$('geonix_status').textContent=gx.enabled?
`Geonix: ${fmt(gx.count)} in rotation (${fmt(gx.healthy)}/${fmt(gx.fetched)} TCP-reachable last fetch${gx.last_fetch_at?', '+gx.last_fetch_at:''}, refresh ${Math.round((gx.refresh_seconds||900)/60)} min${gx.refreshing?', refreshing…':''})${gx.last_error?' · '+gx.last_error:''}`:
'Geonix: off — tick "Geonix free proxies" + Apply to auto-fetch HTTP/HTTPS/SOCKS5.';
$('proxies_t').innerHTML=(s.proxies||[]).map(x=>`<tr><td>${x.proxy}</td>
<td>${x.source||''}</td><td>${x.kind}</td><td>${x.country||''}</td><td>${fmt(x.ok)}</td><td>${fmt(x.fail)}</td>
<td>${x.cooling_down_seconds?x.cooling_down_seconds+'s':'—'}</td>
<td>${x.last_error||''}</td></tr>`).join('');
$('proxies_none').textContent=(s.proxies&&s.proxies.length)?'':
'No proxies configured — direct connection. Add proxies above or set PROXY_URLS.';
const pct=s.categories_total?100*s.categories_done/s.categories_total:0;
$('catbar').style.width=pct+'%';
$('cattext').textContent=fmt(s.categories_done)+' of '+
fmt(s.categories_total)+' categories';
$('cats').innerHTML=(s.categories||[]).map(c=>`<tr><td>${c.id}</td>
<td>${c.name}</td><td>${fmt(c.topics_seen)}</td><td>${fmt(c.post_count)}</td>
<td>${c.done?'✓':''}</td></tr>`).join('');
$('logs').textContent=(s.logs||[]).join('\n');
$('errors').textContent=(s.errors||[]).join('\n')||'none';
}catch(e){$('phase').textContent='UI disconnected'}}
tick();setInterval(tick,1000);
</script></body></html>"""


def make_handler(scraper):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, body, content_type="application/json", status=200):
            if isinstance(body, (dict, list)):
                body = json.dumps(body)
            raw = body.encode() if isinstance(body, str) else body
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path in ("/", "/index.html"):
                self._send(PAGE, "text/html; charset=utf-8")
            elif self.path == "/api":
                self._send(scraper.snapshot())
            elif self.path == "/health":
                s = scraper.snapshot()
                self._send({"ok": True, "running": s["running"],
                            "counter_total": s["counter_total"],
                            "counter_path": s["counter_path"],
                            "posts_written": s["posts_written"],
                            "posts_per_second": s["posts_per_second"],
                            "cache_posts": s["cache_posts"],
                            "cache_mb": s["cache_mb"],
                            "cache_cap_mb": s["cache_cap_mb"],
                            "cache_flushing": s["cache_flushing"],
                            "posts_flushed": s["posts_flushed"],
                            "proxy_count": s["proxy_count"],
                            "geonix": s["geonix"]})
            else:
                self._send({"error": "not found"}, status=404)

        def do_POST(self):
            try:
                length = int(self.headers.get("Content-Length") or 0)
                data = json.loads(self.rfile.read(length) or b"{}")
            except Exception:
                data = {}
            if self.path == "/api/control":
                action = data.get("action")
                if action == "start":
                    scraper.start()
                elif action == "stop":
                    scraper.stop()
                elif action == "count":
                    scraper.count_disk()
                elif action == "flush":
                    scraper.flush_cache()
                else:
                    return self._send({"error": "unknown action"}, status=400)
                self._send({"ok": True})
            elif self.path == "/api/config":
                self._send({"ok": True, "config": scraper.update_config(data)})
            else:
                self._send({"error": "not found"}, status=404)

    return Handler


def serve(scraper, host="127.0.0.1", port=8010, autostart=True):
    if autostart:
        scraper.start()
    server = ThreadingHTTPServer((host, port), make_handler(scraper))
    print(f"Scraper UI http://{host}:{port}  db root {scraper.config.db_root}",
          flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        scraper.stop()


def main(argv=None):
    p = argparse.ArgumentParser(description="Scratch forum scraper UI")
    p.add_argument("--db-root", default=default_db_root())
    p.add_argument("--rps", type=float,
                   default=float(os.environ.get("SCRAPE_RPS", 10)))
    p.add_argument("--workers", type=int,
                   default=int(os.environ.get("SCRAPE_WORKERS", 0)))
    p.add_argument("--host", default=os.environ.get("UI_HOST", "127.0.0.1"))
    p.add_argument("--port", type=int,
                   default=int(os.environ.get("UI_PORT", 8010)))
    p.add_argument("--no-autostart", action="store_true")
    a = p.parse_args(argv)
    cfg = Config.from_env()
    cfg.db_root, cfg.rps, cfg.workers = a.db_root, a.rps, a.workers
    serve(Scraper(cfg), host=a.host, port=a.port,
          autostart=not a.no_autostart)
    return 0


if __name__ == "__main__":
    if any("multiprocessing" in x or "tracker_fd" in x for x in sys.argv):
        sys.exit(0)
    raise SystemExit(main())
