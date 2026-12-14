// Scratch Forum Index — single-binary C++ scraper + API server.
// Render: serves /health, /api/posts-count, /api/posts-per-second while
// scraping Scratch forums at up to SCRAPE_RPS (default 100) req/s into
// one SQLite file per category, periodically pushed to Backblaze B2
// (S3-compatible, SigV4). Proxies: Geonix auto-fetch + cors.lol (env key)
// + manual PROXY_URLS, rotated with per-proxy cooldown; direct fallback.
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <climits>
#include <cstdarg>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <deque>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <curl/curl.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>
#include <sqlite3.h>

#if defined(__AVX2__)
#include <immintrin.h>
#endif

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

static std::string envs(const char* k, const std::string& d = "") {
    const char* v = std::getenv(k);
    return v && *v ? std::string(v) : d;
}
static long envl(const char* k, long d) {
    const char* v = std::getenv(k);
    return v && *v ? std::atol(v) : d;
}
static std::mutex g_log_mu;
static void logf_(const char* fmt, ...) {
    char buf[1024];
    va_list ap; va_start(ap, fmt);
    std::vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    std::lock_guard<std::mutex> lk(g_log_mu);
    std::fprintf(stderr, "[%s] %s\n", [] {
        static thread_local char t[32];
        std::time_t now = std::time(nullptr);
        std::strftime(t, sizeof t, "%H:%M:%S", std::gmtime(&now));
        return t;
    }(), buf);
    std::fflush(stderr);
}
#define LOG(...) logf_(__VA_ARGS__)

// ------------------------------------------------------------------ SIMD find
// AVX2 first-byte scan + verify; falls back to memmem. Hot path for parsing.
static const char* simd_find(const char* hay, size_t hlen,
                             const char* needle, size_t nlen) {
    if (!nlen || hlen < nlen) return nullptr;
#if defined(__AVX2__)
    if (__builtin_cpu_supports("avx2") && hlen >= 32) {
        const __m256i first = _mm256_set1_epi8(needle[0]);
        size_t limit = hlen - nlen, i = 0;
        for (; i + 32 <= limit + 1; i += 32) {
            __m256i chunk = _mm256_loadu_si256(
                reinterpret_cast<const __m256i*>(hay + i));
            unsigned mask = (unsigned)_mm256_movemask_epi8(
                _mm256_cmpeq_epi8(chunk, first));
            while (mask) {
                size_t pos = i + __builtin_ctz(mask);
                if (pos <= limit && !std::memcmp(hay + pos, needle, nlen))
                    return hay + pos;
                mask &= mask - 1;
            }
        }
        for (; i <= limit; ++i)
            if (hay[i] == needle[0] && !std::memcmp(hay + i, needle, nlen))
                return hay + i;
        return nullptr;
    }
#endif
    return static_cast<const char*>(memmem(hay, hlen, needle, nlen));
}
static size_t find_from(const std::string& s, const char* needle, size_t from = 0) {
    if (from >= s.size()) return std::string::npos;
    const char* p = simd_find(s.data() + from, s.size() - from,
                               needle, std::strlen(needle));
    return p ? size_t(p - s.data()) : std::string::npos;
}
static std::string trim(const std::string& s) {
    size_t a = s.find_first_not_of(" \t\r\n"), b = s.find_last_not_of(" \t\r\n");
    return a == std::string::npos ? "" : s.substr(a, b - a + 1);
}
static std::string html_unescape(std::string s) {
    static const std::pair<const char*, const char*> ents[] = {
        {"&amp;", "&"}, {"&lt;", "<"}, {"&gt;", ">"}, {"&quot;", "\""},
        {"&#39;", "'"}, {"&apos;", "'"}, {"&nbsp;", " "}};
    for (auto& e : ents) {
        size_t p = 0;
        while ((p = s.find(e.first, p)) != std::string::npos) {
            s.replace(p, std::strlen(e.first), e.second);
            p += std::strlen(e.second);
        }
    }
    return s;
}
static std::string url_encode(const std::string& s) {
    static const char* hex = "0123456789ABCDEF";
    std::string o; o.reserve(s.size() * 2);
    for (unsigned char c : s) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~')
            o += char(c);
        else { o += '%'; o += hex[c >> 4]; o += hex[c & 15]; }
    }
    return o;
}

// ------------------------------------------------------------------ config
struct Config {
    int port = (int)envl("PORT", 10000);
    std::string db_dir = envs("DB_DIR", "/tmp/db");
    long rps = envl("SCRAPE_RPS", 100);
    int workers = (int)envl("WORKERS", 48);
    long b2_sync_seconds = envl("B2_SYNC_SECONDS", 300);
    std::string b2_bucket = envs("B2_BUCKET", "scratch-indexer");
    std::string b2_endpoint =
        envs("B2_ENDPOINT", "https://s3.us-east-005.backblazeb2.com");
    std::string b2_region = envs("B2_REGION", "us-east-005");
    std::string b2_key = envs("B2_KEY_ID", envs("AWS_ACCESS_KEY_ID"));
    std::string b2_secret =
        envs("B2_APPLICATION_KEY", envs("AWS_SECRET_ACCESS_KEY"));
    std::string cors_lol_key = envs("CORS_LOL_API_KEY");
    bool geonix = envl("GEONIX_PROXIES", 1) != 0;
    long geonix_limit = envl("GEONIX_LIMIT", 100);
    std::string proxy_urls = envs("PROXY_URLS");
    bool scrape = envl("SCRAPE", 1) != 0;
} CFG;

// ------------------------------------------------------------------ stats
struct Stats {
    std::atomic<long long> total{0}, requests{0}, errors{0}, topics_done{0};
    std::atomic<int> queue_depth{0}, category{0}, page{0};
    std::atomic<bool> running{false};
    std::string phase = "starting";
    std::mutex phase_mu;
    Clock::time_point started = Clock::now();
    // per-second buckets for new posts + requests (pps = real new posts)
    std::mutex bucket_mu;
    long long post_bucket[180] = {}, req_bucket[180] = {};
    long long bucket_epoch[180] = {};
    void bump(bool post) {
        long long sec = std::chrono::duration_cast<std::chrono::seconds>(
                            Clock::now() - started).count();
        std::lock_guard<std::mutex> lk(bucket_mu);
        int i = int(sec % 180);
        if (bucket_epoch[i] != sec) {
            bucket_epoch[i] = sec; post_bucket[i] = 0; req_bucket[i] = 0;
        }
        (post ? post_bucket[i] : req_bucket[i])++;
    }
    double rate(bool post, int window = 30) {
        long long sec = std::chrono::duration_cast<std::chrono::seconds>(
                            Clock::now() - started).count();
        long long sum = 0;
        std::lock_guard<std::mutex> lk(bucket_mu);
        for (int i = 0; i < 180; ++i)
            if (bucket_epoch[i] > sec - window && bucket_epoch[i] <= sec)
                sum += post ? post_bucket[i] : req_bucket[i];
        double span = std::min<double>(window, sec + 1);
        return span > 0 ? sum / span : 0;
    }
    void set_phase(const std::string& p) {
        std::lock_guard<std::mutex> lk(phase_mu); phase = p;
    }
    std::string get_phase() {
        std::lock_guard<std::mutex> lk(phase_mu); return phase;
    }
} STATS;

// ------------------------------------------------------------------ limiter
struct Limiter {
    std::mutex mu;
    double tokens = 0;
    Clock::time_point last = Clock::now(), cooldown_until{};
    int cooldown_streak = 0;
    void wait() {
        for (;;) {
            std::chrono::milliseconds sleep_for;
            {
                std::lock_guard<std::mutex> lk(mu);
                auto now = Clock::now();
                if (now < cooldown_until) {
                    sleep_for = std::chrono::duration_cast<
                        std::chrono::milliseconds>(cooldown_until - now);
                } else {
                    double dt = std::chrono::duration<double>(now - last).count();
                    last = now;
                    tokens = std::min<double>(CFG.rps, tokens + dt * CFG.rps);
                    if (tokens >= 1) { tokens -= 1; return; }
                    sleep_for = std::chrono::milliseconds(
                        std::max(1, int((1 - tokens) / CFG.rps * 1000)));
                }
            }
            std::this_thread::sleep_for(
                std::min(sleep_for, std::chrono::milliseconds(250)));
        }
    }
    void blocked() {  // direct route 401/403/429/521: global backoff
        std::lock_guard<std::mutex> lk(mu);
        auto now = Clock::now();
        if (now < cooldown_until) return;  // one extension per episode
        int secs = std::min(300, 30 << std::min(cooldown_streak, 3));
        cooldown_streak++;
        cooldown_until = now + std::chrono::seconds(secs);
        LOG("blocked (401/403/429/521): global cooldown %ds", secs);
    }
    void ok() { std::lock_guard<std::mutex> lk(mu); cooldown_streak = 0; }
} LIMITER;

// ------------------------------------------------------------------ proxies
struct Proxy {
    std::string url;       // "" = direct, "corslol" = api.cors.lol wrapper
    std::string kind;
    Clock::time_point cooldown_until{};
    long ok = 0, fail = 0;
};
struct ProxyPool {
    std::mutex mu;
    std::vector<Proxy> pool{{"", "direct"}};
    std::atomic<size_t> rr{0};
    void add(const std::string& url, const std::string& kind) {
        std::lock_guard<std::mutex> lk(mu);
        for (auto& p : pool) if (p.url == url) return;
        pool.push_back({url, kind, {}, 0, 0});
    }
    void replace_kind(const std::string& kind,
                      const std::vector<std::string>& urls) {
        std::lock_guard<std::mutex> lk(mu);
        pool.erase(std::remove_if(pool.begin(), pool.end(),
                       [&](const Proxy& p) { return p.kind == kind; }),
                   pool.end());
        for (auto& u : urls) pool.push_back({u, kind, {}, 0, 0});
    }
    // Next usable proxy not in `exclude` (indices into snapshot by url).
    Proxy pick(const std::unordered_set<std::string>& exclude) {
        std::lock_guard<std::mutex> lk(mu);
        auto now = Clock::now();
        for (size_t n = 0; n < pool.size(); ++n) {
            Proxy& p = pool[rr.fetch_add(1) % pool.size()];
            if (now < p.cooldown_until) continue;
            if (exclude.count(p.url)) continue;
            return p;
        }
        return {"", "direct"};  // all cooling: direct fallback
    }
    void report(const std::string& url, bool good) {
        std::lock_guard<std::mutex> lk(mu);
        for (auto& p : pool) {
            if (p.url != url) continue;
            if (good) { p.ok++; }
            else {
                p.fail++;
                int secs = p.kind == "direct" ? 0 : 120;
                if (secs)
                    p.cooldown_until = Clock::now() +
                                       std::chrono::seconds(secs);
            }
            return;
        }
    }
    size_t size() { std::lock_guard<std::mutex> lk(mu); return pool.size(); }
} PROXIES;

// ------------------------------------------------------------------ fetcher
static size_t write_cb(char* ptr, size_t size, size_t nmemb, void* ud) {
    auto* s = static_cast<std::string*>(ud);
    s->append(ptr, size * nmemb);
    return size * nmemb;
}
struct Response { long status = 0; std::string body; };
static thread_local CURL* tl_curl = nullptr;
static CURL* get_curl() {
    if (!tl_curl) {
        tl_curl = curl_easy_init();
        curl_easy_setopt(tl_curl, CURLOPT_FOLLOWLOCATION, 1L);
        curl_easy_setopt(tl_curl, CURLOPT_MAXREDIRS, 5L);
        curl_easy_setopt(tl_curl, CURLOPT_ACCEPT_ENCODING, "gzip, deflate");
        curl_easy_setopt(tl_curl, CURLOPT_TCP_NODELAY, 1L);
        curl_easy_setopt(tl_curl, CURLOPT_TCP_KEEPALIVE, 1L);
        curl_easy_setopt(tl_curl, CURLOPT_CONNECTTIMEOUT, 8L);
        curl_easy_setopt(tl_curl, CURLOPT_TIMEOUT, 25L);
        curl_easy_setopt(tl_curl, CURLOPT_NOSIGNAL, 1L);
#if LIBCURL_VERSION_NUM >= 0x072100
        curl_easy_setopt(tl_curl, CURLOPT_HTTP_VERSION,
                         CURL_HTTP_VERSION_2TLS);
#endif
        curl_easy_setopt(tl_curl, CURLOPT_USERAGENT,
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/131.0 Safari/537.36 "
            "ScratchForumIndex/2.0");
    }
    return tl_curl;
}
// Raw fetch through one route (no limiter/retries). proxy_url "" = direct,
// "corslol" = api.cors.lol wrapper with X-API-Key header.
static Response fetch_route(const std::string& url,
                            const std::string& proxy_url,
                            const std::string& extra_header = "",
                            const std::string& method = "",
                            const std::string* payload = nullptr) {
    CURL* c = get_curl();
    std::string target = url;
    curl_slist* headers = nullptr;
    headers = curl_slist_append(headers, "Accept: text/html,application/xhtml+xml");
    headers = curl_slist_append(headers, "Accept-Language: en-GB,en;q=0.9");
    if (proxy_url == "corslol") {
        target = "https://api.cors.lol/?url=" + url_encode(url);
        if (!CFG.cors_lol_key.empty())
            headers = curl_slist_append(
                headers, ("X-API-Key: " + CFG.cors_lol_key).c_str());
    }
    if (!extra_header.empty())
        headers = curl_slist_append(headers, extra_header.c_str());
    Response r;
    curl_easy_setopt(c, CURLOPT_URL, target.c_str());
    curl_easy_setopt(c, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, write_cb);
    curl_easy_setopt(c, CURLOPT_WRITEDATA, &r.body);
    // Direct route respects https_proxy env (dev VMs); Render has none.
    const char* env_proxy = std::getenv("https_proxy");
    if (!env_proxy) env_proxy = std::getenv("HTTPS_PROXY");
    curl_easy_setopt(c, CURLOPT_PROXY,
                     (proxy_url.empty() || proxy_url == "corslol")
                         ? (env_proxy ? env_proxy : "")
                         : proxy_url.c_str());
    if (method == "PUT") {
        curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, "PUT");
        curl_easy_setopt(c, CURLOPT_POSTFIELDS,
                         payload ? payload->data() : "");
        curl_easy_setopt(c, CURLOPT_POSTFIELDSIZE_LARGE,
                         (curl_off_t)(payload ? payload->size() : 0));
    } else {
        curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, nullptr);
        curl_easy_setopt(c, CURLOPT_HTTPGET, 1L);
    }
    CURLcode rc = curl_easy_perform(c);
    if (rc == CURLE_OK) curl_easy_getinfo(c, CURLINFO_RESPONSE_CODE, &r.status);
    else r.status = 0;
    curl_slist_free_all(headers);
    return r;
}
static bool blocked_status(long s) {
    return s == 401 || s == 403 || s == 407 || s == 429 ||
           (s >= 520 && s <= 524);
}
// Rate-limited fetch with proxy rotation + retry (never same route twice).
static Response fetch(const std::string& url, int retries = 6) {
    std::unordered_set<std::string> tried;
    Response r;
    for (int attempt = 0; attempt < retries; ++attempt) {
        Proxy p = PROXIES.pick(tried);
        tried.insert(p.url);
        LIMITER.wait();
        STATS.requests++; STATS.bump(false);
        r = fetch_route(url, p.url);
        if (r.status == 200) {
            PROXIES.report(p.url, true);
            if (p.url.empty()) LIMITER.ok();
            return r;
        }
        STATS.errors++;
        PROXIES.report(p.url, false);
        if (blocked_status(r.status) && p.url.empty()) LIMITER.blocked();
        if (r.status == 404) return r;
        std::this_thread::sleep_for(
            std::chrono::milliseconds(150 * (attempt + 1)));
    }
    return r;
}

// ------------------------------------------------------------------ Geonix
static void parse_geonix(const std::string& html, const std::string& type,
                         std::vector<std::string>& out) {
    // Rows carry IPv4 then port in following cells; scan ip, then the
    // first standalone 2-5 digit number within the next 300 bytes.
    for (size_t i = 0; i + 7 < html.size(); ++i) {
        if (!std::isdigit((unsigned char)html[i])) continue;
        if (i && (std::isdigit((unsigned char)html[i - 1]) || html[i - 1] == '.'))
            continue;
        int parts[4], np = 0; size_t j = i; bool good = true;
        while (np < 4) {
            int v = 0, digits = 0;
            while (j < html.size() && std::isdigit((unsigned char)html[j])) {
                v = v * 10 + (html[j++] - '0'); digits++;
            }
            if (!digits || digits > 3 || v > 255) { good = false; break; }
            parts[np++] = v;
            if (np < 4) {
                if (j >= html.size() || html[j] != '.') { good = false; break; }
                j++;
            }
        }
        if (!good || parts[0] == 0 || parts[0] >= 224) continue;
        std::string ip = html.substr(i, j - i);
        size_t window_end = std::min(html.size(), j + 300);
        int port = 0;
        for (size_t k = j; k < window_end && !port; ++k) {
            if (html[k] != '>') continue;
            size_t m = k + 1;
            while (m < window_end && std::isspace((unsigned char)html[m])) m++;
            int v = 0, digits = 0;
            while (m < window_end && std::isdigit((unsigned char)html[m])) {
                v = v * 10 + (html[m++] - '0'); digits++;
            }
            if (digits >= 2 && digits <= 5 && v > 0 && v < 65536) port = v;
        }
        if (!port) continue;
        std::string scheme = type == "socks5" ? "socks5" : "http";
        out.push_back(scheme + "://" + ip + ":" + std::to_string(port));
        i = j;
    }
}
static void geonix_refresh() {
    std::vector<std::string> urls;
    for (const char* type : {"http", "https", "socks5"}) {
        for (int page = 1; page <= 4 && (long)urls.size() < CFG.geonix_limit;
             ++page) {
            std::string url = std::string("https://free.geonix.com/en/") +
                              type + "/" +
                              (page > 1 ? "?page=" + std::to_string(page) : "");
            Response r = fetch_route(url, "");
            if (r.status != 200) break;
            size_t before = urls.size();
            parse_geonix(r.body, type, urls);
            if (urls.size() == before) break;
        }
    }
    std::sort(urls.begin(), urls.end());
    urls.erase(std::unique(urls.begin(), urls.end()), urls.end());
    if ((long)urls.size() > CFG.geonix_limit)
        urls.resize(size_t(CFG.geonix_limit));
    if (!urls.empty()) {
        PROXIES.replace_kind("geonix", urls);
        LOG("geonix: %zu proxies in rotation", urls.size());
    } else {
        LOG("geonix: fetch returned none, keeping previous rotation");
    }
}

// ------------------------------------------------------------------ SQLite
struct Post {
    long long id = 0, topic_id = 0;
    int category_id = 0, position = 0;
    std::string author, body_text, body_bbcode, body_html, created_at;
    std::string topic_title, topic_author;
};
struct CatDb {
    sqlite3* db = nullptr;
    std::mutex mu;
    long long count = 0;
    bool dirty = false;
};
static std::mutex g_dbs_mu;
static std::unordered_map<int, CatDb*> g_dbs;
static std::string db_path(int cat) {
    return CFG.db_dir + "/" + std::to_string(cat) + ".db";
}
static void exec_sql(sqlite3* db, const char* sql) {
    char* err = nullptr;
    if (sqlite3_exec(db, sql, nullptr, nullptr, &err) != SQLITE_OK) {
        LOG("sqlite: %s", err ? err : "?");
        sqlite3_free(err);
    }
}
static CatDb* open_cat(int cat) {
    std::lock_guard<std::mutex> lk(g_dbs_mu);
    auto it = g_dbs.find(cat);
    if (it != g_dbs.end()) return it->second;
    fs::create_directories(CFG.db_dir);
    auto* c = new CatDb();
    if (sqlite3_open(db_path(cat).c_str(), &c->db) != SQLITE_OK) {
        LOG("sqlite open %s failed", db_path(cat).c_str());
        delete c;
        return nullptr;
    }
    sqlite3_busy_timeout(c->db, 30000);
    exec_sql(c->db,
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;"
        "PRAGMA cache_size=-2000; PRAGMA temp_store=MEMORY;"
        "CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);"
        "CREATE TABLE IF NOT EXISTS topics(id INTEGER PRIMARY KEY,"
        " category_id INTEGER, title TEXT DEFAULT '', author TEXT DEFAULT '',"
        " replies INTEGER DEFAULT 0, updated_at TEXT DEFAULT '');"
        "CREATE TABLE IF NOT EXISTS posts(id INTEGER PRIMARY KEY,"
        " topic_id INTEGER NOT NULL, category_id INTEGER NOT NULL,"
        " author TEXT DEFAULT '', body_text TEXT DEFAULT '',"
        " body_bbcode TEXT DEFAULT '', body_html TEXT DEFAULT '',"
        " created_at TEXT DEFAULT '', position INTEGER DEFAULT 0,"
        " url TEXT DEFAULT '', topic_title TEXT DEFAULT '',"
        " topic_author TEXT DEFAULT '', scraped_at TEXT DEFAULT '');"
        "CREATE INDEX IF NOT EXISTS idx_posts_topic ON posts(topic_id,position);"
        "CREATE INDEX IF NOT EXISTS idx_posts_author ON posts(author);");
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db, "SELECT COUNT(*) FROM posts", -1, &st, nullptr);
    if (st && sqlite3_step(st) == SQLITE_ROW)
        c->count = sqlite3_column_int64(st, 0);
    sqlite3_finalize(st);
    g_dbs[cat] = c;
    return c;
}
// Insert a topic page batch in one transaction; returns new posts added.
static long long insert_posts(int cat, const std::vector<Post>& posts) {
    if (posts.empty()) return 0;
    CatDb* c = open_cat(cat);
    if (!c) return 0;
    std::lock_guard<std::mutex> lk(c->mu);
    exec_sql(c->db, "BEGIN IMMEDIATE");
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db,
        "INSERT OR IGNORE INTO posts(id,topic_id,category_id,author,"
        "body_text,body_bbcode,body_html,created_at,position,url,"
        "topic_title,topic_author,scraped_at) VALUES(?,?,?,?,?,?,?,?,?,"
        "'https://scratch.mit.edu/discuss/post/'||?||'/',?,?,datetime('now'))",
        -1, &st, nullptr);
    long long added = 0;
    for (const Post& p : posts) {
        sqlite3_bind_int64(st, 1, p.id);
        sqlite3_bind_int64(st, 2, p.topic_id);
        sqlite3_bind_int(st, 3, cat);
        sqlite3_bind_text(st, 4, p.author.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 5, p.body_text.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 6, p.body_bbcode.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 7, p.body_html.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 8, p.created_at.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_int(st, 9, p.position);
        sqlite3_bind_int64(st, 10, p.id);
        sqlite3_bind_text(st, 11, p.topic_title.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 12, p.topic_author.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_step(st);
        added += sqlite3_changes(c->db);
        sqlite3_reset(st);
        sqlite3_clear_bindings(st);
    }
    sqlite3_finalize(st);
    exec_sql(c->db, "COMMIT");
    if (added) {
        c->count += added;
        c->dirty = true;
        STATS.total += added;
        for (long long i = 0; i < added; ++i) STATS.bump(true);
    }
    return added;
}
static long long topic_post_count(int cat, long long topic) {
    CatDb* c = open_cat(cat);
    if (!c) return 0;
    std::lock_guard<std::mutex> lk(c->mu);
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db,
        "SELECT COUNT(*) FROM posts WHERE topic_id=?", -1, &st, nullptr);
    sqlite3_bind_int64(st, 1, topic);
    long long n = (st && sqlite3_step(st) == SQLITE_ROW)
                      ? sqlite3_column_int64(st, 0) : 0;
    sqlite3_finalize(st);
    return n;
}
static std::string meta_get(int cat, const std::string& key) {
    CatDb* c = open_cat(cat);
    if (!c) return "";
    std::lock_guard<std::mutex> lk(c->mu);
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db, "SELECT value FROM meta WHERE key=?",
                       -1, &st, nullptr);
    sqlite3_bind_text(st, 1, key.c_str(), -1, SQLITE_TRANSIENT);
    std::string v;
    if (st && sqlite3_step(st) == SQLITE_ROW) {
        const unsigned char* t = sqlite3_column_text(st, 0);
        if (t) v = reinterpret_cast<const char*>(t);
    }
    sqlite3_finalize(st);
    return v;
}
static void meta_set(int cat, const std::string& key, const std::string& v) {
    CatDb* c = open_cat(cat);
    if (!c) return;
    std::lock_guard<std::mutex> lk(c->mu);
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db,
        "INSERT INTO meta(key,value) VALUES(?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        -1, &st, nullptr);
    sqlite3_bind_text(st, 1, key.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(st, 2, v.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_step(st);
    sqlite3_finalize(st);
    c->dirty = true;
}

// ------------------------------------------------------------------ B2 (S3)
static std::string sha256_hex(const std::string& data) {
    unsigned char h[SHA256_DIGEST_LENGTH];
    SHA256(reinterpret_cast<const unsigned char*>(data.data()),
           data.size(), h);
    static const char* hex = "0123456789abcdef";
    std::string o;
    for (unsigned char b : h) { o += hex[b >> 4]; o += hex[b & 15]; }
    return o;
}
static std::string hmac_sha256(const std::string& key,
                               const std::string& data, bool hex_out) {
    unsigned char h[EVP_MAX_MD_SIZE];
    unsigned int len = 0;
    HMAC(EVP_sha256(), key.data(), int(key.size()),
         reinterpret_cast<const unsigned char*>(data.data()), data.size(),
         h, &len);
    if (!hex_out) return std::string(reinterpret_cast<char*>(h), len);
    static const char* hex = "0123456789abcdef";
    std::string o;
    for (unsigned i = 0; i < len; ++i) { o += hex[h[i] >> 4]; o += hex[h[i] & 15]; }
    return o;
}
static bool b2_ready() {
    return !CFG.b2_key.empty() && !CFG.b2_secret.empty() &&
           !CFG.b2_bucket.empty();
}
// SigV4-signed S3 request against Backblaze B2. Keys come only from env.
static Response b2_request(const std::string& method,
                           const std::string& key,
                           const std::string* payload = nullptr) {
    std::string host = CFG.b2_endpoint;
    size_t scheme = host.find("://");
    if (scheme != std::string::npos) host = host.substr(scheme + 3);
    while (!host.empty() && host.back() == '/') host.pop_back();
    std::string uri = "/" + CFG.b2_bucket + "/" + key;
    std::time_t now = std::time(nullptr);
    char date[16], stamp[32];
    std::strftime(date, sizeof date, "%Y%m%d", std::gmtime(&now));
    std::strftime(stamp, sizeof stamp, "%Y%m%dT%H%M%SZ", std::gmtime(&now));
    std::string payload_hash = sha256_hex(payload ? *payload : "");
    std::string canonical_headers =
        "host:" + host + "\nx-amz-content-sha256:" + payload_hash +
        "\nx-amz-date:" + stamp + "\n";
    std::string signed_headers = "host;x-amz-content-sha256;x-amz-date";
    std::string canonical = method + "\n" + uri + "\n\n" +
                            canonical_headers + "\n" + signed_headers +
                            "\n" + payload_hash;
    std::string scope = std::string(date) + "/" + CFG.b2_region +
                        "/s3/aws4_request";
    std::string to_sign = "AWS4-HMAC-SHA256\n" + std::string(stamp) + "\n" +
                          scope + "\n" + sha256_hex(canonical);
    std::string k = hmac_sha256("AWS4" + CFG.b2_secret, date, false);
    k = hmac_sha256(k, CFG.b2_region, false);
    k = hmac_sha256(k, "s3", false);
    k = hmac_sha256(k, "aws4_request", false);
    std::string sig = hmac_sha256(k, to_sign, true);
    std::string auth = "Authorization: AWS4-HMAC-SHA256 Credential=" +
                       CFG.b2_key + "/" + scope + ", SignedHeaders=" +
                       signed_headers + ", Signature=" + sig;
    CURL* c = get_curl();
    Response r;
    std::string url = "https://" + host + uri;
    curl_slist* headers = nullptr;
    headers = curl_slist_append(headers, auth.c_str());
    headers = curl_slist_append(
        headers, ("x-amz-content-sha256: " + payload_hash).c_str());
    headers = curl_slist_append(
        headers, (std::string("x-amz-date: ") + stamp).c_str());
    curl_easy_setopt(c, CURLOPT_URL, url.c_str());
    curl_easy_setopt(c, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, write_cb);
    curl_easy_setopt(c, CURLOPT_WRITEDATA, &r.body);
    { const char* ep = std::getenv("https_proxy");
      curl_easy_setopt(c, CURLOPT_PROXY, ep ? ep : ""); }
    curl_easy_setopt(c, CURLOPT_TIMEOUT, 600L);
    if (method == "PUT") {
        curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, "PUT");
        curl_easy_setopt(c, CURLOPT_POSTFIELDS,
                         payload ? payload->data() : "");
        curl_easy_setopt(c, CURLOPT_POSTFIELDSIZE_LARGE,
                         (curl_off_t)(payload ? payload->size() : 0));
    } else {
        curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, nullptr);
        curl_easy_setopt(c, CURLOPT_HTTPGET, 1L);
    }
    if (curl_easy_perform(c) == CURLE_OK)
        curl_easy_getinfo(c, CURLINFO_RESPONSE_CODE, &r.status);
    curl_easy_setopt(c, CURLOPT_TIMEOUT, 25L);
    curl_slist_free_all(headers);
    return r;
}
static bool read_file(const std::string& path, std::string& out) {
    std::ifstream f(path, std::ios::binary);
    if (!f) return false;
    out.assign(std::istreambuf_iterator<char>(f),
               std::istreambuf_iterator<char>());
    return true;
}
static bool b2_put_file(const std::string& key, const std::string& path) {
    std::string data;
    if (!read_file(path, data)) return false;
    Response r = b2_request("PUT", key, &data);
    if (r.status != 200)
        LOG("b2 put %s -> %ld %.200s", key.c_str(), r.status, r.body.c_str());
    return r.status == 200;
}
static bool b2_get_file(const std::string& key, const std::string& path) {
    Response r = b2_request("GET", key);
    if (r.status != 200) return false;
    fs::create_directories(fs::path(path).parent_path());
    std::ofstream f(path, std::ios::binary | std::ios::trunc);
    f << r.body;
    return bool(f);
}
// Snapshot each dirty category DB (sqlite backup API) and push to B2,
// plus counter.txt + manifest.json. Called periodically + on shutdown.
static void b2_sync_all(const std::vector<int>& cats) {
    if (!b2_ready()) return;
    STATS.set_phase("b2-sync");
    std::string manifest = "{\"total\":" +
                           std::to_string(STATS.total.load()) +
                           ",\"categories\":[";
    bool first = true;
    for (int cat : cats) {
        CatDb* c = open_cat(cat);
        if (!c) continue;
        long long count;
        bool dirty;
        {
            std::lock_guard<std::mutex> lk(c->mu);
            count = c->count; dirty = c->dirty;
        }
        if (!first) manifest += ",";
        first = false;
        manifest += "{\"id\":" + std::to_string(cat) +
                    ",\"posts\":" + std::to_string(count) + "}";
        if (!dirty) continue;
        std::string tmp = db_path(cat) + ".upload";
        {
            std::lock_guard<std::mutex> lk(c->mu);
            sqlite3* dest = nullptr;
            std::error_code ec; fs::remove(tmp, ec);
            if (sqlite3_open(tmp.c_str(), &dest) == SQLITE_OK) {
                sqlite3_backup* bk =
                    sqlite3_backup_init(dest, "main", c->db, "main");
                if (bk) {
                    sqlite3_backup_step(bk, -1);
                    sqlite3_backup_finish(bk);
                }
                sqlite3_close(dest);
            }
        }
        if (b2_put_file(std::to_string(cat) + ".db", tmp)) {
            std::lock_guard<std::mutex> lk(c->mu);
            c->dirty = false;
            LOG("b2: pushed %d.db (%lld posts)", cat, count);
        }
        std::error_code ec; fs::remove(tmp, ec);
    }
    manifest += "]}";
    b2_request("PUT", "manifest.json", &manifest);
    std::string counter = std::to_string(STATS.total.load()) + "\n";
    b2_request("PUT", "counter.txt", &counter);
    STATS.set_phase("backfilling");
}

// ------------------------------------------------------------------ parser
static const char* BASE = "https://scratch.mit.edu";
// All integers following `marker` in html (e.g. /discuss/topic/123/).
static std::vector<long long> ids_after(const std::string& html,
                                        const char* marker) {
    std::vector<long long> out;
    std::unordered_set<long long> seen;
    size_t mlen = std::strlen(marker), pos = 0;
    while ((pos = find_from(html, marker, pos)) != std::string::npos) {
        size_t i = pos + mlen;
        long long v = 0; bool any = false;
        while (i < html.size() && std::isdigit((unsigned char)html[i])) {
            v = v * 10 + (html[i++] - '0'); any = true;
        }
        if (any && seen.insert(v).second) out.push_back(v);
        pos = i > pos ? i : pos + mlen;
    }
    return out;
}
static int max_page(const std::string& html) {
    int best = 1;
    size_t pos = 0;
    while ((pos = find_from(html, "?page=", pos)) != std::string::npos) {
        int v = std::atoi(html.c_str() + pos + 6);
        if (v > best) best = v;
        pos += 6;
    }
    while ((pos = find_from(html, "&page=", pos)) != std::string::npos) {
        int v = std::atoi(html.c_str() + pos + 6);
        if (v > best) best = v;
        pos += 6;
    }
    return best;
}
static std::string strip_tags(const std::string& html, bool bbcode) {
    std::string out;
    out.reserve(html.size());
    for (size_t i = 0; i < html.size();) {
        if (html[i] != '<') { out += html[i++]; continue; }
        size_t end = html.find('>', i);
        if (end == std::string::npos) break;
        std::string tag = html.substr(i + 1, end - i - 1);
        bool closing = !tag.empty() && tag[0] == '/';
        std::string name;
        for (char ch : tag) {
            if (ch == '/' && name.empty()) continue;
            if (std::isalnum((unsigned char)ch)) name += char(std::tolower(ch));
            else break;
        }
        auto attr = [&](const char* key) {
            size_t p = tag.find(key);
            if (p == std::string::npos) return std::string();
            p = tag.find('"', p);
            if (p == std::string::npos) return std::string();
            size_t q = tag.find('"', p + 1);
            return q == std::string::npos ? std::string()
                                          : tag.substr(p + 1, q - p - 1);
        };
        if (name == "br") out += "\n";
        else if (name == "p" || name == "div" || name == "li") out += "\n";
        else if (bbcode && (name == "strong" || name == "b"))
            out += closing ? "[/b]" : "[b]";
        else if (bbcode && (name == "em" || name == "i"))
            out += closing ? "[/i]" : "[i]";
        else if (bbcode && name == "u") out += closing ? "[/u]" : "[u]";
        else if (bbcode && name == "s") out += closing ? "[/s]" : "[s]";
        else if (bbcode && name == "code")
            out += closing ? "[/code]" : "[code]";
        else if (bbcode && name == "blockquote")
            out += closing ? "[/quote]\n" : "[quote]";
        else if (bbcode && name == "a" && !closing) {
            std::string href = attr("href");
            if (!href.empty() && href[0] == '/') href = BASE + href;
            out += "[url=" + href + "]";
        } else if (bbcode && name == "a" && closing) out += "[/url]";
        else if (bbcode && name == "img" && !closing) {
            std::string src = attr("src");
            if (src.rfind("//", 0) == 0) src = "https:" + src;
            else if (!src.empty() && src[0] == '/') src = BASE + src;
            if (!src.empty()) out += "[img]" + src + "[/img]";
        }
        i = end + 1;
    }
    // Collapse 3+ newlines, trim trailing spaces per line roughly.
    std::string clean;
    int nl = 0;
    for (char ch : out) {
        if (ch == '\n') { if (++nl > 2) continue; }
        else nl = 0;
        clean += ch;
    }
    return trim(html_unescape(clean));
}
static std::vector<Post> parse_posts(const std::string& html, long long topic,
                                     int cat, int page,
                                     const std::string& title) {
    std::vector<Post> posts;
    std::vector<size_t> starts;
    size_t pos = 0;
    while ((pos = find_from(html, "id=\"p", pos)) != std::string::npos) {
        size_t i = pos + 5;
        if (i < html.size() && std::isdigit((unsigned char)html[i]))
            starts.push_back(pos);
        pos += 5;
    }
    for (size_t s = 0; s < starts.size(); ++s) {
        size_t begin = starts[s];
        size_t end = s + 1 < starts.size() ? starts[s + 1] : html.size();
        std::string box = html.substr(begin, end - begin);
        Post p;
        p.id = std::atoll(box.c_str() + 5);
        p.topic_id = topic;
        p.category_id = cat;
        p.topic_title = title;
        p.position = (page - 1) * 20 + int(s) + 1;
        if (!p.id) continue;
        size_t u = find_from(box, "username");
        if (u != std::string::npos) {
            size_t gt = box.find('>', u);
            size_t lt = gt == std::string::npos ? gt : box.find('<', gt);
            if (gt != std::string::npos && lt != std::string::npos)
                p.author = trim(strip_tags(box.substr(gt, lt - gt), false));
        }
        size_t d = find_from(box, "/discuss/post/");
        if (d != std::string::npos) {
            size_t gt = box.find('>', d);
            size_t lt = gt == std::string::npos ? gt : box.find('<', gt);
            if (gt != std::string::npos && lt != std::string::npos)
                p.created_at = trim(box.substr(gt + 1, lt - gt - 1));
        }
        size_t body_at = find_from(box, "postmsg");
        if (body_at == std::string::npos) body_at = find_from(box, "entry-content");
        std::string body_html = body_at == std::string::npos
                                    ? box : box.substr(body_at);
        size_t sig = find_from(body_html, "postsignature");
        if (sig != std::string::npos) body_html = body_html.substr(0, sig);
        size_t gt = body_html.find('>');
        if (gt != std::string::npos) body_html = body_html.substr(gt + 1);
        p.body_html = body_html;
        p.body_text = strip_tags(body_html, false);
        p.body_bbcode = strip_tags(body_html, true);
        posts.push_back(std::move(p));
    }
    return posts;
}
static std::string parse_title(const std::string& html) {
    size_t h = find_from(html, "<h1");
    if (h != std::string::npos) {
        size_t gt = html.find('>', h), lt = html.find("</h1>", h);
        if (gt != std::string::npos && lt != std::string::npos &&
            lt > gt)
            return trim(strip_tags(html.substr(gt + 1, lt - gt - 1), false));
    }
    return "";
}

// ------------------------------------------------------------------ queue
struct Job { int category; long long topic; };
struct JobQueue {
    std::mutex mu;
    std::condition_variable cv_not_empty, cv_not_full;
    std::queue<Job> q;
    size_t cap = 20000;
    void push(Job j) {
        std::unique_lock<std::mutex> lk(mu);
        cv_not_full.wait(lk, [&] { return q.size() < cap; });
        q.push(j);
        STATS.queue_depth = int(q.size());
        cv_not_empty.notify_one();
    }
    Job pop() {
        std::unique_lock<std::mutex> lk(mu);
        cv_not_empty.wait(lk, [&] { return !q.empty(); });
        Job j = q.front(); q.pop();
        STATS.queue_depth = int(q.size());
        cv_not_full.notify_one();
        return j;
    }
    size_t size() { std::lock_guard<std::mutex> lk(mu); return q.size(); }
} QUEUE;

static void scrape_topic(int cat, long long topic) {
    std::string url = std::string(BASE) + "/discuss/topic/" +
                      std::to_string(topic) + "/";
    Response first = fetch(url);
    if (first.status != 200) return;
    std::string title = parse_title(first.body);
    int pages = max_page(first.body);
    long long have = topic_post_count(cat, topic);
    if (have >= (long long)pages * 20) return;  // complete already
    insert_posts(cat, parse_posts(first.body, topic, cat, 1, title));
    for (int page = 2; page <= pages; ++page) {
        Response r = fetch(url + "?page=" + std::to_string(page));
        if (r.status != 200) continue;
        insert_posts(cat, parse_posts(r.body, topic, cat, page, title));
    }
    STATS.topics_done++;
}
static void worker_loop() {
    for (;;) {
        Job j = QUEUE.pop();
        try { scrape_topic(j.category, j.topic); }
        catch (...) { STATS.errors++; }
    }
}

// ------------------------------------------------------------------ HTTP API
static std::string health_json() {
    char buf[1024];
    long long up = std::chrono::duration_cast<std::chrono::seconds>(
                       Clock::now() - STATS.started).count();
    std::snprintf(buf, sizeof buf,
        "{\"ok\":true,\"posts\":%lld,\"posts_per_second\":%.2f,"
        "\"requests_per_second\":%.2f,\"requests\":%lld,\"errors\":%lld,"
        "\"topics_done\":%lld,\"queue\":%d,\"category\":%d,\"page\":%d,"
        "\"phase\":\"%s\",\"scraper_running\":%s,\"proxies\":%zu,"
        "\"b2\":%s,\"bucket\":\"%s\",\"rps_cap\":%ld,\"uptime_s\":%lld}",
        STATS.total.load(), STATS.rate(true), STATS.rate(false),
        STATS.requests.load(), STATS.errors.load(),
        STATS.topics_done.load(), STATS.queue_depth.load(),
        STATS.category.load(), STATS.page.load(),
        STATS.get_phase().c_str(),
        STATS.running.load() ? "true" : "false", PROXIES.size(),
        b2_ready() ? "true" : "false", CFG.b2_bucket.c_str(), CFG.rps, up);
    return buf;
}
static void handle_client(int fd) {
    char buf[4096];
    ssize_t n = recv(fd, buf, sizeof buf - 1, 0);
    if (n <= 0) { close(fd); return; }
    buf[n] = 0;
    std::string req(buf), path = "/";
    size_t a = req.find(' '), b = a == std::string::npos
                                      ? a : req.find(' ', a + 1);
    if (a != std::string::npos && b != std::string::npos)
        path = req.substr(a + 1, b - a - 1);
    size_t q = path.find('?');
    if (q != std::string::npos) path = path.substr(0, q);
    std::string body, type = "text/plain; charset=utf-8";
    int status = 200;
    char num[64];
    if (path == "/api/posts-count" || path == "/api/posts") {
        std::snprintf(num, sizeof num, "%lld\n", STATS.total.load());
        body = num;
    } else if (path == "/api/posts-per-second") {
        std::snprintf(num, sizeof num, "%.2f\n", STATS.rate(true));
        body = num;
    } else if (path == "/health" || path == "/api/stats") {
        body = health_json();
        type = "application/json";
    } else if (path == "/") {
        body = "Scratch Forum Index (C++)\n" + health_json() + "\n";
    } else {
        status = 404;
        body = "not found\n";
    }
    char head[512];
    std::snprintf(head, sizeof head,
        "HTTP/1.1 %d %s\r\nContent-Type: %s\r\nContent-Length: %zu\r\n"
        "Cache-Control: no-store\r\nConnection: close\r\n\r\n",
        status, status == 200 ? "OK" : "Not Found", type.c_str(),
        body.size());
    std::string out = std::string(head) + body;
    send(fd, out.data(), out.size(), MSG_NOSIGNAL);
    close(fd);
}
static void server_loop() {
    int srv = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(uint16_t(CFG.port));
    if (bind(srv, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0 ||
        listen(srv, 128) != 0) {
        LOG("bind :%d failed: %s", CFG.port, std::strerror(errno));
        std::exit(1);
    }
    LOG("api listening on :%d", CFG.port);
    for (;;) {
        int fd = accept(srv, nullptr, nullptr);
        if (fd < 0) continue;
        int nd = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof nd);
        std::thread(handle_client, fd).detach();
    }
}

// ------------------------------------------------------------------ producer
static std::vector<int> g_categories;
static std::mutex g_categories_mu;
static std::vector<int> categories_snapshot() {
    std::lock_guard<std::mutex> lk(g_categories_mu);
    return g_categories;
}
// Pull manifest + category DBs from B2 so a fresh Render instance resumes.
static void b2_pull() {
    if (!b2_ready()) {
        LOG("b2: B2_KEY_ID/B2_APPLICATION_KEY not set, local-only mode");
        return;
    }
    fs::create_directories(CFG.db_dir);
    Response m = b2_request("GET", "manifest.json");
    if (m.status != 200) {
        LOG("b2: no manifest yet (%ld), starting fresh", m.status);
        return;
    }
    std::vector<int> cats;
    for (long long id : ids_after(m.body, "\"id\":")) cats.push_back(int(id));
    LOG("b2: manifest has %zu categories", cats.size());
    for (int cat : cats) {
        if (b2_get_file(std::to_string(cat) + ".db", db_path(cat)))
            LOG("b2: pulled %d.db", cat);
    }
    std::lock_guard<std::mutex> lk(g_categories_mu);
    g_categories = cats;
}
static void producer_loop() {
    STATS.running = true;
    // Discover categories (retry until Scratch answers).
    std::vector<int> cats = categories_snapshot();
    while (cats.empty()) {
        STATS.set_phase("categories");
        Response r = fetch(std::string(BASE) + "/discuss/");
        if (r.status == 200) {
            for (long long id : ids_after(r.body, "/discuss/"))
                if (id > 0 && id < 1000) cats.push_back(int(id));
            std::sort(cats.begin(), cats.end());
            cats.erase(std::unique(cats.begin(), cats.end()), cats.end());
        }
        if (cats.empty()) {
            LOG("no categories yet (status %ld), retrying", r.status);
            std::this_thread::sleep_for(std::chrono::seconds(20));
        }
    }
    {
        std::lock_guard<std::mutex> lk(g_categories_mu);
        g_categories = cats;
    }
    // Open every category DB, seed total from disk/B2 state.
    long long total = 0;
    for (int cat : cats) {
        CatDb* c = open_cat(cat);
        if (c) total += c->count;
    }
    STATS.total = total;
    LOG("resumed with %lld posts across %zu categories", total, cats.size());

    bool first_cycle = true;
    for (;;) {
        STATS.set_phase(first_cycle ? "backfilling" : "reindex");
        for (int cat : cats) {
            STATS.category = cat;
            int start_page = 1;
            if (first_cycle) {
                std::string cp = meta_get(cat, "category_page");
                if (!cp.empty() && cp != "done")
                    start_page = std::max(1, std::atoi(cp.c_str()));
                if (cp == "done") continue;
            }
            int last_page = first_cycle ? INT_MAX : 5;
            for (int page = start_page; page <= last_page; ++page) {
                STATS.page = page;
                std::string url = std::string(BASE) + "/discuss/" +
                                  std::to_string(cat) + "/?page=" +
                                  std::to_string(page);
                Response r = fetch(url);
                if (r.status != 200) break;
                std::vector<long long> topics =
                    ids_after(r.body, "/discuss/topic/");
                if (topics.empty()) {
                    if (first_cycle) meta_set(cat, "category_page", "done");
                    break;
                }
                for (long long t : topics) QUEUE.push({cat, t});
                if (first_cycle && page % 10 == 0)
                    meta_set(cat, "category_page", std::to_string(page + 1));
                if (page >= max_page(r.body)) {
                    if (first_cycle) meta_set(cat, "category_page", "done");
                    break;
                }
            }
            LOG("category %d enumerated, total %lld, queue %zu", cat,
                STATS.total.load(), QUEUE.size());
        }
        first_cycle = false;
        // Wait for workers to drain before the reindex cycle.
        while (QUEUE.size() > 0)
            std::this_thread::sleep_for(std::chrono::seconds(5));
        LOG("cycle done, total %lld; reindexing latest", STATS.total.load());
        std::this_thread::sleep_for(std::chrono::seconds(60));
    }
}

int main() {
    std::setvbuf(stderr, nullptr, _IOLBF, 0);
    curl_global_init(CURL_GLOBAL_ALL);
    sqlite3_initialize();
    LOG("scratch-forum-index C++ | rps=%ld workers=%d db=%s b2=%s/%s",
        CFG.rps, CFG.workers, CFG.db_dir.c_str(), CFG.b2_bucket.c_str(),
        CFG.b2_endpoint.c_str());
#if defined(__AVX2__)
    LOG("simd: AVX2 %s", __builtin_cpu_supports("avx2") ? "on" : "off");
#endif
    // Manual proxies + cors.lol from env (keys never hardcoded/logged).
    {
        std::string s = CFG.proxy_urls;
        for (char& ch : s) if (ch == ';' || ch == '\n') ch = ',';
        size_t p = 0;
        while (p < s.size()) {
            size_t comma = s.find(',', p);
            std::string u = trim(s.substr(
                p, comma == std::string::npos ? comma : comma - p));
            if (!u.empty()) PROXIES.add(u, "manual");
            if (comma == std::string::npos) break;
            p = comma + 1;
        }
    }
    if (!CFG.cors_lol_key.empty()) PROXIES.add("corslol", "corslol");

    std::thread(server_loop).detach();
    b2_pull();
    if (CFG.geonix) {
        std::thread([] {
            for (;;) {
                geonix_refresh();
                std::this_thread::sleep_for(std::chrono::minutes(15));
            }
        }).detach();
    }
    if (b2_ready()) {
        std::thread([] {
            for (;;) {
                std::this_thread::sleep_for(
                    std::chrono::seconds(CFG.b2_sync_seconds));
                b2_sync_all(categories_snapshot());
            }
        }).detach();
    }
    if (!CFG.scrape) {
        LOG("SCRAPE=0, API only");
        for (;;) std::this_thread::sleep_for(std::chrono::hours(1));
    }
    for (int i = 0; i < CFG.workers; ++i)
        std::thread(worker_loop).detach();
    producer_loop();
    return 0;
}
