// Scratch Forum Index — single-binary C++ scraper + API server.
// Render: serves /health, /api/posts-count, /api/posts-per-second while
// scraping Scratch forums at up to SCRAPE_RPS (default 120) req/s into
// one SQLite file per category, periodically pushed to Backblaze B2.
// Startup downloads only the small manifest/counter metadata from B2;
// category databases are deliberately NOT downloaded, avoiding large
// restore traffic and the Render 2 GB temporary-volume limit. Each new
// instance rebuilds its local index from the forum source.
// Scratch fetches go through an unauthenticated
// Cloudflare WARP WireGuard tunnel (wgcf registration + userspace
// wireproxy SOCKS5 on localhost, no TUN/root needed) with direct as
// fallback; recurring WARP timeouts/limits trigger disconnect + fresh
// registration (new IP). Free-proxy pool stays off unless PROXIES=1.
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
#include <memory>
#include <mutex>
#include <malloc.h>
#include <queue>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <curl/curl.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>
#include <openssl/evp.h>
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
static size_t find_from(std::string_view s, const char* needle, size_t from = 0) {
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
    if (s.find('&') == std::string::npos) return s;
    static const std::pair<const char*, const char*> nested[] = {
        {"&amp;lt;", "<"}, {"&amp;gt;", ">"}, {"&amp;quot;", "\""},
        {"&amp;#39;", "'"}, {"&amp;apos;", "'"}, {"&amp;nbsp;", " "}};
    static const std::pair<const char*, const char*> ents[] = {
        {"&amp;", "&"}, {"&lt;", "<"}, {"&gt;", ">"}, {"&quot;", "\""},
        {"&#39;", "'"}, {"&apos;", "'"}, {"&nbsp;", " "}};
    std::string out;
    out.reserve(s.size());
    for (size_t i = 0; i < s.size();) {
        if (s[i] != '&') { out += s[i++]; continue; }
        bool found = false;
        // The old decoder processes &amp; first and then decodes the
        // resulting entity. Preserve that behaviour for nested entities.
        for (const auto& e : nested) {
            size_t n = std::strlen(e.first);
            if (s.compare(i, n, e.first) == 0) {
                out += e.second; i += n; found = true; break;
            }
        }
        if (found) continue;
        for (const auto& e : ents) {
            size_t n = std::strlen(e.first);
            if (s.compare(i, n, e.first) == 0) {
                out += e.second; i += n; found = true; break;
            }
        }
        if (!found) out += s[i++];
    }
    return out;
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

// B2_ENDPOINT is often pasted without a scheme (just
// "s3.us-east-005.backblazeb2.com"), with a trailing slash, or with the
// bucket path appended. Normalize all of those to https://<host> so the
// SigV4 host header and the request URL always agree.
static std::string normalize_b2_endpoint(std::string e) {
    e = trim(e);
    while (e.size() >= 2 &&
           ((e.front() == '"' && e.back() == '"') ||
            (e.front() == '\'' && e.back() == '\'')))
        e = trim(e.substr(1, e.size() - 2));
    size_t scheme = e.find("://");
    if (scheme != std::string::npos) e = e.substr(scheme + 3);
    size_t slash = e.find('/');
    if (slash != std::string::npos) e = e.substr(0, slash);  // drop path
    e = trim(e);
    while (!e.empty() && (e.back() == '/' || e.back() == '.')) e.pop_back();
    if (e.empty()) e = "s3.us-east-005.backblazeb2.com";
    return "https://" + e;
}
static std::string normalize_b2_bucket(std::string b) {
    b = trim(b);
    while (!b.empty() && b.front() == '/') b.erase(b.begin());
    while (!b.empty() && b.back() == '/') b.pop_back();
    return b.empty() ? "scratch-indexer" : b;
}

// ------------------------------------------------------------------ config
struct Config {
    int port = (int)envl("PORT", 10000);
    std::string db_dir = envs("DB_DIR", "/tmp/db");
    long rps = envl("SCRAPE_RPS", 120);
    int workers = (int)envl("WORKERS", 36);
    long b2_sync_seconds = envl("B2_SYNC_SECONDS", 300);
    std::string b2_bucket =
        normalize_b2_bucket(envs("B2_BUCKET", "scratch-indexer"));
    std::string b2_endpoint = normalize_b2_endpoint(
        envs("B2_ENDPOINT", "https://s3.us-east-005.backblazeb2.com"));
    std::string b2_region = trim(envs("B2_REGION", "us-east-005"));
    long b2_retries = envl("B2_RETRIES", 4);
    std::string b2_key = envs("B2_KEY_ID", envs("AWS_ACCESS_KEY_ID"));
    std::string b2_secret =
        envs("B2_APPLICATION_KEY", envs("AWS_SECRET_ACCESS_KEY"));
    std::string cors_lol_key = envs("CORS_LOL_API_KEY");
    // Direct only by default: proxies (free pool, manual, cors.lol)
    // run only if PROXIES=1 is explicitly set. The old
    // GEONIX_PROXIES dashboard env is ignored so a stale =1 there
    // cannot silently re-enable proxy routes.
    bool geonix = envl("PROXIES", 0) != 0;
    long geonix_limit = envl("GEONIX_LIMIT", 200);
    long hedge_ms = envl("HEDGE_MS", 3000);  // hedge slow fetches
    // Cloudflare WARP (unauthenticated wgcf registration) via userspace
    // wireproxy SOCKS5; direct is the fallback route.
    bool warp = envl("WARP", 1) != 0;
    long warp_port = envl("WARP_PORT", 1080);
    long warp_rotate_fails = envl("WARP_ROTATE_FAILS", 30);
    long warp_min_rotate_s = envl("WARP_MIN_ROTATE_S", 60);
    std::string proxy_urls = envs("PROXY_URLS");
    bool scrape = envl("SCRAPE", 1) != 0;
} CFG;

// ------------------------------------------------------------------ stats
struct Stats {
    std::atomic<long long> total{0}, requests{0}, errors{0}, topics_done{0};
    std::atomic<long long> err_blocked{0}, err_timeout{0}, err_other{0};
    std::atomic<int> queue_depth{0}, category{0}, page{0};
    std::atomic<long long> pending_topics{0};
    std::atomic<bool> running{false};
    std::atomic<bool> warp_up{false};
    std::atomic<long long> warp_rotations{0}, warp_fail_streak{0};
    std::atomic<long long> warp_ok{0}, warp_fail{0};
    std::mutex warp_mu;
    std::string warp_ip;
    void set_warp_ip(const std::string& ip) {
        std::lock_guard<std::mutex> lk(warp_mu); warp_ip = ip;
    }
    std::string get_warp_ip() {
        std::lock_guard<std::mutex> lk(warp_mu); return warp_ip;
    }
    std::string warp_error;
    void set_warp_error(const std::string& e) {
        std::lock_guard<std::mutex> lk(warp_mu); warp_error = e;
    }
    std::string get_warp_error() {
        std::lock_guard<std::mutex> lk(warp_mu); return warp_error;
    }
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
    // Bulk post-count update: insert_posts() commits a whole SQLite
    // transaction at once, so take bucket_mu once for the batch instead
    // of once per inserted row.
    void bump_posts(long long count) {
        if (count <= 0) return;
        long long sec = std::chrono::duration_cast<std::chrono::seconds>(
                            Clock::now() - started).count();
        std::lock_guard<std::mutex> lk(bucket_mu);
        int i = int(sec % 180);
        if (bucket_epoch[i] != sec) {
            bucket_epoch[i] = sec; post_bucket[i] = 0; req_bucket[i] = 0;
        }
        post_bucket[i] += count;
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
// Adaptive limiter: SCRAPE_RPS is the ceiling, not the starting rate.
// Blasting 100 req/s from one Render IP got ~95% timeouts (Scratch
// throttling + 0.1 CPU TLS thrash). Start at 12/s, grow on success,
// back off hard on timeouts/blocks, so pps stays sustained > 0.
struct Limiter {
    std::mutex mu;
    double tokens = 4;
    double cur = 12;
    Clock::time_point last = Clock::now();
    double rate() { std::lock_guard<std::mutex> lk(mu); return cur; }
    void feedback(bool good, bool bad) {
        std::lock_guard<std::mutex> lk(mu);
        if (good) cur = std::min<double>(CFG.rps, cur + 0.4);
        else if (bad) cur = std::max(5.0, cur * 0.96);
    }
    void wait() {
        for (;;) {
            std::chrono::milliseconds sleep_for;
            {
                std::lock_guard<std::mutex> lk(mu);
                auto now = Clock::now();
                double dt = std::chrono::duration<double>(now - last).count();
                last = now;
                tokens = std::min<double>(std::max(4.0, cur / 2),
                                           tokens + dt * cur);
                if (tokens >= 1) { tokens -= 1; return; }
                sleep_for = std::chrono::milliseconds(
                    std::max(1, int((1 - tokens) / cur * 1000)));
            }
            std::this_thread::sleep_for(sleep_for);
        }
    }
} LIMITER;
static std::atomic<bool> g_warp_rotate{false};

// ------------------------------------------------------------------ proxies
struct Proxy {
    std::string url;       // "" = direct, "corslol" = api.cors.lol wrapper
    std::string kind;
    Clock::time_point cooldown_until{};
    long ok = 0, fail = 0;
    double ewma_ms = 1500;  // latency EWMA; health-check seeds this
    long samples = 0;
    double score() const {  // lower = better
        double fail_ratio = double(fail) / double(ok + fail + 1);
        double sc = ewma_ms * (1.0 + 2.0 * fail_ratio);
        // Proven proxies must outrank untested seeded ones: a good
        // proxy answering in 6s beats 150 dead ones seeded at 4s.
        if (ok == 0) sc *= 3.0;
        else sc /= 1.0 + std::min<long>(ok, 10) * 0.5;
        return sc;
    }
};
struct ProxyPool {
    std::mutex mu;
    std::vector<Proxy> pool{{"", "direct"}};
    std::atomic<size_t> rr{0};
    void add(const std::string& url, const std::string& kind,
             double ewma_ms = 1500) {
        std::lock_guard<std::mutex> lk(mu);
        for (auto& p : pool) if (p.url == url) return;
        Proxy np; np.url = url; np.kind = kind; np.ewma_ms = ewma_ms;
        pool.push_back(np);
    }
    // Replace one source kind with health-checked (latency,url) pairs,
    // fastest first. Proxies that were already earning their keep keep
    // their stats; the rest start from their health-check latency.
    void replace_kind(
            const std::string& kind,
            const std::vector<std::pair<double, std::string>>& ranked) {
        std::lock_guard<std::mutex> lk(mu);
        std::unordered_map<std::string, Proxy> old;
        for (auto& p : pool) if (p.kind == kind) old[p.url] = p;
        pool.erase(std::remove_if(pool.begin(), pool.end(),
                       [&](const Proxy& p) { return p.kind == kind; }),
                   pool.end());
        std::unordered_set<std::string> ranked_urls;
        for (auto& g : ranked) {
            ranked_urls.insert(g.second);
            auto it = old.find(g.second);
            if (it != old.end() && it->second.ok > 0) {
                pool.push_back(it->second);
            } else {
                Proxy np; np.url = g.second; np.kind = kind;
                np.ewma_ms = std::max(50.0, g.first * 1000.0);
                np.samples = 1;
                pool.push_back(np);
            }
        }
        // Keep live-proven proxies the health check missed/failed:
        // refresh must not wipe a pruned working pool back to dead
        // unchecked candidates.
        for (auto& kv : old) {
            if (kv.second.ok > 0 && !ranked_urls.count(kv.first) &&
                pool.size() < 250)
                pool.push_back(kv.second);
        }
    }
    // Health-ranked pick: rotate across the fastest available proxies
    // (top 12) so load spreads instead of hammering one exit IP.
    // Direct is sampled 1/20 (Render IP is Scratch-blocked/slow);
    // a blocked route cools down alone, never the whole pool.
    Proxy pick() {
        for (;;) {
            std::unique_lock<std::mutex> lk(mu);
            const auto now = Clock::now();
            std::vector<Proxy*> avail;
            Proxy* direct = nullptr;
            for (auto& p : pool) {
                if (now < p.cooldown_until) continue;
                if (p.url.empty()) direct = &p;
                else avail.push_back(&p);
            }
            const size_t turn = rr.fetch_add(1);
            // Prefer a verified WARP route; direct is only a fallback.
            for (auto* p : avail) {
                if (p->kind == "warp") return *p;
            }
            if (!avail.empty()) {
                std::sort(avail.begin(), avail.end(),
                          [](const Proxy* a, const Proxy* b) {
                              return a->score() < b->score();
                          });
                const size_t top = std::min<size_t>(avail.size(), 12);
                const size_t idx = (turn % top + turn / top % top) / 2 % top;
                return *avail[idx];
            }
            if (direct) return *direct;

            // Every route is in its circuit-breaker cooldown. Do not
            // ignore cooldowns and immediately hammer the same failed
            // route; sleep briefly, then re-evaluate in case WARP recovered.
            if (pool.empty()) return Proxy{};
            auto next = std::min_element(pool.begin(), pool.end(),
                [](const Proxy& a, const Proxy& b) {
                    return a.cooldown_until < b.cooldown_until;
                });
            const auto wake = next->cooldown_until;
            lk.unlock();
            if (wake > Clock::now()) {
                std::this_thread::sleep_for(std::min(
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        wake - Clock::now()),
                    std::chrono::milliseconds(1000)));
            }
        }
    }
    void report(const std::string& url, bool good, long status = 0,
                double elapsed_ms = 0) {
        // WARP rotation trigger: recurring timeouts/limits on the
        // tunnel mean this egress IP is throttled/blocked. After
        // WARP_ROTATE_FAILS consecutive failures, ask the manager to
        // disconnect, re-register (new device) and reconnect (new IP).
        if (url == warp_url()) {
            if (good) {
                STATS.warp_ok++;
                STATS.warp_fail_streak = 0;
            } else if (status != 404) {
                // Upstream 403/429/timeouts are handled by cooldown and
                // the adaptive limiter. Never rotate egress to evade a
                // source-side rate limit; the manager reconnects only
                // when the WARP tunnel itself fails its process/trace checks.
                STATS.warp_fail++;
                ++STATS.warp_fail_streak;
            }
        }
        std::lock_guard<std::mutex> lk(mu);
        for (size_t i = 0; i < pool.size(); ++i) {
            Proxy& p = pool[i];
            if (p.url != url) continue;
            if (elapsed_ms > 0) {
                p.ewma_ms = p.samples == 0
                    ? elapsed_ms
                    : 0.7 * p.ewma_ms + 0.3 * elapsed_ms;
                p.samples++;
            }
            if (good) {
                p.ok++;
                p.cooldown_until = {};
                // Drop slow: a proxy averaging >5s is a worker trap
                // even when it eventually answers.
                if (p.samples >= 4 && p.ewma_ms > 5000 &&
                    p.kind != "direct" && p.kind != "manual")
                    p.cooldown_until = Clock::now() +
                                       std::chrono::minutes(10);
            } else {
                p.fail++;
                bool blocked = status == 401 || status == 403 ||
                               status == 407 || status == 429 ||
                               (status >= 520 && status <= 524);
                int secs = p.kind == "direct" ? (blocked ? 90 : 10)
                           : p.kind == "warp" ? (blocked ? 15 : 3)
                                              : (blocked ? 300 : 45);
                p.cooldown_until = Clock::now() +
                                   std::chrono::seconds(secs);
                // Drop dead free proxies outright; refresh re-adds
                // anything that comes back to life.
                if (p.kind != "direct" && p.kind != "manual" &&
                    p.kind != "corslol" && p.kind != "warp" &&
                    p.ok == 0 && p.fail >= 2) {
                    pool.erase(pool.begin() + long(i));
                }
            }
            return;
        }
    }
    long long good_count() {
        std::lock_guard<std::mutex> lk(mu);
        long long n = 0;
        for (auto& p : pool) if (p.ok > 0) n++;
        return n;
    }
    long long fast_count() {
        std::lock_guard<std::mutex> lk(mu);
        auto now = Clock::now();
        long long n = 0;
        for (auto& p : pool)
            if (!p.url.empty() && p.ewma_ms < 2000 &&
                now >= p.cooldown_until)
                n++;
        return n;
    }
    size_t size() { std::lock_guard<std::mutex> lk(mu); return pool.size(); }
    bool has_available(const std::unordered_set<std::string>& exclude) {
        std::lock_guard<std::mutex> lk(mu);
        auto now = Clock::now();
        for (auto& p : pool)
            if (now >= p.cooldown_until && !exclude.count(p.url))
                return true;
        return false;
    }
    std::string warp_url() {
        return "socks5h://127.0.0.1:" + std::to_string(CFG.warp_port);
    }
    void ensure_warp() {
        std::lock_guard<std::mutex> lk(mu);
        for (auto& p : pool) if (p.kind == "warp") return;
        Proxy np; np.url = warp_url(); np.kind = "warp";
        np.cooldown_until = Clock::now() + std::chrono::hours(1);
        pool.push_back(np);
    }
    void set_warp_up(bool up) {
        std::lock_guard<std::mutex> lk(mu);
        for (auto& p : pool) if (p.kind == "warp") {
            p.cooldown_until = up ? Clock::time_point{}
                : Clock::now() + std::chrono::hours(1);
            if (up) { p.ok = std::max<long>(p.ok, 1); p.fail = 0; }
        }
    }
} PROXIES;

// ------------------------------------------------------------------ fetcher
static size_t write_cb(char* ptr, size_t size, size_t nmemb, void* ud) {
    auto* s = static_cast<std::string*>(ud);
    s->append(ptr, size * nmemb);
    return size * nmemb;
}
static size_t write_file_cb(char* ptr, size_t size, size_t nmemb, void* ud) {
    auto* file = static_cast<std::ofstream*>(ud);
    const size_t bytes = size * nmemb;
    file->write(ptr, static_cast<std::streamsize>(bytes));
    return *file ? bytes : 0;
}
static size_t read_file_cb(char* buffer, size_t size, size_t nmemb,
                           void* userdata) {
    auto* file = static_cast<FILE*>(userdata);
    const size_t bytes = std::fread(buffer, 1, size * nmemb, file);
    if (!bytes && std::ferror(file)) return CURL_READFUNC_ABORT;
    return bytes;
}
struct Response {
    long status = 0;          // HTTP status, 0 = no response received
    std::string body;
    std::string error;        // curl error text when status == 0
    long curl_code = 0;       // CURLcode when status == 0
    double elapsed_ms = 0;
    std::string route;        // proxy url that produced this response
};
struct ThreadCurl {
    CURL* handle = nullptr;
    ~ThreadCurl() {
        if (handle) curl_easy_cleanup(handle);
    }
};
static thread_local ThreadCurl tl_curl;
static CURL* get_curl() {
    if (!tl_curl.handle) {
        tl_curl.handle = curl_easy_init();
        if (!tl_curl.handle) return nullptr;
        curl_easy_setopt(tl_curl.handle, CURLOPT_FOLLOWLOCATION, 1L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_MAXREDIRS, 5L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_ACCEPT_ENCODING, "gzip, deflate");
        curl_easy_setopt(tl_curl.handle, CURLOPT_DNS_CACHE_TIMEOUT, 3600L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_MAXCONNECTS, 4L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_TCP_NODELAY, 1L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_TCP_KEEPALIVE, 1L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_CONNECTTIMEOUT, 8L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_TIMEOUT, 25L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_NOSIGNAL, 1L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_IPRESOLVE, CURL_IPRESOLVE_V4);
        // Reuse one warm HTTP/1.1 connection per long-lived worker.
        curl_easy_setopt(tl_curl.handle, CURLOPT_HTTP_VERSION,
                         CURL_HTTP_VERSION_1_1);
        curl_easy_setopt(tl_curl.handle, CURLOPT_USERAGENT,
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36");
    }
    return tl_curl.handle;
}
// Raw fetch through one route (no limiter/retries). proxy_url "" = direct,
// "corslol" = api.cors.lol wrapper with X-API-Key header.
static Response fetch_route(const std::string& url,
                            const std::string& proxy_url,
                            const std::string& extra_header = "",
                            const std::string& method = "",
                            const std::string* payload = nullptr,
                            long timeout_s = 0) {
    CURL* c = get_curl();
    if (!c) {
        Response r;
        r.error = "curl_easy_init failed";
        r.curl_code = long(CURLE_FAILED_INIT);
        return r;
    }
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
    r.body.reserve(65536);  // arena: one alloc per response
    // Short timeouts: a dead proxy must not hold a worker for 25s.
    bool via_proxy = !proxy_url.empty() && proxy_url != "corslol";
    // Explicit-timeout calls are proxy health checks / source lists:
    // free proxies are slow (median ~2s just to answer), so give them
    // a real connect window and no low-speed abort, or 0/700 pass.
    bool via_warp = proxy_url == PROXIES.warp_url();
    curl_easy_setopt(c, CURLOPT_CONNECTTIMEOUT,
                     timeout_s ? (via_proxy ? 5L : 3L)
                               : (via_warp ? 5L : via_proxy ? 2L : 5L));
    // 8s total was too short under Render CPU load (Scratch TTFB ~1s
    // idle, far slower queued): direct/WARP get 20s, dead free
    // proxies still fail fast.
    curl_easy_setopt(c, CURLOPT_TIMEOUT,
                     timeout_s ? timeout_s
                               : (via_warp ? 10L : !via_proxy ? 15L : 7L));
    curl_easy_setopt(c, CURLOPT_LOW_SPEED_LIMIT, timeout_s ? 0L : 1024L);
    curl_easy_setopt(c, CURLOPT_LOW_SPEED_TIME, timeout_s ? 0L : 6L);
    if (proxy_url.rfind("https://", 0) == 0) {
        // TLS to the proxy itself: its cert is meaningless (free proxy),
        // the CONNECT tunnel to Scratch is still end-to-end verified.
        curl_easy_setopt(c, CURLOPT_PROXY_SSL_VERIFYPEER, 0L);
        curl_easy_setopt(c, CURLOPT_PROXY_SSL_VERIFYHOST, 0L);
    }
    curl_easy_setopt(c, CURLOPT_URL, target.c_str());
    curl_easy_setopt(c, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, write_cb);
    curl_easy_setopt(c, CURLOPT_WRITEDATA, &r.body);
    // Direct means direct: never inherit https_proxy from the env.
    curl_easy_setopt(c, CURLOPT_PROXY,
                     (proxy_url.empty() || proxy_url == "corslol")
                         ? ""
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
    char errbuf[CURL_ERROR_SIZE] = {};
    curl_easy_setopt(c, CURLOPT_ERRORBUFFER, errbuf);
    auto t0 = Clock::now();
    CURLcode rc = curl_easy_perform(c);
    r.elapsed_ms = std::chrono::duration<double, std::milli>(
                       Clock::now() - t0).count();
    r.route = proxy_url;
    if (rc == CURLE_OK) {
        curl_easy_getinfo(c, CURLINFO_RESPONSE_CODE, &r.status);
    } else {
        r.status = 0;
        r.curl_code = long(rc);
        r.error = errbuf[0] ? errbuf : curl_easy_strerror(rc);
    }
    curl_easy_setopt(c, CURLOPT_ERRORBUFFER, nullptr);
    curl_slist_free_all(headers);
    return r;
}
static bool blocked_status(long s) {
    return s == 401 || s == 403 || s == 407 || s == 429 ||
           (s >= 520 && s <= 524);
}
// Each long-lived scraper worker reuses its own CURL handle. Avoid creating
// detached OS threads for every request: that churns CPU, fragments memory,
// and defeats connection reuse on Render's small free instance.
static std::atomic<long long> g_last_fetch_error_log_ms{0};
static std::atomic<long long> g_last_parse_error_log_ms{0};
static Response fetch(const std::string& url, int retries = 1) {
    Response last;
    const int attempts = std::max(1, std::min(retries, 3));
    for (int attempt = 0; attempt < attempts; ++attempt) {
        const Proxy route = PROXIES.pick();
        LIMITER.wait();
        STATS.requests++;
        STATS.bump(false);

        Response r = fetch_route(url, route.url);
        // A 404 is a valid upstream response (for a deleted topic), not
        // a failed route. 403/429 and transport errors trigger cooldown.
        const bool reachable = r.status == 200 || r.status == 404;
        LIMITER.feedback(reachable, r.status == 0 || blocked_status(r.status));
        PROXIES.report(route.url, reachable, r.status, r.elapsed_ms);

        if (!reachable) {
            STATS.errors++;
            if (blocked_status(r.status)) STATS.err_blocked++;
            else if (r.status == 0) STATS.err_timeout++;
            else STATS.err_other++;

            const long long now_ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    Clock::now().time_since_epoch()).count();
            long long previous = g_last_fetch_error_log_ms.load();
            if ((previous == 0 || now_ms - previous >= 15000) &&
                g_last_fetch_error_log_ms.compare_exchange_strong(
                    previous, now_ms)) {
                LOG("fetch route=%s failed status=%ld curl(%ld): %.160s",
                    route.kind.c_str(), r.status, r.curl_code,
                    r.error.c_str());
            }
        }

        if (r.status == 200 || r.status == 404) return r;
        last = std::move(r);
        if (attempt + 1 < attempts)
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    return last;
}

// ------------------------------------------------------------------ WARP
// Unauthenticated Cloudflare WARP: wgcf registers a free device (no
// account/credentials), generates a WireGuard profile, and wireproxy
// (userspace WireGuard, no TUN/root/NET_ADMIN) exposes it as a local
// SOCKS5 route. Scratch fetches prefer WARP; direct is fallback.
// Recurring timeouts/limits (see ProxyPool::report) set g_warp_rotate:
// the manager disconnects, deletes the registration, re-registers a
// fresh device and reconnects, which lands on a new WARP egress IP.
static std::string warp_dir() { return envs("WARP_DIR", "/tmp/warp"); }
static std::string warp_bin(const char* env_key, const char* name) {
    std::string v = envs(env_key);
    if (!v.empty()) return v;
    std::string app = std::string("/app/") + name;
    if (::access(app.c_str(), X_OK) == 0) return app;
    return name;  // PATH lookup
}
static pid_t g_warp_pid = -1;
// Run a command in dir, output discarded (wgcf prints device details),
// kill after timeout_s. Returns exit code, -1 on spawn/timeout failure.
static int run_cmd(const std::vector<std::string>& argv,
                   const std::string& dir, int timeout_s) {
    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        if (!dir.empty() && chdir(dir.c_str()) != 0) _exit(127);
        int devnull = open("/dev/null", O_WRONLY);
        if (devnull >= 0) { dup2(devnull, 1); dup2(devnull, 2); }
        std::vector<char*> a;
        for (auto& s : argv) a.push_back(const_cast<char*>(s.c_str()));
        a.push_back(nullptr);
        execvp(a[0], a.data());
        _exit(127);
    }
    auto deadline = Clock::now() + std::chrono::seconds(timeout_s);
    for (;;) {
        int st = 0;
        pid_t r = waitpid(pid, &st, WNOHANG);
        if (r == pid) return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
        if (Clock::now() > deadline) {
            kill(pid, SIGKILL);
            waitpid(pid, &st, 0);
            return -1;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
}
static void warp_stop() {
    STATS.warp_up = false;
    PROXIES.set_warp_up(false);
    if (g_warp_pid > 0) {
        kill(g_warp_pid, SIGTERM);
        auto deadline = Clock::now() + std::chrono::seconds(5);
        int st = 0;
        while (Clock::now() < deadline) {
            if (waitpid(g_warp_pid, &st, WNOHANG) == g_warp_pid) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        kill(g_warp_pid, SIGKILL);
        waitpid(g_warp_pid, &st, WNOHANG);
        g_warp_pid = -1;
    }
}
// Trace through the tunnel: true only when Cloudflare confirms
// warp=on/plus; records the egress IP for /health.
static bool warp_trace() {
    Response r = fetch_route("https://www.cloudflare.com/cdn-cgi/trace",
                             PROXIES.warp_url(), "", "", nullptr, 10);
    if (r.status != 200) return false;
    bool on = r.body.find("warp=on") != std::string::npos ||
              r.body.find("warp=plus") != std::string::npos;
    size_t ip = r.body.find("\nip=");
    if (ip != std::string::npos) {
        size_t e = r.body.find('\n', ip + 4);
        STATS.set_warp_ip(trim(r.body.substr(ip + 4, e - ip - 4)));
    }
    return on;
}
static bool warp_start() {
    std::string dir = warp_dir();
    std::error_code ec;
    fs::create_directories(dir, ec);
    // Fresh registration every (re)connect: new device, new keys,
    // new egress IP. Nothing is persisted across rotations/restarts.
    for (const char* f : {"wgcf-account.toml", "wgcf-profile.conf",
                          "wireproxy.conf"})
        fs::remove(fs::path(dir) / f, ec);
    std::string wgcf = warp_bin("WGCF_BIN", "wgcf");
    std::string wireproxy = warp_bin("WIREPROXY_BIN", "wireproxy");
    int rc = run_cmd({wgcf, "register", "--accept-tos"}, dir, 60);
    if (rc != 0) { LOG("warp: wgcf register failed rc=%d", rc); STATS.set_warp_error("register rc=" + std::to_string(rc)); return false; }
    rc = run_cmd({wgcf, "generate", "--keepalive=25"}, dir, 30);
    if (rc != 0) { LOG("warp: wgcf generate failed rc=%d", rc); STATS.set_warp_error("generate rc=" + std::to_string(rc)); return false; }
    std::ifstream in(fs::path(dir) / "wgcf-profile.conf");
    std::string profile((std::istreambuf_iterator<char>(in)),
                        std::istreambuf_iterator<char>());
    if (profile.find("[Peer]") == std::string::npos) {
        LOG("warp: generated profile invalid"); STATS.set_warp_error("profile invalid");
        return false;
    }
    // Rotate the WireGuard endpoint port across reconnects: some
    // networks block UDP 2408 but pass 500/4500/8443 etc.
    static std::atomic<int> warp_attempt{0};
    static const int kPorts[] = {2408, 500, 1701, 4500, 4443, 8443, 8095};
    int port = kPorts[warp_attempt++ % 7];
    size_t ep = profile.find("Endpoint = ");
    if (ep != std::string::npos) {
        size_t eol = profile.find('\n', ep);
        size_t colon = profile.rfind(':', eol);
        if (colon != std::string::npos && colon > ep)
            profile.replace(colon + 1, eol - colon - 1,
                            std::to_string(port));
    }
    LOG("warp: connecting via engage.cloudflareclient.com:%d", port);
    profile += "\n[Socks5]\nBindAddress = 127.0.0.1:" +
               std::to_string(CFG.warp_port) + "\n";
    {
        std::ofstream out(fs::path(dir) / "wireproxy.conf",
                          std::ios::trunc);
        out << profile;
    }
    ::chmod((fs::path(dir) / "wireproxy.conf").c_str(), 0600);
    pid_t pid = fork();
    if (pid < 0) return false;
    if (pid == 0) {
        int devnull = open("/dev/null", O_WRONLY);
        if (devnull >= 0) { dup2(devnull, 1); dup2(devnull, 2); }
        std::string conf = (fs::path(dir) / "wireproxy.conf").string();
        execlp(wireproxy.c_str(), wireproxy.c_str(), "-s", "-c",
               conf.c_str(), (char*)nullptr);
        _exit(127);
    }
    g_warp_pid = pid;
    // WireGuard handshake + first trace can take a few seconds.
    for (int i = 0; i < 15; ++i) {
        std::this_thread::sleep_for(std::chrono::seconds(2));
        int st = 0;
        if (waitpid(g_warp_pid, &st, WNOHANG) == g_warp_pid) {
            LOG("warp: wireproxy exited early"); STATS.set_warp_error("wireproxy exited");
            g_warp_pid = -1;
            return false;
        }
        if (warp_trace()) {
            STATS.warp_up = true;
            STATS.warp_fail_streak = 0;
            PROXIES.set_warp_up(true);
            STATS.set_warp_error("");
            LOG("warp: up, egress %s (rotation %lld)",
                STATS.get_warp_ip().c_str(),
                STATS.warp_rotations.load());
            return true;
        }
    }
    LOG("warp: tunnel did not verify (warp=on) in 30s"); STATS.set_warp_error("trace not warp=on");
    warp_stop();
    return false;
}
static void warp_manager_loop() {
    if (!CFG.warp) { LOG("warp: disabled (WARP=0), direct only"); return; }
    PROXIES.ensure_warp();
    long backoff_s = 5;
    auto last_register = Clock::time_point{};
    for (;;) {
        // Space registrations out: hammering the reg API gets the
        // Render IP rate-limited, which looks exactly like the
        // timeouts we are rotating away from.
        if (last_register != Clock::time_point{}) {
            auto since = std::chrono::duration_cast<std::chrono::seconds>(
                             Clock::now() - last_register).count();
            if (since < CFG.warp_min_rotate_s)
                std::this_thread::sleep_for(std::chrono::seconds(
                    CFG.warp_min_rotate_s - since));
        }
        last_register = Clock::now();
        if (!warp_start()) {
            LOG("warp: start failed, direct fallback, retry in %lds",
                backoff_s);
            std::this_thread::sleep_for(std::chrono::seconds(backoff_s));
            backoff_s = std::min<long>(120, backoff_s * 2);
            continue;
        }
        backoff_s = 5;
        // Stay connected until failure streak requests rotation, the
        // tunnel process dies, or periodic trace checks fail twice.
        int trace_fails = 0;
        auto next_trace = Clock::now() + std::chrono::seconds(60);
        while (!g_warp_rotate.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
            int st = 0;
            if (g_warp_pid > 0 &&
                waitpid(g_warp_pid, &st, WNOHANG) == g_warp_pid) {
                LOG("warp: wireproxy died, reconnecting");
                g_warp_pid = -1;
                break;
            }
            if (Clock::now() >= next_trace) {
                next_trace = Clock::now() + std::chrono::seconds(60);
                if (warp_trace()) trace_fails = 0;
                else if (++trace_fails >= 2) {
                    LOG("warp: trace check failed twice, rotating");
                    break;
                }
            }
        }
        bool rotate = g_warp_rotate.exchange(false);
        STATS.warp_rotations++;
        LOG("warp: disconnecting (%s), new registration/IP next",
            rotate ? "recurring timeouts/limits" : "tunnel lost");
        warp_stop();
    }
}

// ------------------------------------------------------------------ proxies
// Free-proxy sources (Geonix itself hides ports as images, so its list
// cannot be parsed to ip:port): ProxyScrape, Proxifly, Proxmint and
// maximilianfeix lists plus Geonode/monosans/TheSpeedX. Candidates are
// health-checked against Scratch itself before entering rotation: only
// proxies returning 200 from scratch.mit.edu are kept, fastest first,
// and the pool keeps ranking/dropping them by live latency after that.
// GEONIX_PROXIES=1 enables the pool (name kept for env compat).
// Lines may be "ip:port" (scheme from the source) or "scheme://ip:port"
// (scheme in the line wins; socks4 skipped, libcurl handles the rest).
static void parse_ip_port_lines(const std::string& body,
                                const std::string& scheme,
                                std::vector<std::string>& out,
                                size_t cap = 400) {
    size_t added = 0, i = 0;
    while (i < body.size() && added < cap) {
        size_t eol = body.find('\n', i);
        std::string line = trim(body.substr(
            i, eol == std::string::npos ? eol : eol - i));
        i = eol == std::string::npos ? body.size() : eol + 1;
        std::string sch = scheme;
        size_t sp = line.find("://");
        if (sp != std::string::npos) {
            sch = line.substr(0, sp);
            line = line.substr(sp + 3);
        }
        if (sch == "socks4") continue;
        // "https://ip:port" in a list = TLS to the proxy itself; libcurl
        // speaks that natively. Rewriting it to http:// breaks every
        // such proxy. socks5 -> socks5h so DNS resolves at the proxy.
        if (sch == "socks5") sch = "socks5h";
        if (sch != "http" && sch != "https" && sch != "socks5h") continue;
        size_t at = line.rfind('@');
        if (at != std::string::npos) line = line.substr(at + 1);
        size_t colon = line.rfind(':');
        if (colon == std::string::npos) continue;
        std::string ip = line.substr(0, colon);
        int port = std::atoi(line.c_str() + colon + 1);
        int dots = 0; bool ok = port > 0 && port < 65536;
        for (char ch : ip) {
            if (ch == '.') dots++;
            else if (!std::isdigit((unsigned char)ch)) ok = false;
        }
        if (ok && dots == 3) {
            out.push_back(sch + "://" + ip + ":" + std::to_string(port));
            added++;
        }
    }
}
static void parse_geonode(const std::string& body,
                          std::vector<std::string>& out) {
    size_t pos = 0;
    while ((pos = body.find("\"ip\":\"", pos)) != std::string::npos) {
        size_t a = pos + 6, b = body.find('"', a);
        if (b == std::string::npos) break;
        std::string ip = body.substr(a, b - a);
        size_t pp = body.find("\"port\":\"", b);
        if (pp == std::string::npos || pp > b + 600) { pos = b; continue; }
        size_t pa = pp + 8, pb = body.find('"', pa);
        int port = std::atoi(body.substr(pa, pb - pa).c_str());
        std::string scheme = "http";
        size_t pr = body.find("\"protocols\":[", pb);
        if (pr != std::string::npos && pr < pb + 600 &&
            body.compare(pr, 30, "\"protocols\":[\"socks5\"") == 0)
            scheme = "socks5h";
        if (port > 0 && port < 65536)
            out.push_back(scheme + "://" + ip + ":" + std::to_string(port));
        pos = pb;
    }
}
static bool b2_ready();
static Response b2_request(const std::string& method,
                           const std::string& key,
                           const std::string* payload = nullptr,
                           const std::string* download_path = nullptr,
                           const std::string* upload_path = nullptr);
static bool geonix_refresh() {
    bool proven_seeded = false;
    // Instant seed from proven proxies saved to B2 last run, so a
    // restart/deploy does not spend minutes direct-only at pps=0.
    if (PROXIES.size() < 20 && b2_ready()) {
        Response saved = b2_request("GET", "proxies.txt");
        if (saved.status == 200 && !saved.body.empty()) {
            std::vector<std::string> urls;
            parse_ip_port_lines(saved.body, "http", urls, 200);
            if (!urls.empty()) {
                std::vector<std::pair<double, std::string>> seed;
                for (auto& u : urls) seed.push_back({3.0, u});
                PROXIES.replace_kind("geonix", seed);
                proven_seeded = seed.size() >= 5;
                LOG("free proxies: seeded %zu proven proxies from B2",
                    seed.size());
            }
        }
    }
    struct Src { const char* name; const char* url; const char* scheme;
                 bool geonode; };
    static const Src srcs[] = {
        // maximilianfeix: hourly, every entry passed checks, best first.
        {"maximilianfeix-https", "https://proxy-scraper.de/https.txt",
         "http", false},
        {"maximilianfeix-socks5", "https://proxy-scraper.de/socks5.txt",
         "socks5", false},
        {"maximilianfeix-http", "https://proxy-scraper.de/http.txt",
         "http", false},
        // Proxmint: re-tested every 30 min, protocol://ip:port lines.
        {"proxmint", "https://raw.githubusercontent.com/proxmint/"
         "free-proxy-list/main/proxies/all.txt", "http", false},
        {"proxmint-api", "https://proxmint.com/api/free-proxies"
         "?protocol=https&format=txt&sort=latency", "http", false},
        // ProxyScrape v2 API, ssl=yes = CONNECT-capable.
        {"proxyscrape-http", "https://api.proxyscrape.com/v2/"
         "?request=displayproxies&protocol=http&timeout=5000"
         "&country=all&ssl=yes&anonymity=all", "http", false},
        {"proxyscrape-socks5", "https://api.proxyscrape.com/v2/"
         "?request=displayproxies&protocol=socks5&timeout=5000"
         "&country=all", "socks5", false},
        // Proxifly: validated every 5 min, protocol://ip:port lines.
        {"proxifly-https", "https://cdn.jsdelivr.net/gh/proxifly/"
         "free-proxy-list@main/proxies/protocols/https/data.txt",
         "http", false},
        {"proxifly-socks5", "https://cdn.jsdelivr.net/gh/proxifly/"
         "free-proxy-list@main/proxies/protocols/socks5/data.txt",
         "socks5", false},
        {"proxifly-http", "https://cdn.jsdelivr.net/gh/proxifly/"
         "free-proxy-list@main/proxies/protocols/http/data.txt",
         "http", false},
        {"geonode", "https://proxylist.geonode.com/api/proxy-list"
         "?limit=500&page=1&sort_by=lastChecked&sort_type=desc"
         "&protocols=http%2Chttps%2Csocks5", "http", true},
        {"monosans-http", "https://raw.githubusercontent.com/monosans/"
         "proxy-list/main/proxies/http.txt", "http", false},
        {"monosans-socks5", "https://raw.githubusercontent.com/monosans/"
         "proxy-list/main/proxies/socks5.txt", "socks5", false},
        {"thespeedx-http", "https://raw.githubusercontent.com/TheSpeedX/"
         "PROXY-List/master/http.txt", "http", false},
    };
    // Fetch sources in parallel; keep per-source order (several lists
    // are best-first) and round-robin interleave so no single source's
    // dead block fills the health-check budget.
    std::vector<std::vector<std::string>> per_src(
        sizeof(srcs) / sizeof(srcs[0]));
    {
        std::vector<std::thread> th;
        for (size_t i = 0; i < per_src.size(); ++i) {
            th.emplace_back([&, i] {
                const Src& src = srcs[i];
                Response r = fetch_route(src.url, "", "", "", nullptr, 10);
                if (r.status != 200) {
                    LOG("proxy source %s -> %ld curl(%ld): %s", src.name,
                        r.status, r.curl_code, r.error.c_str());
                    return;
                }
                if (src.geonode) parse_geonode(r.body, per_src[i]);
                else parse_ip_port_lines(r.body, src.scheme, per_src[i]);
                LOG("proxy source %s: %zu candidates", src.name,
                    per_src[i].size());
            });
        }
        for (auto& t : th) t.join();
    }
    std::vector<std::string> cand;
    std::unordered_set<std::string> seen;
    for (size_t round = 0;; ++round) {
        bool any = false;
        for (auto& v : per_src) {
            if (round >= v.size()) continue;
            any = true;
            if (seen.insert(v[round]).second) cand.push_back(v[round]);
        }
        if (!any || cand.size() >= 700) break;
    }
    if (cand.size() > 700) cand.resize(700);
    if (cand.empty()) {
        LOG("free proxies: no candidates, keeping previous rotation");
        return PROXIES.size() > 1;
    }
    // Seed rotation immediately with unchecked best-first candidates
    // when the pool is (near-)empty: health-checking takes ~1-2 min
    // and direct-only in that window is pps=0 (Render IP timed out
    // 745/769). Checked results replace this seed below.
    if (PROXIES.size() < 20) {
        // Merge, never replace: B2 proven seed stays in rotation
        // alongside unchecked candidates.
        size_t added = 0;
        for (auto& c : cand) {
            if ((long)PROXIES.size() >=
                std::min<long>(CFG.geonix_limit, 200))
                break;
            size_t before = PROXIES.size();
            PROXIES.add(c, "geonix", 4000);
            if (PROXIES.size() > before) added++;
        }
        LOG("free proxies: seeded %zu unchecked candidates "
            "(proven_seeded=%d), health-checking %zu", added,
            proven_seeded ? 1 : 0, cand.size());
    }
    // Health-check against Scratch: keep 200s, fastest first. 12s
    // timeout: the old 5s/2s-connect check passed 0/700 on Render
    // (free proxies + 63KB page), leaving direct-only and pps=0.
    std::atomic<size_t> next{0};
    std::mutex good_mu;
    std::vector<std::pair<double, std::string>> good;
    auto check = [&] {
        for (;;) {
            size_t i = next.fetch_add(1);
            if (i >= cand.size()) return;
            auto t0 = Clock::now();
            Response r = fetch_route(
                "https://scratch.mit.edu/discuss/1/?page=1", cand[i],
                "", "", nullptr, 12);
            double dt = std::chrono::duration<double>(Clock::now() - t0)
                            .count();
            if (r.status == 200 && r.body.size() > 1000) {
                std::lock_guard<std::mutex> lk(good_mu);
                good.push_back({dt, cand[i]});
            }
        }
    };
    std::vector<std::thread> th;
    for (int i = 0; i < 40; ++i) th.emplace_back(check);
    for (auto& t : th) t.join();
    std::sort(good.begin(), good.end());
    if ((long)good.size() > CFG.geonix_limit)
        good.resize(size_t(CFG.geonix_limit));
    // Never end up direct-only: if the strict check passes too few,
    // top up with unchecked best-first candidates seeded slow. Live
    // traffic ranks them and the pool drops dead ones after 3 fails;
    // a working unchecked proxy beats a blocked direct route.
    size_t checked_ok = good.size();
    // Top up only when almost nothing passed, and only to 40:
    // topping a pruned pool back up to 200 unchecked dead proxies
    // every refresh is what kept success rate ~5%.
    if (good.size() < 10) {
        std::unordered_set<std::string> have;
        for (auto& g : good) have.insert(g.second);
        for (auto& c : cand) {
            if ((long)good.size() >= std::min<long>(CFG.geonix_limit, 40))
                break;
            if (have.insert(c).second) good.push_back({4.0, c});
        }
    }
    if (checked_ok >= 5 && b2_ready()) {
        std::string saved;
        for (size_t i = 0; i < checked_ok; ++i) saved += good[i].second + "\n";
        b2_request("PUT", "proxies.txt", &saved);
    }
    if (!good.empty()) {
        PROXIES.replace_kind("geonix", good);
        LOG("free proxies: %zu/%zu health-checked OK, %zu in rotation "
            "(fastest %.2fs)", checked_ok, cand.size(), good.size(),
            good.front().first);
        return true;
    }
    LOG("free proxies: 0/%zu passed and no candidates to fall back on",
        cand.size());
    return false;
}

// ------------------------------------------------------------------ SQLite
struct Post {
    long long id = 0, topic_id = 0;
    int category_id = 0, position = 0;
    std::string author, body_text, body_bbcode, created_at;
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
    sqlite3_exec(c->db,
        "ALTER TABLE topics ADD COLUMN pages INTEGER DEFAULT 0",
        nullptr, nullptr, nullptr);  // error if exists: fine
    exec_sql(c->db,
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;"
        "PRAGMA cache_size=-512; PRAGMA temp_store=MEMORY;"
        "PRAGMA wal_autocheckpoint=1000;"
        "PRAGMA journal_size_limit=16777216;"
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
        "DROP INDEX IF EXISTS idx_posts_author;");  // no FTS/author idx: write speed
    // Persistent topic queue: topics.done survives restarts/deploys, so
    // enumeration checkpoints can be trusted (topics are inserted
    // before the checkpoint advances) and pending topics requeue on
    // startup instead of being lost with the in-memory queue.
    {
        sqlite3_stmt* st = nullptr;
        bool has_done = false;
        sqlite3_prepare_v2(c->db, "PRAGMA table_info(topics)", -1, &st,
                           nullptr);
        while (st && sqlite3_step(st) == SQLITE_ROW) {
            const unsigned char* t = sqlite3_column_text(st, 1);
            if (t && std::string(reinterpret_cast<const char*>(t)) == "done")
                has_done = true;
        }
        sqlite3_finalize(st);
        if (!has_done)
            exec_sql(c->db, "ALTER TABLE topics ADD COLUMN "
                            "done INTEGER DEFAULT 0;");
        exec_sql(c->db, "CREATE INDEX IF NOT EXISTS idx_topics_done "
                        "ON topics(done);");
    }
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
        "body_text,body_bbcode,created_at,position,url,"
        "topic_title,topic_author,scraped_at) VALUES(?,?,?,?,?,?,?,?,"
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
        sqlite3_bind_text(st, 7, p.created_at.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_int(st, 8, p.position);
        sqlite3_bind_int64(st, 9, p.id);
        sqlite3_bind_text(st, 10, p.topic_title.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(st, 11, p.topic_author.c_str(), -1, SQLITE_TRANSIENT);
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
        STATS.bump_posts(added);
    }
    return added;
}
static long long topic_page_count(int cat, long long topic, int page) {
    CatDb* c = open_cat(cat);
    if (!c) return 0;
    std::lock_guard<std::mutex> lk(c->mu);
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db,
        "SELECT COUNT(*) FROM posts WHERE topic_id=? "
        "AND position>? AND position<=?",
        -1, &st, nullptr);
    sqlite3_bind_int64(st, 1, topic);
    sqlite3_bind_int(st, 2, (page - 1) * 20);
    sqlite3_bind_int(st, 3, page * 20);
    long long n = (st && sqlite3_step(st) == SQLITE_ROW)
                      ? sqlite3_column_int64(st, 0) : 0;
    sqlite3_finalize(st);
    return n;
}

static int topic_known_pages(int cat, long long topic) {
    CatDb* c = open_cat(cat);
    if (!c) return 0;
    std::lock_guard<std::mutex> lk(c->mu);
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db, "SELECT pages FROM topics WHERE id=?",
                       -1, &st, nullptr);
    sqlite3_bind_int64(st, 1, topic);
    int n = (st && sqlite3_step(st) == SQLITE_ROW)
                ? sqlite3_column_int(st, 0) : 0;
    sqlite3_finalize(st);
    return n;
}
static void topic_set_pages(int cat, long long topic, int pages) {
    CatDb* c = open_cat(cat);
    if (!c) return;
    std::lock_guard<std::mutex> lk(c->mu);
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db, "UPDATE topics SET pages=? WHERE id=?",
                       -1, &st, nullptr);
    sqlite3_bind_int(st, 1, pages);
    sqlite3_bind_int64(st, 2, topic);
    if (st) sqlite3_step(st);
    sqlite3_finalize(st);
    c->dirty = true;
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

static void insert_topics_pending(int cat,
                                  const std::vector<long long>& topics) {
    if (topics.empty()) return;
    CatDb* c = open_cat(cat);
    if (!c) return;
    std::lock_guard<std::mutex> lk(c->mu);
    exec_sql(c->db, "BEGIN IMMEDIATE");
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db,
        "INSERT OR IGNORE INTO topics(id,category_id,done) VALUES(?,?,0)",
        -1, &st, nullptr);
    long long added = 0;
    for (long long t : topics) {
        sqlite3_bind_int64(st, 1, t);
        sqlite3_bind_int(st, 2, cat);
        sqlite3_step(st);
        added += sqlite3_changes(c->db);
        sqlite3_reset(st);
        sqlite3_clear_bindings(st);
    }
    sqlite3_finalize(st);
    exec_sql(c->db, "COMMIT");
    c->dirty = true;
    STATS.pending_topics += added;
}
static bool topic_is_done(int cat, long long topic) {
    CatDb* c = open_cat(cat);
    if (!c) return false;
    std::lock_guard<std::mutex> lk(c->mu);
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db, "SELECT done FROM topics WHERE id=?",
                       -1, &st, nullptr);
    sqlite3_bind_int64(st, 1, topic);
    bool done = st && sqlite3_step(st) == SQLITE_ROW &&
                sqlite3_column_int(st, 0) != 0;
    sqlite3_finalize(st);
    return done;
}
static void mark_topic_done(int cat, long long topic) {
    CatDb* c = open_cat(cat);
    if (!c) return;
    std::lock_guard<std::mutex> lk(c->mu);
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db,
        "UPDATE topics SET done=1 WHERE id=? AND done=0",
        -1, &st, nullptr);
    sqlite3_bind_int64(st, 1, topic);
    sqlite3_step(st);
    bool was_pending = sqlite3_changes(c->db) > 0;
    sqlite3_finalize(st);
    c->dirty = true;
    if (was_pending) STATS.pending_topics--;
}
static long long pending_count(int cat) {
    CatDb* c = open_cat(cat);
    if (!c) return 0;
    std::lock_guard<std::mutex> lk(c->mu);
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db,
        "SELECT COUNT(*) FROM topics WHERE done=0", -1, &st, nullptr);
    long long n = (st && sqlite3_step(st) == SQLITE_ROW)
                      ? sqlite3_column_int64(st, 0) : 0;
    sqlite3_finalize(st);
    return n;
}
static std::vector<long long> pending_topics(int cat, int limit) {
    std::vector<long long> out;
    CatDb* c = open_cat(cat);
    if (!c) return out;
    std::lock_guard<std::mutex> lk(c->mu);
    sqlite3_stmt* st = nullptr;
    sqlite3_prepare_v2(c->db,
        "SELECT id FROM topics WHERE done=0 ORDER BY id DESC LIMIT ?",
        -1, &st, nullptr);
    sqlite3_bind_int(st, 1, limit);
    while (st && sqlite3_step(st) == SQLITE_ROW)
        out.push_back(sqlite3_column_int64(st, 0));
    sqlite3_finalize(st);
    return out;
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
static bool sha256_file_hex(const std::string& path, std::string& out,
                            curl_off_t& file_size) {
    FILE* file = std::fopen(path.c_str(), "rb");
    if (!file) return false;
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    if (!ctx) { std::fclose(file); return false; }
    bool ok = EVP_DigestInit_ex(ctx, EVP_sha256(), nullptr) == 1;
    unsigned char buffer[64 * 1024];
    file_size = 0;
    while (ok) {
        const size_t n = std::fread(buffer, 1, sizeof buffer, file);
        if (n) {
            ok = EVP_DigestUpdate(ctx, buffer, n) == 1;
            file_size += static_cast<curl_off_t>(n);
        }
        if (n < sizeof buffer) {
            if (std::ferror(file)) ok = false;
            break;
        }
    }
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int digest_len = 0;
    if (ok) ok = EVP_DigestFinal_ex(ctx, digest, &digest_len) == 1;
    EVP_MD_CTX_free(ctx);
    std::fclose(file);
    if (!ok || digest_len != SHA256_DIGEST_LENGTH) return false;
    static const char* hex = "0123456789abcdef";
    out.clear(); out.reserve(digest_len * 2);
    for (unsigned int i = 0; i < digest_len; ++i) {
        out += hex[digest[i] >> 4];
        out += hex[digest[i] & 15];
    }
    return true;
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
// A permanent B2 4xx (notably "storage cap exceeded") disables further
// writes for this process instead of logging/retrying every category.
static std::atomic<bool> g_b2_sync_disabled{false};
static std::atomic<long long> g_b2_previous_total{0};
// Last B2 outcome, surfaced on /health so a silent sync failure is visible
// without digging through Render logs.
static std::mutex g_b2_mu;
static std::string g_b2_last_error;
static long long g_b2_last_ok_epoch = 0;  // unix seconds, 0 = never
static std::atomic<long> g_b2_last_status{0};
static void b2_note(bool ok, const std::string& what, const Response& r) {
    g_b2_last_status.store(r.status);
    std::lock_guard<std::mutex> lk(g_b2_mu);
    if (ok) {
        g_b2_last_ok_epoch = (long long)std::time(nullptr);
        g_b2_last_error.clear();
    } else {
        g_b2_last_error = what + " -> " + std::to_string(r.status) +
            (r.error.empty() ? "" : " curl(" + std::to_string(r.curl_code) +
                                    "): " + r.error);
        if (g_b2_last_error.size() > 240)
            g_b2_last_error.resize(240);
    }
}

// One SigV4-signed S3 attempt against Backblaze B2. Keys come only from env.
// A fresh curl handle per attempt: the thread-local scraping handle carries
// proxy/timeout/Expect state that must not leak into B2 uploads.
static Response b2_request_once(const std::string& method,
                                const std::string& key,
                                const std::string* payload,
                                bool virtual_host = false,
                                const std::string* download_path = nullptr,
                                const std::string* upload_path = nullptr) {
    // CFG.b2_endpoint is normalized to https://<host> at startup.
    std::string host = CFG.b2_endpoint;
    size_t scheme = host.find("://");
    if (scheme != std::string::npos) host = host.substr(scheme + 3);
    while (!host.empty() && host.back() == '/') host.pop_back();
    // Virtual-hosted style (<bucket>.<host>/<key>) as the retry route:
    // different SNI/DNS name when path-style PUTs hit SSL timeouts
    // (curl 28) while the startup manifest GET worked fine.
    std::string uri = "/" + CFG.b2_bucket + "/" + key;
    if (virtual_host) {
        host = CFG.b2_bucket + "." + host;
        uri = "/" + key;
    }
    std::time_t now = std::time(nullptr);
    char date[16], stamp[32];
    std::strftime(date, sizeof date, "%Y%m%d", std::gmtime(&now));
    std::strftime(stamp, sizeof stamp, "%Y%m%dT%H%M%SZ", std::gmtime(&now));
    std::string payload_hash;
    curl_off_t payload_size = payload
        ? static_cast<curl_off_t>(payload->size()) : 0;
    if (upload_path) {
        if (!sha256_file_hex(*upload_path, payload_hash, payload_size)) {
            Response failed;
            failed.error = "cannot hash B2 upload file";
            return failed;
        }
    } else {
        payload_hash = sha256_hex(payload ? *payload : "");
    }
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
    Response r;
    CURL* c = curl_easy_init();
    if (!c) {
        r.error = "curl_easy_init failed";
        return r;
    }
    std::string url = "https://" + host + uri;
    curl_slist* headers = nullptr;
    headers = curl_slist_append(headers, auth.c_str());
    headers = curl_slist_append(
        headers, ("x-amz-content-sha256: " + payload_hash).c_str());
    headers = curl_slist_append(
        headers, (std::string("x-amz-date: ") + stamp).c_str());
    // Disable Expect: 100-continue: libcurl adds it for large PUT bodies and
    // a stalled 100 response looks exactly like "put -> 0" after a timeout.
    headers = curl_slist_append(headers, "Expect:");
    if (method == "PUT") {
        headers = curl_slist_append(
            headers, "Content-Type: application/octet-stream");
        headers = curl_slist_append(
            headers, ("Content-Length: " + std::to_string(payload_size)).c_str());
    }
    char errbuf[CURL_ERROR_SIZE] = {};
    curl_easy_setopt(c, CURLOPT_ERRORBUFFER, errbuf);
    std::ofstream download;
    if (download_path) {
        std::error_code ec;
        fs::create_directories(fs::path(*download_path).parent_path(), ec);
        download.open(*download_path, std::ios::binary | std::ios::trunc);
        if (!download) {
            r.error = "cannot open B2 download destination";
            curl_slist_free_all(headers);
            curl_easy_cleanup(c);
            return r;
        }
    }
    curl_easy_setopt(c, CURLOPT_URL, url.c_str());
    curl_easy_setopt(c, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(c, CURLOPT_WRITEFUNCTION,
                     download_path ? write_file_cb : write_cb);
    curl_easy_setopt(c, CURLOPT_WRITEDATA,
                     download_path ? static_cast<void*>(&download)
                                   : static_cast<void*>(&r.body));
    curl_easy_setopt(c, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(c, CURLOPT_IPRESOLVE, CURL_IPRESOLVE_V4);
    curl_easy_setopt(c, CURLOPT_FOLLOWLOCATION, 0L);
    curl_easy_setopt(c, CURLOPT_ACCEPT_ENCODING, "identity");
    curl_easy_setopt(c, CURLOPT_HTTP_VERSION, CURL_HTTP_VERSION_1_1);
    curl_easy_setopt(c, CURLOPT_TCP_NODELAY, 1L);
    curl_easy_setopt(c, CURLOPT_CONNECTTIMEOUT, 60L);
    curl_easy_setopt(c, CURLOPT_TIMEOUT, 600L);
    // Abort a stalled upload in ~60s instead of hanging the sync thread
    // for the full 600s timeout; the retry below then gets a fresh route.
    curl_easy_setopt(c, CURLOPT_LOW_SPEED_LIMIT, 1024L);
    curl_easy_setopt(c, CURLOPT_LOW_SPEED_TIME, 60L);
    // B2 is always direct: never inherit https_proxy from the
    // environment (a proxy in the path breaks SigV4/TLS to B2).
    curl_easy_setopt(c, CURLOPT_PROXY, "");
    curl_easy_setopt(c, CURLOPT_NOPROXY, "*");
    curl_easy_setopt(c, CURLOPT_TCP_KEEPALIVE, 1L);
    curl_easy_setopt(c, CURLOPT_SSLVERSION, CURL_SSLVERSION_TLSv1_2);
    FILE* upload = nullptr;
    if (method == "PUT") {
        curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, "PUT");
        if (upload_path) {
            upload = std::fopen(upload_path->c_str(), "rb");
            if (!upload) {
                r.error = "cannot open B2 upload file";
                curl_slist_free_all(headers);
                curl_easy_cleanup(c);
                return r;
            }
            curl_easy_setopt(c, CURLOPT_UPLOAD, 1L);
            curl_easy_setopt(c, CURLOPT_READFUNCTION, read_file_cb);
            curl_easy_setopt(c, CURLOPT_READDATA, upload);
            curl_easy_setopt(c, CURLOPT_INFILESIZE_LARGE, payload_size);
        } else {
            curl_easy_setopt(c, CURLOPT_POSTFIELDS,
                             payload ? payload->data() : "");
            curl_easy_setopt(c, CURLOPT_POSTFIELDSIZE_LARGE, payload_size);
        }
    } else {
        curl_easy_setopt(c, CURLOPT_HTTPGET, 1L);
    }
    CURLcode rc = curl_easy_perform(c);
    if (upload) std::fclose(upload);
    if (download.is_open()) {
        download.flush();
        if (!download) {
            r.error = "B2 download write failed";
            rc = CURLE_WRITE_ERROR;
        }
        download.close();
    }
    if (rc == CURLE_OK) {
        curl_easy_getinfo(c, CURLINFO_RESPONSE_CODE, &r.status);
    } else {
        r.status = 0;
        r.curl_code = long(rc);
        r.error = errbuf[0] ? errbuf : curl_easy_strerror(rc);
    }
    curl_slist_free_all(headers);
    curl_easy_cleanup(c);
    return r;
}

// B2 request with retry on transient failures (no response / 429 / 5xx).
// Every attempt is re-signed and every failure logs the real curl error,
// so "-> 0" in the logs always says why. 4xx (bad key/bucket) is not
// retried: it will not fix itself.
static Response b2_request(const std::string& method,
                           const std::string& key,
                           const std::string* payload,
                           const std::string* download_path,
                           const std::string* upload_path) {
    long attempts = std::max(1L, std::min(8L, CFG.b2_retries));
    Response r;
    for (long attempt = 1; attempt <= attempts; ++attempt) {
        r = b2_request_once(method, key, payload,
                            attempt % 2 == 0, download_path,
                            upload_path);  // alternate host style
        bool ok = r.status >= 200 && r.status < 300;
        bool transient = r.status == 0 || r.status == 429 || r.status >= 500;
        if (ok) {
            if (attempt > 1)
                LOG("b2 %s %s ok on attempt %ld/%ld", method.c_str(),
                    key.c_str(), attempt, attempts);
            b2_note(true, method + " " + key, r);
            return r;
        }
        LOG("b2 %s %s attempt %ld/%ld -> %ld curl(%ld): %s %.200s",
            method.c_str(), key.c_str(), attempt, attempts, r.status,
            r.curl_code, r.error.c_str(), r.body.c_str());
        b2_note(false, method + " " + key, r);
        if (!transient || attempt == attempts) return r;
        long backoff = attempt == 1 ? 2 : attempt == 2 ? 5 : 15;
        std::this_thread::sleep_for(std::chrono::seconds(backoff));
    }
    return r;
}
static bool b2_put_file(const std::string& key, const std::string& path) {
    Response r = b2_request("PUT", key, nullptr, nullptr, &path);
    if (r.status != 200) {
        LOG("b2 put %s failed -> %ld curl(%ld): %s %.160s", key.c_str(),
            r.status, r.curl_code, r.error.c_str(), r.body.c_str());
        if (r.status >= 400 && r.status < 500 && r.status != 429) {
            if (!g_b2_sync_disabled.exchange(true))
                LOG("b2: permanent upload error; disabling further B2 sync "
                    "for this run (fix bucket/key/cap before next restart)");
        }
    }
    malloc_trim(0);
    return r.status >= 200 && r.status < 300;
}
static bool b2_get_file(const std::string& key, const std::string& path) {
    const std::string tmp = path + ".download";
    std::error_code ec;
    fs::remove(tmp, ec);

    Response r = b2_request("GET", key, nullptr, &tmp);
    if (r.status != 200) {
        fs::remove(tmp, ec);
        LOG("b2 get %s failed -> %ld curl(%ld): %s", key.c_str(), r.status,
            r.curl_code, r.error.c_str());
        return false;
    }

    // Rename only after a complete successful transfer: a partial download
    // must never replace an existing local SQLite database.
    if (::rename(tmp.c_str(), path.c_str()) != 0) {
        LOG("b2 get %s: atomic rename failed: %s",
            key.c_str(), std::strerror(errno));
        fs::remove(tmp, ec);
        return false;
    }
    malloc_trim(0);
    return true;
}
// Snapshot each dirty category DB (sqlite backup API) and push to B2,
// plus counter.txt + manifest.json. Called periodically + on shutdown.
static void b2_sync_all(const std::vector<int>& cats) {
    if (!b2_ready()) return;
    // No phase change: sync runs every 60s and took most of the
    // minute, masking "backfilling" in /health. b2_last_ok_ago_s
    // already shows sync state.
    std::string manifest = "{\"total\":" +
                           std::to_string(STATS.total.load()) +
                           ",\"categories\":[";
    bool first = true;
    bool snapshots_ok = true;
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
        // First fold the WAL into the main database and truncate it.
        // This limits temporary-volume growth without holding the lock
        // during the actual snapshot/upload.
        {
            std::lock_guard<std::mutex> lk(c->mu);
            int log_frames = 0, checkpointed = 0;
            int ck = sqlite3_wal_checkpoint_v2(c->db, "main",
                SQLITE_CHECKPOINT_TRUNCATE, &log_frames, &checkpointed);
            if (ck != SQLITE_OK && ck != SQLITE_BUSY)
                LOG("sqlite: WAL checkpoint %d.db returned %d", cat, ck);
        }
        // A SQLite backup temporarily duplicates the category database.
        // Leave headroom rather than risk Render evicting the whole service.
        std::error_code space_ec;
        const auto space = fs::space(CFG.db_dir, space_ec);
        std::error_code size_ec;
        const auto source_bytes = fs::file_size(db_path(cat), size_ec);
        constexpr std::uintmax_t kSnapshotHeadroom = 256ULL * 1024 * 1024;
        if (!space_ec && !size_ec &&
            space.available < source_bytes + kSnapshotHeadroom) {
            snapshots_ok = false;
            LOG("b2: skipping %d.db snapshot: only %llu bytes free, "
                "snapshot needs about %llu plus 256 MiB safety headroom",
                cat, (unsigned long long)space.available,
                (unsigned long long)source_bytes);
            continue;
        }
        std::string tmp = db_path(cat) + ".upload";
        {
            // No c->mu during backup: sqlite backup API is safe against
            // concurrent writers; holding it stalled inserts every sync.
            sqlite3* dest = nullptr;
            std::error_code ec; fs::remove(tmp, ec);
            const bool opened =
                sqlite3_open(tmp.c_str(), &dest) == SQLITE_OK;
            bool backup_ok = false;
            if (opened && dest) {
                sqlite3_backup* bk =
                    sqlite3_backup_init(dest, "main", c->db, "main");
                if (bk) {
                    int step_rc = SQLITE_OK;
                    const auto deadline = Clock::now() +
                                          std::chrono::seconds(10);
                    while (step_rc == SQLITE_OK ||
                           ((step_rc == SQLITE_BUSY ||
                             step_rc == SQLITE_LOCKED) &&
                            Clock::now() < deadline)) {
                        step_rc = sqlite3_backup_step(bk, 256);
                        if (step_rc == SQLITE_BUSY ||
                            step_rc == SQLITE_LOCKED)
                            std::this_thread::sleep_for(
                                std::chrono::milliseconds(10));
                    }
                    const int finish_rc = sqlite3_backup_finish(bk);
                    backup_ok = step_rc == SQLITE_DONE &&
                                finish_rc == SQLITE_OK;
                }
            }
            if (dest) sqlite3_close(dest);
            if (!backup_ok) {
                snapshots_ok = false;
                LOG("b2: SQLite snapshot %d.db incomplete; leaving it dirty",
                    cat);
            }
        }
        if (!snapshots_ok) {
            std::error_code ec; fs::remove(tmp, ec);
            continue;
        }
        if (b2_put_file(std::to_string(cat) + ".db", tmp)) {
            std::lock_guard<std::mutex> lk(c->mu);
            c->dirty = false;
            LOG("b2: pushed %d.db (%lld posts)", cat, count);
        }
        std::error_code ec; fs::remove(tmp, ec);
        if (g_b2_sync_disabled.load()) break;
    }
    if (g_b2_sync_disabled.load()) {
        LOG("b2: sync stopped because B2 rejected an upload; local scraping continues");
        return;
    }
    if (!snapshots_ok) {
        LOG("b2: manifest not updated because one or more snapshots failed");
        return;
    }
    manifest += "]}";
    Response rm = b2_request("PUT", "manifest.json", &manifest);
    std::string counter = std::to_string(STATS.total.load()) + "\n";
    Response rc = b2_request("PUT", "counter.txt", &counter);
    if (rm.status == 200 && rc.status == 200)
        LOG("b2: sync complete, manifest+counter pushed (total %lld)",
            STATS.total.load());
    else
        LOG("b2: sync incomplete, manifest -> %ld (%s), counter -> %ld (%s)",
            rm.status, rm.error.c_str(), rc.status, rc.error.c_str());
    (void)0;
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
static std::pair<std::string, std::string>
strip_tags_pair(const std::string& html) {
    std::string plain, bbcode;
    plain.reserve(html.size());
    bbcode.reserve(html.size() + 128);
    auto both = [&](const char* s) { plain += s; bbcode += s; };
    auto attr = [](std::string_view tag, std::string_view key) {
        size_t p = tag.find(key);
        if (p == std::string_view::npos) return std::string();
        p = tag.find('"', p);
        if (p == std::string_view::npos) return std::string();
        size_t q = tag.find('"', p + 1);
        return q == std::string_view::npos
            ? std::string() : std::string(tag.substr(p + 1, q - p - 1));
    };
    for (size_t i = 0; i < html.size();) {
        if (html[i] != '<') {
            plain += html[i]; bbcode += html[i++]; continue;
        }
        size_t end = html.find('>', i);
        if (end == std::string::npos) break;
        std::string_view tag(html.data() + i + 1, end - i - 1);
        bool closing = !tag.empty() && tag.front() == '/';
        size_t n = closing ? 1 : 0, start = n;
        while (n < tag.size() &&
               std::isalnum(static_cast<unsigned char>(tag[n]))) ++n;
        auto is_name = [&](const char* expected) {
            const size_t len = std::strlen(expected);
            if (n - start != len) return false;
            for (size_t j = 0; j < len; ++j)
                if (std::tolower(static_cast<unsigned char>(tag[start + j])) !=
                    expected[j]) return false;
            return true;
        };
        if (is_name("br") || is_name("p") || is_name("div") || is_name("li")) {
            both("\n");
        } else if (is_name("strong") || is_name("b")) {
            bbcode += closing ? "[/b]" : "[b]";
        } else if (is_name("em") || is_name("i")) {
            bbcode += closing ? "[/i]" : "[i]";
        } else if (is_name("u")) {
            bbcode += closing ? "[/u]" : "[u]";
        } else if (is_name("s")) {
            bbcode += closing ? "[/s]" : "[s]";
        } else if (is_name("code")) {
            bbcode += closing ? "[/code]" : "[code]";
        } else if (is_name("blockquote")) {
            bbcode += closing ? "[/quote]\n" : "[quote]";
        } else if (is_name("a")) {
            if (closing) bbcode += "[/url]";
            else {
                std::string href = attr(tag, "href");
                if (!href.empty() && href[0] == '/') href = BASE + href;
                bbcode += "[url=" + href + "]";
            }
        } else if (is_name("img") && !closing) {
            std::string image = attr(tag, "src");
            if (image.rfind("//", 0) == 0) image = "https:" + image;
            else if (!image.empty() && image[0] == '/') image = BASE + image;
            if (!image.empty()) bbcode += "[img]" + image + "[/img]";
        }
        i = end + 1;
    }
    auto clean = [](std::string& value) {
        std::string compact; compact.reserve(value.size());
        int nl = 0;
        for (char ch : value) {
            if (ch == '\n') { if (++nl > 2) continue; }
            else nl = 0;
            compact += ch;
        }
        value = trim(html_unescape(std::move(compact)));
    };
    clean(plain); clean(bbcode);
    return {std::move(plain), std::move(bbcode)};
}
static std::vector<Post> parse_posts(const std::string& html, long long topic,
                                     int cat, int page,
                                     const std::string& title) {
    std::vector<Post> posts; posts.reserve(20);
    std::vector<size_t> starts; starts.reserve(20);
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
        std::string_view box(html.data() + begin, end - begin);
        Post p;
        p.id = std::atoll(box.data() + 5);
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
                p.author = trim(strip_tags(std::string(box.substr(gt, lt - gt)), false));
        }
        size_t d = find_from(box, "/discuss/post/");
        if (d != std::string::npos) {
            size_t gt = box.find('>', d);
            size_t lt = gt == std::string::npos ? gt : box.find('<', gt);
            if (gt != std::string::npos && lt != std::string::npos)
                p.created_at = trim(std::string(box.substr(gt + 1, lt - gt - 1)));
        }
        size_t body_at = find_from(box, "postmsg");
        if (body_at == std::string::npos) body_at = find_from(box, "entry-content");
        std::string body_html = body_at == std::string::npos
                                    ? std::string(box)
                                    : std::string(box.substr(body_at));
        size_t sig = find_from(body_html, "postsignature");
        if (sig != std::string::npos) body_html = body_html.substr(0, sig);
        size_t gt = body_html.find('>');
        if (gt != std::string::npos) body_html = body_html.substr(gt + 1);
        auto formats = strip_tags_pair(body_html);
        p.body_text = std::move(formats.first);
        p.body_bbcode = std::move(formats.second);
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
struct Job { int category = 0; long long topic = 0; bool force = false; };
// Lock-free bounded MPMC ring (Vyukov): producers = category threads,
// consumers = workers. No mutex on the hot path; full/empty spin-yield.
struct JobQueue {
    struct Cell { std::atomic<size_t> seq; Job job; };
    static constexpr size_t CAP = 32768;
    Cell cells[CAP];
    std::atomic<size_t> head{0}, tail{0};
    JobQueue() { for (size_t i = 0; i < CAP; ++i) cells[i].seq.store(i); }
    void push(Job j) {
        size_t pos = tail.load(std::memory_order_relaxed);
        for (;;) {
            Cell& c = cells[pos & (CAP - 1)];
            size_t seq = c.seq.load(std::memory_order_acquire);
            long long diff = (long long)seq - (long long)pos;
            if (diff == 0) {
                if (tail.compare_exchange_weak(pos, pos + 1,
                        std::memory_order_relaxed)) {
                    c.job = j;
                    c.seq.store(pos + 1, std::memory_order_release);
                    STATS.queue_depth = int(pos + 1 - head.load());
                    return;
                }
            } else if (diff < 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
                pos = tail.load(std::memory_order_relaxed);
            } else {
                pos = tail.load(std::memory_order_relaxed);
            }
        }
    }
    Job pop() {
        size_t pos = head.load(std::memory_order_relaxed);
        for (;;) {
            Cell& c = cells[pos & (CAP - 1)];
            size_t seq = c.seq.load(std::memory_order_acquire);
            long long diff = (long long)seq - (long long)(pos + 1);
            if (diff == 0) {
                if (head.compare_exchange_weak(pos, pos + 1,
                        std::memory_order_relaxed)) {
                    Job j = c.job;
                    c.seq.store(pos + CAP, std::memory_order_release);
                    STATS.queue_depth = int(tail.load() - (pos + 1));
                    return j;
                }
            } else if (diff < 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
                pos = head.load(std::memory_order_relaxed);
            } else {
                pos = head.load(std::memory_order_relaxed);
            }
        }
    }
    size_t size() {
        long long d = (long long)tail.load() - (long long)head.load();
        return d > 0 ? size_t(d) : 0;
    }
} QUEUE;

// In-flight dedupe: a topic is queued/scraping at most once, so
// requeue sweeps and re-enumeration cannot flood the queue with
// duplicates. Erased by the worker when the scrape finishes; a
// failed topic stays pending in SQLite and the next sweep retries it.
static std::mutex g_queued_mu;
static std::unordered_set<long long> g_queued;
static long long queued_key(int cat, long long topic) {
    return (static_cast<long long>(cat) << 56) | topic;
}
static bool enqueue_job(int cat, long long topic, bool force = false) {
    {
        std::lock_guard<std::mutex> lk(g_queued_mu);
        if (!g_queued.insert(queued_key(cat, topic)).second) return false;
    }
    QUEUE.push({cat, topic, force});
    return true;
}
static void erase_queued(int cat, long long topic) {
    std::lock_guard<std::mutex> lk(g_queued_mu);
    g_queued.erase(queued_key(cat, topic));
}

static thread_local std::unordered_map<int, std::vector<Post>> tl_batch;
static thread_local size_t tl_batch_n = 0;
static thread_local std::vector<std::pair<int, long long>> tl_completed_topics;
static void queue_topic_done(int cat, long long topic) {
    tl_completed_topics.emplace_back(cat, topic);
}
static void flush_batch() {
    for (auto& kv : tl_batch)
        if (!kv.second.empty()) {
            insert_posts(kv.first, kv.second);
            kv.second.clear();
        }
    tl_batch_n = 0;

    // Commit completion markers after all posts accumulated by this worker.
    for (const auto& item : tl_completed_topics) {
        mark_topic_done(item.first, item.second);
        STATS.topics_done++;
    }
    tl_completed_topics.clear();
}
static void batch_posts(int cat, std::vector<Post>&& posts) {
    auto& v = tl_batch[cat];
    v.insert(v.end(), std::make_move_iterator(posts.begin()),
             std::make_move_iterator(posts.end()));
    tl_batch_n += posts.size();
    if (tl_batch_n >= 200) flush_batch();
}
// Returns true only when the topic is fully scraped (or deleted /
// already done). False leaves it pending in SQLite for a later retry
// instead of silently dropping it, which is how backfill stalled.
static bool scrape_topic(int cat, long long topic, bool force = false) {
    std::string url = std::string(BASE) + "/discuss/topic/" +
                      std::to_string(topic) + "/";
    int known = force ? 0 : topic_known_pages(cat, topic);
    if (known > 0 && topic_page_count(cat, topic, 1) >= 20) {
        bool complete = true;
        for (int page = 2; page <= known; ++page) {
            if (topic_page_count(cat, topic, page) >= 20) continue;
            Response r = fetch(url + "?page=" + std::to_string(page));
            if (r.status != 200) { complete = false; continue; }
            batch_posts(cat, parse_posts(r.body, topic, cat, page,
                                         parse_title(r.body)));
        }
        if (complete) queue_topic_done(cat, topic);
        return complete;
    }
    Response first = fetch(url);
    if (first.status == 404) {  // deleted topic: never retry
        queue_topic_done(cat, topic);
        return true;
    }
    if (first.status != 200) return false;
    std::string title = parse_title(first.body);
    int pages = max_page(first.body);
    topic_set_pages(cat, topic, pages);
    std::vector<Post> first_posts =
        parse_posts(first.body, topic, cat, 1, title);
    if (first_posts.empty()) {
        const long long now_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                Clock::now().time_since_epoch()).count();
        long long previous = g_last_parse_error_log_ms.load();
        if ((previous == 0 || now_ms - previous >= 15000) &&
            g_last_parse_error_log_ms.compare_exchange_strong(
                previous, now_ms)) {
            LOG("topic %lld category %d returned HTTP 200 but zero parsed posts "
                "(body=%zu bytes); challenge/markup suspected",
                topic, cat, first.body.size());
        }
        return false;
    }
    batch_posts(cat, std::move(first_posts));
    bool complete = true;
    for (int page = 2; page <= pages; ++page) {
        if (topic_page_count(cat, topic, page) >= 20) continue;
        Response r = fetch(url + "?page=" + std::to_string(page));
        if (r.status != 200) { complete = false; continue; }
        batch_posts(cat, parse_posts(r.body, topic, cat, page, title));
    }
    if (complete) queue_topic_done(cat, topic);
    return complete;
}
static void worker_loop() {
    long long done = 0;
    for (;;) {
        Job j = QUEUE.pop();
        try { scrape_topic(j.category, j.topic, j.force); }
        catch (...) { STATS.errors++; }
        erase_queued(j.category, j.topic);
        if (++done % 8 == 0 || QUEUE.size() == 0) {
            if (tl_batch_n || !tl_completed_topics.empty()) flush_batch();
        }
    }
}

// ------------------------------------------------------------------ HTTP API
static std::string health_json() {
    char buf[4096];
    long long up = std::chrono::duration_cast<std::chrono::seconds>(
                       Clock::now() - STATS.started).count();
    std::string b2_err;
    long long b2_ok_ago = -1;
    {
        std::lock_guard<std::mutex> lk(g_b2_mu);
        for (char ch : g_b2_last_error) {
            if (ch == '"' || ch == '\\') b2_err += '\\';
            if ((unsigned char)ch >= 0x20) b2_err += ch;
        }
        if (g_b2_last_ok_epoch)
            b2_ok_ago = (long long)std::time(nullptr) - g_b2_last_ok_epoch;
    }
    std::snprintf(buf, sizeof buf,
        "{\"ok\":true,\"posts\":%lld,\"posts_per_second\":%.2f,"
        "\"requests_per_second\":%.2f,\"requests\":%lld,\"errors\":%lld,"
        "\"topics_done\":%lld,\"queue\":%d,\"category\":%d,\"page\":%d,"
        "\"phase\":\"%s\",\"scraper_running\":%s,\"proxies\":%zu,"
        "\"b2\":%s,\"bucket\":\"%s\",\"b2_endpoint\":\"%s\","
        "\"b2_last_ok_ago_s\":%lld,\"b2_last_error\":\"%s\","
        "\"b2_previous_total\":%lld,"
        "\"rps_cap\":%ld,\"uptime_s\":%lld,"
        "\"err_blocked\":%lld,\"err_timeout\":%lld,\"err_other\":%lld,"
        "\"proxies_good\":%lld,\"proxies_fast\":%lld,"
        "\"pending_topics\":%lld,\"rps_effective\":%.2f,"
        "\"warp\":%s,\"warp_ip\":\"%s\",\"warp_rotations\":%lld,"
        "\"warp_fail_streak\":%lld,\"warp_ok\":%lld,"
        "\"warp_fail\":%lld,\"warp_error\":\"%s\"}",
        STATS.total.load(), STATS.rate(true), STATS.rate(false),
        STATS.requests.load(), STATS.errors.load(),
        STATS.topics_done.load(), STATS.queue_depth.load(),
        STATS.category.load(), STATS.page.load(),
        STATS.get_phase().c_str(),
        STATS.running.load() ? "true" : "false", PROXIES.size(),
        b2_ready() ? "true" : "false", CFG.b2_bucket.c_str(),
        CFG.b2_endpoint.c_str(), b2_ok_ago, b2_err.c_str(),
        g_b2_previous_total.load(), CFG.rps, up,
        STATS.err_blocked.load(), STATS.err_timeout.load(),
        STATS.err_other.load(), PROXIES.good_count(),
        PROXIES.fast_count(), STATS.pending_topics.load(),
        LIMITER.rate(), STATS.warp_up.load() ? "true" : "false",
        STATS.get_warp_ip().c_str(), STATS.warp_rotations.load(),
        STATS.warp_fail_streak.load(), STATS.warp_ok.load(),
        STATS.warp_fail.load(), STATS.get_warp_error().c_str());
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
        std::snprintf(num, sizeof num, "%lld", STATS.total.load());
        body = num;
    } else if (path == "/api/posts-per-second") {
        std::snprintf(num, sizeof num, "%.2f", STATS.rate(true));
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
// Startup is intentionally metadata-only: the category DB objects can be
// hundreds of MB each and restoring them consumes the B2 download allowance
// and Render's 2 GB ephemeral volume. The scraper rebuilds local SQLite state
// from Scratch, using manifest.json only to seed the category list.
static int b2_pull() {
    if (!b2_ready()) {
        LOG("b2: B2_KEY_ID/B2_APPLICATION_KEY not set, local-only mode");
        return 0;
    }
    fs::create_directories(CFG.db_dir);
    Response m = b2_request("GET", "manifest.json");
    std::vector<int> cats;
    if (m.status == 200) {
        for (long long id : ids_after(m.body, "\"id\":"))
            if (id > 0 && id < 1000) cats.push_back(int(id));
        LOG("b2: metadata manifest has %zu categories", cats.size());
    } else if (m.status == 403) {
        LOG("b2: metadata GET denied (likely download cap); skipping B2 "
            "metadata and discovering categories from Scratch");
    } else if (m.status == 404) {
        LOG("b2: no manifest yet; discovering categories from Scratch");
    } else {
        LOG("b2: manifest GET %ld curl(%ld): %s", m.status,
            m.curl_code, m.error.c_str());
        return -1;
    }

    // counter.txt is tiny; retain its value for observability only. It is
    // NOT used as the local post count because none of those DB rows were
    // downloaded into this instance.
    Response counter = b2_request("GET", "counter.txt");
    if (counter.status == 200) {
        const long long previous = std::max(0LL,
            std::strtoll(trim(counter.body).c_str(), nullptr, 10));
        g_b2_previous_total.store(previous);
        LOG("b2: previous snapshot counter=%lld; local DB rebuild starts at 0",
            previous);
    } else {
        LOG("b2: counter metadata unavailable (HTTP %ld); continuing",
            counter.status);
    }

    {
        std::lock_guard<std::mutex> lk(g_categories_mu);
        g_categories = cats;
    }
    LOG("b2: metadata-only startup; skipped all %zu category DB downloads",
        cats.size());
    return 0;
}
// Enumerate one category. Backfill mode resumes from the persisted
// page checkpoint; topics are inserted into the persistent queue
// BEFORE the checkpoint advances, so a restart loses nothing.
// Returns true only when enumeration is complete. A fetch failure
// returns false and the caller retries the same category later --
// the old code broke out, flipped to reindex after one failed cycle,
// and never backfilled again (queue 0, pps 0, phase reindex).
static bool producer_cat(int cat, bool backfill) {
    int start_page = 1;
    if (backfill) {
        std::string cp = meta_get(cat, "category_page");
        if (cp == "done") return true;
        if (!cp.empty()) start_page = std::max(1, std::atoi(cp.c_str()));
    }
    int last_page = backfill ? INT_MAX : 5;
    for (int page = start_page; page <= last_page; ++page) {
        while (QUEUE.size() > 600)
            std::this_thread::sleep_for(std::chrono::seconds(2));
        STATS.category = cat;
        STATS.page = page;
        std::string url = std::string(BASE) + "/discuss/" +
                          std::to_string(cat) + "/?page=" +
                          std::to_string(page);
        Response r;
        for (int attempt = 0; attempt < 2; ++attempt) {
            r = fetch(url);
            if (r.status == 200) break;
            std::this_thread::sleep_for(
                std::chrono::seconds(3 * (attempt + 1)));
        }
        if (r.status != 200) {
            if (backfill)
                meta_set(cat, "category_page", std::to_string(page));
            LOG("category %d page %d fetch failed (%ld), will retry "
                "backfill later", cat, page, r.status);
            return false;
        }
            std::vector<long long> topics = ids_after(r.body, "/discuss/topic/");
        if (topics.empty()) {
            if (page == 1) {
                const long long now_ms =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        Clock::now().time_since_epoch()).count();
                long long previous = g_last_parse_error_log_ms.load();
                if ((previous == 0 || now_ms - previous >= 15000) &&
                    g_last_parse_error_log_ms.compare_exchange_strong(
                        previous, now_ms)) {
                    LOG("category %d page 1 returned HTTP 200 but no topic IDs "
                        "(body=%zu bytes); challenge/HTML layout suspected",
                        cat, r.body.size());
                }
                return false;
            }
            if (backfill) meta_set(cat, "category_page", "done");
            return true;
        }
        insert_topics_pending(cat, topics);
        for (long long t : topics) {
            if (backfill && topic_is_done(cat, t)) continue;
            enqueue_job(cat, t, !backfill);  // reindex forces re-scrape
        }
        if (backfill)
            meta_set(cat, "category_page", std::to_string(page + 1));
        if (page >= max_page(r.body)) {
            if (backfill) meta_set(cat, "category_page", "done");
            LOG("category %d enumerated, total %lld, queue %zu, "
                "pending %lld", cat, STATS.total.load(), QUEUE.size(),
                pending_count(cat));
            return true;
        }
    }
    return true;  // reindex: first 5 pages done
}

// Phase is derived, never assumed: backfilling until every category
// is enumerated AND its persistent topic queue is empty.
static void refresh_phase(const std::vector<int>& cats) {
    long long pending = 0;
    bool all_done = true;
    for (int cat : cats) {
        pending += pending_count(cat);
        if (meta_get(cat, "category_page") != "done") all_done = false;
    }
    (void)pending;
    if (STATS.get_phase() != "b2-sync")
        STATS.set_phase(all_done && pending == 0 ? "reindex"
                                                 : "backfilling");
}

static void producer_loop() {
    STATS.running = true;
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
    long long total = 0;
    for (int cat : cats) {
        CatDb* c = open_cat(cat);
        if (c) total += c->count;
        // Legacy DBs (pre persistent queue) have category_page
        // checkpoints/"done" for topics that only ever lived in the
        // in-memory queue and were lost on restart. Reset enumeration
        // once; topics already scraped are skipped via topics.done /
        // post counts, so this re-queues exactly what was lost.
        if (meta_get(cat, "queue_v2") != "1") {
            meta_set(cat, "category_page", "1");
            meta_set(cat, "queue_v2", "1");
            LOG("category %d: legacy checkpoint reset, re-enumerating "
                "into persistent queue", cat);
        }
    }
    STATS.total = total;
    {
        long long pending = 0;
        for (int cat : cats) pending += pending_count(cat);
        STATS.pending_topics = pending;
    }
    LOG("resumed with %lld posts across %zu categories", total, cats.size());
    STATS.set_phase("backfilling");
    refresh_phase(cats);
    // Four producers keep category pages flowing into the persistent queue.
    // Their network waits mostly overlap with post workers.
    const int P = 4;
    std::vector<std::thread> th;
    for (int i = 0; i < P; ++i) {
        th.emplace_back([&, i] {
            for (;;) {
                bool backfill_left = false;
                for (size_t k = i; k < cats.size(); k += P) {
                    int cat = cats[k];
                    // Requeue persisted pending topics (startup /
                    // failed scrapes). Dedupe makes this safe to
                    // repeat while workers are busy.
                    for (long long t : pending_topics(cat, 2000))
                        enqueue_job(cat, t);
                    if (meta_get(cat, "category_page") != "done") {
                        backfill_left = true;
                        producer_cat(cat, true);
                    } else if (pending_count(cat) > 0) {
                        backfill_left = true;
                    }
                }
                refresh_phase(cats);
                if (backfill_left) {
                    // Still backfilling: short pause, then retry
                    // failed categories / requeue failed topics.
                    // Never fall through to the reindex loop.
                    std::this_thread::sleep_for(
                        std::chrono::seconds(QUEUE.size() > 4000 ? 20 : 5));
                    continue;
                }
                // Backfill complete for this stripe: reindex newest
                // pages for new posts, then re-check.
                for (size_t k = i; k < cats.size(); k += P)
                    producer_cat(cats[k], false);
                refresh_phase(cats);
                std::this_thread::sleep_for(std::chrono::seconds(60));
            }
        });
    }
    for (auto& t : th) t.join();
}

static void telemetry_loop() {
    for (;;) {
        std::this_thread::sleep_for(std::chrono::seconds(15));
        LOG("progress phase=%s posts=%lld pps=%.2f rps=%.2f requests=%lld "
            "errors=%lld blocked=%lld timeout=%lld other=%lld queue=%d "
            "pending=%lld effective_rps=%.1f warp=%d warp_ok=%lld warp_fail=%lld",
            STATS.get_phase().c_str(), STATS.total.load(),
            STATS.rate(true), STATS.rate(false), STATS.requests.load(),
            STATS.errors.load(), STATS.err_blocked.load(),
            STATS.err_timeout.load(), STATS.err_other.load(),
            STATS.queue_depth.load(), STATS.pending_topics.load(),
            LIMITER.rate(), STATS.warp_up.load() ? 1 : 0,
            STATS.warp_ok.load(), STATS.warp_fail.load());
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
    // Manual proxies + cors.lol from env, only when proxies are
    // explicitly enabled (direct only by default).
    if (CFG.geonix) {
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
    if (CFG.geonix && !CFG.cors_lol_key.empty())
        PROXIES.add("corslol", "corslol");
    if (!CFG.geonix) LOG("free proxies off (PROXIES=1 to enable); WARP %s, direct fallback", CFG.warp ? "on" : "off");

    fs::create_directories(CFG.db_dir);
    // A prior interrupted upload/download is never a source of truth.
    // Remove only temporary transfer files; keep any local SQLite DBs.
    for (const auto& entry : fs::directory_iterator(CFG.db_dir)) {
        if (!entry.is_regular_file()) continue;
        const std::string name = entry.path().filename().string();
        const bool upload_tmp = name.size() >= 7 &&
            name.compare(name.size() - 7, 7, ".upload") == 0;
        const bool download_tmp = name.size() >= 9 &&
            name.compare(name.size() - 9, 9, ".download") == 0;
        if (upload_tmp || download_tmp) {
            std::error_code ec;
            fs::remove(entry.path(), ec);
        }
    }
    std::thread(server_loop).detach();
    std::thread(telemetry_loop).detach();
    for (int i = 0;; ++i) {
        int pulled = b2_pull();
        if (pulled >= 0) break;
        const long status = g_b2_last_status.load();
        // Permanent 4xx errors cannot recover by retrying every 10 seconds.
        // Keep scraping online in local-only mode; transient errors retry.
        if ((status >= 400 && status < 500 && status != 429) || i >= 4) {
            g_b2_sync_disabled = true;
            LOG("b2: pull unavailable (HTTP %ld), sync disabled this run; "
                "scraper continuing local-only", status);
            break;
        }
        std::this_thread::sleep_for(std::chrono::seconds(10));
    }
    if (CFG.warp) {
        PROXIES.ensure_warp();
        std::thread(warp_manager_loop).detach();
        // Give WARP first claim so workers do not start by blasting
        // the (throttled) direct route; direct covers if it is slow.
        for (int i = 0; i < 50 && !STATS.warp_up.load(); ++i)
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
        LOG("warp %s before workers start",
            STATS.warp_up.load() ? "up" : "not up yet (direct fallback)");
    }
    if (CFG.geonix) {
        // Async: health-checking hundreds of free proxies must not
        // block workers/producer from resuming backfill. Direct
        // covers the gap; the pool joins rotation when ready and
        // retries in 2 min while it is still empty.
        std::thread([] {
            for (;;) {
                bool ok = geonix_refresh();
                std::this_thread::sleep_for(
                    std::chrono::minutes(ok && PROXIES.size() > 1 ? 10 : 2));
            }
        }).detach();
    }
    if (b2_ready()) {
        std::thread([] {
            for (;;) {
                std::this_thread::sleep_for(
                    std::chrono::seconds(CFG.b2_sync_seconds));
                if (!g_b2_sync_disabled.load())
                    b2_sync_all(categories_snapshot());
            }
        }).detach();
    }
    if (CFG.geonix && CFG.scrape) {
        // Give source fetch/seed first claim on the 0.1 CPU: with
        // workers direct-hammering, source threads starved and the
        // pool never seeded (proxies=1 for 3+ min, pps=0).
        for (int i = 0; i < 90 && PROXIES.size() < 20; ++i)
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
        LOG("proxy pool size %zu before workers start", PROXIES.size());
    }
    if (!CFG.scrape) {
        LOG("SCRAPE=0, API only");
        for (;;) std::this_thread::sleep_for(std::chrono::hours(1));
    }
    // A moderate persistent pool overlaps remote TTFB without overwhelming
    // the single WARP tunnel or the 0.15-vCPU Render Free allocation.
    int workers = std::max(1, std::min(CFG.workers, 40));
    if (workers != CFG.workers)
        LOG("workers capped %d -> %d for Render Free resource limits",
            CFG.workers, workers);
    for (int i = 0; i < workers; ++i)
        std::thread(worker_loop).detach();
    producer_loop();
    return 0;
}
