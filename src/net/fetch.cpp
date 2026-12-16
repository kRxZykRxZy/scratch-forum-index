#include "net/fetch.h"

#include "common/util.h"
#include "net/limiter.h"
#include "net/proxy.h"

#include <curl/curl.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <future>
#include <limits>
#include <string>
#include <thread>

struct WriteContext {
    std::string* body;
    size_t max_bytes;
};

static size_t write_cb(char* ptr, size_t size, size_t nmemb, void* ud) {
    auto* ctx = static_cast<WriteContext*>(ud);
    if (!ctx || !ctx->body ||
        (size != 0 && nmemb > std::numeric_limits<size_t>::max() / size))
        return 0;
    const size_t bytes = size * nmemb;
    if (ctx->body->size() > ctx->max_bytes ||
        bytes > ctx->max_bytes - ctx->body->size())
        return 0;
    ctx->body->append(ptr, bytes);
    return bytes;
}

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
        curl_easy_setopt(tl_curl.handle, CURLOPT_PROTOCOLS_STR, "https");
        curl_easy_setopt(tl_curl.handle, CURLOPT_REDIR_PROTOCOLS_STR, "https");
        curl_easy_setopt(tl_curl.handle, CURLOPT_MAXREDIRS, 5L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_ACCEPT_ENCODING,
                         "gzip, deflate, br");
        curl_easy_setopt(tl_curl.handle, CURLOPT_DNS_CACHE_TIMEOUT, 3600L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_MAXCONNECTS, 16L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_TCP_NODELAY, 1L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_TCP_KEEPALIVE, 1L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_TCP_FASTOPEN, 1L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_CONNECTTIMEOUT, 8L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_TIMEOUT, 25L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_NOSIGNAL, 1L);
        curl_easy_setopt(tl_curl.handle, CURLOPT_IPRESOLVE, CURL_IPRESOLVE_V4);
        curl_easy_setopt(tl_curl.handle, CURLOPT_HTTP_VERSION,
                         CURL_HTTP_VERSION_2TLS);
        curl_easy_setopt(tl_curl.handle, CURLOPT_USERAGENT,
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36");
    }
    return tl_curl.handle;
}

void fetch_close_thread_handle() {
    if (tl_curl.handle) {
        curl_easy_cleanup(tl_curl.handle);
        tl_curl.handle = nullptr;
    }
}

Response fetch_route(const std::string& url, const std::string& proxy_url,
                     const std::string& extra_header,
                     const std::string& method,
                     const std::string* payload, long timeout_s) {
    std::vector<std::string> headers;
    if (!extra_header.empty()) headers.push_back(extra_header);
    return fetch_route_h(url, proxy_url, headers, method, payload, timeout_s);
}

Response fetch_route_h(const std::string& url, const std::string& proxy_url,
                       const std::vector<std::string>& extra_headers,
                       const std::string& method,
                       const std::string* payload, long timeout_s) {
    CURL* c = get_curl();
    if (!c) {
        Response r;
        r.error = "curl_easy_init failed";
        r.curl_code = long(CURLE_FAILED_INIT);
        return r;
    }
    std::string target = url;
    curl_slist* headers = nullptr;
    headers = curl_slist_append(
        headers, "Accept: text/html,application/xhtml+xml");
    headers = curl_slist_append(headers, "Accept-Language: en-GB,en;q=0.9");
    if (proxy_url == "corslol") {
        target = "https://api.cors.lol/?url=" + url_encode(url);
        if (!CFG.cors_lol_key.empty())
            headers = curl_slist_append(
                headers, ("X-API-Key: " + CFG.cors_lol_key).c_str());
    }
    for (const auto& h : extra_headers)
        headers = curl_slist_append(headers, h.c_str());

    Response r;
    r.body.reserve(65536);
    bool via_proxy = !proxy_url.empty() && proxy_url != "corslol";
    bool via_warp = PROXIES.is_warp(proxy_url);
    curl_easy_setopt(c, CURLOPT_CONNECTTIMEOUT,
                     timeout_s ? (via_proxy ? 5L : 3L)
                               : (via_warp ? 5L : via_proxy ? 2L : 5L));
    curl_easy_setopt(c, CURLOPT_TIMEOUT,
                     timeout_s ? timeout_s
                               : (via_warp ? 10L : !via_proxy ? 15L : 7L));
    curl_easy_setopt(c, CURLOPT_LOW_SPEED_LIMIT, timeout_s ? 0L : 1024L);
    curl_easy_setopt(c, CURLOPT_LOW_SPEED_TIME, timeout_s ? 0L : 6L);
    // Keep libcurl's default TLS verification enabled for HTTPS proxies.
    curl_easy_setopt(c, CURLOPT_URL, target.c_str());
    curl_easy_setopt(c, CURLOPT_HTTPHEADER, headers);
    WriteContext write_context{&r.body, 8U * 1024U * 1024U};
    curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, write_cb);
    curl_easy_setopt(c, CURLOPT_WRITEDATA, &write_context);
    curl_easy_setopt(c, CURLOPT_PROXY,
                     (proxy_url.empty() || proxy_url == "corslol")
                         ? "" : proxy_url.c_str());
    if (method == "PUT" || method == "POST") {
        if (method == "PUT") curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, "PUT");
        else curl_easy_setopt(c, CURLOPT_POST, 1L);
        curl_easy_setopt(c, CURLOPT_POSTFIELDS, payload ? payload->data() : "");
        curl_easy_setopt(c, CURLOPT_POSTFIELDSIZE_LARGE,
                         (curl_off_t)(payload ? payload->size() : 0));
    } else if (method == "DELETE") {
        curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, "DELETE");
        curl_easy_setopt(c, CURLOPT_POSTFIELDS, nullptr);
    } else {
        curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, nullptr);
        curl_easy_setopt(c, CURLOPT_HTTPGET, 1L);
        curl_easy_setopt(c, CURLOPT_POST, 0L);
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

bool blocked_status(long s) {
    return s == 401 || s == 403 || s == 407 || s == 429 ||
           (s >= 520 && s <= 524);
}

static std::atomic<long long> g_last_fetch_error_log_ms{0};

static void note_result(const Proxy& route, const Response& r) {
    const bool reachable = r.status == 200 || r.status == 404;
    LIMITER.feedback(reachable, r.status == 0 || blocked_status(r.status));
    PROXIES.report(route.url, reachable, r.status, r.elapsed_ms);
    if (reachable) {
        STATS.fetch_ok++;
        return;
    }
    STATS.fetch_fail++;
    STATS.errors++;
    if (blocked_status(r.status)) STATS.err_blocked++;
    else if (r.status == 0) STATS.err_timeout++;
    else STATS.err_other++;
    const long long now_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::now().time_since_epoch()).count();
    long long previous = g_last_fetch_error_log_ms.load();
    if ((previous == 0 || now_ms - previous >= 15000) &&
        g_last_fetch_error_log_ms.compare_exchange_strong(previous, now_ms)) {
        LOG("fetch route=%s failed status=%ld curl(%ld): %.160s",
            route.kind.c_str(), r.status, r.curl_code, r.error.c_str());
    }
}

static bool should_stop_retrying(long status) {
    // HTTP access/rate-limit responses are explicit signals from the
    // origin. Do not immediately retry the same URL through more routes.
    return status == 401 || status == 403 || status == 407 || status == 429;
}

Response fetch(const std::string& url, int retries) {
    Response last;
    const int attempts = std::max(1, std::min(retries, 3));
    for (int attempt = 0; attempt < attempts; ++attempt) {
        const Proxy route = PROXIES.pick();
        LIMITER.wait();
        STATS.requests++;
        STATS.bump(false);
        Response r = fetch_route(url, route.url);
        note_result(route, r);
        if (r.status == 200 || r.status == 404) return r;
        last = std::move(r);
        if (should_stop_retrying(last.status)) return last;
        if (attempt + 1 < attempts)
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    return last;
}

Response fetch_hedged(const std::string& url, int retries) {
    if (CFG.hedge_ms <= 0) return fetch(url, retries);
    const Proxy first = PROXIES.pick();
    LIMITER.wait();
    STATS.requests++;
    STATS.bump(false);
    auto task = std::async(std::launch::async, [url, first] {
        return fetch_route(url, first.url);
    });
    if (task.wait_for(std::chrono::milliseconds(CFG.hedge_ms)) ==
        std::future_status::ready) {
        Response r = task.get();
        note_result(first, r);
        if (r.status == 200 || r.status == 404 || should_stop_retrying(r.status))
            return r;
        return fetch(url, retries);
    }
    const Proxy second = PROXIES.pick_excluding(first.url);
    if (second.url.empty() || second.url == first.url) {
        Response r = task.get();
        note_result(first, r);
        if (r.status == 200 || r.status == 404 || should_stop_retrying(r.status))
            return r;
        return fetch(url, retries);
    }
    LIMITER.wait();
    STATS.requests++;
    STATS.bump(false);
    Response r2 = fetch_route(url, second.url);
    note_result(second, r2);
    if (r2.status == 200 || r2.status == 404) {
        STATS.hedge_wins++;
        task.wait();
        Response r1 = task.get();
        note_result(first, r1);
        return r2;
    }
    Response r1 = task.get();
    note_result(first, r1);
    if (r1.status == 200 || r1.status == 404) return r1;
    if (should_stop_retrying(r1.status)) return r1;
    return r2;
}
