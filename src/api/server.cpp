#include "api/server.h"

#include "common/types.h"
#include "common/util.h"
#include "net/b2.h"
#include "net/limiter.h"
#include "net/proxy.h"
#include "scrape/queue.h"
#include "store/db.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>

static std::atomic<int> g_listen_fd{-1};

static long long now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               Clock::now().time_since_epoch()).count();
}

static long long ago_s(long long ms) {
    if (ms <= 0) return -1;
    return (now_ms() - ms) / 1000;
}

static std::string json_escape(const std::string& s) {
    std::string o;
    o.reserve(s.size() + 8);
    for (unsigned char c : s) {
        switch (c) {
            case '"': o += "\\\""; break;
            case '\\': o += "\\\\"; break;
            case '\n': o += "\\n"; break;
            case '\r': o += "\\r"; break;
            case '\t': o += "\\t"; break;
            default:
                if (c < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof buf, "\\u%04x", c);
                    o += buf;
                } else {
                    o += char(c);
                }
        }
    }
    return o;
}

static std::string health_json() {
    const long long uptime = std::chrono::duration_cast<std::chrono::seconds>(
        Clock::now() - STATS.started).count();
    std::string j = "{";
    auto add = [&](const char* k, const std::string& v, bool comma = true) {
        j += "\""; j += k; j += "\":"; j += v;
        if (comma) j += ",";
    };
    auto addn = [&](const char* k, long long v, bool comma = true) {
        add(k, std::to_string(v), comma);
    };
    auto addb = [&](const char* k, bool v, bool comma = true) {
        add(k, v ? "true" : "false", comma);
    };
    auto addd = [&](const char* k, double v, bool comma = true) {
        char buf[64];
        std::snprintf(buf, sizeof buf, "%.2f", v);
        add(k, buf, comma);
    };
    auto adds = [&](const char* k, const std::string& v, bool comma = true) {
        add(k, "\"" + json_escape(v) + "\"", comma);
    };

    addb("ok", true);
    addn("posts", DB.posts);
    addn("topics", DB.topics);
    addn("topics_done", DB.done);
    addn("pending_topics", DB.pending);
    addn("known", DB.known);
    addn("max_post", DB.max_post);
    addn("max_topic", DB.max_topic);
    addn("last_post_at", DB.last_post_at);
    addn("last_topic_at", DB.last_topic_at);
    addd("posts_per_second", STATS.rate(true));
    addd("requests_per_second", STATS.rate(false));
    addn("requests", STATS.requests);
    addn("errors", STATS.errors);
    addn("err_blocked", STATS.err_blocked);
    addn("err_timeout", STATS.err_timeout);
    addn("err_other", STATS.err_other);
    addn("queue", QUEUE.size());
    addn("queue_gate", QUEUE.gate());
    addn("inflight", STATS.inflight);
    addn("workers", STATS.workers);
    addn("workers_cfg", CFG.workers);
    addn("rps_cap", (long long)LIMITER.rate());
    addn("rps_cfg", CFG.rps);
    adds("phase", STATS.get_phase());
    addn("uptime", uptime);
    addb("warp_up", STATS.warp_up);
    adds("warp_ip", STATS.get_warp_ip());
    adds("warp_error", STATS.get_warp_error());
    addn("warp_rotations", STATS.warp_rotations);
    addn("warp_fail_streak", STATS.warp_fail_streak);
    addn("warp_ok", STATS.warp_ok);
    addn("warp_fail", STATS.warp_fail);
    addn("warp_tunnels", CFG.warp_tunnels);
    addn("fetch_ok", STATS.fetch_ok);
    addn("fetch_fail", STATS.fetch_fail);
    addn("parse_zero", STATS.parse_zero);
    addn("parse_partial", STATS.parse_partial);
    addn("hedge_wins", STATS.hedge_wins);
    addn("proxy_count", (long long)PROXIES.size());
    addn("proxy_good", PROXIES.good_count());
    addn("proxy_fast", PROXIES.fast_count());
    addn("category", STATS.category);
    addn("page", STATS.page);
    addb("store_bodies", CFG.store_bodies);
    addb("store_html", CFG.store_html);
    addb("store_bbcode", CFG.store_bbcode);
    addb("store_title", CFG.store_title);
    addb("sqlite_sync_off", CFG.sqlite_sync_off);
    addb("direct_sample", CFG.direct_sample);
    addn("hedge_ms", CFG.hedge_ms);
    addn("reindex_pages", CFG.reindex_pages);
    addn("reindex_seconds", CFG.reindex_seconds);
    addn("reindex_topics_per_category", CFG.reindex_topics_per_category);
    addb("b2_enabled", b2_enabled());
    adds("b2_bucket", CFG.b2_bucket);
    adds("b2_endpoint", CFG.b2_endpoint);
    adds("b2_region", CFG.b2_region);
    addn("b2_sync_seconds", CFG.b2_sync_seconds);
    addn("b2_meta_sync_seconds", CFG.b2_meta_sync_seconds);
    addn("b2_max_categories", CFG.b2_max_categories);
    addb("b2_unsigned_payload", CFG.b2_unsigned_payload);
    addb("b2_snapshot_ok", DB.snapshot_ok);
    addn("b2_last_ok_ago_s", ago_s(DB.last_sync_ok_ms));
    addn("b2_last_error_ago_s", ago_s(DB.last_sync_error_ms));
    adds("b2_last_error", DB.get_last_sync_error());
    addn("b2_sync_ms", DB.last_sync_ms_taken);
    addn("b2_sync_bytes", DB.last_sync_bytes);
    addn("b2_sync_posts", DB.last_sync_posts);
    addn("b2_sync_topics", DB.last_sync_topics);
    addn("b2_restore_ok_ago_s", ago_s(DB.last_restore_ok_ms));
    addn("b2_restore_error_ago_s", ago_s(DB.last_restore_error_ms));
    adds("b2_restore_error", DB.get_last_restore_error());
    addn("b2_restore_ms", DB.last_restore_ms_taken);
    addn("b2_restore_bytes", DB.last_restore_bytes);
    addn("b2_restore_posts", DB.last_restore_posts);
    addn("b2_restore_topics", DB.last_restore_topics);
    addn("b2_snapshot_ok_ago_s", ago_s(DB.last_snapshot_ok_ms));
    addn("b2_snapshot_error_ago_s", ago_s(DB.last_snapshot_error_ms));
    adds("b2_snapshot_error", DB.get_last_snapshot_error());
    addn("b2_snapshot_ms", DB.last_snapshot_ms_taken);
    addn("b2_snapshot_bytes", DB.last_snapshot_bytes);
    addn("b2_upload_ok_ago_s", ago_s(DB.last_upload_ok_ms));
    addn("b2_upload_error_ago_s", ago_s(DB.last_upload_error_ms));
    adds("b2_upload_error", DB.get_last_upload_error());
    addn("b2_upload_ms", DB.last_upload_ms_taken);
    addn("b2_upload_bytes", DB.last_upload_bytes);
    addn("b2_manifest_ok_ago_s", ago_s(DB.last_manifest_ok_ms));
    addn("b2_manifest_error_ago_s", ago_s(DB.last_manifest_error_ms));
    adds("b2_manifest_error", DB.get_last_manifest_error());
    addn("b2_manifest_ms", DB.last_manifest_ms_taken);
    addn("b2_manifest_bytes", DB.last_manifest_bytes);
    addn("b2_backup_ok_ago_s", ago_s(DB.last_backup_ok_ms));
    addn("b2_backup_error_ago_s", ago_s(DB.last_backup_error_ms));
    adds("b2_backup_error", DB.get_last_backup_error());
    addn("b2_backup_ms", DB.last_backup_ms_taken);
    addn("b2_backup_bytes", DB.last_backup_bytes);
    addn("b2_last_attempt_ago_s", ago_s(DB.last_attempt_ms));
    addn("b2_last_ok_ago_s", ago_s(DB.last_ok_ms));
    addn("b2_last_error_ago_s", ago_s(DB.last_error_ms));
    adds("b2_last_error", DB.get_last_error(), false);
    j += "}";
    return j;
}

static std::string http_response(int code, const std::string& body,
                                 const std::string& type) {
    const char* reason = code == 200 ? "OK" : code == 404 ? "Not Found"
                        : code == 400 ? "Bad Request" : "Error";
    std::string r = "HTTP/1.1 " + std::to_string(code) + " " + reason + "\r\n";
    r += "Content-Type: " + type + "\r\n";
    r += "Content-Length: " + std::to_string(body.size()) + "\r\n";
    r += "Connection: close\r\n";
    r += "Access-Control-Allow-Origin: *\r\n";
    r += "Cache-Control: no-store\r\n\r\n";
    r += body;
    return r;
}

static void handle_client(int fd) {
    char buf[8192];
    ssize_t n = recv(fd, buf, sizeof buf - 1, 0);
    if (n <= 0) { close(fd); return; }
    buf[n] = 0;
    std::string req(buf, size_t(n));
    size_t sp1 = req.find(' ');
    size_t sp2 = sp1 == std::string::npos ? std::string::npos
                                          : req.find(' ', sp1 + 1);
    std::string path = (sp1 != std::string::npos && sp2 != std::string::npos)
        ? req.substr(sp1 + 1, sp2 - sp1 - 1) : "/";
    size_t q = path.find('?');
    if (q != std::string::npos) path = path.substr(0, q);

    std::string body;
    int code = 200;
    if (path == "/health" || path == "/api/stats") {
        body = health_json();
    } else if (path == "/api/posts-count") {
        body = "{\"count\":" + std::to_string(DB.posts.load()) + "}";
    } else if (path == "/api/posts-per-second") {
        body = "{\"posts_per_second\":" +
               std::to_string(STATS.rate(true)) +
               ",\"requests_per_second\":" +
               std::to_string(STATS.rate(false)) + "}";
    } else if (path == "/") {
        body = "{\"ok\":true,\"service\":\"scratch-forum-index\"}";
    } else {
        code = 404;
        body = "{\"error\":\"not found\"}";
    }
    std::string resp = http_response(code, body, "application/json");
    send(fd, resp.data(), resp.size(), MSG_NOSIGNAL);
    close(fd);
}

void start_api() {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        LOG("api socket failed");
        return;
    }
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(uint16_t(CFG.port));
    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0) {
        LOG("api bind failed on port %d", CFG.port);
        close(fd);
        return;
    }
    if (listen(fd, 128) != 0) {
        LOG("api listen failed");
        close(fd);
        return;
    }
    g_listen_fd = fd;
    LOG("api listening on 0.0.0.0:%d", CFG.port);
    std::thread([fd] {
        for (;;) {
            int c = accept(fd, nullptr, nullptr);
            if (c < 0) continue;
            std::thread(handle_client, c).detach();
        }
    }).detach();
}

void stop_api() {
    int fd = g_listen_fd.exchange(-1);
    if (fd >= 0) close(fd);
}
