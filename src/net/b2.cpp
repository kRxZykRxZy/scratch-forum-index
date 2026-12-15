#include "net/b2.h"

#include "common/types.h"
#include "common/util.h"
#include "net/fetch.h"
#include "store/db.h"

#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <sqlite3.h>

#include <cctype>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <fstream>
#include <iterator>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

static std::atomic<bool> g_stop{false};
static std::mutex g_manifest_mu;
static std::string g_manifest;

static long long now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               Clock::now().time_since_epoch()).count();
}

static std::string hex(const unsigned char* p, size_t n) {
    static const char* h = "0123456789abcdef";
    std::string o;
    o.reserve(n * 2);
    for (size_t i = 0; i < n; ++i) {
        o += h[p[i] >> 4];
        o += h[p[i] & 15];
    }
    return o;
}

static std::string sha256_hex(const std::string& data) {
    unsigned char out[EVP_MAX_MD_SIZE];
    unsigned int len = 0;
    EVP_MD_CTX* ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_sha256(), nullptr);
    EVP_DigestUpdate(ctx, data.data(), data.size());
    EVP_DigestFinal_ex(ctx, out, &len);
    EVP_MD_CTX_free(ctx);
    return hex(out, len);
}

static std::string hmac_sha256(const std::string& key, const std::string& data) {
    unsigned char out[EVP_MAX_MD_SIZE];
    unsigned int len = 0;
    HMAC(EVP_sha256(), key.data(), int(key.size()),
         reinterpret_cast<const unsigned char*>(data.data()), data.size(),
         out, &len);
    return std::string(reinterpret_cast<char*>(out), len);
}

static std::string aws_date() {
    std::time_t t = std::time(nullptr);
    std::tm tm{};
    gmtime_r(&t, &tm);
    char buf[32];
    std::strftime(buf, sizeof buf, "%Y%m%dT%H%M%SZ", &tm);
    return buf;
}

static std::string uri_encode_path(const std::string& s) {
    static const char* h = "0123456789ABCDEF";
    std::string o;
    for (unsigned char c : s) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~' ||
            c == '/')
            o += char(c);
        else {
            o += '%';
            o += h[c >> 4];
            o += h[c & 15];
        }
    }
    return o;
}

static std::string host_of(const std::string& endpoint) {
    std::string e = endpoint;
    size_t p = e.find("://");
    if (p != std::string::npos) e = e.substr(p + 3);
    size_t slash = e.find('/');
    if (slash != std::string::npos) e = e.substr(0, slash);
    return e;
}

static Response s3_request(const std::string& method, const std::string& key,
                           const std::string& body,
                           const std::string& content_type) {
    const std::string host = host_of(CFG.b2_endpoint);
    const std::string path =
        "/" + uri_encode_path(CFG.b2_bucket) + "/" + uri_encode_path(key);
    const std::string payload_hash =
        CFG.b2_unsigned_payload ? "UNSIGNED-PAYLOAD" : sha256_hex(body);
    const std::string date = aws_date();
    const std::string short_date = date.substr(0, 8);
    const std::string canonical_headers =
        "host:" + host + "\n" +
        "x-amz-content-sha256:" + payload_hash + "\n" +
        "x-amz-date:" + date + "\n";
    const std::string signed_headers = "host;x-amz-content-sha256;x-amz-date";
    const std::string canonical_request =
        method + "\n" + path + "\n\n" + canonical_headers + "\n" +
        signed_headers + "\n" + payload_hash;
    const std::string scope =
        short_date + "/" + CFG.b2_region + "/s3/aws4_request";
    const std::string sts =
        "AWS4-HMAC-SHA256\n" + date + "\n" + scope + "\n" +
        sha256_hex(canonical_request);
    const std::string k1 = hmac_sha256("AWS4" + CFG.b2_secret, short_date);
    const std::string k2 = hmac_sha256(k1, CFG.b2_region);
    const std::string k3 = hmac_sha256(k2, "s3");
    const std::string k4 = hmac_sha256(k3, "aws4_request");
    const std::string sig_raw = hmac_sha256(k4, sts);
    const std::string sig = hex(
        reinterpret_cast<const unsigned char*>(sig_raw.data()),
        sig_raw.size());
    const std::string auth =
        "AWS4-HMAC-SHA256 Credential=" + CFG.b2_key + "/" + scope +
        ", SignedHeaders=" + signed_headers + ", Signature=" + sig;

    std::vector<std::string> headers = {
        "x-amz-content-sha256: " + payload_hash,
        "x-amz-date: " + date,
        "Authorization: " + auth,
    };
    if (!content_type.empty())
        headers.push_back("Content-Type: " + content_type);

    const std::string url = "https://" + host + path;
    const std::string* payload = method == "PUT" ? &body : nullptr;
    return fetch_route_h(url, "", headers, method, payload, 30);
}

bool b2_enabled() {
    return !CFG.b2_key.empty() && !CFG.b2_secret.empty() &&
           !CFG.b2_bucket.empty();
}

static bool s3_get(const std::string& key, std::string& body) {
    Response last;
    for (int attempt = 0; attempt < CFG.b2_retries; ++attempt) {
        last = s3_request("GET", key, "", "");
        if (last.status == 200) {
            body = std::move(last.body);
            return true;
        }
        if (last.status == 401 || last.status == 403 || last.status == 404)
            break;
        if (attempt + 1 < CFG.b2_retries)
            std::this_thread::sleep_for(
                std::chrono::milliseconds(500 * (attempt + 1)));
    }
    LOG("b2 GET %s status %ld %.160s", key.c_str(), last.status,
        last.error.c_str());
    return false;
}

static bool s3_put(const std::string& key, const std::string& body,
                   const std::string& content_type) {
    Response last;
    for (int attempt = 0; attempt < CFG.b2_retries; ++attempt) {
        last = s3_request("PUT", key, body, content_type);
        if (last.status == 200 || last.status == 201 || last.status == 204)
            return true;
        if (last.status == 401 || last.status == 403) break;
        if (attempt + 1 < CFG.b2_retries)
            std::this_thread::sleep_for(
                std::chrono::milliseconds(500 * (attempt + 1)));
    }
    LOG("b2 PUT %s status %ld %.160s", key.c_str(), last.status,
        last.error.c_str());
    return false;
}

static std::string manifest_key(const std::string& manifest) {
    size_t p = find_from(manifest, "\"key\":\"");
    if (p == std::string::npos) return "db/all.sqlite";
    p += 7;
    size_t e = manifest.find('"', p);
    return e == std::string::npos ? "db/all.sqlite"
                                  : manifest.substr(p, e - p);
}

void b2_restore_all() {
    if (!b2_enabled()) return;
    const long long t0 = now_ms();
    DB.last_attempt_ms = t0;
    std::string manifest;
    if (!s3_get("manifest.json", manifest)) {
        DB.set_last_restore_error("manifest download failed");
        DB.last_restore_error_ms = now_ms();
        return;
    }
    const std::string key = manifest_key(manifest);
    std::string body;
    if (!s3_get(key, body)) {
        DB.set_last_restore_error("snapshot download failed: " + key);
        DB.last_restore_error_ms = now_ms();
        return;
    }
    if (body.rfind("SQLite format 3", 0) != 0) {
        DB.set_last_restore_error("snapshot is not SQLite: " + key);
        DB.last_restore_error_ms = now_ms();
        return;
    }
    const std::string tmp = DB.path + ".restore";
    {
        std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
        if (!out) {
            DB.set_last_restore_error("cannot write " + tmp);
            DB.last_restore_error_ms = now_ms();
            return;
        }
        out.write(body.data(), std::streamsize(body.size()));
    }
    DB.close();
    std::remove(DB.path.c_str());
    std::remove((DB.path + "-wal").c_str());
    std::remove((DB.path + "-shm").c_str());
    if (std::rename(tmp.c_str(), DB.path.c_str()) != 0) {
        DB.set_last_restore_error("cannot replace " + DB.path);
        DB.last_restore_error_ms = now_ms();
        DB.open(DB.path);
        return;
    }
    if (!DB.open(DB.path)) {
        DB.set_last_restore_error("cannot open restored " + DB.path);
        DB.last_restore_error_ms = now_ms();
        return;
    }
    DB.snapshot_ok = true;
    DB.last_restore_ok_ms = now_ms();
    DB.last_restore_ms_taken = DB.last_restore_ok_ms - t0;
    DB.last_restore_bytes = (long long)body.size();
    DB.last_restore_posts = DB.posts.load();
    DB.last_restore_topics = DB.topics.load();
    DB.save_meta();
    STATS.total = DB.posts.load();
    STATS.topics_done = DB.done.load();
    LOG("b2 restored %lld posts, %lld topics from %s", DB.posts.load(),
        DB.topics.load(), key.c_str());
}

static bool make_snapshot(std::string& body, std::string& error) {
    const std::string snap = DB.path + ".snap";
    std::remove(snap.c_str());
    sqlite3* dst = nullptr;
    if (sqlite3_open_v2(snap.c_str(), &dst,
                        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr) !=
        SQLITE_OK) {
        error = "cannot create snapshot";
        if (dst) sqlite3_close(dst);
        return false;
    }
    sqlite3* src = DB.read_handle();
    if (!src) {
        error = "no read-only SQLite connection";
        sqlite3_close(dst);
        return false;
    }
    sqlite3_backup* bk = sqlite3_backup_init(dst, "main", src, "main");
    if (!bk) {
        error = std::string("backup init: ") + sqlite3_errmsg(dst);
        sqlite3_close(dst);
        return false;
    }
    const auto deadline = Clock::now() + std::chrono::seconds(20);
    int rc = SQLITE_OK;
    for (;;) {
        rc = sqlite3_backup_step(bk, 1024);
        if (rc == SQLITE_DONE) break;
        if (rc != SQLITE_OK && rc != SQLITE_BUSY && rc != SQLITE_LOCKED) break;
        if (Clock::now() > deadline) { rc = SQLITE_BUSY; break; }
        if (rc == SQLITE_BUSY || rc == SQLITE_LOCKED)
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    const int finish_rc = sqlite3_backup_finish(bk);
    sqlite3_close(dst);
    if (rc == SQLITE_DONE && finish_rc != SQLITE_OK) rc = finish_rc;
    if (rc != SQLITE_DONE) {
        error = "backup step: " + std::to_string(rc);
        std::remove(snap.c_str());
        return false;
    }
    std::ifstream in(snap, std::ios::binary);
    if (!in) {
        error = "cannot read snapshot";
        std::remove(snap.c_str());
        return false;
    }
    body.assign(std::istreambuf_iterator<char>(in),
                std::istreambuf_iterator<char>());
    in.close();
    std::remove(snap.c_str());
    return true;
}

void b2_sync_all() {
    if (!b2_enabled()) return;
    const long long t0 = now_ms();
    DB.last_attempt_ms = t0;
    DB.save_meta();

    std::string body;
    std::string error;
    if (!make_snapshot(body, error)) {
        DB.set_last_snapshot_error(error);
        DB.set_last_sync_error(error);
        DB.last_snapshot_error_ms = now_ms();
        DB.last_sync_error_ms = now_ms();
        return;
    }
    DB.last_snapshot_ms_taken = now_ms() - t0;
    DB.last_snapshot_bytes = (long long)body.size();
    DB.last_snapshot_ms = now_ms();

    if (!s3_put("db/all.sqlite", body, "application/x-sqlite3")) {
        DB.set_last_upload_error("snapshot upload failed");
        DB.set_last_sync_error("snapshot upload failed");
        DB.last_upload_error_ms = now_ms();
        DB.last_sync_error_ms = now_ms();
        return;
    }
    DB.last_upload_ok_ms = now_ms();
    DB.last_upload_ms_taken = DB.last_upload_ok_ms - t0;
    DB.last_upload_bytes = (long long)body.size();
    DB.snapshot_ok = true;
    DB.last_snapshot_ok_ms = DB.last_upload_ok_ms.load();

    const long long now = now_ms();
    std::string manifest =
        "{\"version\":1,\"updated_ms\":" + std::to_string(now) +
        ",\"posts\":" + std::to_string(DB.posts.load()) +
        ",\"topics\":" + std::to_string(DB.topics.load()) +
        ",\"categories\":[{\"id\":0,\"key\":\"db/all.sqlite\",\"posts\":" +
        std::to_string(DB.posts.load()) + ",\"topics\":" +
        std::to_string(DB.topics.load()) + ",\"snapshot_ok\":true}]}";
    {
        std::lock_guard<std::mutex> lk(g_manifest_mu);
        g_manifest = manifest;
    }
    const bool manifest_ok =
        s3_put("manifest.json", manifest, "application/json");
    if (manifest_ok) {
        DB.last_manifest_ok_ms = now_ms();
        DB.last_manifest_ms_taken = DB.last_manifest_ok_ms - t0;
        DB.last_manifest_bytes = (long long)manifest.size();
    } else {
        DB.set_last_manifest_error("manifest upload failed");
        DB.last_manifest_error_ms = now_ms();
    }

    DB.post_dirty = false;
    DB.last_sync_ms_taken = now_ms() - t0;
    DB.last_sync_bytes = (long long)body.size();
    DB.last_sync_posts = DB.posts.load();
    DB.last_sync_topics = DB.topics.load();
    if (manifest_ok) {
        DB.dirty = false;
        DB.last_sync_ok_ms = now_ms();
        DB.last_ok_ms = DB.last_sync_ok_ms.load();
        LOG("b2 synced %lld posts, %lld topics, %lld bytes in %lld ms",
            DB.posts.load(), DB.topics.load(), DB.last_sync_bytes.load(),
            DB.last_sync_ms_taken.load());
    } else {
        DB.set_last_sync_error("manifest upload failed");
        DB.last_sync_error_ms = now_ms();
        LOG("b2 snapshot uploaded but manifest failed; will retry");
    }
    DB.save_meta();
    STATS.b2_sync_ms = DB.last_sync_ms_taken.load();
}

std::string b2_manifest_json() {
    std::lock_guard<std::mutex> lk(g_manifest_mu);
    return g_manifest;
}

void b2_start() {
    if (!b2_enabled()) {
        LOG("b2 disabled (no B2_KEY_ID / B2_APPLICATION_KEY)");
        return;
    }
    // Restore before the scrapers start: b2_restore_all replaces the
    // SQLite file, so it must not race with inserts.
    b2_restore_all();
    std::thread([] {
        while (!g_stop) {
            for (int i = 0; i < CFG.b2_sync_seconds && !g_stop; ++i)
                std::this_thread::sleep_for(std::chrono::seconds(1));
            if (g_stop) break;
            if (DB.post_dirty || DB.dirty || !DB.snapshot_ok) b2_sync_all();
        }
    }).detach();
}

void b2_stop() { g_stop = true; }
