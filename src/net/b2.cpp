#include "net/b2.h"

#include "common/types.h"
#include "common/util.h"
#include "net/fetch.h"

#include <openssl/evp.h>
#include <openssl/hmac.h>

#include <cctype>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <string>
#include <thread>

static std::atomic<bool> g_stop{false};

static long long now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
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

static std::string s3_request(const std::string& method, const std::string& key,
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
    if (!b2_enabled()) return false;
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
    return false;
}

bool s3_put(const std::string& key, const std::string& body,
            const std::string& content_type) {
    if (!b2_enabled()) return false;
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
    LOG("b2 PUT %s status %ld", key.c_str(), last.status);
    return false;
}

void b2_start() {
    // No-op in file-store mode: S3 sync is handled by the file syncer
    // thread in scrape/scraper.cpp.
    LOG("b2: file-store mode, S3 sync handled by file syncer");
}

void b2_stop() {
    g_stop = true;
}

void b2_restore_all() {
    // No-op: file-store mode restores by downloading JSONL files
    // individually via s3_get.
    LOG("b2: restore not implemented in file-store mode");
}

void b2_sync_all() {
    // No-op: sync is handled by the file syncer thread.
    LOG("b2: sync not implemented in file-store mode");
}

std::string b2_manifest_json() {
    return "{}";
}
