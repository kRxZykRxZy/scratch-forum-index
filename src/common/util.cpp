#include "common/util.h"

#include <cctype>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <mutex>
#include <string>

#if defined(__AVX2__)
#include <immintrin.h>
#endif

std::string envs(const char* key, const std::string& fallback) {
    const char* v = std::getenv(key);
    return v && *v ? std::string(v) : fallback;
}

long envl(const char* key, long fallback) {
    const char* v = std::getenv(key);
    return v && *v ? std::atol(v) : fallback;
}

bool envb(const char* key, bool fallback) {
    const char* v = std::getenv(key);
    if (!v || !*v) return fallback;
    std::string s(v);
    for (char& c : s) c = char(std::tolower((unsigned char)c));
    return s == "1" || s == "true" || s == "yes" || s == "on";
}

static std::mutex g_log_mu;

void logf_(const char* fmt, ...) {
    char buf[1024];
    va_list ap;
    va_start(ap, fmt);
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

const char* simd_find(const char* hay, size_t hlen,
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

size_t find_from(const std::string& s, const char* needle, size_t from) {
    if (from >= s.size()) return std::string::npos;
    const char* p = simd_find(s.data() + from, s.size() - from,
                              needle, std::strlen(needle));
    return p ? size_t(p - s.data()) : std::string::npos;
}

size_t find_from(std::string_view s, const char* needle, size_t from) {
    if (from >= s.size()) return std::string::npos;
    const char* p = simd_find(s.data() + from, s.size() - from,
                              needle, std::strlen(needle));
    return p ? size_t(p - s.data()) : std::string::npos;
}

std::string trim(const std::string& s) {
    size_t a = s.find_first_not_of(" \t\r\n");
    size_t b = s.find_last_not_of(" \t\r\n");
    return a == std::string::npos ? "" : s.substr(a, b - a + 1);
}

std::string html_unescape(std::string s) {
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

std::string url_encode(const std::string& s) {
    static const char* hex = "0123456789ABCDEF";
    std::string o;
    o.reserve(s.size() * 2);
    for (unsigned char c : s) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~')
            o += char(c);
        else { o += '%'; o += hex[c >> 4]; o += hex[c & 15]; }
    }
    return o;
}

std::string normalize_b2_endpoint(std::string e) {
    e = trim(e);
    while (e.size() >= 2 &&
           ((e.front() == '"' && e.back() == '"') ||
            (e.front() == '\'' && e.back() == '\'')))
        e = trim(e.substr(1, e.size() - 2));
    size_t scheme = e.find("://");
    if (scheme != std::string::npos) e = e.substr(scheme + 3);
    size_t slash = e.find('/');
    if (slash != std::string::npos) e = e.substr(0, slash);
    e = trim(e);
    while (!e.empty() && (e.back() == '/' || e.back() == '.')) e.pop_back();
    if (e.empty()) e = "s3.us-east-005.backblazeb2.com";
    return "https://" + e;
}

std::string normalize_b2_bucket(std::string b) {
    b = trim(b);
    while (!b.empty() && b.front() == '/') b.erase(b.begin());
    while (!b.empty() && b.back() == '/') b.pop_back();
    return b.empty() ? "scratch-indexer" : b;
}

long long now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

std::string json_escape(const std::string& s) {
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
