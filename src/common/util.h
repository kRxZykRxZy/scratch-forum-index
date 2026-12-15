#pragma once

#include <cstddef>
#include <string>
#include <string_view>

std::string envs(const char* key, const std::string& fallback = "");
long envl(const char* key, long fallback);
bool envb(const char* key, bool fallback);

void logf_(const char* fmt, ...);
#define LOG(...) logf_(__VA_ARGS__)

const char* simd_find(const char* hay, size_t hlen,
                      const char* needle, size_t nlen);
size_t find_from(const std::string& s, const char* needle, size_t from = 0);
size_t find_from(std::string_view s, const char* needle, size_t from = 0);

std::string trim(const std::string& s);
std::string html_unescape(std::string s);
std::string url_encode(const std::string& s);
std::string normalize_b2_endpoint(std::string e);
std::string normalize_b2_bucket(std::string b);

std::string json_escape(const std::string& s);

// Current time in milliseconds since epoch.
long long now_ms();
