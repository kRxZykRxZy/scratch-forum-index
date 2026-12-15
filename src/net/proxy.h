#pragma once

#include "common/types.h"

#include <atomic>
#include <mutex>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

class ProxyPool {
public:
    ProxyPool();

    void add(const std::string& url, const std::string& kind,
             double ewma_ms = 1500);
    void replace_kind(
        const std::string& kind,
        const std::vector<std::pair<double, std::string>>& ranked);

    Proxy pick();
    Proxy pick_excluding(const std::string& exclude);
    void report(const std::string& url, bool good, long status = 0,
                double elapsed_ms = 0);

    long long good_count();
    long long fast_count();
    size_t size();
    bool has_available(const std::unordered_set<std::string>& exclude);

    static std::string warp_url(int port);
    bool is_warp(const std::string& url) const;
    void ensure_warp(int port);
    void set_warp_up(const std::string& url, bool up);
    std::vector<std::string> warp_urls();

private:
    mutable std::mutex mu_;
    std::vector<Proxy> pool_;
    std::atomic<size_t> rr_{0};
};

extern ProxyPool PROXIES;
