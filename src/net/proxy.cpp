#include "net/proxy.h"

#include <algorithm>
#include <chrono>
#include <thread>

double Proxy::score() const {
    double fail_ratio = double(fail) / double(ok + fail + 1);
    double sc = ewma_ms * (1.0 + 2.0 * fail_ratio);
    if (ok == 0) sc *= 3.0;
    else sc /= 1.0 + std::min<long>(ok, 10) * 0.5;
    return sc;
}

ProxyPool::ProxyPool() {
    pool_.push_back(Proxy{"", "direct"});
}

void ProxyPool::add(const std::string& url, const std::string& kind,
                    double ewma_ms) {
    std::lock_guard<std::mutex> lk(mu_);
    for (auto& p : pool_) if (p.url == url) return;
    Proxy np;
    np.url = url;
    np.kind = kind;
    np.ewma_ms = ewma_ms;
    pool_.push_back(np);
}

void ProxyPool::replace_kind(
        const std::string& kind,
        const std::vector<std::pair<double, std::string>>& ranked) {
    std::lock_guard<std::mutex> lk(mu_);
    std::unordered_map<std::string, Proxy> old;
    for (auto& p : pool_) if (p.kind == kind) old[p.url] = p;
    pool_.erase(std::remove_if(pool_.begin(), pool_.end(),
                   [&](const Proxy& p) { return p.kind == kind; }),
                pool_.end());
    std::unordered_set<std::string> ranked_urls;
    for (auto& g : ranked) {
        ranked_urls.insert(g.second);
        auto it = old.find(g.second);
        if (it != old.end() && it->second.ok > 0) {
            pool_.push_back(it->second);
        } else {
            Proxy np;
            np.url = g.second;
            np.kind = kind;
            np.ewma_ms = std::max(50.0, g.first * 1000.0);
            np.samples = 1;
            pool_.push_back(np);
        }
    }
    for (auto& kv : old) {
        if (kv.second.ok > 0 && !ranked_urls.count(kv.first) &&
            pool_.size() < 250)
            pool_.push_back(kv.second);
    }
}

Proxy ProxyPool::pick() {
    for (;;) {
        std::unique_lock<std::mutex> lk(mu_);
        const auto now = Clock::now();
        std::vector<Proxy*> avail;
        std::vector<Proxy*> warps;
        Proxy* direct = nullptr;
        for (auto& p : pool_) {
            if (now < p.cooldown_until) continue;
            if (p.url.empty()) direct = &p;
            else {
                avail.push_back(&p);
                if (p.kind == "warp") warps.push_back(&p);
            }
        }
        const size_t turn = rr_.fetch_add(1);
        if (CFG.direct_sample && direct && turn % 20 == 0) return *direct;
        if (!warps.empty()) return *warps[turn % warps.size()];
        if (!avail.empty()) {
            std::sort(avail.begin(), avail.end(),
                      [](const Proxy* a, const Proxy* b) {
                          return a->score() < b->score();
                      });
            const size_t top = std::min<size_t>(avail.size(), 12);
            return *avail[turn % top];
        }
        if (direct) return *direct;
        if (pool_.empty()) return Proxy{};
        auto next = std::min_element(pool_.begin(), pool_.end(),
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

Proxy ProxyPool::pick_excluding(const std::string& exclude) {
    for (;;) {
        std::unique_lock<std::mutex> lk(mu_);
        const auto now = Clock::now();
        std::vector<Proxy*> avail;
        for (auto& p : pool_) {
            if (now < p.cooldown_until || p.url == exclude) continue;
            avail.push_back(&p);
        }
        if (!avail.empty()) {
            std::sort(avail.begin(), avail.end(),
                      [](const Proxy* a, const Proxy* b) {
                          return a->score() < b->score();
                      });
            const size_t top = std::min<size_t>(avail.size(), 12);
            return *avail[rr_.fetch_add(1) % top];
        }
        auto next = std::min_element(pool_.begin(), pool_.end(),
            [&](const Proxy& a, const Proxy& b) {
                if (a.url == exclude) return false;
                if (b.url == exclude) return true;
                return a.cooldown_until < b.cooldown_until;
            });
        if (next == pool_.end() || next->url == exclude) return Proxy{};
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

void ProxyPool::report(const std::string& url, bool good, long status,
                       double elapsed_ms) {
    std::lock_guard<std::mutex> lk(mu_);
    for (size_t i = 0; i < pool_.size(); ++i) {
        Proxy& p = pool_[i];
        if (p.url != url) continue;

        // A 403/429 is an origin response, not a broken WARP tunnel.
        // Only connection/transport failures should trigger WARP rotation.
        if (p.kind == "warp") {
            if (good) {
                STATS.warp_ok++;
                STATS.warp_fail_streak = 0;
            } else if (status == 0 || (status >= 520 && status <= 524)) {
                STATS.warp_fail++;
                ++STATS.warp_fail_streak;
            }
        }

        if (elapsed_ms > 0) {
            p.ewma_ms = p.samples == 0
                ? elapsed_ms
                : 0.7 * p.ewma_ms + 0.3 * elapsed_ms;
            p.samples++;
        }
        if (good) {
            p.ok++;
            p.cooldown_until = {};
            if (p.samples >= 4 && p.ewma_ms > 5000 &&
                p.kind != "direct" && p.kind != "manual")
                p.cooldown_until = Clock::now() + std::chrono::minutes(10);
        } else {
            p.fail++;
            const bool blocked = status == 401 || status == 403 ||
                                 status == 407 || status == 429;
            int secs = 0;
            if (status == 429) secs = 300;
            else if (status == 401 || status == 403 || status == 407)
                secs = 600;
            else if (p.kind == "direct") secs = 10;
            else if (p.kind == "warp") secs = 5;
            else secs = 45;
            if (blocked) {
                // Respect explicit origin blocking/rate limits instead of
                // rapidly trying the same target again through another route.
                secs += 60;
            }
            secs += int(p.url.size() % 7);
            p.cooldown_until = Clock::now() + std::chrono::seconds(secs);
            if (p.kind != "direct" && p.kind != "manual" &&
                p.kind != "corslol" && p.kind != "warp" &&
                p.ok == 0 && p.fail >= 2) {
                pool_.erase(pool_.begin() + long(i));
            }
        }
        return;
    }
}

long long ProxyPool::good_count() {
    std::lock_guard<std::mutex> lk(mu_);
    long long n = 0;
    for (auto& p : pool_) if (p.ok > 0) n++;
    return n;
}

long long ProxyPool::fast_count() {
    std::lock_guard<std::mutex> lk(mu_);
    auto now = Clock::now();
    long long n = 0;
    for (auto& p : pool_)
        if (!p.url.empty() && p.ewma_ms < 2000 && now >= p.cooldown_until)
            n++;
    return n;
}

size_t ProxyPool::size() {
    std::lock_guard<std::mutex> lk(mu_);
    return pool_.size();
}

bool ProxyPool::has_available(
        const std::unordered_set<std::string>& exclude) {
    std::lock_guard<std::mutex> lk(mu_);
    auto now = Clock::now();
    for (auto& p : pool_)
        if (now >= p.cooldown_until && !exclude.count(p.url)) return true;
    return false;
}

std::string ProxyPool::warp_url(int port) {
    return "socks5h://127.0.0.1:" + std::to_string(port);
}

bool ProxyPool::is_warp(const std::string& url) const {
    return url.rfind("socks5h://127.0.0.1:", 0) == 0;
}

void ProxyPool::ensure_warp(int port) {
    std::lock_guard<std::mutex> lk(mu_);
    const std::string url = warp_url(port);
    for (auto& p : pool_) if (p.url == url) return;
    Proxy np;
    np.url = url;
    np.kind = "warp";
    np.cooldown_until = Clock::now() + std::chrono::hours(1);
    pool_.push_back(np);
}

void ProxyPool::set_warp_up(const std::string& url, bool up) {
    std::lock_guard<std::mutex> lk(mu_);
    for (auto& p : pool_) if (p.url == url && p.kind == "warp") {
        p.cooldown_until = up ? Clock::time_point{}
                              : Clock::now() + std::chrono::hours(1);
        if (up) {
            p.ok = std::max<long>(p.ok, 1);
            p.fail = 0;
        }
    }
}

std::vector<std::string> ProxyPool::warp_urls() {
    std::lock_guard<std::mutex> lk(mu_);
    std::vector<std::string> out;
    for (auto& p : pool_) if (p.kind == "warp") out.push_back(p.url);
    return out;
}
