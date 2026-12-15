#include "net/warp.h"

#include "common/types.h"
#include "common/util.h"
#include "net/fetch.h"
#include "net/proxy.h"

#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

static std::atomic<bool> g_stop{false};
static std::atomic<int> g_rotate_epoch{0};
static std::atomic<int> g_up_count{0};
static std::atomic<int> g_warp_attempt{0};

static std::string warp_dir(int index) {
    std::string base = envs("WARP_DIR", "/tmp/warp");
    return index == 0 ? base : base + "/" + std::to_string(index);
}

static std::string warp_bin(const char* env_key, const char* name) {
    std::string v = envs(env_key);
    if (!v.empty()) return v;
    std::string app = std::string("/app/") + name;
    if (::access(app.c_str(), X_OK) == 0) return app;
    return name;
}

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

static void warp_stop(pid_t& pid) {
    if (pid <= 0) return;
    kill(pid, SIGTERM);
    auto deadline = Clock::now() + std::chrono::seconds(5);
    int st = 0;
    while (Clock::now() < deadline) {
        if (waitpid(pid, &st, WNOHANG) == pid) { pid = -1; return; }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    kill(pid, SIGKILL);
    waitpid(pid, &st, WNOHANG);
    pid = -1;
}

static bool warp_trace(int port) {
    Response r = fetch_route("https://www.cloudflare.com/cdn-cgi/trace",
                             ProxyPool::warp_url(port), "", "", nullptr, 10);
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

static pid_t warp_start(int index, int port) {
    const std::string dir = warp_dir(index);
    std::error_code ec;
    fs::create_directories(dir, ec);
    for (const char* f : {"wgcf-account.toml", "wgcf-profile.conf",
                          "wireproxy.conf"})
        fs::remove(fs::path(dir) / f, ec);

    const std::string wgcf = warp_bin("WGCF_BIN", "wgcf");
    const std::string wireproxy = warp_bin("WIREPROXY_BIN", "wireproxy");
    int rc = run_cmd({wgcf, "register", "--accept-tos"}, dir, 60);
    if (rc != 0) {
        LOG("warp %d: wgcf register failed rc=%d", index, rc);
        STATS.set_warp_error("register rc=" + std::to_string(rc));
        return -1;
    }
    rc = run_cmd({wgcf, "generate", "--keepalive=25"}, dir, 30);
    if (rc != 0) {
        LOG("warp %d: wgcf generate failed rc=%d", index, rc);
        STATS.set_warp_error("generate rc=" + std::to_string(rc));
        return -1;
    }
    std::ifstream in(fs::path(dir) / "wgcf-profile.conf");
    std::string profile((std::istreambuf_iterator<char>(in)),
                        std::istreambuf_iterator<char>());
    if (profile.find("[Peer]") == std::string::npos) {
        LOG("warp %d: generated profile invalid", index);
        STATS.set_warp_error("profile invalid");
        return -1;
    }

    static const int kPorts[] = {2408, 500, 1701, 4500, 4443, 8443, 8095};
    int ep_port = kPorts[(g_warp_attempt++ + index) % 7];
    size_t ep = profile.find("Endpoint = ");
    if (ep != std::string::npos) {
        size_t eol = profile.find('\n', ep);
        size_t colon = profile.rfind(':', eol);
        if (colon != std::string::npos && colon > ep)
            profile.replace(colon + 1, eol - colon - 1,
                            std::to_string(ep_port));
    }
    LOG("warp %d: connecting via engage.cloudflareclient.com:%d", index,
        ep_port);
    profile += "\n[Socks5]\nBindAddress = 127.0.0.1:" +
               std::to_string(port) + "\n";
    {
        std::ofstream out(fs::path(dir) / "wireproxy.conf", std::ios::trunc);
        out << profile;
    }
    ::chmod((fs::path(dir) / "wireproxy.conf").c_str(), 0600);

    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        int devnull = open("/dev/null", O_WRONLY);
        if (devnull >= 0) { dup2(devnull, 1); dup2(devnull, 2); }
        std::string conf = (fs::path(dir) / "wireproxy.conf").string();
        execlp(wireproxy.c_str(), wireproxy.c_str(), "-s", "-c",
               conf.c_str(), (char*)nullptr);
        _exit(127);
    }

    for (int i = 0; i < 15; ++i) {
        std::this_thread::sleep_for(std::chrono::seconds(2));
        int st = 0;
        if (waitpid(pid, &st, WNOHANG) == pid) {
            LOG("warp %d: wireproxy exited early", index);
            STATS.set_warp_error("wireproxy exited");
            return -1;
        }
        if (warp_trace(port)) {
            g_up_count++;
            STATS.warp_up = true;
            STATS.warp_fail_streak = 0;
            PROXIES.set_warp_up(ProxyPool::warp_url(port), true);
            STATS.set_warp_error("");
            LOG("warp %d: up, egress %s (rotation %lld)", index,
                STATS.get_warp_ip().c_str(), STATS.warp_rotations.load());
            return pid;
        }
    }
    LOG("warp %d: tunnel did not verify (warp=on) in 30s", index);
    STATS.set_warp_error("trace not warp=on");
    warp_stop(pid);
    return -1;
}

static void tunnel_loop(int index) {
    const int port = int(CFG.warp_port) + index;
    const std::string url = ProxyPool::warp_url(port);
    PROXIES.ensure_warp(port);
    long backoff_s = 5;
    int last_epoch = 0;
    pid_t pid = -1;
    bool up = false;
    auto last_register = Clock::time_point{};
    auto cleanup = [&] {
        if (pid > 0) warp_stop(pid);
        if (up) {
            if (g_up_count > 0) g_up_count--;
            PROXIES.set_warp_up(url, false);
            STATS.warp_up = g_up_count > 0;
            up = false;
        }
    };
    for (;;) {
        if (g_stop) { cleanup(); break; }
        if (g_rotate_epoch.load() != last_epoch) {
            last_epoch = g_rotate_epoch.load();
            cleanup();
            STATS.warp_rotations++;
            LOG("warp %d: rotating, new registration/IP next", index);
        }
        // Space registrations out: hammering the wgcf API gets the
        // Render IP rate-limited, which looks like the timeouts WARP
        // is meant to avoid.
        if (last_register != Clock::time_point{}) {
            auto since = std::chrono::duration_cast<std::chrono::seconds>(
                             Clock::now() - last_register).count();
            if (since < CFG.warp_min_rotate_s)
                std::this_thread::sleep_for(std::chrono::seconds(
                    CFG.warp_min_rotate_s - since));
        }
        last_register = Clock::now();
        pid = warp_start(index, port);
        up = pid > 0;
        if (!up) {
            PROXIES.set_warp_up(url, false);
            std::this_thread::sleep_for(std::chrono::seconds(backoff_s));
            backoff_s = std::min<long>(120, backoff_s * 2);
            continue;
        }
        backoff_s = 5;
        int trace_fails = 0;
        auto next_trace = Clock::now() + std::chrono::seconds(60);
        while (!g_stop) {
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
            if (g_rotate_epoch.load() != last_epoch) break;
            int st = 0;
            if (waitpid(pid, &st, WNOHANG) == pid) {
                LOG("warp %d: wireproxy died, reconnecting", index);
                pid = -1;
                break;
            }
            if (Clock::now() >= next_trace) {
                next_trace = Clock::now() + std::chrono::seconds(60);
                if (warp_trace(port)) trace_fails = 0;
                else if (++trace_fails >= 2) {
                    LOG("warp %d: trace failed twice, rotating", index);
                    break;
                }
            }
        }
        cleanup();
    }
}

static void monitor_loop() {
    for (;;) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        if (g_stop) return;
        if (STATS.warp_fail_streak >= CFG.warp_rotate_fails) {
            STATS.warp_fail_streak = 0;
            g_rotate_epoch++;
            LOG("warp: recurring failures, rotating all tunnels");
        }
    }
}

void WarpManager::start() {
    if (!CFG.warp || started_.exchange(true)) return;
    std::thread(monitor_loop).detach();
    for (int i = 0; i < CFG.warp_tunnels; ++i)
        std::thread(tunnel_loop, i).detach();
}

void WarpManager::stop() {
    g_stop = true;
    STATS.warp_up = false;
}

bool WarpManager::up() { return STATS.warp_up; }

std::string WarpManager::ip() { return STATS.get_warp_ip(); }

std::string WarpManager::error() { return STATS.get_warp_error(); }

void WarpManager::check() {
    bool any = false;
    for (int i = 0; i < CFG.warp_tunnels; ++i)
        if (warp_trace(int(CFG.warp_port) + i)) any = true;
    STATS.warp_up = any;
}

void WarpManager::rotate() { g_rotate_epoch++; }

std::vector<std::string> WarpManager::urls() {
    return PROXIES.warp_urls();
}
