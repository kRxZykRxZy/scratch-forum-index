#include "api/server.h"
#include "common/types.h"
#include "common/util.h"
#include "net/b2.h"
#include "net/limiter.h"
#include "net/proxy.h"
#include "net/warp.h"
#include "scrape/producer.h"
#include "scrape/queue.h"
#include "scrape/scraper.h"
#include "store/db.h"

#include <curl/curl.h>
#include <sqlite3.h>

#include <chrono>
#include <csignal>
#include <cstdio>
#include <filesystem>
#include <thread>

static void telemetry_loop() {
    for (;;) {
        std::this_thread::sleep_for(std::chrono::seconds(15));
        LOG("progress phase=%s posts=%lld pps=%.2f rps=%.2f requests=%lld "
            "errors=%lld queue=%d inflight=%lld pending=%lld workers=%d "
            "warp=%d b2_ok_ago=%lld",
            STATS.get_phase().c_str(), DB.posts.load(), STATS.rate(true),
            STATS.rate(false), STATS.requests.load(), STATS.errors.load(),
            QUEUE.size(), STATS.inflight.load(), DB.pending.load(),
            STATS.workers.load(), STATS.warp_up.load() ? 1 : 0,
            DB.last_sync_ok_ms.load()
                ? (long long)((std::chrono::duration_cast<
                       std::chrono::milliseconds>(Clock::now().time_since_epoch())
                       .count() - DB.last_sync_ok_ms.load()) / 1000)
                : -1);
    }
}

int main() {
    std::setvbuf(stderr, nullptr, _IOLBF, 0);
    std::signal(SIGPIPE, SIG_IGN);
    curl_global_init(CURL_GLOBAL_ALL);
    sqlite3_initialize();

    std::error_code ec;
    std::filesystem::create_directories(CFG.db_dir, ec);
    DB.id = 0;
    DB.path = CFG.db_dir + "/all.sqlite";
    if (!DB.open(DB.path)) {
        LOG("cannot open %s", DB.path.c_str());
        return 1;
    }
    STATS.total = DB.posts.load();
    STATS.topics_done = DB.done.load();
    LIMITER.set_rate(CFG.rps);
    QUEUE.set_gate(int(CFG.queue_gate));

    LOG("scratch-forum-index C++ | rps=%ld workers=%d db=%s b2=%s/%s "
        "bodies=%d queue_gate=%ld",
        CFG.rps, CFG.workers, DB.path.c_str(), CFG.b2_bucket.c_str(),
        CFG.b2_endpoint.c_str(), CFG.store_bodies ? 1 : 0, CFG.queue_gate);
#if defined(__AVX2__)
    LOG("simd: AVX2 %s", __builtin_cpu_supports("avx2") ? "on" : "off");
#endif

    start_api();
    std::thread(telemetry_loop).detach();
    b2_start();
    WARP.start();

    if (CFG.warp) {
        for (int i = 0; i < 50 && !STATS.warp_up; ++i)
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
        LOG("warp %s before workers start",
            STATS.warp_up ? "up" : "not up yet (direct fallback)");
    }

    if (CFG.scrape) {
        start_scrapers();
        start_producer();
    } else {
        STATS.set_phase("idle");
        LOG("SCRAPE=0, API only");
    }

    for (;;) std::this_thread::sleep_for(std::chrono::hours(1));
    return 0;
}
