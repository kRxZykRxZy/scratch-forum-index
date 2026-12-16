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
#include "store/file_store.h"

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
        STATS.sample_pps();
        LOG("progress phase=%s posts=%lld pps=%.2f pps_p50=%.2f pps_p95=%.2f "
            "rps=%.2f requests=%lld errors=%lld queue=%d inflight=%lld "
            "workers=%d files_written=%lld files_synced=%lld",
            STATS.get_phase().c_str(), FILE_STORE.post_count(),
            STATS.rate(true), STATS.pps_p50(), STATS.pps_p95(),
            STATS.rate(false), STATS.requests.load(), STATS.errors.load(),
            QUEUE.size(), STATS.inflight.load(), STATS.workers.load(),
            STATS.files_written.load(), STATS.files_synced.load());
    }
}

int main() {
    std::setvbuf(stderr, nullptr, _IOLBF, 0);
    std::signal(SIGPIPE, SIG_IGN);
    curl_global_init(CURL_GLOBAL_ALL);
    sqlite3_initialize();

    if (!FILE_STORE.open(CFG.db_dir)) {
        LOG("cannot open file store at %s", CFG.db_dir.c_str());
        return 1;
    }

    // Fetch exactly one small checkpoint. Never download the remote post DB.
    // A configured but unreachable object store is a fatal startup error:
    // continuing from ID 1 could overwrite the remote v2 namespace.
    const int counter_status = b2_restore_counter();
    if (counter_status < 0) {
        LOG("B2 checkpoint unavailable; stopping before any scrape or upload");
        FILE_STORE.close();
        return 1;
    }
    STATS.total = FILE_STORE.post_count();
    STATS.pps_last_posts = STATS.total.load(std::memory_order_relaxed);
    STATS.pps_last_sample = Clock::now();

    LIMITER.set_rate(CFG.rps);
    QUEUE.set_gate(int(CFG.queue_gate));

    LOG("scratch-forum-index C++ (file-store) | rps=%ld workers=%d "
        "db_dir=%s b2=%s/%s sync_seconds=%ld",
        CFG.rps, CFG.workers, CFG.db_dir.c_str(), CFG.b2_bucket.c_str(),
        CFG.b2_endpoint.c_str(), CFG.file_sync_seconds);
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

    start_file_syncer();

    if (CFG.scrape && CFG.coordinator_enabled) {
        STATS.set_phase("scraping");
        start_scrapers();
    } else {
        STATS.set_phase("idle");
        LOG("SCRAPE=0 or coordinator disabled, API only");
    }

    for (;;) std::this_thread::sleep_for(std::chrono::hours(1));
    return 0;
}
