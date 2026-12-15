#include "scrape/scraper.h"

#include "common/util.h"
#include "net/b2.h"
#include "net/fetch.h"
#include "scrape/parser.h"
#include "store/file_store.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>

namespace fs = std::filesystem;

static std::atomic<bool> g_sync_stop{false};
static std::thread g_sync_thread;

// Fetch the individual post page and extract the post data.
static ScrapeResult scrape_post_page(long long post_id) {
    ScrapeResult result;
    std::string url = "https://scratch.mit.edu/discuss/post/" +
                      std::to_string(post_id) + "/";

    Response r = fetch(url, 2);
    result.fetched = 1;
    result.status = int(r.status);

    if (r.status == 404) {
        result.error = "post " + std::to_string(post_id) + " not found (404)";
        return result;
    }
    if (r.status != 200) {
        result.error = "post " + std::to_string(post_id) +
                       " status " + std::to_string(r.status) + " " + r.error;
        return result;
    }

    // Parse the post page. It may be a standalone post page or a redirect
    // to a topic page; either way parse_topic_page extracts post blocks.
    // We use topic_id=0 as unknown; the parser fills it from the page.
    TopicPage page = parse_topic_page(r.body, 0, 0);

    if (page.posts.empty()) {
        result.zero = true;
        result.error = "post " + std::to_string(post_id) + " page empty";
        STATS.parse_zero++;
        return result;
    }

    // Find the post matching our requested ID.
    for (const auto& p : page.posts) {
        if (p.id == post_id) {
            result.ok = true;
            result.new_posts = 1;
            FILE_STORE.write_post(p);
            STATS.bump_posts(1);
            STATS.record_cat_posts(p.category_id, 1);
            STATS.files_written++;
            LOG("scraper: wrote post %lld (topic=%lld cat=%d)", post_id,
                p.topic_id, p.category_id);
            return result;
        }
    }

    result.error = "post " + std::to_string(post_id) +
                   " not in parsed page";
    return result;
}

void scraper_loop(int worker_id) {
    STATS.workers++;
    LOG("scraper worker %d started", worker_id);

    while (COORDINATOR.is_running()) {
        Job job;
        if (!COORDINATOR.next_job(job)) {
            break;
        }

        STATS.inflight++;
        ScrapeResult r = scrape_post_page(job.post_id);
        STATS.inflight--;

        if (r.ok) {
            COORDINATOR.report_done(job.post_id, job.category, job.topic);
        } else if (r.status == 404) {
            // Deleted/nonexistent post: skip permanently, do not retry.
            COORDINATOR.report_done(job.post_id, job.category, job.topic);
            LOG("worker %d: post %lld deleted (404), skipping", worker_id,
                job.post_id);
        } else {
            LOG("worker %d: post %lld failed: %.200s", worker_id,
                job.post_id, r.error.c_str());
            COORDINATOR.report_fail(job.post_id);
            STATS.errors++;
            std::this_thread::sleep_for(
                std::chrono::milliseconds(500 * (job.attempts + 1)));
        }
    }

    LOG("scraper worker %d stopped", worker_id);
}

// Kept for API compatibility; the coordinator now drives scraping.
ScrapeResult scrape_post(const Job& job, Post& /*out*/) {
    ScrapeResult result = scrape_post_page(job.post_id);
    // The post data was already written to the file store inside
    // scrape_post_page. We return a minimal result.
    return result;
}

void start_scrapers() {
    STATS.workers = 0;
    STATS.running = true;
    COORDINATOR.start();
    for (int i = 0; i < CFG.workers; ++i)
        std::thread(scraper_loop, i).detach();
}

// --- Background file syncer ---

void sync_files_to_s3() {
    if (!b2_enabled()) return;

    const long long t0 = now_ms();
    std::string db_dir = CFG.db_dir;
    int uploaded = 0;
    std::error_code ec;

    for (auto& entry :
         fs::recursive_directory_iterator(db_dir, ec)) {
        if (ec || !entry.is_regular_file()) continue;
        std::string path = entry.path().string();
        if (path.size() < 6 || path.substr(path.size() - 6) != ".jsonl")
            continue;

        std::ifstream in(path, std::ios::binary);
        if (!in) continue;
        std::string body((std::istreambuf_iterator<char>(in)),
                         (std::istreambuf_iterator<char>()));
        in.close();

        std::string key = path;
        if (key.rfind(db_dir, 0) == 0)
            key = key.substr(db_dir.size());
        if (!key.empty() && key[0] == '/') key = key.substr(1);

        if (s3_put(key, body, "application/x-jsonlines")) {
            uploaded++;
            STATS.files_synced++;
            if (CFG.file_delete_after_sync) {
                std::error_code rm_ec;
                fs::remove(path, rm_ec);
                if (!rm_ec) STATS.files_deleted++;
            }
        } else {
            STATS.sync_errors++;
            LOG("file-syncer: failed to upload %s", path.c_str());
        }
    }

    long long ms = now_ms() - t0;
    LOG("file-syncer: uploaded %d files in %lld ms", uploaded, ms);
}

void file_syncer_loop() {
    while (!g_sync_stop) {
        for (long i = 0; i < CFG.file_sync_seconds && !g_sync_stop; ++i)
            std::this_thread::sleep_for(std::chrono::seconds(1));
        if (g_sync_stop) break;
        try {
            sync_files_to_s3();
        } catch (const std::exception& e) {
            LOG("file-syncer error: %s", e.what());
            STATS.sync_errors++;
        }
    }
}

void start_file_syncer() {
    g_sync_stop = false;
    g_sync_thread = std::thread(file_syncer_loop);
}

void stop_file_syncer() {
    g_sync_stop = true;
    if (g_sync_thread.joinable()) g_sync_thread.join();
}
