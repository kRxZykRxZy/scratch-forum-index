#include "scrape/scraper.h"

#include "common/util.h"
#include "net/b2.h"
#include "net/fetch.h"
#include "scrape/parser.h"
#include "store/file_store.h"

#include <algorithm>
#include <chrono>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <limits>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

namespace fs = std::filesystem;

static std::atomic<bool> g_sync_stop{false};
static std::thread g_sync_thread;

static long long extract_id_after(const std::string& html,
                                  const std::string& marker) {
    size_t p = html.find(marker);
    while (p != std::string::npos) {
        p += marker.size();
        while (p < html.size() &&
               !std::isdigit(static_cast<unsigned char>(html[p]))) ++p;
        unsigned long long value = 0;
        const size_t start = p;
        while (p < html.size() &&
               std::isdigit(static_cast<unsigned char>(html[p]))) {
            const unsigned digit = unsigned(html[p] - '0');
            if (value > (static_cast<unsigned long long>(
                             std::numeric_limits<long long>::max()) - digit) / 10)
                return 0;
            value = value * 10 + digit;
            ++p;
        }
        if (p > start && value > 0) return static_cast<long long>(value);
        p = html.find(marker, p);
    }
    return 0;
}

static int extract_category_id(const std::string& html) {
    const long long id = extract_id_after(html, "/discuss/category/");
    if (id <= 0 || id > std::numeric_limits<int>::max()) return 0;
    return static_cast<int>(id);
}

static void collect_page(TopicPage& page, int category_id,
                         long long topic_id, std::vector<Post>& posts,
                         std::unordered_set<long long>& seen) {
    for (auto& post : page.posts) {
        post.topic_id = topic_id;
        post.category_id = category_id;
        if (post.topic_title.empty()) post.topic_title = page.title;
        if (post.topic_author.empty()) post.topic_author = page.author;
        if (post.id > 0 && seen.insert(post.id).second)
            posts.push_back(std::move(post));
    }
}

ScrapeResult scrape_topic(const Job& job) {
    ScrapeResult result;
    result.category_id = job.category;
    result.topic_id = job.topic_id;

    if (job.topic_id <= 0) {
        result.error = "invalid topic ID";
        return result;
    }

    const std::string topic_url =
        "https://scratch.mit.edu/discuss/topic/" +
        std::to_string(job.topic_id) + "/";
    Response first = fetch(topic_url, 1);
    ++result.fetched;
    result.status = static_cast<int>(first.status);

    if (first.status == 404) {
        result.error = "topic does not exist";
        return result;
    }
    if (first.status != 200) {
        result.error = "topic request failed with HTTP " +
                       std::to_string(first.status) + " " + first.error;
        return result;
    }

    const int category_id = job.category > 0
        ? job.category : extract_category_id(first.body);
    result.category_id = category_id;

    TopicPage first_page = parse_topic_page(
        first.body, job.topic_id, category_id);
    if (first_page.posts.empty()) {
        result.zero = true;
        result.error = "topic page 1 contained no parseable posts";
        ++STATS.parse_zero;
        return result;
    }

    std::vector<Post> topic_posts;
    std::unordered_set<long long> seen_ids;
    topic_posts.reserve(first_page.posts.size() * 2);
    collect_page(first_page, category_id, job.topic_id, topic_posts, seen_ids);

    const int pages = std::max(1, first_page.pages);
    constexpr int MAX_TOPIC_PAGES = 10000;
    if (pages > MAX_TOPIC_PAGES) {
        result.partial = true;
        result.error = "topic exceeds the safe pagination limit";
        ++STATS.parse_partial;
        return result;
    }

    for (int page_number = 2; page_number <= pages; ++page_number) {
        const std::string url = topic_url + "?page=" +
                                std::to_string(page_number);
        Response response = fetch(url, 1);
        ++result.fetched;
        if (response.status != 200) {
            // A missing page is not proof that the whole topic is deleted.
            result.status = response.status == 404
                ? 0 : static_cast<int>(response.status);
            result.error = "topic page " + std::to_string(page_number) +
                           " failed with HTTP " +
                           std::to_string(response.status) + " " +
                           response.error;
            return result;
        }

        TopicPage page = parse_topic_page(
            response.body, job.topic_id, category_id);
        if (page.posts.empty()) {
            result.partial = true;
            result.error = "topic page " + std::to_string(page_number) +
                           " contained no parseable posts";
            ++STATS.parse_zero;
            return result;
        }
        collect_page(page, category_id, job.topic_id, topic_posts, seen_ids);
    }

    // Persist only after every page has been fetched and parsed successfully.
    for (const auto& post : topic_posts) {
        bool inserted = false;
        if (!FILE_STORE.write_post(post, &inserted)) {
            result.error = "failed to store post " + std::to_string(post.id);
            return result;
        }
        if (inserted) {
            ++result.new_posts;
            STATS.bump_posts(1);
            STATS.record_cat_posts(post.category_id, 1);
            ++STATS.files_written;
        }
    }

    result.ok = true;
    return result;
}

void scraper_loop(int worker_id) {
    struct WorkerCountGuard {
        ~WorkerCountGuard() {
            STATS.workers.fetch_sub(1, std::memory_order_relaxed);
        }
    } worker_count_guard;

    STATS.workers.fetch_add(1, std::memory_order_relaxed);
    LOG("topic scraper worker %d started", worker_id);

    while (COORDINATOR.is_running()) {
        Job job;
        if (!COORDINATOR.next_job(job)) break;

        STATS.inflight.fetch_add(1, std::memory_order_relaxed);
        ScrapeResult result;
        try {
            result = scrape_topic(job);
        } catch (const std::exception& e) {
            STATS.inflight.fetch_sub(1, std::memory_order_relaxed);
            ++STATS.errors;
            LOG("worker %d: exception scraping topic %lld: %.160s",
                worker_id, job.topic_id, e.what());
            COORDINATOR.report_fail(job.topic_id, 0);
            continue;
        } catch (...) {
            STATS.inflight.fetch_sub(1, std::memory_order_relaxed);
            ++STATS.errors;
            LOG("worker %d: unknown exception scraping topic %lld",
                worker_id, job.topic_id);
            COORDINATOR.report_fail(job.topic_id, 0);
            continue;
        }
        STATS.inflight.fetch_sub(1, std::memory_order_relaxed);

        if (result.ok || result.status == 404) {
            COORDINATOR.report_done(
                job.topic_id,
                result.category_id > 0 ? result.category_id : job.category);
        } else {
            if (result.status == 200) ++STATS.errors;
            LOG("worker %d: topic %lld failed status=%d: %.180s",
                worker_id, job.topic_id, result.status, result.error.c_str());
            COORDINATOR.report_fail(job.topic_id, result.status);
        }
    }

    LOG("topic scraper worker %d stopped", worker_id);
}

void start_scrapers() {
    STATS.workers = 0;
    STATS.running = true;
    COORDINATOR.start();
    for (int i = 0; i < CFG.workers; ++i)
        std::thread(scraper_loop, i).detach();
}

static void sync_files_to_s3() {
    if (!b2_enabled()) return;

    const long long started = now_ms();
    const std::string db_dir = CFG.db_dir;
    const std::string checkpoint_snapshot = FILE_STORE.counter_json();
    std::vector<std::string> uploaded_paths;
    bool all_uploaded = true;
    std::error_code ec;

    for (fs::recursive_directory_iterator it(db_dir, ec), end;
         !ec && it != end; it.increment(ec)) {
        if (ec || !it->is_regular_file(ec)) continue;
        if (it->path().extension() != ".jsonl") continue;

        const std::string path = it->path().string();
        std::ifstream in(path, std::ios::binary);
        if (!in) {
            all_uploaded = false;
            ++STATS.sync_errors;
            continue;
        }

        std::string body((std::istreambuf_iterator<char>(in)),
                         std::istreambuf_iterator<char>());
        in.close();

        std::error_code relative_ec;
        const std::string relative =
            fs::relative(it->path(), db_dir, relative_ec).generic_string();
        if (relative_ec || relative.empty() || relative.rfind("..", 0) == 0) {
            all_uploaded = false;
            ++STATS.sync_errors;
            LOG("file-syncer: rejected invalid relative path");
            continue;
        }

        const std::string key = "v3/" + relative;
        if (s3_put(key, body, "application/x-jsonlines")) {
            uploaded_paths.push_back(path);
            ++STATS.files_synced;
        } else {
            all_uploaded = false;
            ++STATS.sync_errors;
            LOG("file-syncer: failed to upload %s", relative.c_str());
        }
    }

    if (ec) {
        all_uploaded = false;
        ++STATS.sync_errors;
        LOG("file-syncer: directory scan failed: %s", ec.message().c_str());
    }

    // Publish progress only after all data uploads succeed. Keep local data
    // until the checkpoint PUT succeeds, so a failed sync is replayable.
    bool checkpoint_synced = false;
    if (all_uploaded)
        checkpoint_synced = b2_sync_counter(checkpoint_snapshot);

    if (checkpoint_synced && CFG.file_delete_after_sync) {
        for (const auto& path : uploaded_paths) {
            std::error_code remove_ec;
            fs::remove(path, remove_ec);
            if (!remove_ec) ++STATS.files_deleted;
            else {
                ++STATS.sync_errors;
                LOG("file-syncer: could not remove synced file");
            }
        }
    } else if (!checkpoint_synced && b2_enabled()) {
        ++STATS.sync_errors;
    }

    const long long elapsed = now_ms() - started;
    STATS.b2_sync_ms = elapsed;
    LOG("file-syncer: uploaded=%zu checkpoint=%s elapsed_ms=%lld",
        uploaded_paths.size(), checkpoint_synced ? "synced" : "deferred",
        elapsed);
}

static void file_syncer_loop() {
    while (!g_sync_stop) {
        try {
            sync_files_to_s3();
        } catch (const std::exception& e) {
            LOG("file-syncer error: %s", e.what());
            ++STATS.sync_errors;
        }
        for (long i = 0; i < CFG.file_sync_seconds && !g_sync_stop; ++i)
            std::this_thread::sleep_for(std::chrono::seconds(1));
    }
}

void start_file_syncer() {
    g_sync_stop = false;
    if (g_sync_thread.joinable()) g_sync_thread.join();
    g_sync_thread = std::thread(file_syncer_loop);
}

void stop_file_syncer() {
    g_sync_stop = true;
    if (g_sync_thread.joinable()) g_sync_thread.join();
}
