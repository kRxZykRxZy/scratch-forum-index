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
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>

namespace fs = std::filesystem;

static std::atomic<bool> g_sync_stop{false};
static std::thread g_sync_thread;
static std::mutex g_topic_locks_mu;
static std::unordered_map<long long, std::weak_ptr<std::mutex>> g_topic_locks;
static std::mutex g_completed_posts_mu;
static std::unordered_set<long long> g_completed_posts;

static bool topic_post_complete(long long post_id) {
    std::lock_guard<std::mutex> lk(g_completed_posts_mu);
    return g_completed_posts.count(post_id) != 0;
}

static std::shared_ptr<std::mutex> topic_mutex(long long topic_id) {
    std::lock_guard<std::mutex> lk(g_topic_locks_mu);
    auto& weak = g_topic_locks[topic_id];
    auto shared = weak.lock();
    if (!shared) {
        shared = std::make_shared<std::mutex>();
        weak = shared;
    }
    if (g_topic_locks.size() > 10000) {
        for (auto it = g_topic_locks.begin(); it != g_topic_locks.end();) {
            if (it->second.expired()) it = g_topic_locks.erase(it);
            else ++it;
        }
    }
    return shared;
}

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

static void collect_topic_page(TopicPage& page, int category_id,
                               long long topic_id,
                               std::vector<Post>& posts,
                               std::unordered_set<long long>& seen_ids,
                               bool& target_found, long long target_id) {
    for (auto& post : page.posts) {
        post.topic_id = topic_id;
        post.category_id = category_id;
        if (post.topic_title.empty()) post.topic_title = page.title;
        if (post.topic_author.empty()) post.topic_author = page.author;
        if (post.id == target_id) target_found = true;
        if (post.id > 0 && seen_ids.insert(post.id).second)
            posts.push_back(std::move(post));
    }
}

static ScrapeResult scrape_topic_for_post(const Job& job) {
    ScrapeResult result;
    result.category_id = job.category;
    result.topic_id = job.topic;

    if (topic_post_complete(job.post_id)) {
        result.ok = true;
        return result;
    }

    const std::string post_url =
        "https://scratch.mit.edu/discuss/post/" +
        std::to_string(job.post_id) + "/";
    Response first = fetch(post_url, 1);
    ++result.fetched;
    result.status = static_cast<int>(first.status);

    if (first.status == 404) {
        result.error = "post " + std::to_string(job.post_id) + " not found";
        return result;
    }
    if (first.status != 200) {
        result.error = "post request failed with HTTP " +
                       std::to_string(first.status) + " " + first.error;
        return result;
    }

    const long long topic_id =
        extract_id_after(first.body, "/discuss/topic/");
    if (topic_id <= 0) {
        result.error = "could not identify topic for post " +
                       std::to_string(job.post_id);
        ++STATS.parse_zero;
        return result;
    }

    // A single worker fetches every page for a topic. Other workers that have
    // already resolved a post in this topic wait here and reuse its result.
    const auto topic_guard = topic_mutex(topic_id);
    std::lock_guard<std::mutex> topic_lock(*topic_guard);
    if (topic_post_complete(job.post_id)) {
        result.ok = true;
        result.topic_id = topic_id;
        return result;
    }

    const int category_id =
        (job.topic == topic_id && job.category > 0)
            ? job.category : extract_category_id(first.body);
    result.topic_id = topic_id;
    result.category_id = category_id;

    TopicPage discovered = parse_topic_page(first.body, topic_id, category_id);
    if (discovered.posts.empty()) {
        result.zero = true;
        result.error = "topic page contained no parseable posts";
        ++STATS.parse_zero;
        return result;
    }

    std::vector<Post> topic_posts;
    std::unordered_set<long long> topic_post_ids;
    bool target_found = false;
    collect_topic_page(discovered, category_id, topic_id, topic_posts,
                       topic_post_ids, target_found, job.post_id);

    const int pages = std::max(1, discovered.pages);
    constexpr int MAX_TOPIC_PAGES = 10000;
    if (pages > MAX_TOPIC_PAGES) {
        result.partial = true;
        result.error = "topic exceeds the safe pagination limit";
        ++STATS.parse_partial;
        return result;
    }

    const std::string topic_url =
        "https://scratch.mit.edu/discuss/topic/" +
        std::to_string(topic_id) + "/";
    for (int page_number = 1; page_number <= pages; ++page_number) {
        const std::string url =
            topic_url + "?page=" + std::to_string(page_number);
        Response response = fetch(url, 1);
        ++result.fetched;
        if (response.status != 200) {
            // A missing sub-page is not proof that the requested post is gone.
            result.status = response.status == 404 ? 0
                                                   : static_cast<int>(response.status);
            result.error = "topic page " + std::to_string(page_number) +
                           " failed with HTTP " +
                           std::to_string(response.status) + " " +
                           response.error;
            return result;
        }

        TopicPage parsed = parse_topic_page(
            response.body, topic_id, category_id);
        if (parsed.posts.empty()) {
            result.partial = true;
            result.error = "topic page " + std::to_string(page_number) +
                           " had no parseable posts";
            ++STATS.parse_zero;
            return result;
        }
        collect_topic_page(parsed, category_id, topic_id, topic_posts,
                           topic_post_ids, target_found, job.post_id);
    }

    if (!target_found) {
        result.error = "requested post was not found in any topic page";
        return result;
    }

    // Do not persist individual pages until the complete topic has been
    // fetched. A transient error therefore cannot make a partial topic look
    // complete on the next retry.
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

    {
        std::lock_guard<std::mutex> lk(g_completed_posts_mu);
        for (long long id : topic_post_ids) g_completed_posts.insert(id);
    }

    result.ok = true;
    return result;
}

void scraper_loop(int worker_id) {
    STATS.workers++;
    LOG("scraper worker %d started", worker_id);

    while (COORDINATOR.is_running()) {
        Job job;
        if (!COORDINATOR.next_job(job)) break;

        ++STATS.inflight;
        ScrapeResult result = scrape_topic_for_post(job);
        --STATS.inflight;

        if (result.ok) {
            COORDINATOR.report_done(
                job.post_id,
                result.category_id > 0 ? result.category_id : job.category,
                result.topic_id > 0 ? result.topic_id : job.topic);
        } else if (result.status == 404) {
            COORDINATOR.report_done(job.post_id, job.category, job.topic);
            LOG("worker %d: post %lld deleted (404), skipping",
                worker_id, job.post_id);
        } else {
            if (result.status == 200 ||
                (result.status == 0 && result.fetched == 0))
                ++STATS.errors;
            LOG("worker %d: post %lld failed status=%d: %.180s",
                worker_id, job.post_id, result.status, result.error.c_str());
            COORDINATOR.report_fail(job.post_id, result.status);
        }
    }

    LOG("scraper worker %d stopped", worker_id);
}

ScrapeResult scrape_post(const Job& job, Post& out) {
    (void)out;
    return scrape_topic_for_post(job);
}

void start_scrapers() {
    STATS.workers = 0;
    STATS.running = true;
    COORDINATOR.start();
    for (int i = 0; i < CFG.workers; ++i)
        std::thread(scraper_loop, i).detach();
}

void sync_files_to_s3() {
    if (!b2_enabled()) return;

    const long long started = now_ms();
    const std::string db_dir = CFG.db_dir;
    const std::string checkpoint_snapshot = FILE_STORE.counter_json();
    int uploaded = 0;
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

        const std::string key = "v2/" + relative;
        if (s3_put(key, body, "application/x-jsonlines")) {
            ++uploaded;
            ++STATS.files_synced;
            if (CFG.file_delete_after_sync) {
                std::error_code remove_ec;
                fs::remove(path, remove_ec);
                if (!remove_ec) ++STATS.files_deleted;
                else {
                    all_uploaded = false;
                    ++STATS.sync_errors;
                }
            }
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

    // Data objects are written first. Advance the restart checkpoint only
    // after every object in this batch is safely present in the v2 namespace.
    bool checkpoint_synced = false;
    if (all_uploaded) {
        checkpoint_synced = b2_sync_counter(checkpoint_snapshot);
        if (!checkpoint_synced) ++STATS.sync_errors;
    }

    const long long elapsed = now_ms() - started;
    STATS.b2_sync_ms = elapsed;
    LOG("file-syncer: uploaded=%d checkpoint=%s elapsed_ms=%lld",
        uploaded, checkpoint_synced ? "synced" : "deferred", elapsed);
}

void file_syncer_loop() {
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
