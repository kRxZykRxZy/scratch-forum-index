#include "scrape/producer.h"

#include "common/types.h"
#include "common/util.h"
#include "net/fetch.h"
#include "scrape/parser.h"
#include "scrape/queue.h"
#include "store/db.h"

#include <algorithm>
#include <chrono>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

static int g_cat_cursor = 1;
static int g_backfill_cat = 1;
static bool g_backfill_done = false;
static std::unordered_map<int, int> g_retry_count;

static bool enqueue_category(int cat, bool force, int max_topics) {
    if (QUEUE.size() >= QUEUE.gate()) return true;
    const std::string url =
        "https://scratch.mit.edu/discuss/" + std::to_string(cat) + "/";
    Response r = fetch(url, 2);
    if (r.status != 200) {
        LOG("category %d status %ld", cat, r.status);
        return false;
    }
    std::vector<TopicRef> topics = parse_category(r.body);
    std::sort(topics.begin(), topics.end(),
              [](const TopicRef& a, const TopicRef& b) {
                  return a.replies > b.replies;
              });
    STATS.category = cat;
    int queued = 0;
    for (auto& t : topics) {
        if (max_topics > 0 && queued >= max_topics) break;
        if (QUEUE.size() >= QUEUE.gate()) break;
        DB.set_topic_meta(t.id, t.replies, t.views, t.title, t.last_post_at);
        if (!force && DB.topic_is_done(t.id)) continue;
        Job j;
        j.category = cat;
        j.topic = t.id;
        j.force = force;
        j.pages = 0;
        j.replies = t.replies;
        j.views = t.views;
        if (QUEUE.push(j)) queued++;
    }
    STATS.pending_topics = DB.pending_count();
    return true;
}

static void retry_failed_categories() {
    if (g_retry_count.empty()) return;
    std::vector<int> cats;
    for (auto& kv : g_retry_count) cats.push_back(kv.first);
    for (int cat : cats) {
        if (QUEUE.size() >= QUEUE.gate()) return;
        if (enqueue_category(cat, false, 0)) {
            g_retry_count.erase(cat);
        } else if (++g_retry_count[cat] >= 3) {
            LOG("category %d failed 3 times, skipping", cat);
            g_retry_count.erase(cat);
        }
    }
}

void refresh_phase() {
    if (!CFG.scrape) return;

    if (!g_backfill_done) {
        STATS.set_phase("backfill");
        for (int n = 0; n < 4 && !g_backfill_done; ++n) {
            if (QUEUE.size() >= QUEUE.gate()) break;
            int cat = g_backfill_cat++;
            if (g_backfill_cat > 60) g_backfill_done = true;
            if (!enqueue_category(cat, false, 0)) g_retry_count[cat] = 0;
        }
        STATS.pending_topics = DB.pending_count();
        std::this_thread::sleep_for(std::chrono::seconds(1));
        return;
    }

    if (!g_retry_count.empty()) {
        retry_failed_categories();
        std::this_thread::sleep_for(std::chrono::seconds(2));
        return;
    }

    if (DB.pending_count() > 0) {
        STATS.set_phase("backfill");
        STATS.pending_topics = DB.pending_count();
        std::this_thread::sleep_for(std::chrono::seconds(1));
        return;
    }

    STATS.set_phase("reindex");
    for (int n = 0; n < 4; ++n) {
        if (QUEUE.size() >= QUEUE.gate()) break;
        int cat = g_cat_cursor;
        g_cat_cursor = g_cat_cursor >= 60 ? 1 : g_cat_cursor + 1;
        enqueue_category(cat, true, int(CFG.reindex_topics_per_category));
    }
    std::this_thread::sleep_for(std::chrono::seconds(CFG.reindex_seconds));
}

void producer_loop() {
    if (!CFG.scrape) {
        STATS.set_phase("idle");
        return;
    }
    STATS.set_phase("starting");
    for (;;) refresh_phase();
}

void start_producer() {
    std::thread(producer_loop).detach();
}
