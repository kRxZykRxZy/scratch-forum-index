#include "scrape/producer.h"

#include "common/types.h"
#include "common/util.h"
#include "net/fetch.h"
#include "scrape/parser.h"
#include "scrape/queue.h"
#include "store/db.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

static int g_producer_count = 1;

struct ProducerState {
    int cat = 1;
    int page = 1;
    int max_page = 1;
    int fails = 0;
};

// Returns the number of topics on the page, 0 for an empty page, -1 for a
// fetch error, and -2 when the queue gate is full (retry the same page).
static int enqueue_category(int cat, int page, bool force, int max_topics,
                            int& max_page_out) {
    if (QUEUE.size() >= QUEUE.gate()) return -2;
    std::string url =
        "https://scratch.mit.edu/discuss/" + std::to_string(cat) + "/";
    if (page > 1) url += "?page=" + std::to_string(page);
    Response r = fetch(url, 2);
    if (r.status != 200) {
        LOG("category %d page %d status %ld", cat, page, r.status);
        return -1;
    }
    std::vector<TopicRef> topics = parse_category(r.body);
    if (page == 1) max_page_out = parse_category_pages(r.body);
    std::sort(topics.begin(), topics.end(),
              [](const TopicRef& a, const TopicRef& b) {
                  return a.replies > b.replies;
              });
    STATS.category = cat;
    STATS.page = page;
    int queued = 0;
    for (auto& t : topics) {
        if (max_topics > 0 && queued >= max_topics) break;
        if (QUEUE.size() >= QUEUE.gate()) return -2;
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
    return int(topics.size());
}

static void producer_worker(int id) {
    const int step = std::max(1, CFG.producer_threads);
    ProducerState st;
    st.cat = 1 + id;
    STATS.set_phase("backfill");

    while (st.cat <= 60) {
        int got = enqueue_category(st.cat, st.page, false, 0, st.max_page);
        if (got == -2) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }
        if (got < 0) {
            if (++st.fails >= 3) {
                st.fails = 0;
                st.cat += step;
                st.page = 1;
                st.max_page = 1;
            } else {
                std::this_thread::sleep_for(std::chrono::seconds(1));
            }
            continue;
        }
        st.fails = 0;
        if (got == 0 || st.page >= st.max_page) {
            st.cat += step;
            st.page = 1;
            st.max_page = 1;
        } else {
            st.page++;
        }
        // Small pause so the producer does not starve the topic workers.
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    int cat = 1 + id;
    for (;;) {
        if (DB.pending_count() > 0) {
            STATS.set_phase("backfill");
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }
        STATS.set_phase("reindex");
        int max_page = 1;
        enqueue_category(cat, 1, true, int(CFG.reindex_topics_per_category),
                         max_page);
        cat = cat >= 60 ? 1 : cat + step;
        std::this_thread::sleep_for(std::chrono::seconds(CFG.reindex_seconds));
    }
}

void start_producer() {
    g_producer_count = std::max(1, CFG.producer_threads);
    for (int i = 0; i < g_producer_count; ++i)
        std::thread(producer_worker, i).detach();
}
