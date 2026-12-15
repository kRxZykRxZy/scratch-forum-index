#include "scrape/scraper.h"

#include "common/util.h"
#include "net/fetch.h"
#include "scrape/parser.h"
#include "scrape/queue.h"

#include <algorithm>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

static std::string topic_url(long long id, int page) {
    return "https://scratch.mit.edu/discuss/topic/" + std::to_string(id) +
           "/?page=" + std::to_string(page);
}

static Response get_page(long long id, int page) {
    const std::string url = topic_url(id, page);
    return CFG.hedge_ms > 0 ? fetch_hedged(url, 2) : fetch(url, 2);
}

static bool all_known(CatDb& db, const std::vector<Post>& posts) {
    if (posts.empty()) return false;
    for (const auto& p : posts)
        if (!db.has_post(p.id)) return false;
    return true;
}

ScrapeResult scrape_topic(CatDb& db, const Job& job) {
    ScrapeResult result;
    int pages = job.pages;
    if (pages <= 0) pages = int(db.topic_page_count(job.topic));

    // New topic: one request gives the page count, the posts and the title.
    if (pages <= 0) {
        Response r = get_page(job.topic, 1);
        result.status = int(r.status);
        result.fetched = 1;
        if (r.status != 200) {
            result.error = "topic " + std::to_string(job.topic) +
                           " page 1 status " + std::to_string(r.status) +
                           " " + r.error;
            return result;
        }
        TopicPage page = parse_topic_page(r.body, job.topic, job.category);
        if (page.posts.empty()) {
            // A 200 with no post blocks is usually a challenge/login page.
            // Do not mark the topic done; the worker will retry it.
            result.zero = true;
            result.error = "topic " + std::to_string(job.topic) +
                           " page 1 had no posts";
            STATS.parse_zero++;
            return result;
        }
        pages = std::max(1, page.pages);
        result.pages = pages;
        result.partial = page.posts.size() < 20 && pages > 1;
        db.set_topic_meta(job.topic, job.replies ? job.replies : page.replies,
                          job.views ? job.views : page.views, page.title,
                          page.last_post_at);
        result.new_posts = int(db.insert_posts(page.posts));
        db.mark_topic_done(job.topic, pages,
                           job.replies ? job.replies : page.replies);
        result.ok = true;
        STATS.bump_posts(result.new_posts);
        if (result.partial) STATS.parse_partial++;
        return result;
    }

    // Reindex: fetch the last page first. If every post there is already
    // stored, stop after one request instead of walking the whole topic.
    if (job.force && pages > 1) {
        Response last = get_page(job.topic, pages);
        result.fetched++;
        result.status = int(last.status);
        if (last.status == 200) {
            TopicPage page = parse_topic_page(last.body, job.topic, job.category);
            if (page.pages > pages) {
                pages = page.pages;
                last = get_page(job.topic, pages);
                result.fetched++;
                if (last.status != 200) {
                    result.error = "topic " + std::to_string(job.topic) +
                                   " new last page status " +
                                   std::to_string(last.status);
                    return result;
                }
                page = parse_topic_page(last.body, job.topic, job.category);
            }
            if (page.posts.empty()) {
                result.zero = true;
                result.error = "topic " + std::to_string(job.topic) +
                               " last page had no posts";
                STATS.parse_zero++;
                return result;
            }
            db.set_topic_meta(job.topic, job.replies ? job.replies : page.replies,
                              job.views ? job.views : page.views, page.title,
                              page.last_post_at);
            if (all_known(db, page.posts)) {
                db.mark_topic_done(job.topic, pages,
                                   job.replies ? job.replies : page.replies);
                result.pages = pages;
                result.ok = true;
                return result;
            }
            result.new_posts += int(db.insert_posts(page.posts));
            int scanned = 1;
            for (int p = pages - 1;
                 p >= 1 && scanned < CFG.reindex_pages; --p, ++scanned) {
                Response r = get_page(job.topic, p);
                result.fetched++;
                if (r.status != 200) break;
                TopicPage prev = parse_topic_page(r.body, job.topic, job.category);
                if (prev.posts.empty()) break;
                bool known = all_known(db, prev.posts);
                result.new_posts += int(db.insert_posts(prev.posts));
                if (known) break;
            }
            db.mark_topic_done(job.topic, pages,
                               job.replies ? job.replies : page.replies);
            result.pages = pages;
            result.ok = true;
            STATS.bump_posts(result.new_posts);
            return result;
        }
        if (last.status == 404) {
            db.mark_topic_done(job.topic, pages, job.replies);
            result.pages = pages;
            result.ok = true;
            return result;
        }
        result.error = "topic " + std::to_string(job.topic) +
                       " last page status " + std::to_string(last.status) +
                       " " + last.error;
        return result;
    }

    long long replies = job.replies;
    std::string title;
    std::string last_post_at;
    for (int p = 1; p <= pages; ++p) {
        Response r = get_page(job.topic, p);
        result.fetched++;
        result.status = int(r.status);
        if (r.status == 404) break;
        if (r.status != 200) {
            result.error = "topic " + std::to_string(job.topic) + " page " +
                           std::to_string(p) + " status " +
                           std::to_string(r.status) + " " + r.error;
            return result;
        }
        TopicPage page = parse_topic_page(r.body, job.topic, job.category);
        if (p == 1) {
            if (page.posts.empty()) {
                result.zero = true;
                result.error = "topic " + std::to_string(job.topic) +
                               " page 1 had no posts";
                STATS.parse_zero++;
                return result;
            }
            if (page.pages > pages) pages = page.pages;
            title = page.title;
            last_post_at = page.last_post_at;
            if (page.replies > 0) replies = page.replies;
            db.set_topic_meta(job.topic, replies,
                              job.views ? job.views : page.views, title,
                              last_post_at);
        }
        if (page.posts.empty()) {
            result.zero = true;
            break;
        }
        result.new_posts += int(db.insert_posts(page.posts));
        if (page.posts.size() < 20 && p < pages) {
            result.partial = true;
            break;
        }
    }
    db.mark_topic_done(job.topic, pages, replies);
    result.pages = pages;
    result.ok = true;
    STATS.bump_posts(result.new_posts);
    if (result.zero) STATS.parse_zero++;
    if (result.partial) STATS.parse_partial++;
    return result;
}

void scraper_loop(int worker_id) {
    STATS.workers++;
    for (;;) {
        Job job;
        QUEUE.pop(job);
        STATS.inflight++;
        ScrapeResult r = scrape_topic(DB, job);
        STATS.inflight--;
        STATS.queue_depth = QUEUE.size();
        if (!r.ok) {
            DB.set_last_error(r.error);
            if (job.attempts < 2) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(500 * (job.attempts + 1)));
                job.attempts++;
                QUEUE.push(job);
            } else {
                LOG("worker %d gave up on topic %lld: %.180s", worker_id,
                    job.topic, r.error.c_str());
            }
        }
    }
}

void start_scrapers() {
    STATS.workers = 0;
    STATS.running = true;
    for (int i = 0; i < CFG.workers; ++i)
        std::thread(scraper_loop, i).detach();
}
