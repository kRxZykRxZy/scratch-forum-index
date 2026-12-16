#pragma once

#include "common/types.h"

#include <string>

struct ScrapeResult {
    bool ok = false;
    int status = 0;
    int fetched = 0;
    int new_posts = 0;
    bool zero = false;
    bool partial = false;
    int category_id = 0;
    long long topic_id = 0;
    std::string error;
};

// Fetch one topic and every page before saving any posts or advancing cursor.
ScrapeResult scrape_topic(const Job& job);
void scraper_loop(int worker_id);
void start_scrapers();
void start_file_syncer();
void stop_file_syncer();
