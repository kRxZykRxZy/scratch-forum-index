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

// Scrape the topic containing a post ID, including every paginated topic page.
ScrapeResult scrape_post(const Job& job, Post& out);
void scraper_loop(int worker_id);
void start_scrapers();
void start_file_syncer();
void stop_file_syncer();
