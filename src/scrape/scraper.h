#pragma once

#include "common/types.h"
#include "store/db.h"

#include <string>

struct ScrapeResult {
    bool ok = false;
    int status = 0;
    int pages = 0;
    int fetched = 0;
    int new_posts = 0;
    bool zero = false;
    bool partial = false;
    std::string error;
};

ScrapeResult scrape_topic(CatDb& db, const Job& job);
void scraper_loop(int worker_id);
void start_scrapers();
