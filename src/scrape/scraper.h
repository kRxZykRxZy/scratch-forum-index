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
    std::string error;
};

// Scrape a single post by ID from the Scratch forum.
// Returns the Post data if found.
ScrapeResult scrape_post(const Job& job, Post& out);

// Worker loop: pulls jobs from the central coordinator, scrapes each
// post, writes it to the file store, and reports back.
void scraper_loop(int worker_id);

void start_scrapers();

// Background sync thread: uploads local JSONL files to S3/B2 every
// CFG.file_sync_seconds, then optionally deletes them locally.
void start_file_syncer();
void stop_file_syncer();
