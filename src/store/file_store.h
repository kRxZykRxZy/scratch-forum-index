#pragma once

#include "common/types.h"

#include <atomic>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

// File-based storage: one JSONL file per post at
//   db/<category>/<topic_id>/<post_id>.jsonl
// Counter file at db/counter.json tracks next post ID to assign.
//
// Workers request the next post ID from a central coordinator.
// Each post is written as a single-line JSON file immediately after
// being scraped. A background syncer uploads all local JSONL files to
// S3/B2 every CFG.file_sync_seconds (default 60) and then deletes
// them locally.
//
// No SQLite is used for post storage.
class FileStore {
public:
    FileStore();
    ~FileStore();

    // Initialize: load counter from disk, ensure root dir exists.
    bool open(const std::string& db_dir);

    // Shutdown: flush counter, close handles.
    void close();

    // Write a single post as JSONL to db/<cat>/<topic>/<post_id>.jsonl
    // Returns true on success.
    bool write_post(const Post& p);

    // Read a post back from its JSONL file.
    bool read_post(long long post_id, Post& out) const;

    // Check if a post file already exists on disk.
    bool has_post(long long post_id) const;

    // Total posts written (in-memory count from files on disk).
    long long post_count() const;

    // Current next-post-id to assign (from counter file).
    long long next_post_id() const;

    // Advance the counter and persist it atomically.
    long long assign_next_post_id(int& out_category, long long& out_topic);

    // Record that we are currently working on category/topic for the counter file.
    void set_current_position(int category, long long topic);

    // Get stats about the file store.
    long long total_bytes_on_disk() const;

private:
    std::string db_dir_;
    std::string counter_path_;
    mutable std::mutex counter_mu_;
    long long next_post_id_ = 1;
    int current_category_ = 0;
    long long current_topic_ = 0;

    // In-memory count of files on disk (updated on write/delete).
    std::atomic<long long> posts_on_disk_{0};

    std::string post_file_path(int category, long long topic_id, long long post_id) const;
    bool load_counter();
    void save_counter() const;
    bool ensure_dir(const std::string& path) const;
};

// Global file store instance (replaces CatDb DB).
extern FileStore FILE_STORE;
