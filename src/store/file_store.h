#pragma once

#include "common/types.h"

#include <atomic>
#include <mutex>
#include <string>
#include <unordered_set>
#include <vector>

class FileStore {
public:
    FileStore();
    ~FileStore();

    bool open(const std::string& db_dir);
    void close();

    // inserted is false when this post was already stored in this process.
    bool write_post(const Post& p, bool* inserted = nullptr);
    bool read_post(long long post_id, Post& out) const;
    bool has_post(long long post_id) const;
    long long post_count() const;
    long long next_post_id() const;
    long long assign_next_post_id(int& out_category, long long& out_topic);
    void set_current_position(int category, long long topic);
    void set_next_post_id(long long next_id);

    // Only this small JSON checkpoint is fetched from object storage.
    bool restore_counter(const std::string& json);
    std::string counter_json() const;
    long long total_bytes_on_disk() const;

private:
    std::string db_dir_;
    std::string counter_path_;
    mutable std::mutex counter_mu_;
    long long next_post_id_ = 1;
    int current_category_ = 1;
    long long current_topic_ = 0;
    std::atomic<long long> posts_on_disk_{0};
    mutable std::mutex seen_mu_;
    std::unordered_set<long long> seen_post_ids_;

    std::string post_file_path(int category, long long topic_id,
                               long long post_id) const;
    bool load_counter();
    void save_counter() const;
    bool ensure_dir(const std::string& path) const;
};

extern FileStore FILE_STORE;
