#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

using Clock = std::chrono::steady_clock;

// Runtime configuration. All values come from environment variables.
struct Config {
    int port;
    std::string db_dir;
    long rps;
    int workers;
    int producer_threads;
    long b2_sync_seconds;
    long b2_meta_sync_seconds;
    long b2_max_categories;
    std::string b2_bucket;
    std::string b2_endpoint;
    std::string b2_region;
    std::string b2_key;
    std::string b2_secret;
    long b2_retries;
    bool b2_unsigned_payload;
    bool geonix;
    long geonix_limit;
    long hedge_ms;
    bool warp;
    long warp_port;
    int warp_tunnels;
    long warp_rotate_fails;
    long warp_min_rotate_s;
    std::string proxy_urls;
    std::string cors_lol_key;
    bool scrape;
    bool store_bodies;
    bool store_html;
    bool store_bbcode;
    bool store_title;
    bool sqlite_sync_off;
    long queue_gate;
    long reindex_pages;
    long reindex_seconds;
    long reindex_topics_per_category;
    bool direct_sample;

    // --- File-based storage architecture ---
    // Sync local JSONL files to S3/B2 every N seconds (default 60).
    long file_sync_seconds;
    // After a successful S3 sync, delete local JSONL files.
    bool file_delete_after_sync;
    // Central coordinator assigns sequential post IDs to workers.
    bool coordinator_enabled;
    // Start scraping from this post ID (1 = from the beginning).
    long long start_post_id;
    // Maximum post ID to scrape (0 = unlimited).
    long long max_post_id;

    Config();
};

extern Config CFG;

struct Stats {
    std::atomic<long long> total{0};
    std::atomic<long long> requests{0};
    std::atomic<long long> errors{0};
    std::atomic<long long> topics_done{0};
    std::atomic<long long> err_blocked{0};
    std::atomic<long long> err_timeout{0};
    std::atomic<long long> err_other{0};
    std::atomic<long long> inflight{0};
    std::atomic<long long> fetch_ok{0};
    std::atomic<long long> fetch_fail{0};
    std::atomic<long long> parse_zero{0};
    std::atomic<long long> parse_partial{0};
    std::atomic<long long> b2_sync_ms{0};
    std::atomic<int> queue_depth{0};
    std::atomic<int> category{0};
    std::atomic<int> page{0};
    std::atomic<int> workers{0};
    std::atomic<long long> pending_topics{0};
    std::atomic<bool> running{false};
    std::atomic<bool> warp_up{false};
    // Per-category post counts for PPS breakdown
    mutable std::mutex cat_posts_mu;
    std::unordered_map<int, long long> cat_posts;
    // Rolling PPS samples for percentile tracking
    mutable std::mutex pps_mu;
    std::vector<double> pps_samples;
    Clock::time_point pps_last_sample = Clock::now();
    long long pps_last_posts = 0;
    std::atomic<long long> warp_rotations{0};
    std::atomic<long long> warp_fail_streak{0};
    std::atomic<long long> warp_ok{0};
    std::atomic<long long> warp_fail{0};
    std::atomic<long long> hedge_wins{0};
    // File store stats
    std::atomic<long long> files_written{0};
    std::atomic<long long> files_synced{0};
    std::atomic<long long> files_deleted{0};
    std::atomic<long long> sync_errors{0};

    std::mutex warp_mu;
    std::string warp_ip;
    std::string warp_error;

    std::string phase = "starting";
    std::mutex phase_mu;
    Clock::time_point started = Clock::now();

    std::mutex bucket_mu;
    long long post_bucket[180] = {};
    long long req_bucket[180] = {};
    long long bucket_epoch[180] = {};

    void bump(bool post);
    void bump_posts(long long count);
    double rate(bool post, int window = 30);
    void record_cat_posts(int cat, long long count);
    void sample_pps();
    double pps_p50() const;
    double pps_p95() const;
    std::unordered_map<int, long long> cat_posts_copy() const;
    void set_phase(const std::string& p);
    std::string get_phase();
    void set_warp_ip(const std::string& ip);
    std::string get_warp_ip();
    void set_warp_error(const std::string& e);
    std::string get_warp_error();
};

extern Stats STATS;

struct Response {
    long status = 0;
    std::string body;
    std::string error;
    long curl_code = 0;
    double elapsed_ms = 0;
    std::string route;
};

struct Post {
    long long id = 0;
    long long topic_id = 0;
    int category_id = 0;
    int position = 0;
    std::string author;
    std::string body_text;
    std::string body_bbcode;
    std::string body_html;
    std::string created_at;
    std::string topic_title;
    std::string topic_author;
};

struct Proxy {
    std::string url;  // "" = direct, "corslol" = api.cors.lol wrapper
    std::string kind;
    Clock::time_point cooldown_until{};
    long ok = 0;
    long fail = 0;
    double ewma_ms = 1500;
    long samples = 0;

    double score() const;
};

// A single post-scrape job. Workers pull these from the central
// coordinator which assigns sequential post IDs.
struct Job {
    int category = 0;
    long long topic = 0;
    long long post_id = 0;
    int page = 0;
    int attempts = 0;
};

struct TopicRef {
    long long id = 0;
    long long replies = 0;
    long long views = 0;
    std::string title;
    std::string last_post_at;
};

// Central coordinator: assigns the next post ID to each worker.
// Runs as a single thread; workers request work via next_job().
class Coordinator {
public:
    Coordinator();
    ~Coordinator();

    bool start();
    void stop();

    // Worker calls this to get the next post to scrape.
    // Returns false when no more work (max_post_id reached or stopped).
    bool next_job(Job& job);

    // Called by a worker after successfully writing a post.
    void report_done(long long post_id, int category, long long topic);

    // Called by a worker after a failed scrape (post will be retried).
    void report_fail(long long post_id);

    long long next_post_id() const;
    bool is_running() const;

private:
    mutable std::mutex mu_;
    std::condition_variable cv_;
    bool running_ = false;
    bool stopped_ = false;
    long long next_id_ = 1;
    long long max_id_ = 0;  // 0 = unlimited
    int current_category_ = 1;
    long long current_topic_ = 0;
    // Posts currently in flight (post_id -> true) to avoid duplicates.
    std::unordered_map<long long, bool> in_flight_;
    // Retry queue for failed posts (bounded to prevent infinite loops).
    std::deque<long long> retry_queue_;
};

// Global coordinator instance.
extern Coordinator COORDINATOR;
