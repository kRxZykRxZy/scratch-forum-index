#pragma once

#include "common/types.h"

#include <sqlite3.h>

#include <atomic>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

struct CatDb {
    int id = 0;
    std::string path;
    sqlite3* w = nullptr;
    sqlite3* r = nullptr;
    std::mutex mu;
    std::unordered_map<std::string, sqlite3_stmt*> stmts;

    std::atomic<bool> dirty{false};
    std::atomic<bool> post_dirty{false};
    std::atomic<bool> snapshot_ok{false};

    std::atomic<long long> posts{0};
    std::atomic<long long> topics{0};
    std::atomic<long long> done{0};
    std::atomic<long long> pending{0};
    std::atomic<long long> known{0};
    std::atomic<long long> max_topic{0};
    std::atomic<long long> max_post{0};
    std::atomic<long long> last_post_at{0};
    std::atomic<long long> last_topic_at{0};

    std::atomic<long long> last_snapshot_ms{0};
    std::atomic<long long> last_meta_ms{0};
    std::atomic<long long> last_post_ms{0};
    std::atomic<long long> last_attempt_ms{0};
    std::atomic<long long> last_ok_ms{0};
    std::atomic<long long> last_error_ms{0};

    std::atomic<long long> last_restore_ok_ms{0};
    std::atomic<long long> last_restore_error_ms{0};
    std::atomic<long long> last_restore_ms_taken{0};
    std::atomic<long long> last_restore_bytes{0};
    std::atomic<long long> last_restore_posts{0};
    std::atomic<long long> last_restore_topics{0};

    std::atomic<long long> last_sync_ok_ms{0};
    std::atomic<long long> last_sync_error_ms{0};
    std::atomic<long long> last_sync_ms_taken{0};
    std::atomic<long long> last_sync_bytes{0};
    std::atomic<long long> last_sync_posts{0};
    std::atomic<long long> last_sync_topics{0};

    std::atomic<long long> last_snapshot_ok_ms{0};
    std::atomic<long long> last_snapshot_error_ms{0};
    std::atomic<long long> last_snapshot_ms_taken{0};
    std::atomic<long long> last_snapshot_bytes{0};

    std::atomic<long long> last_upload_ok_ms{0};
    std::atomic<long long> last_upload_error_ms{0};
    std::atomic<long long> last_upload_ms_taken{0};
    std::atomic<long long> last_upload_bytes{0};

    std::atomic<long long> last_manifest_ok_ms{0};
    std::atomic<long long> last_manifest_error_ms{0};
    std::atomic<long long> last_manifest_ms_taken{0};
    std::atomic<long long> last_manifest_bytes{0};

    std::atomic<long long> last_backup_ok_ms{0};
    std::atomic<long long> last_backup_error_ms{0};
    std::atomic<long long> last_backup_ms_taken{0};
    std::atomic<long long> last_backup_bytes{0};

    std::mutex err_mu;
    std::string last_error;
    std::mutex restore_err_mu;
    std::string last_restore_error;
    std::mutex sync_err_mu;
    std::string last_sync_error;
    std::mutex snapshot_err_mu;
    std::string last_snapshot_error;
    std::mutex upload_err_mu;
    std::string last_upload_error;
    std::mutex manifest_err_mu;
    std::string last_manifest_error;
    std::mutex backup_err_mu;
    std::string last_backup_error;

    bool open(const std::string& path);
    void close();
    sqlite3* read_handle();

    void exec(const char* sql);
    sqlite3_stmt* prep_locked(const char* sql);
    void load_meta();
    void save_meta();
    void update_counts();

    bool topic_is_done(long long id);
    void mark_topic_done(long long id, int pages, long long replies);
    void mark_topics_done(const std::vector<std::pair<long long, int>>& ids);
    long long insert_posts(const std::vector<Post>& posts);
    void set_topic_meta(long long id, long long replies, long long views,
                        const std::string& title,
                        const std::string& last_post_at);
    std::vector<TopicRef> load_topics(int limit, bool force);
    long long topic_page_count(long long id);

    long long post_count();
    long long topic_count();
    long long done_count();
    long long pending_count();
    bool has_topic(long long id);
    bool has_post(long long id);

    void set_last_post_at(long long v);
    void set_last_topic_at(long long v);
    void set_last_error(const std::string& e);
    void set_last_restore_error(const std::string& e);
    void set_last_sync_error(const std::string& e);
    void set_last_snapshot_error(const std::string& e);
    void set_last_upload_error(const std::string& e);
    void set_last_manifest_error(const std::string& e);
    void set_last_backup_error(const std::string& e);

    std::string get_last_error();
    std::string get_last_restore_error();
    std::string get_last_sync_error();
    std::string get_last_snapshot_error();
    std::string get_last_upload_error();
    std::string get_last_manifest_error();
    std::string get_last_backup_error();
};

extern CatDb DB;
