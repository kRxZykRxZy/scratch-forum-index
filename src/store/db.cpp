#include "store/db.h"

#include "common/util.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <string>

static long long now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               Clock::now().time_since_epoch()).count();
}

static void set_str(std::mutex& mu, std::string& dst, const std::string& v) {
    std::lock_guard<std::mutex> lk(mu);
    dst = v;
}

static long long epoch_from_iso(const std::string& s) {
    int y = 0, mo = 0, d = 0, h = 0, mi = 0, se = 0;
    if (std::sscanf(s.c_str(), "%d-%d-%d %d:%d:%d",
                    &y, &mo, &d, &h, &mi, &se) != 6)
        return 0;
    std::tm tm{};
    tm.tm_year = y - 1900;
    tm.tm_mon = mo - 1;
    tm.tm_mday = d;
    tm.tm_hour = h;
    tm.tm_min = mi;
    tm.tm_sec = se;
    return (long long)timegm(&tm);
}

static const char* kSchema = R"SQL(
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS posts(
  id INTEGER PRIMARY KEY,
  topic_id INTEGER NOT NULL,
  category_id INTEGER,
  position INTEGER,
  author TEXT,
  body_text TEXT,
  body_bbcode TEXT,
  body_html TEXT,
  created_at TEXT,
  topic_title TEXT,
  topic_author TEXT
);
CREATE INDEX IF NOT EXISTS idx_posts_topic ON posts(topic_id);
CREATE INDEX IF NOT EXISTS idx_posts_created ON posts(created_at);
CREATE TABLE IF NOT EXISTS topics(
  id INTEGER PRIMARY KEY,
  category_id INTEGER,
  title TEXT,
  author TEXT,
  replies INTEGER,
  views INTEGER,
  last_post_at TEXT,
  pages INTEGER,
  first_seen_ms INTEGER,
  last_seen_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_topics_replies ON topics(replies DESC);
CREATE TABLE IF NOT EXISTS topic_done(
  topic_id INTEGER PRIMARY KEY,
  pages INTEGER,
  replies INTEGER,
  done_ms INTEGER
);
CREATE TABLE IF NOT EXISTS topic_pages(
  topic_id INTEGER,
  page INTEGER,
  post_count INTEGER,
  done_ms INTEGER,
  PRIMARY KEY(topic_id, page)
);
)SQL";

void CatDb::exec(const char* sql) {
    std::lock_guard<std::mutex> lk(mu);
    char* err = nullptr;
    if (sqlite3_exec(w, sql, nullptr, nullptr, &err) != SQLITE_OK) {
        LOG("db[%d] exec failed: %.180s (%s)", id, sql, err ? err : "?");
        sqlite3_free(err);
    }
}

sqlite3_stmt* CatDb::prep_locked(const char* sql) {
    auto it = stmts.find(sql);
    if (it != stmts.end()) {
        sqlite3_reset(it->second);
        sqlite3_clear_bindings(it->second);
        return it->second;
    }
    sqlite3_stmt* st = nullptr;
    if (sqlite3_prepare_v2(w, sql, -1, &st, nullptr) != SQLITE_OK) {
        LOG("db[%d] prepare failed: %.180s (%s)", id, sql, sqlite3_errmsg(w));
        return nullptr;
    }
    stmts[sql] = st;
    return st;
}

bool CatDb::open(const std::string& p) {
    close();
    path = p;
    if (sqlite3_open_v2(path.c_str(), &w,
                        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE |
                            SQLITE_OPEN_NOMUTEX,
                        nullptr) != SQLITE_OK) {
        LOG("db[%d] open failed: %s", id, sqlite3_errmsg(w));
        if (w) { sqlite3_close(w); w = nullptr; }
        return false;
    }
    sqlite3_busy_timeout(w, 5000);
    exec("PRAGMA journal_mode=WAL");
    exec(CFG.sqlite_sync_off ? "PRAGMA synchronous=OFF"
                             : "PRAGMA synchronous=NORMAL");
    exec("PRAGMA temp_store=MEMORY");
    exec("PRAGMA cache_size=-16000");
    exec("PRAGMA mmap_size=67108864");
    exec("PRAGMA wal_autocheckpoint=2000");
    exec(kSchema);

    if (sqlite3_open_v2(path.c_str(), &r,
                        SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX,
                        nullptr) != SQLITE_OK) {
        if (r) { sqlite3_close(r); r = nullptr; }
    } else {
        sqlite3_busy_timeout(r, 5000);
    }

    load_meta();
    update_counts();
    dirty = false;
    return true;
}

void CatDb::close() {
    std::lock_guard<std::mutex> lk(mu);
    for (auto& kv : stmts) sqlite3_finalize(kv.second);
    stmts.clear();
    if (r) { sqlite3_close(r); r = nullptr; }
    if (w) { sqlite3_close(w); w = nullptr; }
}

sqlite3* CatDb::read_handle() {
    std::lock_guard<std::mutex> lk(mu);
    return r;
}

void CatDb::load_meta() {
    std::lock_guard<std::mutex> lk(mu);
    std::unordered_map<std::string, std::string> m;
    sqlite3_stmt* st = prep_locked("SELECT key,value FROM meta");
    if (st) {
        while (sqlite3_step(st) == SQLITE_ROW) {
            const char* k = (const char*)sqlite3_column_text(st, 0);
            const char* v = (const char*)sqlite3_column_text(st, 1);
            if (k) m[k] = v ? v : "";
        }
        sqlite3_reset(st);
    }
    auto num = [&](const char* k) {
        auto it = m.find(k);
        return it == m.end() ? 0LL : std::atoll(it->second.c_str());
    };
    auto str = [&](const char* k) {
        auto it = m.find(k);
        return it == m.end() ? std::string() : it->second;
    };
    posts = num("posts");
    topics = num("topics");
    done = num("done");
    pending = num("pending");
    known = num("known");
    max_topic = num("max_topic");
    max_post = num("max_post");
    last_post_at = num("last_post_at");
    last_topic_at = num("last_topic_at");
    snapshot_ok = str("snapshot_ok") == "1";
    last_snapshot_ms = num("last_snapshot_ms");
    last_meta_ms = num("last_meta_ms");
    last_post_ms = num("last_post_ms");
    last_attempt_ms = num("last_attempt_ms");
    last_ok_ms = num("last_ok_ms");
    last_error_ms = num("last_error_ms");
    last_error = str("last_error");

    last_restore_ok_ms = num("last_restore_ok_ms");
    last_restore_error_ms = num("last_restore_error_ms");
    last_restore_ms_taken = num("last_restore_ms_taken");
    last_restore_bytes = num("last_restore_bytes");
    last_restore_posts = num("last_restore_posts");
    last_restore_topics = num("last_restore_topics");
    last_restore_error = str("last_restore_error");

    last_sync_ok_ms = num("last_sync_ok_ms");
    last_sync_error_ms = num("last_sync_error_ms");
    last_sync_ms_taken = num("last_sync_ms_taken");
    last_sync_bytes = num("last_sync_bytes");
    last_sync_posts = num("last_sync_posts");
    last_sync_topics = num("last_sync_topics");
    last_sync_error = str("last_sync_error");

    last_snapshot_ok_ms = num("last_snapshot_ok_ms");
    last_snapshot_error_ms = num("last_snapshot_error_ms");
    last_snapshot_ms_taken = num("last_snapshot_ms_taken");
    last_snapshot_bytes = num("last_snapshot_bytes");
    last_snapshot_error = str("last_snapshot_error");

    last_upload_ok_ms = num("last_upload_ok_ms");
    last_upload_error_ms = num("last_upload_error_ms");
    last_upload_ms_taken = num("last_upload_ms_taken");
    last_upload_bytes = num("last_upload_bytes");
    last_upload_error = str("last_upload_error");

    last_manifest_ok_ms = num("last_manifest_ok_ms");
    last_manifest_error_ms = num("last_manifest_error_ms");
    last_manifest_ms_taken = num("last_manifest_ms_taken");
    last_manifest_bytes = num("last_manifest_bytes");
    last_manifest_error = str("last_manifest_error");

    last_backup_ok_ms = num("last_backup_ok_ms");
    last_backup_error_ms = num("last_backup_error_ms");
    last_backup_ms_taken = num("last_backup_ms_taken");
    last_backup_bytes = num("last_backup_bytes");
    last_backup_error = str("last_backup_error");
}

void CatDb::save_meta() {
    std::lock_guard<std::mutex> lk(mu);
    sqlite3_stmt* st = prep_locked(
        "INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)");
    if (!st) return;
    auto put = [&](const char* k, const std::string& v) {
        sqlite3_bind_text(st, 1, k, -1, SQLITE_STATIC);
        sqlite3_bind_text(st, 2, v.c_str(), -1, SQLITE_STATIC);
        sqlite3_step(st);
        sqlite3_reset(st);
        sqlite3_clear_bindings(st);
    };
    auto putn = [&](const char* k, long long v) {
        put(k, std::to_string(v));
    };
    putn("posts", posts.load());
    putn("topics", topics.load());
    putn("done", done.load());
    putn("pending", pending.load());
    putn("known", known.load());
    putn("max_topic", max_topic.load());
    putn("max_post", max_post.load());
    putn("last_post_at", last_post_at.load());
    putn("last_topic_at", last_topic_at.load());
    put("snapshot_ok", snapshot_ok ? "1" : "0");
    putn("last_snapshot_ms", last_snapshot_ms.load());
    putn("last_meta_ms", last_meta_ms.load());
    putn("last_post_ms", last_post_ms.load());
    putn("last_attempt_ms", last_attempt_ms.load());
    putn("last_ok_ms", last_ok_ms.load());
    putn("last_error_ms", last_error_ms.load());
    put("last_error", get_last_error());
    putn("last_restore_ok_ms", last_restore_ok_ms.load());
    putn("last_restore_error_ms", last_restore_error_ms.load());
    putn("last_restore_ms_taken", last_restore_ms_taken.load());
    putn("last_restore_bytes", last_restore_bytes.load());
    putn("last_restore_posts", last_restore_posts.load());
    putn("last_restore_topics", last_restore_topics.load());
    put("last_restore_error", get_last_restore_error());
    putn("last_sync_ok_ms", last_sync_ok_ms.load());
    putn("last_sync_error_ms", last_sync_error_ms.load());
    putn("last_sync_ms_taken", last_sync_ms_taken.load());
    putn("last_sync_bytes", last_sync_bytes.load());
    putn("last_sync_posts", last_sync_posts.load());
    putn("last_sync_topics", last_sync_topics.load());
    put("last_sync_error", get_last_sync_error());
    putn("last_snapshot_ok_ms", last_snapshot_ok_ms.load());
    putn("last_snapshot_error_ms", last_snapshot_error_ms.load());
    putn("last_snapshot_ms_taken", last_snapshot_ms_taken.load());
    putn("last_snapshot_bytes", last_snapshot_bytes.load());
    put("last_snapshot_error", get_last_snapshot_error());
    putn("last_upload_ok_ms", last_upload_ok_ms.load());
    putn("last_upload_error_ms", last_upload_error_ms.load());
    putn("last_upload_ms_taken", last_upload_ms_taken.load());
    putn("last_upload_bytes", last_upload_bytes.load());
    put("last_upload_error", get_last_upload_error());
    putn("last_manifest_ok_ms", last_manifest_ok_ms.load());
    putn("last_manifest_error_ms", last_manifest_error_ms.load());
    putn("last_manifest_ms_taken", last_manifest_ms_taken.load());
    putn("last_manifest_bytes", last_manifest_bytes.load());
    put("last_manifest_error", get_last_manifest_error());
    putn("last_backup_ok_ms", last_backup_ok_ms.load());
    putn("last_backup_error_ms", last_backup_error_ms.load());
    putn("last_backup_ms_taken", last_backup_ms_taken.load());
    putn("last_backup_bytes", last_backup_bytes.load());
    put("last_backup_error", get_last_backup_error());
}

void CatDb::update_counts() {
    std::lock_guard<std::mutex> lk(mu);
    auto scalar = [&](const char* sql) -> long long {
        sqlite3_stmt* st = prep_locked(sql);
        if (!st) return 0;
        long long v = 0;
        if (sqlite3_step(st) == SQLITE_ROW) v = sqlite3_column_int64(st, 0);
        sqlite3_reset(st);
        return v;
    };
    posts = scalar("SELECT COUNT(*) FROM posts");
    topics = scalar("SELECT COUNT(*) FROM topics");
    done = scalar("SELECT COUNT(*) FROM topic_done");
    pending = std::max(0LL, topics.load() - done.load());
    known = topics.load();
    max_post = scalar("SELECT COALESCE(MAX(id),0) FROM posts");
    max_topic = scalar("SELECT COALESCE(MAX(id),0) FROM topics");
    last_post_at = scalar(
        "SELECT COALESCE(MAX(CAST(strftime('%s',created_at) AS INTEGER)),0) "
        "FROM posts");
    last_topic_at = scalar(
        "SELECT COALESCE(MAX(CAST(strftime('%s',last_post_at) AS INTEGER)),0) "
        "FROM topics");
    STATS.total = posts.load();
    STATS.topics_done = done.load();
    STATS.pending_topics = pending.load();
}

bool CatDb::topic_is_done(long long id) {
    std::lock_guard<std::mutex> lk(mu);
    sqlite3_stmt* st = prep_locked(
        "SELECT 1 FROM topic_done WHERE topic_id=?");
    if (!st) return false;
    sqlite3_bind_int64(st, 1, id);
    bool found = sqlite3_step(st) == SQLITE_ROW;
    sqlite3_reset(st);
    return found;
}

void CatDb::mark_topic_done(long long id, int pages, long long replies) {
    std::lock_guard<std::mutex> lk(mu);
    sqlite3_stmt* st = prep_locked(
        "INSERT OR IGNORE INTO topic_done(topic_id,pages,replies,done_ms) "
        "VALUES(?,?,?,?)");
    if (!st) return;
    sqlite3_bind_int64(st, 1, id);
    sqlite3_bind_int(st, 2, pages);
    sqlite3_bind_int64(st, 3, replies);
    sqlite3_bind_int64(st, 4, now_ms());
    sqlite3_step(st);
    bool inserted = sqlite3_changes(w) > 0;
    sqlite3_reset(st);
    if (!inserted) {
        sqlite3_stmt* up = prep_locked(
            "UPDATE topic_done SET pages=?,replies=?,done_ms=? "
            "WHERE topic_id=?");
        if (up) {
            sqlite3_bind_int(up, 1, pages);
            sqlite3_bind_int64(up, 2, replies);
            sqlite3_bind_int64(up, 3, now_ms());
            sqlite3_bind_int64(up, 4, id);
            sqlite3_step(up);
            sqlite3_reset(up);
        }
    } else {
        done++;
        if (pending > 0) pending--;
        STATS.topics_done++;
    }
    STATS.pending_topics = pending.load();
    dirty = true;
}

void CatDb::mark_topics_done(
        const std::vector<std::pair<long long, int>>& ids) {
    if (ids.empty()) return;
    std::lock_guard<std::mutex> lk(mu);
    sqlite3_exec(w, "BEGIN IMMEDIATE", nullptr, nullptr, nullptr);
    sqlite3_stmt* st = prep_locked(
        "INSERT OR IGNORE INTO topic_done(topic_id,pages,replies,done_ms) "
        "VALUES(?,?,?,?)");
    long long inserted = 0;
    if (st) {
        for (auto& p : ids) {
            sqlite3_bind_int64(st, 1, p.first);
            sqlite3_bind_int(st, 2, p.second);
            sqlite3_bind_int64(st, 3, 0);
            sqlite3_bind_int64(st, 4, now_ms());
            sqlite3_step(st);
            if (sqlite3_changes(w) > 0) inserted++;
            sqlite3_reset(st);
            sqlite3_clear_bindings(st);
        }
    }
    sqlite3_exec(w, "COMMIT", nullptr, nullptr, nullptr);
    done += inserted;
    pending = std::max(0LL, pending.load() - inserted);
    dirty = true;
}

long long CatDb::insert_posts(const std::vector<Post>& posts_in) {
    if (posts_in.empty()) return 0;
    std::lock_guard<std::mutex> lk(mu);
    sqlite3_exec(w, "BEGIN IMMEDIATE", nullptr, nullptr, nullptr);
    sqlite3_stmt* st = prep_locked(
        "INSERT OR IGNORE INTO posts(id,topic_id,category_id,position,author,"
        "body_text,body_bbcode,body_html,created_at,topic_title,topic_author) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?)");
    long long inserted = 0;
    long long max_id = max_post.load();
    long long max_created = last_post_at.load();
    if (st) {
        for (const auto& p : posts_in) {
            sqlite3_bind_int64(st, 1, p.id);
            sqlite3_bind_int64(st, 2, p.topic_id);
            sqlite3_bind_int(st, 3, p.category_id);
            sqlite3_bind_int(st, 4, p.position);
            sqlite3_bind_text(st, 5, p.author.c_str(), -1, SQLITE_STATIC);
            sqlite3_bind_text(st, 6, p.body_text.c_str(), -1, SQLITE_STATIC);
            sqlite3_bind_text(st, 7, p.body_bbcode.c_str(), -1, SQLITE_STATIC);
            sqlite3_bind_text(st, 8, p.body_html.c_str(), -1, SQLITE_STATIC);
            sqlite3_bind_text(st, 9, p.created_at.c_str(), -1, SQLITE_STATIC);
            sqlite3_bind_text(st, 10, p.topic_title.c_str(), -1, SQLITE_STATIC);
            sqlite3_bind_text(st, 11, p.topic_author.c_str(), -1, SQLITE_STATIC);
            sqlite3_step(st);
            if (sqlite3_changes(w) > 0) {
                inserted++;
                max_id = std::max(max_id, p.id);
                max_created = std::max(max_created,
                                       epoch_from_iso(p.created_at));
            }
            sqlite3_reset(st);
            sqlite3_clear_bindings(st);
        }
    }
    sqlite3_exec(w, "COMMIT", nullptr, nullptr, nullptr);
    if (inserted) {
        this->posts += inserted;
        STATS.total += inserted;
        max_post = max_id;
        if (max_created > 0) last_post_at = max_created;
        // Record per-category post counts for PPS breakdown
        std::unordered_map<int, long long> per_cat;
        for (const auto& p : posts_in)
            per_cat[p.category_id] += 1;
        for (auto& kv : per_cat)
            STATS.record_cat_posts(kv.first, kv.second);
        post_dirty = true;
        dirty = true;
    }
    return inserted;
}

void CatDb::set_topic_meta(long long id, long long replies, long long views,
                           const std::string& title,
                           const std::string& last_post_at) {
    std::lock_guard<std::mutex> lk(mu);
    sqlite3_stmt* st = prep_locked(
        "INSERT OR IGNORE INTO topics(id,category_id,title,replies,views,"
        "last_post_at,first_seen_ms,last_seen_ms) VALUES(?,?,?,?,?,?,?,?)");
    if (!st) return;
    sqlite3_bind_int64(st, 1, id);
    sqlite3_bind_int(st, 2, this->id);
    sqlite3_bind_text(st, 3, title.c_str(), -1, SQLITE_STATIC);
    sqlite3_bind_int64(st, 4, replies);
    sqlite3_bind_int64(st, 5, views);
    sqlite3_bind_text(st, 6, last_post_at.c_str(), -1, SQLITE_STATIC);
    sqlite3_bind_int64(st, 7, now_ms());
    sqlite3_bind_int64(st, 8, now_ms());
    sqlite3_step(st);
    const bool inserted = sqlite3_changes(w) > 0;
    sqlite3_reset(st);
    sqlite3_stmt* up = prep_locked(
        "UPDATE topics SET replies=?,views=?,title=?,last_post_at=?,"
        "last_seen_ms=? WHERE id=?");
    if (up) {
        sqlite3_bind_int64(up, 1, replies);
        sqlite3_bind_int64(up, 2, views);
        sqlite3_bind_text(up, 3, title.c_str(), -1, SQLITE_STATIC);
        sqlite3_bind_text(up, 4, last_post_at.c_str(), -1, SQLITE_STATIC);
        sqlite3_bind_int64(up, 5, now_ms());
        sqlite3_bind_int64(up, 6, id);
        sqlite3_step(up);
        sqlite3_reset(up);
    }
    if (inserted) {
        topics++;
        pending++;
        STATS.pending_topics = pending.load();
    }
    long long ts = epoch_from_iso(last_post_at);
    if (ts > last_topic_at) last_topic_at = ts;
    max_topic = std::max(max_topic.load(), id);
    dirty = true;
}

std::vector<TopicRef> CatDb::load_topics(int limit, bool force) {
    std::lock_guard<std::mutex> lk(mu);
    std::vector<TopicRef> out;
    const char* sql = force
        ? "SELECT id,replies,views,title,last_post_at FROM topics "
          "ORDER BY replies DESC, id DESC LIMIT ?"
        : "SELECT id,replies,views,title,last_post_at FROM topics "
          "WHERE id NOT IN (SELECT topic_id FROM topic_done) "
          "ORDER BY replies DESC, id DESC LIMIT ?";
    sqlite3_stmt* st = prep_locked(sql);
    if (!st) return out;
    sqlite3_bind_int(st, 1, limit);
    while (sqlite3_step(st) == SQLITE_ROW) {
        TopicRef t;
        t.id = sqlite3_column_int64(st, 0);
        t.replies = sqlite3_column_int64(st, 1);
        t.views = sqlite3_column_int64(st, 2);
        const char* title = (const char*)sqlite3_column_text(st, 3);
        const char* last = (const char*)sqlite3_column_text(st, 4);
        t.title = title ? title : "";
        t.last_post_at = last ? last : "";
        out.push_back(std::move(t));
    }
    sqlite3_reset(st);
    return out;
}

long long CatDb::topic_page_count(long long id) {
    std::lock_guard<std::mutex> lk(mu);
    sqlite3_stmt* st = prep_locked(
        "SELECT pages FROM topic_done WHERE topic_id=?");
    if (!st) return 0;
    sqlite3_bind_int64(st, 1, id);
    long long pages = 0;
    if (sqlite3_step(st) == SQLITE_ROW) pages = sqlite3_column_int64(st, 0);
    sqlite3_reset(st);
    return pages;
}

long long CatDb::post_count() { return posts.load(); }
long long CatDb::topic_count() { return topics.load(); }
long long CatDb::done_count() { return done.load(); }
long long CatDb::pending_count() { return pending.load(); }

bool CatDb::has_topic(long long id) {
    std::lock_guard<std::mutex> lk(mu);
    sqlite3_stmt* st = prep_locked("SELECT 1 FROM topics WHERE id=?");
    if (!st) return false;
    sqlite3_bind_int64(st, 1, id);
    bool found = sqlite3_step(st) == SQLITE_ROW;
    sqlite3_reset(st);
    return found;
}

bool CatDb::has_post(long long id) {
    std::lock_guard<std::mutex> lk(mu);
    sqlite3_stmt* st = prep_locked("SELECT 1 FROM posts WHERE id=?");
    if (!st) return false;
    sqlite3_bind_int64(st, 1, id);
    bool found = sqlite3_step(st) == SQLITE_ROW;
    sqlite3_reset(st);
    return found;
}

void CatDb::set_last_post_at(long long v) {
    if (v > last_post_at) last_post_at = v;
    dirty = true;
}

void CatDb::set_last_topic_at(long long v) {
    if (v > last_topic_at) last_topic_at = v;
    dirty = true;
}

void CatDb::set_last_error(const std::string& e) {
    set_str(err_mu, last_error, e);
    last_error_ms = now_ms();
    dirty = true;
}

void CatDb::set_last_restore_error(const std::string& e) {
    set_str(restore_err_mu, last_restore_error, e);
    last_restore_error_ms = now_ms();
    dirty = true;
}

void CatDb::set_last_sync_error(const std::string& e) {
    set_str(sync_err_mu, last_sync_error, e);
    last_sync_error_ms = now_ms();
    dirty = true;
}

void CatDb::set_last_snapshot_error(const std::string& e) {
    set_str(snapshot_err_mu, last_snapshot_error, e);
    last_snapshot_error_ms = now_ms();
    dirty = true;
}

void CatDb::set_last_upload_error(const std::string& e) {
    set_str(upload_err_mu, last_upload_error, e);
    last_upload_error_ms = now_ms();
    dirty = true;
}

void CatDb::set_last_manifest_error(const std::string& e) {
    set_str(manifest_err_mu, last_manifest_error, e);
    last_manifest_error_ms = now_ms();
    dirty = true;
}

void CatDb::set_last_backup_error(const std::string& e) {
    set_str(backup_err_mu, last_backup_error, e);
    last_backup_error_ms = now_ms();
    dirty = true;
}

static std::string get_str(std::mutex& mu, const std::string& v) {
    std::lock_guard<std::mutex> lk(mu);
    return v;
}

std::string CatDb::get_last_error() {
    return get_str(err_mu, last_error);
}
std::string CatDb::get_last_restore_error() {
    return get_str(restore_err_mu, last_restore_error);
}
std::string CatDb::get_last_sync_error() {
    return get_str(sync_err_mu, last_sync_error);
}
std::string CatDb::get_last_snapshot_error() {
    return get_str(snapshot_err_mu, last_snapshot_error);
}
std::string CatDb::get_last_upload_error() {
    return get_str(upload_err_mu, last_upload_error);
}
std::string CatDb::get_last_manifest_error() {
    return get_str(manifest_err_mu, last_manifest_error);
}
std::string CatDb::get_last_backup_error() {
    return get_str(backup_err_mu, last_backup_error);
}
