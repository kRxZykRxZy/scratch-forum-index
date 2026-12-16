#include "store/file_store.h"

#include "common/types.h"
#include "common/util.h"

#include <algorithm>
#include <chrono>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <limits>
#include <sstream>

namespace fs = std::filesystem;

static bool json_integer(const std::string& json, const char* key,
                         long long& value) {
    const std::string needle = std::string("\"") + key + "\"";
    size_t p = json.find(needle);
    if (p == std::string::npos) return false;
    p = json.find(':', p + needle.size());
    if (p == std::string::npos) return false;
    ++p;
    while (p < json.size() &&
           std::isspace(static_cast<unsigned char>(json[p]))) ++p;
    if (p == json.size()) return false;

    bool negative = false;
    if (json[p] == '-') {
        negative = true;
        ++p;
    }
    if (p == json.size() || !std::isdigit(static_cast<unsigned char>(json[p])))
        return false;

    unsigned long long n = 0;
    while (p < json.size() &&
           std::isdigit(static_cast<unsigned char>(json[p]))) {
        const unsigned int digit = unsigned(json[p] - '0');
        if (n > (std::numeric_limits<unsigned long long>::max() - digit) / 10)
            return false;
        n = n * 10 + digit;
        ++p;
    }
    if (negative) {
        const auto max_negative =
            static_cast<unsigned long long>(
                std::numeric_limits<long long>::max()) + 1ULL;
        if (n > max_negative) return false;
        value = n == max_negative ? std::numeric_limits<long long>::min()
                                  : -static_cast<long long>(n);
    } else {
        if (n > static_cast<unsigned long long>(
                    std::numeric_limits<long long>::max())) return false;
        value = static_cast<long long>(n);
    }
    return true;
}

FileStore::FileStore() = default;
FileStore::~FileStore() { close(); }

bool FileStore::open(const std::string& db_dir) {
    db_dir_ = db_dir;
    counter_path_ = db_dir_ + "/counter.json";
    if (!ensure_dir(db_dir_)) {
        LOG("filestore: cannot create db dir %s", db_dir_.c_str());
        return false;
    }
    {
        std::error_code ec;
        fs::permissions(db_dir_, fs::perms::owner_all,
                        fs::perm_options::replace, ec);
    }
    if (!load_counter()) {
        next_post_id_ = std::max(1LL, CFG.start_post_id);
        current_category_ = 1;
        current_topic_ = 0;
        save_counter();
    }

    // Inspect local files only. Never download the remote post database.
    long long local_count = 0;
    std::error_code ec;
    for (fs::recursive_directory_iterator it(db_dir_, ec), end;
         !ec && it != end; it.increment(ec)) {
        if (ec || !it->is_regular_file(ec)) continue;
        if (it->path().extension() != ".jsonl") continue;
        try {
            const std::string stem = it->path().stem().string();
            size_t used = 0;
            const long long id = std::stoll(stem, &used);
            if (used == stem.size() && id > 0) {
                std::lock_guard<std::mutex> lk(seen_mu_);
                if (seen_post_ids_.insert(id).second) ++local_count;
            }
        } catch (...) {
            // Ignore non-standard filenames.
        }
    }
    posts_on_disk_ = local_count;
    LOG("filestore: opened dir=%s next_post_id=%lld local_posts=%lld",
        db_dir_.c_str(), next_post_id(), local_count);
    return true;
}

void FileStore::close() {
    if (counter_path_.empty()) return;
    std::lock_guard<std::mutex> lk(counter_mu_);
    save_counter();
}

std::string FileStore::post_file_path(int category, long long topic_id,
                                      long long post_id) const {
    std::ostringstream os;
    os << db_dir_ << "/" << category << "/" << topic_id << "/" << post_id
       << ".jsonl";
    return os.str();
}

bool FileStore::ensure_dir(const std::string& path) const {
    std::error_code ec;
    fs::create_directories(path, ec);
    return !ec;
}

bool FileStore::load_counter() {
    std::ifstream in(counter_path_, std::ios::binary);
    if (!in) return false;
    const std::string content((std::istreambuf_iterator<char>(in)),
                              std::istreambuf_iterator<char>());
    long long next = 0;
    if (!json_integer(content, "next_post_id", next) || next < 1)
        return false;
    long long category = 1;
    long long topic = 0;
    json_integer(content, "current_category", category);
    json_integer(content, "current_topic", topic);
    next_post_id_ = next;
    current_category_ =
        category > 0 && category <= std::numeric_limits<int>::max()
            ? static_cast<int>(category) : 1;
    current_topic_ = topic > 0 ? topic : 0;
    return true;
}

void FileStore::save_counter() const {
    if (counter_path_.empty()) return;
    const std::string tmp = counter_path_ + ".tmp";
    {
        std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
        if (!out) {
            LOG("filestore: cannot write counter temporary file");
            return;
        }
        out << "{\n"
            << "  \"next_post_id\": " << next_post_id_ << ",\n"
            << "  \"current_category\": " << current_category_ << ",\n"
            << "  \"current_topic\": " << current_topic_ << ",\n"
            << "  \"updated_at\": \""
            << std::chrono::duration_cast<std::chrono::seconds>(
                   std::chrono::system_clock::now().time_since_epoch()).count()
            << "\"\n"
            << "}\n";
        out.flush();
        if (!out.good()) {
            LOG("filestore: failed to flush counter temporary file");
            return;
        }
    }
    std::error_code ec;
    fs::rename(tmp, counter_path_, ec);
    if (ec) {
        std::error_code remove_ec;
        fs::remove(counter_path_, remove_ec);
        ec.clear();
        fs::rename(tmp, counter_path_, ec);
    }
    if (ec) LOG("filestore: counter rename failed: %s", ec.message().c_str());
}

void FileStore::set_current_position(int category, long long topic) {
    std::lock_guard<std::mutex> lk(counter_mu_);
    if (category > 0) current_category_ = category;
    if (topic > 0) current_topic_ = topic;
}

void FileStore::set_next_post_id(long long next_id) {
    if (next_id < 1) return;
    std::lock_guard<std::mutex> lk(counter_mu_);
    next_post_id_ = std::max(next_post_id_, next_id);
}

long long FileStore::assign_next_post_id(int& out_category,
                                         long long& out_topic) {
    std::lock_guard<std::mutex> lk(counter_mu_);
    const long long id = next_post_id_++;
    out_category = current_category_;
    out_topic = current_topic_;
    return id;
}

bool FileStore::restore_counter(const std::string& json) {
    long long next = 0;
    if (!json_integer(json, "next_post_id", next) || next < 1) return false;
    long long category = 1;
    long long topic = 0;
    json_integer(json, "current_category", category);
    json_integer(json, "current_topic", topic);
    std::lock_guard<std::mutex> lk(counter_mu_);
    next_post_id_ = std::max(next_post_id_, next);
    if (category > 0 && category <= std::numeric_limits<int>::max())
        current_category_ = static_cast<int>(category);
    if (topic > 0) current_topic_ = topic;
    save_counter();
    return true;
}

std::string FileStore::counter_json() const {
    std::lock_guard<std::mutex> lk(counter_mu_);
    // Keep the small local checkpoint in sync with the exact snapshot
    // published remotely. This never reads or enumerates remote post files.
    save_counter();
    std::ostringstream out;
    out << "{\n"
        << "  \"next_post_id\": " << next_post_id_ << ",\n"
        << "  \"current_category\": " << current_category_ << ",\n"
        << "  \"current_topic\": " << current_topic_ << ",\n"
        << "  \"updated_at\": \""
        << std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::system_clock::now().time_since_epoch()).count()
        << "\"\n"
        << "}\n";
    return out.str();
}

bool FileStore::write_post(const Post& p, bool* inserted) {
    if (inserted) *inserted = false;
    if (p.id <= 0 || p.category_id < 0 || p.topic_id < 0) return false;
    {
        std::lock_guard<std::mutex> lk(seen_mu_);
        if (!seen_post_ids_.insert(p.id).second) return true;
    }

    const std::string path = post_file_path(p.category_id, p.topic_id, p.id);
    const size_t slash = path.find_last_of('/');
    if (slash == std::string::npos || !ensure_dir(path.substr(0, slash))) {
        std::lock_guard<std::mutex> lk(seen_mu_);
        seen_post_ids_.erase(p.id);
        LOG("filestore: cannot create parent directory for post %lld", p.id);
        return false;
    }

    std::ostringstream os;
    os << "{\"id\":" << p.id << ",\"topic_id\":" << p.topic_id
       << ",\"category_id\":" << p.category_id << ",\"position\":" << p.position
       << ",\"author\":\"" << json_escape(p.author) << "\""
       << ",\"body_text\":\"" << json_escape(p.body_text) << "\""
       << ",\"body_bbcode\":\"" << json_escape(p.body_bbcode) << "\""
       << ",\"body_html\":\"" << json_escape(p.body_html) << "\""
       << ",\"created_at\":\"" << json_escape(p.created_at) << "\""
       << ",\"topic_title\":\"" << json_escape(p.topic_title) << "\""
       << ",\"topic_author\":\"" << json_escape(p.topic_author) << "\""
       << "}\n";

    const std::string tmp = path + ".tmp";
    {
        std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
        if (!out) {
            std::lock_guard<std::mutex> lk(seen_mu_);
            seen_post_ids_.erase(p.id);
            return false;
        }
        const std::string line = os.str();
        out.write(line.data(), static_cast<std::streamsize>(line.size()));
        out.flush();
        if (!out.good()) {
            out.close();
            std::error_code ec;
            fs::remove(tmp, ec);
            std::lock_guard<std::mutex> lk(seen_mu_);
            seen_post_ids_.erase(p.id);
            return false;
        }
    }
    std::error_code ec;
    fs::rename(tmp, path, ec);
    if (ec) {
        std::error_code remove_ec;
        fs::remove(path, remove_ec);
        ec.clear();
        fs::rename(tmp, path, ec);
    }
    if (ec) {
        std::error_code remove_ec;
        fs::remove(tmp, remove_ec);
        std::lock_guard<std::mutex> lk(seen_mu_);
        seen_post_ids_.erase(p.id);
        LOG("filestore: atomic replace failed for post %lld: %s",
            p.id, ec.message().c_str());
        return false;
    }

    posts_on_disk_.fetch_add(1, std::memory_order_relaxed);
    if (inserted) *inserted = true;
    return true;
}

bool FileStore::read_post(long long post_id, Post& out) const {
    (void)post_id;
    (void)out;
    return false;
}

bool FileStore::has_post(long long post_id) const {
    std::lock_guard<std::mutex> lk(seen_mu_);
    return seen_post_ids_.count(post_id) != 0;
}

long long FileStore::post_count() const {
    return posts_on_disk_.load(std::memory_order_relaxed);
}

long long FileStore::next_post_id() const {
    std::lock_guard<std::mutex> lk(counter_mu_);
    return next_post_id_;
}

long long FileStore::total_bytes_on_disk() const {
    long long total = 0;
    std::error_code ec;
    for (fs::recursive_directory_iterator it(db_dir_, ec), end;
         !ec && it != end; it.increment(ec)) {
        if (ec || !it->is_regular_file(ec)) continue;
        total += static_cast<long long>(it->file_size(ec));
        if (ec) ec.clear();
    }
    return total;
}

FileStore FILE_STORE;
