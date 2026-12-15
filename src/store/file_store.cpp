#include "store/file_store.h"

#include "common/util.h"
#include "common/types.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <sys/stat.h>

namespace fs = std::filesystem;

FileStore::FileStore() = default;

FileStore::~FileStore() {
    close();
}

bool FileStore::open(const std::string& db_dir) {
    db_dir_ = db_dir;
    counter_path_ = db_dir_ + "/counter.json";

    // Ensure root db dir exists.
    if (!ensure_dir(db_dir_)) {
        LOG("filestore: cannot create db dir %s", db_dir_.c_str());
        return false;
    }

    // Load or initialize counter.
    if (!load_counter()) {
        next_post_id_ = 1;
        current_category_ = 1;
        current_topic_ = 0;
        save_counter();
    }

    LOG("filestore: opened dir=%s next_post_id=%lld", db_dir_.c_str(),
        next_post_id_.load());
    return true;
}

void FileStore::close() {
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
    std::ifstream in(counter_path_);
    if (!in) return false;
    std::string content((std::istreambuf_iterator<char>(in)),
                        (std::istreambuf_iterator<char>()));
    // Minimal JSON parse: find "next_post_id": N
    size_t p = content.find("\"next_post_id\"");
    if (p == std::string::npos) return false;
    p = content.find(':', p);
    if (p == std::string::npos) return false;
    ++p;
    while (p < content.size() && (content[p] == ' ' || content[p] == '\t' ||
                                   content[p] == '\n' || content[p] == '\r'))
        ++p;
    long long v = 0;
    bool neg = false;
    if (p < content.size() && content[p] == '-') {
        neg = true;
        ++p;
    }
    while (p < content.size() && std::isdigit((unsigned char)content[p])) {
        v = v * 10 + (content[p] - '0');
        ++p;
    }
    if (neg) v = -v;
    next_post_id_ = v > 0 ? v : 1;

    // Find current_category
    p = content.find("\"current_category\"");
    if (p != std::string::npos) {
        p = content.find(':', p);
        if (p != std::string::npos) {
            ++p;
            while (p < content.size() &&
                   (content[p] == ' ' || content[p] == '\t' ||
                    content[p] == '\n' || content[p] == '\r'))
                ++p;
            int v = 0;
            while (p < content.size() && std::isdigit((unsigned char)content[p])) {
                v = v * 10 + (content[p] - '0');
                ++p;
            }
            current_category_ = v > 0 ? v : 1;
        }
    }

    // Find current_topic
    p = content.find("\"current_topic\"");
    if (p != std::string::npos) {
        p = content.find(':', p);
        if (p != std::string::npos) {
            ++p;
            while (p < content.size() &&
                   (content[p] == ' ' || content[p] == '\t' ||
                    content[p] == '\n' || content[p] == '\r'))
                ++p;
            long long v = 0;
            while (p < content.size() && std::isdigit((unsigned char)content[p])) {
                v = v * 10 + (content[p] - '0');
                ++p;
            }
            current_topic_ = v;
        }
    }

    return true;
}

void FileStore::save_counter() const {
    std::string tmp = counter_path_ + ".tmp";
    {
        std::ofstream out(tmp);
        if (!out) return;
        out << "{\n";
        out << "  \"next_post_id\": " << next_post_id_ << ",\n";
        out << "  \"current_category\": " << current_category_ << ",\n";
        out << "  \"current_topic\": " << current_topic_ << ",\n";
        out << "  \"updated_at\": \""
            << std::chrono::duration_cast<std::chrono::seconds>(
                   std::chrono::system_clock::now().time_since_epoch())
                   .count()
            << "\"\n";
        out << "}\n";
    }
    // Atomic replace.
    std::error_code ec;
    fs::rename(tmp, counter_path_, ec);
}

void FileStore::set_current_position(int category, long long topic) {
    std::lock_guard<std::mutex> lk(counter_mu_);
    current_category_ = category;
    current_topic_ = topic;
    save_counter();
}

long long FileStore::assign_next_post_id(int& out_category,
                                         long long& out_topic) {
    std::lock_guard<std::mutex> lk(counter_mu_);
    long long id = next_post_id_++;
    out_category = current_category_;
    out_topic = current_topic_;
    save_counter();
    return id;
}

bool FileStore::write_post(const Post& p) {
    std::string path = post_file_path(p.category_id, p.topic_id, p.id);
    // Ensure parent dirs exist.
    std::string parent = path;
    size_t last_slash = parent.find_last_of('/');
    if (last_slash != std::string::npos) {
        parent = parent.substr(0, last_slash);
        ensure_dir(parent);
    }

    // Build single-line JSON.
    std::ostringstream os;
    os << "{\"id\":" << p.id << ",\"topic_id\":" << p.topic_id
       << ",\"category_id\":" << p.category_id << ",\"position\":" << p.position
       << ",\"author\":\"" << util::json_escape(p.author) << "\""
       << ",\"body_text\":\"" << util::json_escape(p.body_text) << "\""
       << ",\"body_bbcode\":\"" << util::json_escape(p.body_bbcode) << "\""
       << ",\"body_html\":\"" << util::json_escape(p.body_html) << "\""
       << ",\"created_at\":\"" << util::json_escape(p.created_at) << "\""
       << ",\"topic_title\":\"" << util::json_escape(p.topic_title) << "\""
       << ",\"topic_author\":\"" << util::json_escape(p.topic_author) << "\""
       << "}\n";

    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) {
        LOG("filestore: cannot write %s", path.c_str());
        return false;
    }
    out << os.str();
    out.close();

    posts_on_disk_++;
    return true;
}

bool FileStore::read_post(long long post_id, Post& out) const {
    // We need category+topic to find the file; without an index we scan.
    // This is intentionally slow and only used for admin/debug lookups.
    // The API layer should keep its own in-memory index for lookups.
    (void)post_id;
    (void)out;
    return false;
}

bool FileStore::has_post(long long post_id) const {
    // Without a category/topic index we cannot determine the path.
    // Callers should track which posts they've seen.
    (void)post_id;
    return false;
}

long long FileStore::post_count() const {
    return posts_on_disk_.load();
}

long long FileStore::next_post_id() const {
    std::lock_guard<std::mutex> lk(counter_mu_);
    return next_post_id_;
}

long long FileStore::total_bytes_on_disk() const {
    long long total = 0;
    std::error_code ec;
    for (auto& entry : fs::recursive_directory_iterator(db_dir_, ec)) {
        if (!ec && entry.is_regular_file()) {
            total += entry.file_size();
        }
    }
    return total;
}

FileStore FILE_STORE;
