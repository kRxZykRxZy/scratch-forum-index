#include "common/types.h"
#include "common/util.h"
#include "store/file_store.h"

#include <chrono>
#include <deque>
#include <thread>

Coordinator::Coordinator() = default;

Coordinator::~Coordinator() {
    stop();
}

bool Coordinator::start() {
    std::lock_guard<std::mutex> lk(mu_);
    if (running_) return true;
    running_ = true;
    stopped_ = false;
    next_id_ = CFG.start_post_id > 0 ? CFG.start_post_id : 1;
    max_id_ = CFG.max_post_id;
    current_category_ = 1;
    current_topic_ = 0;
    in_flight_.clear();
    retry_queue_.clear();
    LOG("coordinator: started next_id=%lld max_id=%lld", next_id_, max_id_);
    return true;
}

void Coordinator::stop() {
    std::lock_guard<std::mutex> lk(mu_);
    running_ = false;
    stopped_ = true;
    cv_.notify_all();
}

bool Coordinator::next_job(Job& job) {
    std::lock_guard<std::mutex> lk(mu_);

    // First, try to re-dispatch a failed post from the retry queue.
    if (!retry_queue_.empty()) {
        job.post_id = retry_queue_.front();
        retry_queue_.pop_front();
        job.category = current_category_;
        job.topic = current_topic_;
        job.page = 1;
        job.attempts = 0;
        in_flight_[job.post_id] = true;
        return true;
    }

    // Check max post id limit.
    if (max_id_ > 0 && next_id_ > max_id_) {
        stopped_ = true;
        running_ = false;
        cv_.notify_all();
        return false;
    }

    // Assign the next sequential post ID.
    job.post_id = next_id_;
    job.category = current_category_;
    job.topic = current_topic_;
    job.page = 1;
    job.attempts = 0;
    in_flight_[job.post_id] = true;
    next_id_++;
    return true;
}

void Coordinator::report_done(long long post_id, int category,
                              long long topic) {
    std::lock_guard<std::mutex> lk(mu_);
    in_flight_.erase(post_id);
    current_category_ = category;
    current_topic_ = topic;
    FILE_STORE.set_current_position(category, topic);
    cv_.notify_all();
}

void Coordinator::report_fail(long long post_id) {
    std::lock_guard<std::mutex> lk(mu_);
    in_flight_.erase(post_id);
    // Re-queue for retry (bounded to prevent infinite loops on bad posts).
    if (retry_queue_.size() < 10000) {
        retry_queue_.push_back(post_id);
    }
    cv_.notify_all();
}

long long Coordinator::next_post_id() const {
    std::lock_guard<std::mutex> lk(mu_);
    return next_id_;
}

bool Coordinator::is_running() const {
    std::lock_guard<std::mutex> lk(mu_);
    return running_;
}

Coordinator COORDINATOR;
