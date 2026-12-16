#include "common/types.h"
#include "common/util.h"
#include "store/file_store.h"

#include <algorithm>
#include <chrono>

Coordinator::Coordinator() = default;
Coordinator::~Coordinator() { stop(); }

bool Coordinator::start() {
    std::lock_guard<std::mutex> lk(mu_);
    if (running_) return true;
    running_ = true;
    stopped_ = false;
    checkpoint_id_ = std::max(CFG.start_post_id, FILE_STORE.next_post_id());
    next_id_ = checkpoint_id_;
    max_id_ = CFG.max_post_id;
    current_category_ = 0;
    current_topic_ = 0;
    in_flight_.clear();
    retry_queue_.clear();
    retry_attempts_.clear();
    retry_due_.clear();
    completed_ids_.clear();
    LOG("coordinator: started next_id=%lld max_id=%lld",
        next_id_, max_id_);
    return true;
}

void Coordinator::stop() {
    std::lock_guard<std::mutex> lk(mu_);
    running_ = false;
    stopped_ = true;
    cv_.notify_all();
}

bool Coordinator::next_job(Job& job) {
    constexpr long long MAX_CHECKPOINT_GAP = 10000;
    std::unique_lock<std::mutex> lk(mu_);

    while (running_) {
        const auto now = Clock::now();
        auto retry = std::find_if(retry_queue_.begin(), retry_queue_.end(),
            [&](long long id) {
                auto it = retry_due_.find(id);
                return it == retry_due_.end() || it->second <= now;
            });

        if (retry != retry_queue_.end()) {
            const long long id = *retry;
            retry_queue_.erase(retry);
            retry_due_.erase(id);
            job.post_id = id;
            job.category = current_category_;
            job.topic = current_topic_;
            job.page = 1;
            job.attempts = retry_attempts_[id];
            in_flight_[id] = true;
            return true;
        }

        const bool ids_remain = max_id_ == 0 || next_id_ <= max_id_;
        if (ids_remain && next_id_ - checkpoint_id_ <= MAX_CHECKPOINT_GAP) {
            job.post_id = next_id_++;
            job.category = current_category_;
            job.topic = current_topic_;
            job.page = 1;
            job.attempts = 0;
            in_flight_[job.post_id] = true;
            return true;
        }

        if (!ids_remain && retry_queue_.empty() && in_flight_.empty()) {
            stopped_ = true;
            running_ = false;
            cv_.notify_all();
            return false;
        }

        if (retry_queue_.empty()) {
            cv_.wait(lk);
            continue;
        }

        auto earliest = Clock::time_point::max();
        for (long long id : retry_queue_) {
            const auto it = retry_due_.find(id);
            if (it != retry_due_.end()) earliest = std::min(earliest, it->second);
        }
        if (earliest == Clock::time_point::max()) {
            cv_.wait(lk);
        } else {
            cv_.wait_until(lk, earliest);
        }
    }
    return false;
}

void Coordinator::report_done(long long post_id, int category,
                              long long topic) {
    std::lock_guard<std::mutex> lk(mu_);
    in_flight_.erase(post_id);
    retry_attempts_.erase(post_id);
    retry_due_.erase(post_id);
    if (category > 0) current_category_ = category;
    if (topic > 0) current_topic_ = topic;

    if (post_id >= checkpoint_id_) completed_ids_.insert(post_id);
    while (completed_ids_.erase(checkpoint_id_) > 0) ++checkpoint_id_;

    // These setters update memory only; the syncer writes the checkpoint
    // at its normal cadence after uploading all corresponding post files.
    FILE_STORE.set_current_position(current_category_, current_topic_);
    FILE_STORE.set_next_post_id(checkpoint_id_);
    cv_.notify_all();
}

void Coordinator::report_fail(long long post_id, long status) {
    std::lock_guard<std::mutex> lk(mu_);
    in_flight_.erase(post_id);

    const int attempts = ++retry_attempts_[post_id];
    int delay_seconds = std::min(300, 1 << std::min(attempts, 8));
    if (status == 429) delay_seconds = 300;
    else if (status == 401 || status == 403 || status == 407)
        delay_seconds = 600;

    retry_due_[post_id] = Clock::now() + std::chrono::seconds(delay_seconds);
    if (std::find(retry_queue_.begin(), retry_queue_.end(), post_id) ==
        retry_queue_.end() && retry_queue_.size() < 10000)
        retry_queue_.push_back(post_id);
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
