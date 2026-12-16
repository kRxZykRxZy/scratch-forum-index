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
    checkpoint_topic_id_ =
        std::max(CFG.start_topic_id, FILE_STORE.next_topic_id());
    next_topic_id_ = checkpoint_topic_id_;
    max_topic_id_ = CFG.max_topic_id;
    current_category_ = 0;
    in_flight_.clear();
    retry_queue_.clear();
    retry_attempts_.clear();
    retry_due_.clear();
    completed_topic_ids_.clear();

    LOG("coordinator: topic crawl started next_topic_id=%lld max_topic_id=%lld",
        next_topic_id_, max_topic_id_);
    return true;
}

void Coordinator::stop() {
    std::lock_guard<std::mutex> lk(mu_);
    running_ = false;
    stopped_ = true;
    STATS.running = false;
    cv_.notify_all();
}

bool Coordinator::next_job(Job& job) {
    constexpr long long MAX_CHECKPOINT_GAP = 10000;
    std::unique_lock<std::mutex> lk(mu_);

    while (running_) {
        const auto now = Clock::now();
        auto retry = std::find_if(retry_queue_.begin(), retry_queue_.end(),
            [&](long long id) {
                const auto it = retry_due_.find(id);
                return it == retry_due_.end() || it->second <= now;
            });

        if (retry != retry_queue_.end()) {
            const long long topic_id = *retry;
            retry_queue_.erase(retry);
            retry_due_.erase(topic_id);
            job.topic_id = topic_id;
            job.category = current_category_;
            job.page = 1;
            job.attempts = retry_attempts_[topic_id];
            in_flight_.insert(topic_id);
            return true;
        }

        const bool topics_remain =
            max_topic_id_ == 0 || next_topic_id_ <= max_topic_id_;
        if (topics_remain &&
            next_topic_id_ - checkpoint_topic_id_ <= MAX_CHECKPOINT_GAP) {
            job.topic_id = next_topic_id_++;
            job.category = current_category_;
            job.page = 1;
            job.attempts = 0;
            in_flight_.insert(job.topic_id);
            return true;
        }

        if (!topics_remain && retry_queue_.empty() && in_flight_.empty()) {
            stopped_ = true;
            running_ = false;
            STATS.running = false;
            STATS.set_phase("completed");
            cv_.notify_all();
            return false;
        }

        if (retry_queue_.empty()) {
            cv_.wait(lk);
            continue;
        }

        auto earliest = Clock::time_point::max();
        for (long long topic_id : retry_queue_) {
            const auto it = retry_due_.find(topic_id);
            if (it != retry_due_.end())
                earliest = std::min(earliest, it->second);
        }
        if (earliest == Clock::time_point::max())
            cv_.wait(lk);
        else
            cv_.wait_until(lk, earliest);
    }

    return false;
}

void Coordinator::report_done(long long topic_id, int category) {
    std::lock_guard<std::mutex> lk(mu_);
    in_flight_.erase(topic_id);
    retry_attempts_.erase(topic_id);
    retry_due_.erase(topic_id);
    if (category > 0) current_category_ = category;

    if (topic_id >= checkpoint_topic_id_)
        completed_topic_ids_.insert(topic_id);
    while (completed_topic_ids_.erase(checkpoint_topic_id_) > 0)
        ++checkpoint_topic_id_;

    FILE_STORE.set_current_position(current_category_, topic_id);
    FILE_STORE.set_next_topic_id(checkpoint_topic_id_);
    ++STATS.topics_done;
    cv_.notify_all();
}

void Coordinator::report_fail(long long topic_id, long status) {
    std::lock_guard<std::mutex> lk(mu_);
    in_flight_.erase(topic_id);

    // A clear block/rate-limit response should stop the crawl, not cause a
    // large queue of retries or more requests against an unwilling origin.
    if (status == 401 || status == 403 || status == 407 || status == 429) {
        running_ = false;
        stopped_ = true;
        STATS.running = false;
        STATS.set_phase("origin_blocked");
        LOG("coordinator: paused at topic %lld after origin HTTP %ld",
            topic_id, status);
        cv_.notify_all();
        return;
    }

    const int attempts = ++retry_attempts_[topic_id];
    const int delay_seconds = std::min(300, 1 << std::min(attempts, 8));
    retry_due_[topic_id] = Clock::now() + std::chrono::seconds(delay_seconds);

    if (std::find(retry_queue_.begin(), retry_queue_.end(), topic_id) ==
        retry_queue_.end() && retry_queue_.size() < 10000)
        retry_queue_.push_back(topic_id);
    cv_.notify_all();
}

long long Coordinator::next_topic_id() const {
    std::lock_guard<std::mutex> lk(mu_);
    return next_topic_id_;
}

bool Coordinator::is_running() const {
    std::lock_guard<std::mutex> lk(mu_);
    return running_;
}

Coordinator COORDINATOR;
