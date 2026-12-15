#include "scrape/queue.h"

#include <algorithm>

JobQueue::JobQueue() : cells_(kCap) {}

bool JobQueue::push(const Job& j) {
    std::lock_guard<std::mutex> lk(mu_);
    if (count_ >= gate_ || count_ >= kCap) return false;
    cells_[tail_] = j;
    tail_ = (tail_ + 1) % kCap;
    count_++;
    cv_.notify_one();
    return true;
}

bool JobQueue::pop(Job& out) {
    std::unique_lock<std::mutex> lk(mu_);
    cv_.wait(lk, [&] { return count_ > 0; });
    out = cells_[head_];
    head_ = (head_ + 1) % kCap;
    count_--;
    return true;
}

void JobQueue::wake_all() {
    std::lock_guard<std::mutex> lk(mu_);
    cv_.notify_all();
}

void JobQueue::clear() {
    std::lock_guard<std::mutex> lk(mu_);
    head_ = tail_ = count_ = 0;
}

int JobQueue::size() {
    std::lock_guard<std::mutex> lk(mu_);
    return count_;
}

void JobQueue::set_gate(int gate) {
    std::lock_guard<std::mutex> lk(mu_);
    gate_ = std::max(100, std::min(gate, kCap));
}

int JobQueue::gate() {
    std::lock_guard<std::mutex> lk(mu_);
    return gate_;
}
