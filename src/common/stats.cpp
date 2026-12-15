#include "common/types.h"

#include <algorithm>

void Stats::bump(bool post) {
    long long sec = std::chrono::duration_cast<std::chrono::seconds>(
                        Clock::now() - started).count();
    std::lock_guard<std::mutex> lk(bucket_mu);
    int i = int(sec % 180);
    if (bucket_epoch[i] != sec) {
        bucket_epoch[i] = sec;
        post_bucket[i] = 0;
        req_bucket[i] = 0;
    }
    (post ? post_bucket[i] : req_bucket[i])++;
}

void Stats::bump_posts(long long count) {
    if (count <= 0) return;
    long long sec = std::chrono::duration_cast<std::chrono::seconds>(
                        Clock::now() - started).count();
    std::lock_guard<std::mutex> lk(bucket_mu);
    int i = int(sec % 180);
    if (bucket_epoch[i] != sec) {
        bucket_epoch[i] = sec;
        post_bucket[i] = 0;
        req_bucket[i] = 0;
    }
    post_bucket[i] += count;
}

double Stats::rate(bool post, int window) {
    long long sec = std::chrono::duration_cast<std::chrono::seconds>(
                        Clock::now() - started).count();
    long long sum = 0;
    std::lock_guard<std::mutex> lk(bucket_mu);
    for (int i = 0; i < 180; ++i)
        if (bucket_epoch[i] > sec - window && bucket_epoch[i] <= sec)
            sum += post ? post_bucket[i] : req_bucket[i];
    double span = std::min<double>(window, sec + 1);
    return span > 0 ? sum / span : 0;
}

void Stats::set_phase(const std::string& p) {
    std::lock_guard<std::mutex> lk(phase_mu);
    phase = p;
}

std::string Stats::get_phase() {
    std::lock_guard<std::mutex> lk(phase_mu);
    return phase;
}

void Stats::set_warp_ip(const std::string& ip) {
    std::lock_guard<std::mutex> lk(warp_mu);
    warp_ip = ip;
}

std::string Stats::get_warp_ip() {
    std::lock_guard<std::mutex> lk(warp_mu);
    return warp_ip;
}

void Stats::set_warp_error(const std::string& e) {
    std::lock_guard<std::mutex> lk(warp_mu);
    warp_error = e;
}

std::string Stats::get_warp_error() {
    std::lock_guard<std::mutex> lk(warp_mu);
    return warp_error;
}
