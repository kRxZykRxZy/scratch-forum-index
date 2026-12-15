#include "net/limiter.h"

#include <algorithm>
#include <chrono>
#include <thread>

static double clamp_rate(double rps) {
    return std::max(1.0, std::min(rps, 1000.0));
}

Limiter::Limiter(double rps) : cur_(clamp_rate(rps)) {}

double Limiter::rate() {
    std::lock_guard<std::mutex> lk(mu_);
    return cur_;
}

void Limiter::set_rate(double rps) {
    std::lock_guard<std::mutex> lk(mu_);
    cur_ = clamp_rate(rps);
}

void Limiter::feedback(bool good, bool bad) {
    std::lock_guard<std::mutex> lk(mu_);
    if (good) {
        // Aggressive scale-up: climb faster when Scratch is healthy.
        cur_ = std::min(clamp_rate(CFG.rps), cur_ + 1.0);
    } else if (bad) {
        // Aggressive scale-down: cut faster on errors/blocks.
        cur_ = std::max(2.0, cur_ * 0.85);
    }
}

void Limiter::wait() {
    for (;;) {
        std::chrono::milliseconds sleep_for;
        {
            std::lock_guard<std::mutex> lk(mu_);
            auto now = Clock::now();
            double dt = std::chrono::duration<double>(now - last_).count();
            last_ = now;
            // Small burst only. A 60-token burst at 120 req/s caused
            // Scratch to answer with timeouts.
            const double cap = std::max(1.0, std::min(4.0, cur_ / 50.0));
            tokens_ = std::min(cap, tokens_ + dt * cur_);
            if (tokens_ >= 1.0) {
                tokens_ -= 1.0;
                return;
            }
            sleep_for = std::chrono::milliseconds(
                std::max(1, int((1.0 - tokens_) / cur_ * 1000)));
        }
        std::this_thread::sleep_for(sleep_for);
    }
}
