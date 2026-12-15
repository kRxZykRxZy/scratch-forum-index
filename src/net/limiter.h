#pragma once

#include "common/types.h"

#include <mutex>

class Limiter {
public:
    explicit Limiter(double rps);
    double rate();
    void set_rate(double rps);
    void feedback(bool good, bool bad);
    void wait();

private:
    std::mutex mu_;
    double tokens_ = 1.0;
    double cur_ = 200.0;
    Clock::time_point last_ = Clock::now();
};

extern Limiter LIMITER;
