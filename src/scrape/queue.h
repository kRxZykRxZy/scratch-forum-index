#pragma once

#include "common/types.h"

#include <condition_variable>
#include <mutex>
#include <vector>

class JobQueue {
public:
    JobQueue();

    bool push(const Job& j);
    bool pop(Job& out);
    void wake_all();
    void clear();
    int size();
    void set_gate(int gate);
    int gate();

private:
    static constexpr int kCap = 32768;
    std::vector<Job> cells_;
    std::mutex mu_;
    std::condition_variable cv_;
    int head_ = 0;
    int tail_ = 0;
    int count_ = 0;
    int gate_ = 4000;
};

extern JobQueue QUEUE;
