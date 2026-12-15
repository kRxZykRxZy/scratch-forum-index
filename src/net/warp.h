#pragma once

#include <atomic>
#include <string>
#include <vector>

class WarpManager {
public:
    void start();
    void stop();
    bool up();
    std::string ip();
    std::string error();
    void check();
    void rotate();
    std::vector<std::string> urls();

private:
    std::atomic<bool> started_{false};
};

extern WarpManager WARP;
