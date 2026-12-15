#pragma once

#include "common/types.h"

#include <string>
#include <vector>

// Raw request through one route. proxy_url "" = direct,
// "corslol" = api.cors.lol wrapper. No limiter, no retries.
Response fetch_route(const std::string& url, const std::string& proxy_url,
                     const std::string& extra_header = "",
                     const std::string& method = "",
                     const std::string* payload = nullptr,
                     long timeout_s = 0);

Response fetch_route_h(const std::string& url, const std::string& proxy_url,
                       const std::vector<std::string>& extra_headers,
                       const std::string& method = "",
                       const std::string* payload = nullptr,
                       long timeout_s = 0);

bool blocked_status(long s);

// Rate-limited fetch with retries and route health reporting.
Response fetch(const std::string& url, int retries = 1);

// Fetch with a hedge: if the first route has not answered within
// HEDGE_MS, a second route starts. The first 200 wins.
Response fetch_hedged(const std::string& url, int retries = 1);

void fetch_close_thread_handle();
