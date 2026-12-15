#include "scrape/producer.h"

#include "common/util.h"

// In the file-store architecture, the central Coordinator (see
// scrape/scraper.h and common/coordinator.cpp) assigns sequential post
// IDs to workers. The legacy topic-based producer is no longer used.
void start_producer() {
    LOG("producer: legacy topic producer disabled (coordinator mode)");
}
