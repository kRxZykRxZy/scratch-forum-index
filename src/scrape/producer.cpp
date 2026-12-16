#include "scrape/producer.h"

#include "common/util.h"

// Topic IDs are assigned by Coordinator. Each worker fetches one topic and
// completes its full pagination before marking that topic ID complete.
void start_producer() {
    LOG("producer: sequential topic-ID coordinator owns topic discovery");
}
