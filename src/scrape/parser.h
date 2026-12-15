#pragma once

#include "common/types.h"

#include <string>
#include <vector>

struct TopicPage {
    std::vector<Post> posts;
    std::string title;
    std::string author;
    long long replies = 0;
    long long views = 0;
    int pages = 0;
    std::string last_post_at;
    bool has_next = false;
};

TopicPage parse_topic_page(const std::string& html, long long topic_id,
                           int category_id);
std::vector<TopicRef> parse_category(const std::string& html);
int parse_category_pages(const std::string& html);
std::string parse_title(const std::string& html);
