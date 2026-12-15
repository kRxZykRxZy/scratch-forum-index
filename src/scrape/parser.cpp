#include "scrape/parser.h"

#include "common/util.h"

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <unordered_set>
#include <vector>

static std::string strip_tags(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    bool in_tag = false;
    for (size_t i = 0; i < s.size();) {
        if (s[i] == '<') { in_tag = true; ++i; continue; }
        if (s[i] == '>') { in_tag = false; ++i; continue; }
        if (!in_tag) {
            size_t start = i;
            while (i < s.size() && s[i] != '<' && s[i] != '>') ++i;
            out.append(s, start, i - start);
            continue;
        }
        ++i;
    }
    return html_unescape(trim(out));
}

static std::string attr(const std::string& block, const char* name) {
    std::string needle = std::string(name) + "=\"";
    size_t p = find_from(block, needle.c_str());
    if (p == std::string::npos) return "";
    p += needle.size();
    size_t e = block.find('"', p);
    return e == std::string::npos ? "" : block.substr(p, e - p);
}

static long long digits_after(const std::string& s, size_t p) {
    while (p < s.size() && !std::isdigit((unsigned char)s[p])) p++;
    long long v = 0;
    while (p < s.size() && std::isdigit((unsigned char)s[p])) {
        v = v * 10 + (s[p] - '0');
        p++;
    }
    return v;
}

static std::string extract_div(const std::string& html, size_t open) {
    size_t gt = html.find('>', open);
    if (gt == std::string::npos) return "";
    size_t p = gt + 1;
    int depth = 1;
    while (p < html.size() && depth > 0) {
        size_t next_open = find_from(html, "<div", p);
        size_t next_close = find_from(html, "</div", p);
        if (next_close == std::string::npos) break;
        if (next_open != std::string::npos && next_open < next_close) {
            depth++;
            p = next_open + 4;
        } else {
            depth--;
            if (depth == 0) return html.substr(gt + 1, next_close - gt - 1);
            p = next_close + 5;
        }
    }
    return html.substr(gt + 1, std::min<size_t>(html.size() - gt - 1, 20000));
}

int parse_category_pages(const std::string& html) {
    int pages = 1;
    size_t pag = find_from(html, "class=\"pagination\"");
    if (pag != std::string::npos) {
        size_t end = find_from(html, "</ul>", pag);
        std::string block = html.substr(
            pag, end == std::string::npos ? html.size() - pag : end - pag);
        size_t p = 0;
        while ((p = find_from(block, "?page=", p)) != std::string::npos) {
            long long n = digits_after(block, p + 6);
            if (n > pages) pages = int(n);
            p += 6;
        }
    }
    return pages;
}

std::string parse_title(const std::string& html) {
    size_t p = find_from(html, "<title>");
    if (p != std::string::npos) {
        p += 7;
        size_t e = find_from(html, "</title>", p);
        if (e != std::string::npos) {
            std::string t = html_unescape(trim(html.substr(p, e - p)));
            for (const char* suffix : {" - Discuss Scratch", " - Scratch"}) {
                size_t n = std::strlen(suffix);
                if (t.size() >= n && t.compare(t.size() - n, n, suffix) == 0) {
                    t = trim(t.substr(0, t.size() - n));
                    break;
                }
            }
            return t;
        }
    }
    p = find_from(html, "<h1");
    if (p != std::string::npos) {
        size_t gt = html.find('>', p);
        size_t e = find_from(html, "</h1>", gt);
        if (gt != std::string::npos && e != std::string::npos)
            return strip_tags(html.substr(gt + 1, e - gt - 1));
    }
    return "";
}

std::vector<TopicRef> parse_category(const std::string& html) {
    std::vector<TopicRef> out;
    std::unordered_set<long long> seen;
    size_t pos = 0;
    while (out.size() < 500) {
        size_t p = find_from(html, "/discuss/topic/", pos);
        if (p == std::string::npos) break;
        pos = p + 15;
        long long id = digits_after(html, pos);
        if (id <= 0 || !seen.insert(id).second) continue;

        size_t gt = html.find('>', p);
        if (gt == std::string::npos) break;
        size_t close = find_from(html, "</a>", gt);
        if (close == std::string::npos) break;
        std::string title = strip_tags(html.substr(gt + 1, close - gt - 1));

        size_t tr_start = html.rfind("<tr", p);
        size_t tr_end = find_from(html, "</tr>", close);
        if (tr_start == std::string::npos) tr_start = p;
        if (tr_end == std::string::npos)
            tr_end = std::min(html.size(), close + 800);
        std::string block = html.substr(tr_start, tr_end - tr_start);

        TopicRef t;
        t.id = id;
        t.title = title;
        size_t rp = find_from(block, "class=\"tc2\"");
        if (rp != std::string::npos) {
            size_t gt = block.find('>', rp);
            t.replies = digits_after(block, gt);
        }
        size_t vp = find_from(block, "class=\"tc3\"");
        if (vp != std::string::npos) {
            size_t gt = block.find('>', vp);
            t.views = digits_after(block, gt);
        }
        size_t lp = find_from(block, "class=\"tcr\"");
        if (lp != std::string::npos) {
            size_t gt = block.find('>', lp);
            size_t e = find_from(block, "</a>", gt);
            if (gt != std::string::npos && e != std::string::npos)
                t.last_post_at = strip_tags(block.substr(gt + 1, e - gt - 1));
        }
        out.push_back(std::move(t));
    }
    return out;
}

static std::string parse_scratch_date(const std::string& text) {
    char month[16] = {};
    int day = 0, year = 0, h = 0, m = 0, s = 0;
    if (std::sscanf(text.c_str(), "%15s %d, %d %d:%d:%d",
                    month, &day, &year, &h, &m, &s) != 6)
        return "";
    size_t mlen = std::strlen(month);
    if (mlen && month[mlen - 1] == '.') month[mlen - 1] = 0;
    if (std::strcmp(month, "Sept") == 0) std::strcpy(month, "September");
    static const char* names[] = {"January", "February", "March", "April",
                                  "May", "June", "July", "August",
                                  "September", "October", "November",
                                  "December"};
    static const char* abbr[] = {"Jan", "Feb", "Mar", "Apr", "May", "Jun",
                                 "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};
    int mon = 0;
    for (int i = 0; i < 12; ++i) {
        if (std::strcmp(month, names[i]) == 0 ||
            std::strncmp(month, abbr[i], 3) == 0) {
            mon = i + 1;
            break;
        }
    }
    if (!mon) return "";
    char out[32];
    std::snprintf(out, sizeof out, "%04d-%02d-%02d %02d:%02d:%02d",
                  year, mon, day, h, m, s);
    return out;
}

TopicPage parse_topic_page(const std::string& html, long long topic_id,
                           int category_id) {
    TopicPage page;
    page.title = parse_title(html);

    // Only scan the pagination block. Post bodies often contain links
    // with ?page=, which would otherwise inflate the page count.
    size_t pag = find_from(html, "class=\"pagination\"");
    if (pag != std::string::npos) {
        size_t end = find_from(html, "</ul>", pag);
        std::string block = html.substr(
            pag, end == std::string::npos ? html.size() - pag : end - pag);
        size_t p = 0;
        while ((p = find_from(block, "?page=", p)) != std::string::npos) {
            long long n = digits_after(block, p + 6);
            if (n > page.pages) page.pages = int(n);
            p += 6;
        }
    }
    if (page.pages < 1) page.pages = 1;
    page.has_next = page.pages > 1;

    size_t pos = 0;
    int position = 0;
    while (true) {
        size_t bp = find_from(html, "class=\"blockpost", pos);
        if (bp == std::string::npos) break;
        size_t start = html.rfind("<div", bp);
        if (start == std::string::npos) start = bp;
        size_t next = find_from(html, "class=\"blockpost", bp + 1);
        size_t end = next == std::string::npos ? html.size() : next;
        std::string block = html.substr(start, end - start);

        size_t idp = find_from(block, "id=\"p");
        if (idp == std::string::npos) { pos = bp + 1; continue; }
        long long post_id = digits_after(block, idp + 5);
        if (post_id <= 0) { pos = bp + 1; continue; }

        Post post;
        post.id = post_id;
        post.topic_id = topic_id;
        post.category_id = category_id;
        post.position = position++;

        size_t ap = find_from(block, "class=\"black username\"");
        if (ap == std::string::npos) ap = find_from(block, "class=\"username\"");
        if (ap != std::string::npos) {
            size_t gt = block.find('>', ap);
            size_t e = find_from(block, "</a>", gt);
            if (gt != std::string::npos && e != std::string::npos)
                post.author = strip_tags(block.substr(gt + 1, e - gt - 1));
        }
        if (post.author.empty()) post.author = "unknown";

        size_t dp = find_from(block, "href=\"/discuss/post/");
        if (dp != std::string::npos) {
            size_t gt = block.find('>', dp);
            size_t e = find_from(block, "</a>", gt);
            if (gt != std::string::npos && e != std::string::npos)
                post.created_at = parse_scratch_date(
                    strip_tags(block.substr(gt + 1, e - gt - 1)));
        }
        if (post.created_at.empty()) post.created_at = attr(block, "datetime");
        if (!post.created_at.empty()) page.last_post_at = post.created_at;

        if (CFG.store_bodies) {
            size_t bp2 = find_from(block, "class=\"post_body_html\"");
            if (bp2 == std::string::npos)
                bp2 = find_from(block, "class=\"post_body\"");
            if (bp2 != std::string::npos) {
                std::string inner = extract_div(block, bp2);
                if (CFG.store_html) post.body_html = inner;
                post.body_text = strip_tags(inner);
                if (CFG.store_bbcode) post.body_bbcode = "";
            }
        }
        if (CFG.store_title) post.topic_title = page.title;
        if (page.author.empty()) page.author = post.author;
        page.posts.push_back(std::move(post));
        pos = bp + 1;
    }
    return page;
}
