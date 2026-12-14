// forum_hot: C++ hot components for Scratch Forum Index.
//
// Rewrites of the Python hot paths, byte-for-byte compatible with
// forum_index/parser.py and forum_index/cache.py:
//   * forum HTML parsing (categories / topic list / topic posts /
//     topic title / max page / dates) incl. HTML->BBCode + plain
//     text conversion and in-page dedupe by ID
//   * generic row dedupe by key (first-insertion order, last wins)
//   * latest-posts cache index: dedupe, byte-budget sizing/trim
//     accounting, sorted insert, oldest-first eviction, skip-old
//     backfill posts, latest/ordered ID queries
//
// Loaded from Python via ctypes (forum_index/cpp_hot.py); every
// function is pure/thread-safe except the opaque cache handle, which
// Python serialises with its own lock. If the shared library is
// missing or fails to build, Python falls back to the original
// implementations -- this file is an accelerator, never a dependency.
//
// No third-party dependencies: C++17 standard library only, builds
// with g++/clang++ (Linux/macOS/MinGW) and MSVC (Windows) via
// cpp/build.py.
#include <algorithm>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#if defined(_WIN32)
#define FH_EXPORT extern "C" __declspec(dllexport)
#else
#define FH_EXPORT extern "C" __attribute__((visibility("default")))
#endif

namespace {

// ------------------------------------------------------------------
// UTF-8 helpers (input is Python str encoded as UTF-8)
// ------------------------------------------------------------------

struct Cp {
    uint32_t cp;
    size_t len;  // bytes consumed
};

Cp decode_cp(const std::string& s, size_t i) {
    unsigned char c = static_cast<unsigned char>(s[i]);
    if (c < 0x80) return {c, 1};
    int extra = (c >= 0xF0) ? 3 : (c >= 0xE0) ? 2 : (c >= 0xC0) ? 1 : 0;
    if (!extra || i + extra >= s.size())
        return {0xFFFD, 1};
    uint32_t cp = c & (0x7F >> (extra + 1));
    for (int k = 1; k <= extra; k++) {
        unsigned char cc = static_cast<unsigned char>(s[i + k]);
        if ((cc & 0xC0) != 0x80) return {0xFFFD, 1};
        cp = (cp << 6) | (cc & 0x3F);
    }
    return {cp, static_cast<size_t>(extra + 1)};
}

void append_cp(std::string& out, uint32_t cp) {
    if (cp < 0x80) {
        out += static_cast<char>(cp);
    } else if (cp < 0x800) {
        out += static_cast<char>(0xC0 | (cp >> 6));
        out += static_cast<char>(0x80 | (cp & 0x3F));
    } else if (cp < 0x10000) {
        out += static_cast<char>(0xE0 | (cp >> 12));
        out += static_cast<char>(0x80 | ((cp >> 6) & 0x3F));
        out += static_cast<char>(0x80 | (cp & 0x3F));
    } else {
        out += static_cast<char>(0xF0 | (cp >> 18));
        out += static_cast<char>(0x80 | ((cp >> 12) & 0x3F));
        out += static_cast<char>(0x80 | ((cp >> 6) & 0x3F));
        out += static_cast<char>(0x80 | (cp & 0x3F));
    }
}

// Python str.isspace() / re \s set.
bool is_space_cp(uint32_t cp) {
    if (cp == ' ' || (cp >= '\t' && cp <= '\r')) return true;
    if (cp >= 0x1C && cp <= 0x1F) return true;
    switch (cp) {
        case 0x85: case 0xA0: case 0x1680: case 0x2028: case 0x2029:
        case 0x202F: case 0x205F: case 0x3000:
            return true;
        default:
            return cp >= 0x2000 && cp <= 0x200A;
    }
}

bool is_ascii_space(char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r' ||
           c == '\f' || c == '\v';
}

std::string lower_ascii(std::string s) {
    for (char& c : s)
        if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
    return s;
}

std::string strip(const std::string& s) {
    size_t begin = 0, end = s.size();
    while (begin < end) {
        Cp d = decode_cp(s, begin);
        if (!is_space_cp(d.cp)) break;
        begin += d.len;
    }
    while (end > begin) {
        // Find start of last codepoint.
        size_t i = end - 1;
        while (i > begin &&
               (static_cast<unsigned char>(s[i]) & 0xC0) == 0x80)
            i--;
        Cp d = decode_cp(s, i);
        if (!is_space_cp(d.cp)) break;
        end = i;
    }
    return s.substr(begin, end - begin);
}

std::vector<std::string> split_ws(const std::string& s) {
    std::vector<std::string> out;
    size_t i = 0;
    while (i < s.size()) {
        Cp d = decode_cp(s, i);
        if (is_space_cp(d.cp)) { i += d.len; continue; }
        size_t start = i;
        while (i < s.size()) {
            Cp e = decode_cp(s, i);
            if (is_space_cp(e.cp)) break;
            i += e.len;
        }
        out.push_back(s.substr(start, i - start));
    }
    return out;
}

std::string join(const std::vector<std::string>& parts,
                 const std::string& sep) {
    std::string out;
    for (size_t i = 0; i < parts.size(); i++) {
        if (i) out += sep;
        out += parts[i];
    }
    return out;
}

std::string first_cps(const std::string& s, size_t count) {
    size_t i = 0, seen = 0;
    while (i < s.size() && seen < count) {
        i += decode_cp(s, i).len;
        seen++;
    }
    return s.substr(0, i);
}

bool starts_with(const std::string& s, const std::string& prefix) {
    return s.size() >= prefix.size() &&
           s.compare(0, prefix.size(), prefix) == 0;
}

std::string replace_all(std::string s, const std::string& from,
                        const std::string& to) {
    if (from.empty()) return s;
    size_t pos = 0;
    while ((pos = s.find(from, pos)) != std::string::npos) {
        s.replace(pos, from.size(), to);
        pos += to.size();
    }
    return s;
}

// ------------------------------------------------------------------
// Character references (html.unescape semantics)
// ------------------------------------------------------------------

struct Entity {
    const char* name;
    uint32_t cps[2];
    int count;
};
#include "entities.inc"

const Entity* find_entity(const std::string& name) {
    size_t lo = 0, hi = sizeof(kEntities) / sizeof(kEntities[0]);
    while (lo < hi) {
        size_t mid = (lo + hi) / 2;
        int cmp = name.compare(kEntities[mid].name);
        if (cmp == 0) return &kEntities[mid];
        if (cmp < 0) hi = mid; else lo = mid + 1;
    }
    return nullptr;
}

// HTML5 numeric-reference remapping for C1 controls (windows-1252),
// as applied by html.unescape.
uint32_t remap_numeric(uint32_t cp) {
    static const uint32_t kMap[] = {
        0x20AC, 0x0081, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021,
        0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, 0x008D, 0x017D, 0x008F,
        0x0090, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014,
        0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0x009D, 0x017E, 0x0178,
    };
    if (cp == 0) return 0xFFFD;
    if (cp >= 0x80 && cp <= 0x9F) return kMap[cp - 0x80];
    if ((cp >= 0xD800 && cp <= 0xDFFF) || cp > 0x10FFFF) return 0xFFFD;
    return cp;
}

// Decode character references in `s` like html.unescape. The longest
// table entry (with or without ';') wins, mirroring the stdlib.
std::string unescape(const std::string& s) {
    if (s.find('&') == std::string::npos) return s;
    std::string out;
    out.reserve(s.size());
    size_t i = 0;
    while (i < s.size()) {
        if (s[i] != '&') { out += s[i++]; continue; }
        size_t j = i + 1;
        if (j < s.size() && s[j] == '#') {
            // Numeric: &#123; / &#x1F600; (';' optional in stdlib).
            size_t k = j + 1;
            bool hex = k < s.size() && (s[k] == 'x' || s[k] == 'X');
            if (hex) k++;
            size_t digits_begin = k;
            uint64_t value = 0;
            while (k < s.size()) {
                char c = s[k];
                int digit = -1;
                if (c >= '0' && c <= '9') digit = c - '0';
                else if (hex && c >= 'a' && c <= 'f') digit = c - 'a' + 10;
                else if (hex && c >= 'A' && c <= 'F') digit = c - 'A' + 10;
                if (digit < 0) break;
                value = value * (hex ? 16 : 10) + digit;
                if (value > 0x7FFFFFFF) value = 0x7FFFFFFF;
                k++;
            }
            if (k > digits_begin) {
                if (k < s.size() && s[k] == ';') k++;
                append_cp(out, remap_numeric(static_cast<uint32_t>(value)));
                i = k;
                continue;
            }
            out += '&';
            i++;
            continue;
        }
        // Named: try longest candidate ending at ';' or bare name.
        size_t k = j;
        while (k < s.size() && (std::isalnum(
                   static_cast<unsigned char>(s[k]))))
            k++;
        bool matched = false;
        if (k > j) {
            // With semicolon first (longest), then bare prefixes
            // longest-first, exactly like html.unescape's regex +
            // table lookup with backtracking.
            if (k < s.size() && s[k] == ';') {
                std::string name = s.substr(j, k - j) + ";";
                if (const Entity* e = find_entity(name)) {
                    for (int n = 0; n < e->count; n++)
                        append_cp(out, e->cps[n]);
                    i = k + 1;
                    matched = true;
                }
            }
            if (!matched) {
                for (size_t len = k - j; len >= 1; len--) {
                    std::string name = s.substr(j, len);
                    if (const Entity* e = find_entity(name)) {
                        for (int n = 0; n < e->count; n++)
                            append_cp(out, e->cps[n]);
                        i = j + len;
                        matched = true;
                        break;
                    }
                    if (len == 1) break;
                }
            }
        }
        if (!matched) {
            out += '&';
            i++;
        }
    }
    return out;
}

// ------------------------------------------------------------------
// Tiny DOM mirroring forum_index/parser.py Node/_DOMParser
// ------------------------------------------------------------------

struct Node {
    std::string tag;
    std::vector<std::pair<std::string, std::string>> attrs;
    struct Child {
        Node* node = nullptr;  // nullptr => text child
        std::string text;
    };
    std::vector<Child> children;
    Node* parent = nullptr;

    const std::string* attr(const std::string& name) const {
        // dict(attrs): last duplicate wins.
        for (size_t i = attrs.size(); i-- > 0;)
            if (attrs[i].first == name) return &attrs[i].second;
        return nullptr;
    }
    std::string attr_or(const std::string& name) const {
        const std::string* v = attr(name);
        return v ? *v : std::string();
    }
    std::vector<std::string> classes() const {
        return split_ws(attr_or("class"));
    }
    bool has_class(const std::string& cls) const {
        for (const auto& c : classes())
            if (c == cls) return true;
        return false;
    }
};

struct Dom {
    std::vector<std::unique_ptr<Node>> arena;
    Node* root = nullptr;
    Node* make(const std::string& tag, Node* parent) {
        arena.push_back(std::make_unique<Node>());
        Node* n = arena.back().get();
        n->tag = tag;
        n->parent = parent;
        return n;
    }
};

const char* kVoid[] = {"br", "img", "hr", "meta", "link", "input",
                       "area", "base", "col", "embed", "source",
                       "track", "wbr"};
bool is_void(const std::string& tag) {
    for (const char* v : kVoid)
        if (tag == v) return true;
    return false;
}

// _DOMParser.handle_data: whitespace-only chunks are dropped, a
// single space is kept.
void add_data(Node* parent, const std::string& data) {
    if (data.empty()) return;
    if (data == " " || !strip(data).empty()) {
        Node::Child child;
        child.text = data;
        parent->children.push_back(std::move(child));
    }
}

bool is_tag_name_char(char c) {
    return !is_ascii_space(c) && c != '/' && c != '>';
}

// Parse HTML the way html.parser (convert_charrefs=True) feeds
// _DOMParser, including its tolerance quirks. Trailing incomplete
// markup/text is dropped because parse_dom never calls close().
Dom parse_dom(const std::string& html) {
    Dom dom;
    dom.root = dom.make("root", nullptr);
    std::vector<Node*> stack{dom.root};
    size_t i = 0;
    const size_t n = html.size();
    std::string cdata_tag;  // script/style raw-text mode

    auto emit_text = [&](size_t begin, size_t end, bool decode) {
        if (end <= begin) return;
        std::string chunk = html.substr(begin, end - begin);
        add_data(stack.back(), decode ? unescape(chunk) : chunk);
    };

    while (i < n) {
        if (!cdata_tag.empty()) {
            // Raw text until the matching end tag (case-insensitive).
            std::string needle = "</" + cdata_tag;
            size_t found = std::string::npos;
            for (size_t p = i; p + needle.size() <= n; p++) {
                if (lower_ascii(html.substr(p, needle.size())) == needle) {
                    found = p;
                    break;
                }
            }
            if (found == std::string::npos) {
                emit_text(i, n, false);
                i = n;
                break;
            }
            emit_text(i, found, false);
            i = found;
            cdata_tag.clear();
            continue;  // end tag parsed by the normal path below
        }
        size_t lt = html.find('<', i);
        if (lt == std::string::npos) {
            // Trailing text: html.parser buffers a trailing partial
            // character reference and never emits the chunk.
            std::string tail = html.substr(i);
            size_t amp = tail.rfind('&');
            bool partial = false;
            if (amp != std::string::npos) {
                std::string rest = tail.substr(amp + 1);
                partial = rest.find_first_not_of(
                              "#0123456789"
                              "abcdefghijklmnopqrstuvwxyz"
                              "ABCDEFGHIJKLMNOPQRSTUVWXYZ") ==
                          std::string::npos;
            }
            if (!partial) emit_text(i, n, true);
            break;
        }
        emit_text(i, lt, true);
        i = lt;
        if (i + 1 >= n) break;  // lone '<' at EOF: buffered, dropped
        char next = html[i + 1];
        if (next == '!') {
            // Comment / doctype / CDATA / bogus declaration: skipped.
            if (html.compare(i, 4, "<!--") == 0) {
                size_t end = html.find("-->", i + 4);
                if (end == std::string::npos) break;
                i = end + 3;
            } else if (html.compare(i, 9, "<![CDATA[") == 0) {
                size_t end = html.find("]]>", i + 9);
                if (end == std::string::npos) break;
                i = end + 3;
            } else {
                size_t end = html.find('>', i + 2);
                if (end == std::string::npos) break;
                i = end + 1;
            }
            continue;
        }
        if (next == '?') {  // processing instruction / bogus comment
            size_t end = html.find('>', i + 2);
            if (end == std::string::npos) break;
            i = end + 1;
            continue;
        }
        if (next == '/') {
            // End tag: </name ...> (html.parser tolerates junk after
            // the name); anything else is a bogus comment.
            size_t j = i + 2;
            if (j < n && std::isalpha(static_cast<unsigned char>(html[j]))) {
                size_t name_begin = j;
                while (j < n && is_tag_name_char(html[j])) j++;
                std::string tag = lower_ascii(
                    html.substr(name_begin, j - name_begin));
                size_t end = html.find('>', j);
                if (end == std::string::npos) break;
                i = end + 1;
                for (size_t s = stack.size(); s-- > 1;) {
                    if (stack[s]->tag == tag) {
                        stack.resize(s);
                        break;
                    }
                }
            } else {
                size_t end = html.find('>', i + 2);
                if (end == std::string::npos) break;
                i = end + 1;
            }
            continue;
        }
        if (!std::isalpha(static_cast<unsigned char>(next))) {
            // Stray '<' is literal text.
            emit_text(i, i + 1, false);
            i++;
            continue;
        }
        // Start tag.
        size_t j = i + 1;
        size_t name_begin = j;
        while (j < n && is_tag_name_char(html[j])) j++;
        std::string tag = lower_ascii(html.substr(name_begin, j - name_begin));
        std::vector<std::pair<std::string, std::string>> attrs;
        bool self_closing = false;
        bool complete = false;
        while (j < n) {
            while (j < n && is_ascii_space(html[j])) j++;
            if (j >= n) break;
            if (html[j] == '>') { j++; complete = true; break; }
            if (html[j] == '/') {
                if (j + 1 < n && html[j + 1] == '>') {
                    self_closing = true;
                    j += 2;
                    complete = true;
                    break;
                }
                j++;  // stray slash inside a tag: html.parser skips it
                continue;
            }
            // Attribute name: [^\s/>][^\s/=>]*
            size_t attr_begin = j;
            j++;
            while (j < n && !is_ascii_space(html[j]) && html[j] != '/' &&
                   html[j] != '=' && html[j] != '>')
                j++;
            std::string name = lower_ascii(
                html.substr(attr_begin, j - attr_begin));
            std::string value;
            size_t save = j;
            while (j < n && is_ascii_space(html[j])) j++;
            if (j < n && html[j] == '=') {
                while (j < n && html[j] == '=') j++;
                while (j < n && is_ascii_space(html[j])) j++;
                if (j < n && (html[j] == '"' || html[j] == '\'')) {
                    char quote = html[j++];
                    size_t value_begin = j;
                    size_t close = html.find(quote, j);
                    if (close == std::string::npos) { j = n; break; }
                    value = html.substr(value_begin, close - value_begin);
                    j = close + 1;
                } else {
                    size_t value_begin = j;
                    while (j < n && !is_ascii_space(html[j]) &&
                           html[j] != '>')
                        j++;
                    value = html.substr(value_begin, j - value_begin);
                }
                value = unescape(value);
            } else {
                j = save;  // valueless attribute (None in Python)
            }
            attrs.emplace_back(name, value);
        }
        if (!complete) break;  // incomplete tag at EOF: dropped
        Node* node = dom.make(tag, stack.back());
        node->attrs = std::move(attrs);
        Node::Child child;
        child.node = node;
        stack.back()->children.push_back(std::move(child));
        i = j;
        if (!self_closing && !is_void(tag)) {
            stack.push_back(node);
            if (tag == "script" || tag == "style") cdata_tag = tag;
        }
    }
    return dom;
}

void iter_nodes(Node* node, std::vector<Node*>& out) {
    out.push_back(node);
    for (auto& child : node->children)
        if (child.node) iter_nodes(child.node, out);
}

std::vector<Node*> find_all(Node* root, const std::string& tag = "",
                            const std::string& cls = "") {
    std::vector<Node*> all, out;
    iter_nodes(root, all);
    for (Node* node : all) {
        if (!tag.empty() && node->tag != tag) continue;
        if (!cls.empty() && !node->has_class(cls)) continue;
        out.push_back(node);
    }
    return out;
}

// Node.text(): block tags add newlines, signatures/script/style are
// skipped, whitespace collapses exactly like the Python regexes:
//   re.sub(r"[ \t\r\f\v]+", " ") then re.sub(r"\n\s*\n+", "\n\n")
// then strip(). Recursion is depth-capped so hostile nesting cannot
// overflow the stack (real forum pages nest <100 deep).
void text_walk(Node* node, std::string& parts, int depth) {
    if (depth > 4000) return;
    if (node->tag == "script" || node->tag == "style") return;
    if (node->has_class("postsignature") || node->has_class("signature"))
        return;
    for (auto& child : node->children) {
        if (!child.node) {
            parts += child.text;
            continue;
        }
        const std::string& t = child.node->tag;
        if (t == "br" || t == "p" || t == "div" || t == "li" ||
            t == "blockquote" || t == "pre" || t == "tr")
            parts += "\n";
        text_walk(child.node, parts, depth + 1);
        if (t == "p" || t == "div" || t == "li" || t == "blockquote" ||
            t == "pre")
            parts += "\n";
    }
}

std::string node_text(Node* node) {
    std::string text;
    text_walk(node, text, 0);
    // [ \t\r\f\v]+ -> " "
    std::string collapsed;
    collapsed.reserve(text.size());
    bool in_run = false;
    for (char c : text) {
        bool ws = c == ' ' || c == '\t' || c == '\r' || c == '\f' ||
                  c == '\v';
        if (ws) {
            if (!in_run) collapsed += ' ';
            in_run = true;
        } else {
            collapsed += c;
            in_run = false;
        }
    }
    // \n\s*\n+ -> \n\n  (\s includes \n and unicode spaces)
    // Regex match ends at the last newline of the run; spaces
    // after it are not consumed ("\n\n centred" keeps its space).
    std::string out;
    out.reserve(collapsed.size());
    size_t i = 0;
    while (i < collapsed.size()) {
        if (collapsed[i] == '\n') {
            size_t j = i;
            size_t after_last_newline = i;
            int newlines = 0;
            while (j < collapsed.size()) {
                Cp d = decode_cp(collapsed, j);
                if (!is_space_cp(d.cp)) break;
                j += d.len;
                if (d.cp == '\n') {
                    newlines++;
                    after_last_newline = j;
                }
            }
            if (newlines >= 2) {
                out += "\n\n";
                i = after_last_newline;
                continue;
            }
        }
        out += collapsed[i++];
    }
    return strip(out);
}

// ------------------------------------------------------------------
// Small pattern helpers mirroring the Python regexes in parser.py
// ------------------------------------------------------------------

int64_t to_int_digits(const std::string& text) {
    // _int(): strip non-digits, parse (ASCII digits; Python \d also
    // matches unicode digits, which never appear in these cells).
    int64_t value = 0;
    bool any = false;
    for (char c : text) {
        if (c >= '0' && c <= '9') {
            value = value * 10 + (c - '0');
            any = true;
        }
    }
    return any ? value : 0;
}

std::string by_author(const std::string& text) {
    // re.search(r"\bby\s+([A-Za-z0-9_\-]+)")
    for (size_t i = 0; i + 1 < text.size(); i++) {
        if (text[i] != 'b' || text[i + 1] != 'y') continue;
        if (i > 0) {
            unsigned char prev = static_cast<unsigned char>(text[i - 1]);
            if (std::isalnum(prev) || prev == '_') continue;
        }
        size_t j = i + 2;
        if (j >= text.size()) continue;
        Cp d = decode_cp(text, j);
        if (!is_space_cp(d.cp)) continue;
        while (j < text.size()) {
            Cp e = decode_cp(text, j);
            if (!is_space_cp(e.cp)) break;
            j += e.len;
        }
        size_t start = j;
        while (j < text.size()) {
            char c = text[j];
            if (std::isalnum(static_cast<unsigned char>(c)) || c == '_' ||
                c == '-')
                j++;
            else
                break;
        }
        if (j > start) return text.substr(start, j - start);
    }
    return "";
}

// Match href against /discuss/<digits>/? etc. Returns id or -1.
// full=true: re.fullmatch, else re.match (prefix).
int64_t href_id(const std::string& href, const std::string& prefix,
                bool full) {
    if (!starts_with(href, prefix)) return -1;
    size_t i = prefix.size();
    size_t begin = i;
    int64_t value = 0;
    while (i < href.size() && href[i] >= '0' && href[i] <= '9') {
        value = value * 10 + (href[i] - '0');
        i++;
    }
    if (i == begin) return -1;
    if (full) {
        if (i < href.size() && href[i] == '/') i++;
        if (i != href.size()) return -1;
    }
    return value;
}

std::string href_user(const std::string& href) {
    // re.match(r"/users/([^/]+)/?")
    const std::string prefix = "/users/";
    if (!starts_with(href, prefix)) return "";
    size_t end = href.find('/', prefix.size());
    std::string user = href.substr(
        prefix.size(),
        (end == std::string::npos ? href.size() : end) - prefix.size());
    return user;
}

std::string fmt_date(const std::string& ymd, int hour,
                     const std::string& minute, const std::string& second) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%s %02d:%s:%s", ymd.c_str(), hour,
                  minute.c_str(), second.c_str());
    return buf;
}

std::string yesterday(const std::string& ymd) {
    int y = std::atoi(ymd.substr(0, 4).c_str());
    int m = std::atoi(ymd.substr(5, 2).c_str());
    int d = std::atoi(ymd.substr(8, 2).c_str());
    // Civil date -> days (Howard Hinnant's algorithm), minus one.
    y -= m <= 2;
    int era = (y >= 0 ? y : y - 399) / 400;
    unsigned yoe = static_cast<unsigned>(y - era * 400);
    unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    int64_t days = static_cast<int64_t>(era) * 146097 +
                   static_cast<int64_t>(doe) - 719468 - 1;
    int64_t z = days + 719468;
    int64_t era2 = (z >= 0 ? z : z - 146096) / 146097;
    unsigned doe2 = static_cast<unsigned>(z - era2 * 146097);
    unsigned yoe2 = (doe2 - doe2 / 1460 + doe2 / 36524 - doe2 / 146096) / 365;
    int64_t y2 = static_cast<int64_t>(yoe2) + era2 * 400;
    unsigned doy2 = doe2 - (365 * yoe2 + yoe2 / 4 - yoe2 / 100);
    unsigned mp = (5 * doy2 + 2) / 153;
    unsigned d2 = doy2 - (153 * mp + 2) / 5 + 1;
    unsigned m2 = mp + (mp < 10 ? 3 : -9);
    y2 += m2 <= 2;
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%04lld-%02u-%02u",
                  static_cast<long long>(y2), m2, d2);
    return buf;
}

// normalize_date(): now_date is today's UTC date "YYYY-MM-DD".
std::string normalize_date(const std::string& raw,
                           const std::string& now_date) {
    if (raw.empty()) return "";
    std::string text = join(split_ws(raw), " ");
    // (Today|Yesterday)\s+(\d{1,2}):(\d{2}):(\d{2})  case-insensitive
    std::string lower = lower_ascii(text);
    for (const char* word : {"today", "yesterday"}) {
        size_t pos = 0;
        while ((pos = lower.find(word, pos)) != std::string::npos) {
            size_t j = pos + std::strlen(word);
            size_t k = j;
            while (k < text.size() && text[k] == ' ') k++;
            int hour, minute, second, consumed = 0;
            if (k > j &&
                std::sscanf(text.c_str() + k, "%2d:%2d:%2d%n", &hour,
                            &minute, &second, &consumed) == 3 &&
                consumed >= 7) {
                // Validate digit widths like the regex (\d{1,2}:\d{2}:\d{2})
                std::string t = text.substr(k, consumed);
                size_t c1 = t.find(':'), c2 = t.find(':', c1 + 1);
                if (c1 >= 1 && c1 <= 2 && c2 - c1 == 3 &&
                    t.size() - c2 == 3) {
                    char mm[4], ss[4];
                    std::snprintf(mm, sizeof(mm), "%02d", minute);
                    std::snprintf(ss, sizeof(ss), "%02d", second);
                    std::string day = std::string(word) == "yesterday"
                                          ? yesterday(now_date)
                                          : now_date;
                    return fmt_date(day, hour, mm, ss);
                }
            }
            pos = j;
        }
    }
    // ([A-Za-z]{3,9})\.?\s+(\d{1,2}),\s+(\d{4})\s+(\d{1,2}):(\d{2}):(\d{2})
    static const char* kMonths[] = {"jan", "feb", "mar", "apr", "may",
                                    "jun", "jul", "aug", "sep", "oct",
                                    "nov", "dec"};
    for (size_t i = 0; i < text.size(); i++) {
        if (!std::isalpha(static_cast<unsigned char>(text[i]))) continue;
        size_t j = i;
        while (j < text.size() &&
               std::isalpha(static_cast<unsigned char>(text[j])))
            j++;
        if (j - i < 3 || j - i > 9) { i = j; continue; }
        std::string month_word = lower_ascii(text.substr(i, j - i));
        int month = 0;
        for (int m = 0; m < 12; m++)
            if (month_word.substr(0, 3) == kMonths[m]) month = m + 1;
        if (!month) { i = j; continue; }
        size_t k = j;
        if (k < text.size() && text[k] == '.') k++;
        int day, year, hour, minute, second, consumed = 0;
        if (std::sscanf(text.c_str() + k, " %2d, %4d %2d:%2d:%2d%n",
                        &day, &year, &hour, &minute, &second,
                        &consumed) == 5) {
            char buf[64];
            std::snprintf(buf, sizeof(buf),
                          "%04d-%02d-%02d %02d:%02d:%02d", year, month,
                          day, hour, minute, second);
            return buf;
        }
        i = j;
    }
    // (\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})
    for (size_t i = 0; i + 19 <= text.size(); i++) {
        int y, mo, d, h, mi, s, consumed = 0;
        if (std::sscanf(text.c_str() + i, "%4d-%2d-%2d%*c%2d:%2d:%2d%n",
                        &y, &mo, &d, &h, &mi, &s, &consumed) == 6 &&
            consumed == 19 &&
            (text[i + 10] == ' ' || text[i + 10] == 'T')) {
            char buf[64];
            std::snprintf(buf, sizeof(buf), "%04d-%02d-%02d %02d:%02d:%02d",
                          y, mo, d, h, mi, s);
            return buf;
        }
    }
    return "";
}

int64_t max_page(const std::string& html) {
    int64_t best = 1;
    for (size_t i = 0; i + 6 < html.size(); i++) {
        if ((html[i] == '?' || html[i] == '&') &&
            html.compare(i + 1, 5, "page=") == 0) {
            size_t j = i + 6;
            int64_t value = 0;
            bool any = false;
            while (j < html.size() && html[j] >= '0' && html[j] <= '9') {
                value = value * 10 + (html[j] - '0');
                any = true;
                j++;
            }
            if (any) best = std::max(best, value);
        }
    }
    return best;
}

// ------------------------------------------------------------------
// HTML -> BBCode (parser.html_to_bbcode)
// ------------------------------------------------------------------

std::string absolute_url(const std::string& raw) {
    std::string url = strip(raw);
    if (starts_with(url, "//")) return "https:" + url;
    if (starts_with(url, "/")) return "https://scratch.mit.edu" + url;
    return url;
}

std::string escape_bbcode(const std::string& text) {
    return replace_all(text, "[", "\\[");
}

std::string style_value(const std::string& style,
                        const std::string& prop) {
    // re.search(rf"(?:^|;)\s*{prop}\s*:\s*([^;]+)", style, re.I)
    std::string lower = lower_ascii(style);
    size_t pos = 0;
    while (pos < lower.size()) {
        size_t found = lower.find(prop, pos);
        if (found == std::string::npos) return "";
        // Must be at start or after ';' (allowing whitespace).
        size_t before = found;
        bool boundary = before == 0;
        if (!boundary) {
            size_t b = before;
            while (b > 0 && is_ascii_space(lower[b - 1])) b--;
            boundary = b > 0 && lower[b - 1] == ';';
        }
        size_t j = found + prop.size();
        while (j < style.size() && is_ascii_space(style[j])) j++;
        if (boundary && j < style.size() && style[j] == ':') {
            j++;
            while (j < style.size() && is_ascii_space(style[j])) j++;
            size_t end = style.find(';', j);
            return strip(style.substr(
                j, (end == std::string::npos ? style.size() : end) - j));
        }
        pos = found + 1;
    }
    return "";
}

std::string wrap_tag(const std::string& tag, const std::string& inner,
                     const std::string& attr = "") {
    if (strip(inner).empty()) return inner;
    std::string open = attr.empty() ? "[" + tag + "]"
                                    : "[" + tag + "=" + attr + "]";
    return open + inner + "[/" + tag + "]";
}

void raw_text_walk(Node* node, std::string& parts, int depth) {
    if (depth > 4000) return;
    for (auto& child : node->children) {
        if (!child.node) parts += child.text;
        else if (child.node->tag == "br") parts += "\n";
        else raw_text_walk(child.node, parts, depth + 1);
    }
}

std::string raw_text(Node* node) {
    std::string parts;
    raw_text_walk(node, parts, 0);
    size_t begin = parts.find_first_not_of('\n');
    if (begin == std::string::npos) return "";
    size_t end = parts.find_last_not_of('\n');
    return parts.substr(begin, end - begin + 1);
}

bool is_scratchblocks(Node* node) {
    std::string classes = lower_ascii(join(node->classes(), " "));
    if (classes.find("scratchblocks") != std::string::npos) return true;
    if (classes.find("bb-scratchblocks") != std::string::npos) return true;
    for (const auto& c : split_ws(classes))
        if (c == "blocks") return true;
    return false;
}

// _quote_author: first <cite> matching ^\s*(.+?)\s+wrote:\s*$
std::pair<std::string, Node*> quote_author(Node* node) {
    for (Node* cite : find_all(node, "cite")) {
        std::string text = strip(node_text(cite));
        const std::string suffix = "wrote:";
        if (text.size() > suffix.size() &&
            text.compare(text.size() - suffix.size(), suffix.size(),
                         suffix) == 0) {
            std::string head = strip(text.substr(
                0, text.size() - suffix.size()));
            // (.+?)\s+ : author is head, must be non-empty and the
            // char before "wrote:" whitespace (strip removed it, so
            // check the original gap).
            size_t gap = text.size() - suffix.size();
            if (!head.empty() && gap > 0 &&
                is_space_cp(decode_cp(text, gap - 1).cp) &&
                head.find('\n') == std::string::npos)
                return {head, cite};
        }
    }
    return {"", nullptr};
}

std::string bbcode_convert(Node* n, Node* skip, int depth) {
    if (depth > 4000) return "";
    if (n == skip || n->tag == "script" || n->tag == "style") return "";
    if (n->has_class("postsignature") || n->has_class("signature"))
        return "";
    const std::string& tag = n->tag;
    std::string style = n->attr_or("style");

    if (tag == "br") return "\n";
    if (tag == "hr") return "\n[hr]\n";
    if (tag == "img") {
        std::string src = absolute_url(n->attr_or("src"));
        std::string alt = strip(n->attr_or("alt"));
        if (!alt.empty() &&
            (src.find("smilie") != std::string::npos ||
             src.find("emoticon") != std::string::npos))
            return escape_bbcode(alt);
        return src.empty() ? escape_bbcode(alt)
                           : "[img]" + src + "[/img]";
    }
    if (is_scratchblocks(n))
        return "\n[scratchblocks]\n" + raw_text(n) + "\n[/scratchblocks]\n";
    if (tag == "pre" || n->has_class("codebox"))
        return "\n[code]\n" + raw_text(n) + "\n[/code]\n";
    if (tag == "code") return wrap_tag("code", raw_text(n));

    auto convert_children = [&](Node* node, Node* skip_node) {
        std::string inner;
        for (auto& child : node->children) {
            if (!child.node) inner += escape_bbcode(child.text);
            else inner += bbcode_convert(child.node, skip_node, depth + 1);
        }
        return inner;
    };
    std::string inner = convert_children(n, skip);

    if (tag == "strong" || tag == "b") return wrap_tag("b", inner);
    if (tag == "em" || tag == "i") return wrap_tag("i", inner);
    if (tag == "u") return wrap_tag("u", inner);
    if (tag == "s" || tag == "strike" || tag == "del")
        return wrap_tag("s", inner);
    if (tag == "sub" || tag == "sup") return wrap_tag(tag, inner);
    if (tag == "a") {
        std::string href = absolute_url(n->attr_or("href"));
        std::string text = strip(inner);
        if (href.empty()) return inner;
        std::string href_trimmed = href;
        while (!href_trimmed.empty() && href_trimmed.back() == '/')
            href_trimmed.pop_back();
        if (text == href || text == href_trimmed)
            return "[url]" + href + "[/url]";
        return wrap_tag("url", inner, href);
    }
    if (tag == "blockquote") {
        auto [author, cite] = quote_author(n);
        if (cite) inner = convert_children(n, cite);
        return "\n" + wrap_tag("quote", strip(inner), author) + "\n";
    }
    if (tag == "ul" || tag == "ol") {
        std::string kind;
        if (tag == "ol") {
            kind = strip(n->attr_or("type"));
            if (kind != "1" && kind != "a" && kind != "A" &&
                kind != "i" && kind != "I") {
                std::string list_style = style_value(style, "list-style-type");
                if (list_style == "decimal") kind = "1";
                else if (list_style == "lower-alpha") kind = "a";
                else if (list_style == "upper-alpha") kind = "A";
                else if (list_style == "lower-roman") kind = "i";
                else if (list_style == "upper-roman") kind = "I";
                else kind = "1";
            }
        }
        std::vector<std::string> items;
        for (auto& child : n->children) {
            if (child.node && child.node->tag == "li") {
                std::string item =
                    strip(convert_children(child.node, skip));
                items.push_back("[*]" + item + "[/*]");
            }
        }
        std::string open = kind.empty() ? "[list]" : "[list=" + kind + "]";
        return "\n" + open + "\n" + join(items, "\n") + "\n[/list]\n";
    }
    if (tag == "li") return "[*]" + strip(inner) + "[/*]\n";
    if (n->has_class("spoiler"))
        return "\n" + wrap_tag("spoiler", strip(inner)) + "\n";
    if (tag.size() == 2 && tag[0] == 'h' && tag[1] >= '1' && tag[1] <= '6')
        return "\n\n" + wrap_tag("b", strip(inner)) + "\n\n";
    if (tag == "p")
        return strip(inner).empty() ? "" : "\n\n" + strip(inner) + "\n\n";
    if (tag == "tr") {
        std::vector<std::string> cells;
        for (auto& child : n->children) {
            if (child.node &&
                (child.node->tag == "td" || child.node->tag == "th")) {
                std::string cell =
                    strip(bbcode_convert(child.node, skip, depth + 1));
                if (!cell.empty()) cells.push_back(cell);
            }
        }
        return join(cells, " | ") + "\n";
    }

    std::string align = lower_ascii(style_value(style, "text-align"));
    if (align.empty()) align = lower_ascii(n->attr_or("align"));
    if ((align == "center" || align == "left" || align == "right" ||
         align == "justify") && !strip(inner).empty())
        inner = "\n" + wrap_tag(align, strip(inner)) + "\n";
    std::string color = style_value(style, "color");
    if (color.empty()) color = n->attr_or("color");
    if (!color.empty() && !strip(inner).empty())
        inner = wrap_tag("color", inner, strip(color));
    std::string size = style_value(style, "font-size");
    if (size.empty()) size = n->attr_or("size");
    if (!size.empty() && !strip(inner).empty()) {
        std::string numeric;
        for (char c : size)
            if ((c >= '0' && c <= '9') || c == '.') numeric += c;
        while (!numeric.empty() && numeric.back() == '.')
            numeric.pop_back();
        if (!numeric.empty()) inner = wrap_tag("size", inner, numeric);
    }
    std::string weight = style_value(style, "font-weight");
    if (weight == "bold" || weight == "700" || weight == "800" ||
        weight == "900")
        inner = wrap_tag("b", inner);
    if (style_value(style, "font-style") == "italic")
        inner = wrap_tag("i", inner);
    if (style_value(style, "text-decoration").find("underline") !=
        std::string::npos)
        inner = wrap_tag("u", inner);
    if (style_value(style, "text-decoration").find("line-through") !=
        std::string::npos)
        inner = wrap_tag("s", inner);
    if (tag == "div" || tag == "section" || tag == "article" ||
        tag == "table" || tag == "figure")
        return strip(inner).empty() ? inner : "\n" + inner + "\n";
    return inner;
}

std::string html_to_bbcode(Node* node) {
    std::string bbcode = bbcode_convert(node, nullptr, 0);
    // re.sub(r"[ \t]+\n", "\n")
    std::string step;
    for (size_t i = 0; i < bbcode.size();) {
        if (bbcode[i] == ' ' || bbcode[i] == '\t') {
            size_t j = i;
            while (j < bbcode.size() &&
                   (bbcode[j] == ' ' || bbcode[j] == '\t'))
                j++;
            if (j < bbcode.size() && bbcode[j] == '\n') {
                step += '\n';
                i = j + 1;
                continue;
            }
            step += bbcode.substr(i, j - i);
            i = j;
        } else {
            step += bbcode[i++];
        }
    }
    // re.sub(r"\n{3,}", "\n\n")
    std::string out;
    for (size_t i = 0; i < step.size();) {
        if (step[i] == '\n') {
            size_t j = i;
            while (j < step.size() && step[j] == '\n') j++;
            out += (j - i >= 3) ? "\n\n" : step.substr(i, j - i);
            i = j;
        } else {
            out += step[i++];
        }
    }
    return strip(out);
}

// ------------------------------------------------------------------
// JSON output (Python json.loads on the other side)
// ------------------------------------------------------------------

void json_escape(std::string& out, const std::string& s) {
    out += '"';
    for (unsigned char c : s) {
        switch (c) {
            case '"': out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\n': out += "\\n"; break;
            case '\r': out += "\\r"; break;
            case '\t': out += "\\t"; break;
            case '\b': out += "\\b"; break;
            case '\f': out += "\\f"; break;
            default:
                if (c < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                    out += buf;
                } else {
                    out += static_cast<char>(c);
                }
        }
    }
    out += '"';
}

struct JsonObj {
    std::string out = "{";
    bool first = true;
    void key(const char* name) {
        if (!first) out += ",";
        first = false;
        json_escape(out, name);
        out += ":";
    }
    JsonObj& str(const char* name, const std::string& value) {
        key(name);
        json_escape(out, value);
        return *this;
    }
    JsonObj& num(const char* name, int64_t value) {
        key(name);
        out += std::to_string(value);
        return *this;
    }
    std::string done() { return out + "}"; }
};

char* dup_cstr(const std::string& s) {
    char* copy = static_cast<char*>(std::malloc(s.size() + 1));
    if (!copy) return nullptr;
    std::memcpy(copy, s.data(), s.size() + 1);
    return copy;
}

// ------------------------------------------------------------------
// Page parsers (parser.parse_categories / parse_topic_list /
// parse_posts / parse_topic_title), dedupe by ID with Python dict
// semantics: first-insertion order, last value wins.
// ------------------------------------------------------------------

std::vector<std::string> cell_texts(Node* row) {
    std::vector<std::string> cells;
    for (auto& child : row->children)
        if (child.node &&
            (child.node->tag == "td" || child.node->tag == "th"))
            cells.push_back(node_text(child.node));
    return cells;
}

const char* kKnownGroups[] = {
    "Welcome to Scratch", "Making Scratch Projects", "About Scratch",
    "Interests Beyond Scratch", "Scratch Around the World",
    "Scratch in Other Languages",
};

std::string parse_categories_json(const std::string& html,
                                  const std::string& now_date) {
    Dom dom = parse_dom(html);
    std::vector<Node*> all;
    iter_nodes(dom.root, all);
    std::vector<int64_t> order;
    std::unordered_map<int64_t, std::string> by_id;
    std::string group;
    for (Node* node : all) {
        if (node->tag == "h2" || node->tag == "h3" || node->tag == "h4") {
            std::string heading = lower_ascii(node_text(node));
            for (const char* known : kKnownGroups) {
                if (heading.find(lower_ascii(known)) != std::string::npos) {
                    group = known;
                    break;
                }
            }
        }
        if (node->tag != "tr") continue;
        Node* link = nullptr;
        int64_t cat_id = 0;
        for (Node* a : find_all(node, "a")) {
            int64_t id = href_id(a->attr_or("href"), "/discuss/", true);
            if (id >= 0) { link = a; cat_id = id; break; }
        }
        if (!link) continue;
        auto cells = cell_texts(node);
        std::string name = strip(node_text(link));
        std::string description;
        if (!cells.empty()) {
            description = cells[0];
            size_t pos = description.find(name);
            if (!name.empty() && pos != std::string::npos)
                description.erase(pos, name.size());
            // strip(" \n")
            size_t b = description.find_first_not_of(" \n");
            size_t e = description.find_last_not_of(" \n");
            description = b == std::string::npos
                              ? ""
                              : description.substr(b, e - b + 1);
        }
        int64_t topic_count = cells.size() > 1 ? to_int_digits(cells[1]) : 0;
        int64_t post_count = cells.size() > 2 ? to_int_digits(cells[2]) : 0;
        std::string last_cell = cells.size() > 3 ? cells.back() : "";
        if (!by_id.count(cat_id)) order.push_back(cat_id);
        by_id[cat_id] = JsonObj()
                            .num("id", cat_id)
                            .str("name", name)
                            .str("description", description)
                            .str("group_name", group)
                            .num("topic_count", topic_count)
                            .num("post_count", post_count)
                            .str("last_post_at",
                                 normalize_date(last_cell, now_date))
                            .str("last_post_by", by_author(last_cell))
                            .done();
    }
    std::string out = "[";
    for (size_t i = 0; i < order.size(); i++) {
        if (i) out += ",";
        out += by_id[order[i]];
    }
    return out + "]";
}

std::string parse_topic_list_json(const std::string& html,
                                  int64_t category_id,
                                  const std::string& now_date) {
    Dom dom = parse_dom(html);
    std::vector<int64_t> order;
    std::unordered_map<int64_t, std::string> by_id;
    for (Node* row : find_all(dom.root, "tr")) {
        Node* link = nullptr;
        int64_t topic_id = 0;
        for (Node* a : find_all(row, "a")) {
            int64_t id = href_id(a->attr_or("href"), "/discuss/topic/",
                                 false);
            if (id >= 0 && !strip(node_text(a)).empty()) {
                link = a;
                topic_id = id;
                break;
            }
        }
        if (!link) continue;
        auto cells = cell_texts(row);
        std::string row_text = node_text(row);
        std::string author = cells.empty() ? "" : by_author(cells[0]);
        if (author.empty()) {
            for (Node* a : find_all(row, "a")) {
                author = href_user(a->attr_or("href"));
                if (!author.empty()) break;
            }
        }
        int64_t replies = cells.size() > 1 ? to_int_digits(cells[1]) : 0;
        int64_t views = cells.size() > 2 ? to_int_digits(cells[2]) : 0;
        std::string last_cell = cells.size() > 3 ? cells.back() : "";
        std::string head = lower_ascii(first_cps(row_text, 20));
        bool sticky = head.find("sticky") != std::string::npos ||
                      row->has_class("sticky");
        if (!by_id.count(topic_id)) order.push_back(topic_id);
        by_id[topic_id] = JsonObj()
                              .num("id", topic_id)
                              .num("category_id", category_id)
                              .str("title", strip(node_text(link)))
                              .str("author", author)
                              .num("replies", replies)
                              .num("views", views)
                              .num("sticky", sticky ? 1 : 0)
                              .num("closed", row->has_class("closed") ? 1 : 0)
                              .str("last_post_at",
                                   normalize_date(last_cell, now_date))
                              .str("last_post_by", by_author(last_cell))
                              .done();
    }
    std::string out = "[";
    for (size_t i = 0; i < order.size(); i++) {
        if (i) out += ",";
        out += by_id[order[i]];
    }
    return out + "]";
}

std::string parse_topic_title(const std::string& html) {
    Dom dom = parse_dom(html);
    for (Node* node : find_all(dom.root, "h1")) {
        std::string text = strip(node_text(node));
        if (!text.empty()) return text;
    }
    for (Node* node : find_all(dom.root, "title")) {
        std::string text = strip(node_text(node));
        // re.sub(r"\s*[-|]\s*Discuss Scratch\s*$", "", text)
        const std::string suffix = "Discuss Scratch";
        if (text.size() >= suffix.size() &&
            text.compare(text.size() - suffix.size(), suffix.size(),
                         suffix) == 0) {
            std::string head = strip(text.substr(
                0, text.size() - suffix.size()));
            if (!head.empty() &&
                (head.back() == '-' || head.back() == '|'))
                text = strip(head.substr(0, head.size() - 1));
        }
        if (!text.empty()) return text;
    }
    return "";
}

bool has_ancestor_in(Node* node,
                     const std::unordered_map<Node*, bool>& set) {
    for (Node* p = node->parent; p; p = p->parent)
        if (set.count(p)) return true;
    return false;
}

std::vector<Node*> post_containers(Node* root) {
    std::vector<Node*> all;
    iter_nodes(root, all);
    std::vector<Node*> containers;
    for (Node* n : all) {
        std::string id = n->attr_or("id");
        if (id.size() >= 2 && id[0] == 'p' &&
            id.find_first_not_of("0123456789", 1) == std::string::npos)
            containers.push_back(n);
    }
    if (containers.empty()) {
        for (Node* n : all)
            if (n->has_class("post")) containers.push_back(n);
    }
    std::unordered_map<Node*, bool> set;
    for (Node* c : containers) set[c] = true;
    std::vector<Node*> out;
    for (Node* c : containers)
        if (!has_ancestor_in(c, set)) out.push_back(c);
    return out;
}

// Body cleanup shared by body_text/body_bbcode:
//   re.sub(r"^#\d+\s*", "") then strip, then
//   re.sub(r"\n*Last edited by\s+\S+\s*\([^)]+\)\s*$", "") then strip
std::string clean_body(std::string body) {
    if (body.size() >= 2 && body[0] == '#') {
        size_t j = 1;
        while (j < body.size() && body[j] >= '0' && body[j] <= '9') j++;
        if (j > 1) {
            while (j < body.size()) {
                Cp d = decode_cp(body, j);
                if (!is_space_cp(d.cp)) break;
                j += d.len;
            }
            body = body.substr(j);
        }
    }
    body = strip(body);
    const std::string marker = "Last edited by";
    size_t pos = body.rfind(marker);
    if (pos != std::string::npos) {
        // Validate \s+\S+\s*\([^)]+\)\s*$ after the marker, and that
        // only newlines precede it in the removed tail.
        size_t j = pos + marker.size();
        auto skip_space = [&]() {
            int count = 0;
            while (j < body.size()) {
                Cp d = decode_cp(body, j);
                if (!is_space_cp(d.cp)) break;
                j += d.len;
                count++;
            }
            return count;
        };
        bool ok = skip_space() > 0;
        size_t word_begin = j;
        while (j < body.size()) {
            Cp d = decode_cp(body, j);
            if (is_space_cp(d.cp)) break;
            j += d.len;
        }
        ok = ok && j > word_begin;
        skip_space();
        if (ok && j < body.size() && body[j] == '(') {
            size_t close = body.find(')', j);
            if (close != std::string::npos && close > j + 1 &&
                strip(body.substr(close + 1)).empty()) {
                size_t cut = pos;
                while (cut > 0 && body[cut - 1] == '\n') cut--;
                body = strip(body.substr(0, cut));
            }
        }
    }
    return body;
}

struct PostRow {
    int64_t id, topic_id, category_id, position;
    std::string author, body_text, body_bbcode, created_at, edited_at;
};

std::string parse_posts_json(const std::string& html, int64_t topic_id,
                             int64_t category_id, int64_t page,
                             int64_t per_page,
                             const std::string& now_date,
                             bool include_bbcode = true) {
    Dom dom = parse_dom(html);
    std::vector<int64_t> order;
    std::unordered_map<int64_t, PostRow> by_id;
    for (Node* container : post_containers(dom.root)) {
        int64_t post_id = 0;
        std::string cid = container->attr_or("id");
        if (cid.size() >= 2 && cid[0] == 'p' &&
            cid.find_first_not_of("0123456789", 1) == std::string::npos)
            post_id = std::atoll(cid.c_str() + 1);
        std::string date_text;
        for (Node* a : find_all(container, "a")) {
            int64_t id = href_id(a->attr_or("href"), "/discuss/post/",
                                 false);
            if (id >= 0) {
                if (!post_id) post_id = id;
                std::string text = strip(node_text(a));
                if (!text.empty()) date_text = text;
                break;
            }
        }
        if (!post_id) continue;

        std::string author;
        std::vector<Node*> all;
        iter_nodes(container, all);
        for (Node* node : all) {
            if (node->has_class("username")) {
                auto words = split_ws(strip(node_text(node)));
                if (!words.empty()) {
                    author = words[0];
                    break;
                }
            }
        }
        if (author.empty()) {
            for (Node* a : find_all(container, "a")) {
                author = href_user(a->attr_or("href"));
                if (!author.empty()) break;
            }
        }

        Node* body_node = nullptr;
        for (const char* cls : {"postmsg", "entry-content", "post_body",
                                "postbody-content", "message"}) {
            auto found = find_all(container, "", cls);
            if (!found.empty()) { body_node = found[0]; break; }
        }
        if (!body_node) {
            auto found = find_all(container, "", "postright");
            body_node = found.empty() ? container : found[0];
        }
        std::string body = clean_body(node_text(body_node));
        // Backfill skips BBCode conversion entirely (text only).
        std::string body_bbcode = include_bbcode
            ? clean_body(html_to_bbcode(body_node)) : std::string();

        std::string container_text = node_text(container);
        int64_t position = 0;
        {
            std::string head = first_cps(container_text, 200);
            for (size_t i = 0; i + 1 < head.size(); i++) {
                if (head[i] == '#' && head[i + 1] >= '0' &&
                    head[i + 1] <= '9') {
                    size_t j = i + 1;
                    int64_t value = 0;
                    while (j < head.size() && head[j] >= '0' &&
                           head[j] <= '9') {
                        value = value * 10 + (head[j] - '0');
                        j++;
                    }
                    position = value;
                    break;
                }
            }
        }
        std::string edited;
        {
            const std::string marker = "Last edited by";
            size_t pos = container_text.find(marker);
            if (pos != std::string::npos) {
                size_t j = pos + marker.size();
                auto skip_ws = [&]() {
                    int count = 0;
                    while (j < container_text.size() &&
                           is_space_cp(decode_cp(container_text, j).cp)) {
                        j += decode_cp(container_text, j).len;
                        count++;
                    }
                    return count;
                };
                bool shape = skip_ws() > 0;
                size_t word_begin = j;
                while (j < container_text.size() &&
                       !is_space_cp(decode_cp(container_text, j).cp))
                    j += decode_cp(container_text, j).len;
                shape = shape && j > word_begin;
                skip_ws();
                size_t open = shape && j < container_text.size() &&
                                      container_text[j] == '('
                                  ? j
                                  : std::string::npos;
                size_t close = open == std::string::npos
                                   ? std::string::npos
                                   : container_text.find(')', open);
                if (open != std::string::npos &&
                    close != std::string::npos)
                    edited = normalize_date(
                        container_text.substr(open + 1, close - open - 1),
                        now_date);
            }
        }
        if (!by_id.count(post_id)) order.push_back(post_id);
        by_id[post_id] = PostRow{post_id, topic_id, category_id, position,
                                 author, body, body_bbcode,
                                 normalize_date(date_text, now_date),
                                 edited};
    }
    std::vector<PostRow> posts;
    for (int64_t id : order) posts.push_back(by_id[id]);
    std::stable_sort(posts.begin(), posts.end(),
                     [](const PostRow& a, const PostRow& b) {
                         int64_t pa = a.position ? a.position
                                                 : int64_t{1000000000};
                         int64_t pb = b.position ? b.position
                                                 : int64_t{1000000000};
                         if (pa != pb) return pa < pb;
                         return a.id < b.id;
                     });
    std::string out = "[";
    for (size_t i = 0; i < posts.size(); i++) {
        PostRow& p = posts[i];
        if (!p.position)
            p.position = (page - 1) * per_page + static_cast<int64_t>(i) + 1;
        if (i) out += ",";
        out += JsonObj()
                   .num("id", p.id)
                   .num("topic_id", p.topic_id)
                   .num("category_id", p.category_id)
                   .str("author", p.author)
                   .str("body_text", p.body_text)
                   .str("body_bbcode", p.body_bbcode)
                   .str("created_at", p.created_at)
                   .str("edited_at", p.edited_at)
                   .num("position", p.position)
                   .done();
    }
    return out + "]";
}

// ------------------------------------------------------------------
// Minimal JSON reader for dedupe/cache inputs (Python json.dumps).
// Numbers keep their raw token so dedupe round-trips faithfully.
// ------------------------------------------------------------------

struct Json {
    enum Type { Null, Bool, Number, String, Array, Object } type = Null;
    bool boolean = false;
    std::string str;  // String value or raw Number token
    std::vector<Json> items;
    std::vector<std::pair<std::string, Json>> fields;

    const Json* field(const std::string& name) const {
        if (type != Object) return nullptr;
        for (size_t i = fields.size(); i-- > 0;)
            if (fields[i].first == name) return &fields[i].second;
        return nullptr;
    }
    int64_t as_int(int64_t fallback = 0) const {
        if (type == Number) return std::atoll(str.c_str());
        if (type == String) return std::atoll(str.c_str());
        return fallback;
    }
    std::string as_string() const {
        return type == String ? str : std::string();
    }
};

struct JsonParser {
    const char* p;
    const char* end;
    bool ok = true;

    void ws() {
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' ||
                           *p == '\r'))
            p++;
    }
    bool consume(char c) {
        ws();
        if (p < end && *p == c) { p++; return true; }
        return false;
    }
    std::string parse_string() {
        std::string out;
        if (p >= end || *p != '"') { ok = false; return out; }
        p++;
        while (p < end && *p != '"') {
            if (*p == '\\' && p + 1 < end) {
                p++;
                switch (*p) {
                    case 'n': out += '\n'; break;
                    case 't': out += '\t'; break;
                    case 'r': out += '\r'; break;
                    case 'b': out += '\b'; break;
                    case 'f': out += '\f'; break;
                    case '/': out += '/'; break;
                    case '\\': out += '\\'; break;
                    case '"': out += '"'; break;
                    case 'u': {
                        auto hex4 = [&]() -> uint32_t {
                            uint32_t v = 0;
                            for (int k = 0; k < 4 && p + 1 < end; k++) {
                                p++;
                                v <<= 4;
                                if (*p >= '0' && *p <= '9') v += *p - '0';
                                else if (*p >= 'a' && *p <= 'f')
                                    v += *p - 'a' + 10;
                                else if (*p >= 'A' && *p <= 'F')
                                    v += *p - 'A' + 10;
                                else ok = false;
                            }
                            return v;
                        };
                        uint32_t cp = hex4();
                        if (cp >= 0xD800 && cp <= 0xDBFF &&
                            p + 2 < end && p[1] == '\\' && p[2] == 'u') {
                            p += 2;
                            uint32_t lo = hex4();
                            if (lo >= 0xDC00 && lo <= 0xDFFF)
                                cp = 0x10000 + ((cp - 0xD800) << 10) +
                                     (lo - 0xDC00);
                            else
                                cp = 0xFFFD;
                        }
                        append_cp(out, cp);
                        break;
                    }
                    default: ok = false; break;
                }
                p++;
            } else {
                out += *p++;
            }
        }
        if (p < end) p++; else ok = false;
        return out;
    }
    Json parse_value(int depth = 0) {
        Json value;
        if (depth > 200) { ok = false; return value; }
        ws();
        if (p >= end) { ok = false; return value; }
        char c = *p;
        if (c == '{') {
            value.type = Json::Object;
            p++;
            if (consume('}')) return value;
            while (true) {
                ws();
                std::string name = parse_string();
                if (!consume(':')) { ok = false; return value; }
                Json field = parse_value(depth + 1);
                value.fields.emplace_back(name, std::move(field));
                if (consume('}')) break;
                if (!consume(',')) { ok = false; return value; }
            }
            return value;
        }
        if (c == '[') {
            value.type = Json::Array;
            p++;
            if (consume(']')) return value;
            while (true) {
                value.items.push_back(parse_value(depth + 1));
                if (consume(']')) break;
                if (!consume(',')) { ok = false; return value; }
            }
            return value;
        }
        if (c == '"') {
            value.type = Json::String;
            value.str = parse_string();
            return value;
        }
        if (std::strncmp(p, "true", 4) == 0 && p + 4 <= end) {
            value.type = Json::Bool;
            value.boolean = true;
            p += 4;
            return value;
        }
        if (std::strncmp(p, "false", 5) == 0 && p + 5 <= end) {
            value.type = Json::Bool;
            p += 5;
            return value;
        }
        if (std::strncmp(p, "null", 4) == 0 && p + 4 <= end) {
            p += 4;
            return value;
        }
        const char* begin = p;
        while (p < end && (std::isdigit(static_cast<unsigned char>(*p)) ||
                           *p == '-' || *p == '+' || *p == '.' ||
                           *p == 'e' || *p == 'E'))
            p++;
        if (p == begin) { ok = false; return value; }
        value.type = Json::Number;
        value.str.assign(begin, p);
        return value;
    }
};

bool parse_json(const std::string& text, Json& out) {
    JsonParser parser{text.data(), text.data() + text.size(), true};
    out = parser.parse_value();
    parser.ws();
    return parser.ok && parser.p == parser.end;
}

void json_write(std::string& out, const Json& value) {
    switch (value.type) {
        case Json::Null: out += "null"; break;
        case Json::Bool: out += value.boolean ? "true" : "false"; break;
        case Json::Number: out += value.str; break;
        case Json::String: json_escape(out, value.str); break;
        case Json::Array:
            out += "[";
            for (size_t i = 0; i < value.items.size(); i++) {
                if (i) out += ",";
                json_write(out, value.items[i]);
            }
            out += "]";
            break;
        case Json::Object:
            out += "{";
            for (size_t i = 0; i < value.fields.size(); i++) {
                if (i) out += ",";
                json_escape(out, value.fields[i].first);
                out += ":";
                json_write(out, value.fields[i].second);
            }
            out += "}";
            break;
    }
}

// Dedupe rows by key: first-insertion order, last value wins
// (Python dict semantics). Rows missing the key keep their place
// under a unique sentinel so nothing is silently dropped.
std::string dedupe_json(const std::string& text, const std::string& key) {
    Json root;
    if (!parse_json(text, root) || root.type != Json::Array) return "";
    std::vector<size_t> order;
    std::unordered_map<std::string, size_t> index;
    std::vector<const Json*> winners;
    for (size_t i = 0; i < root.items.size(); i++) {
        const Json* key_value = root.items[i].field(key);
        std::string token;
        if (key_value) {
            json_write(token, *key_value);
        } else {
            token = "\x00missing:" + std::to_string(i);
        }
        auto found = index.find(token);
        if (found == index.end()) {
            index[token] = order.size();
            order.push_back(i);
            winners.push_back(&root.items[i]);
        } else {
            winners[found->second] = &root.items[i];
        }
    }
    std::string out = "[";
    for (size_t i = 0; i < winners.size(); i++) {
        if (i) out += ",";
        json_write(out, *winners[i]);
    }
    return out + "]";
}

// ------------------------------------------------------------------
// Latest-posts cache index (cache.LatestPostsCache accounting).
// Python keeps the post dicts; this owns dedupe, trimmed-size
// accounting, the sorted (created_at, id) key index, skip-old
// backfill posts and oldest-first byte-budget eviction.
// ------------------------------------------------------------------

struct CacheIndex {
    int64_t max_bytes;
    int64_t body_chars;
    // Ordered map, not a sorted vector: inserting into a 47k-entry
    // vector memmoves megabytes of string pairs per post.
    std::map<std::pair<std::string, int64_t>, int64_t> keys;
    struct Entry {
        int64_t size;
        std::string created_at;
    };
    std::unordered_map<int64_t, Entry> sizes;
    int64_t bytes = 0;

    // Trimmed UTF-8 byte length of a body field: Python slices by
    // codepoints (body[:body_chars]), charge is UTF-8 bytes.
    int64_t trimmed_bytes(const std::string& body) const {
        int64_t chars = 0;
        size_t i = 0;
        while (i < body.size() && chars < body_chars) {
            i += decode_cp(body, i).len;
            chars++;
        }
        return static_cast<int64_t>(i);
    }

    // LatestPostsCache.estimate_bytes(_trim(post))
    int64_t estimate(const Json& post) const {
        int64_t total = 1024;  // _POST_OVERHEAD_BYTES
        if (post.type != Json::Object) return total;
        for (const auto& [name, value] : post.fields) {
            if (value.type == Json::String) {
                if (name == "body_text" || name == "body_bbcode")
                    total += trimmed_bytes(value.str);
                else
                    total += static_cast<int64_t>(value.str.size());
            } else if (value.type != Json::Null) {
                total += 32;
            }
        }
        // _trim adds "truncated": True when a body was cut.
        for (const char* name : {"body_text", "body_bbcode"}) {
            const Json* body = post.field(name);
            if (body && body->type == Json::String &&
                trimmed_bytes(body->str) <
                    static_cast<int64_t>(body->str.size())) {
                if (!post.field("truncated")) total += 32;
                break;
            }
        }
        return total;
    }

    void erase_key(const std::pair<std::string, int64_t>& key) {
        keys.erase(key);
    }

    void insert(int64_t pid, const std::string& created_at, int64_t size) {
        auto old = sizes.find(pid);
        if (old != sizes.end()) {
            bytes -= old->second.size;
            erase_key({old->second.created_at, pid});
        }
        sizes[pid] = {size, created_at};
        bytes += size;
        keys[{created_at, pid}] = size;
    }

    std::vector<int64_t> evict() {
        std::vector<int64_t> evicted;
        while (bytes > max_bytes && keys.size() > 1) {
            auto it = keys.begin();
            int64_t pid = it->first.second;
            bytes -= it->second;
            evicted.push_back(pid);
            sizes.erase(pid);
            keys.erase(it);
        }
        return evicted;
    }

    std::string result_json(const std::vector<int64_t>& inserted_idx,
                            const std::vector<int64_t>& evicted,
                            int64_t retained) const {
        std::string out = "{\"inserted\":[";
        for (size_t i = 0; i < inserted_idx.size(); i++) {
            if (i) out += ",";
            out += std::to_string(inserted_idx[i]);
        }
        out += "],\"evicted\":[";
        for (size_t i = 0; i < evicted.size(); i++) {
            if (i) out += ",";
            out += std::to_string(evicted[i]);
        }
        out += "],\"retained\":" + std::to_string(retained) +
               ",\"count\":" + std::to_string(keys.size()) +
               ",\"bytes\":" + std::to_string(bytes) + "}";
        return out;
    }

    struct Item {
        int64_t id;
        std::string created_at;
        int64_t size;
    };

    struct Result {
        std::vector<int64_t> inserted;
        std::vector<int64_t> evicted;
        int64_t retained = 0;
    };

    Result add_items(const std::vector<Item>& items) {
        std::vector<int64_t> inserted;
        bool have_oldest = !keys.empty();
        std::pair<std::string, int64_t> oldest =
            have_oldest ? keys.begin()->first
                        : std::make_pair(std::string(), int64_t{0});
        for (size_t i = 0; i < items.size(); i++) {
            int64_t pid = items[i].id;
            const std::string& created_at = items[i].created_at;
            int64_t size = items[i].size;
            // Skip old backfill posts that would evict immediately.
            if (have_oldest && !sizes.count(pid) &&
                std::make_pair(created_at, pid) <= oldest &&
                bytes + size > max_bytes)
                continue;
            insert(pid, created_at, size);
            inserted.push_back(static_cast<int64_t>(i));
        }
        Result result;
        result.inserted = inserted;
        result.evicted = evict();
        for (const Item& item : items)
            if (sizes.count(item.id)) result.retained++;
        return result;
    }

    std::string add(const Json& posts) {
        std::vector<Item> items;
        for (const Json& post : posts.items) {
            const Json* id_value = post.field("id");
            if (!id_value) continue;
            const Json* created_value = post.field("created_at");
            items.push_back({id_value->as_int(),
                             created_value ? created_value->as_string()
                                           : "",
                             estimate(post)});
        }
        // Inserted indices refer to the compacted item list; the
        // JSON path is only a fallback for exotic row shapes.
        Result r = add_items(items);
        return result_json(r.inserted, r.evicted, r.retained);
    }

    Result refresh_items(const std::vector<Item>& items) {
        keys.clear();
        sizes.clear();
        bytes = 0;
        std::vector<int64_t> inserted;
        for (size_t i = 0; i < items.size(); i++) {
            int64_t pid = items[i].id;
            int64_t size = items[i].size;
            if (bytes + size > max_bytes && !keys.empty()) break;
            if (sizes.count(pid)) continue;
            const std::string& created_at = items[i].created_at;
            sizes[pid] = {size, created_at};
            bytes += size;
            keys[{created_at, pid}] = size;
            inserted.push_back(static_cast<int64_t>(i));
        }
        Result result;
        result.inserted = inserted;
        result.retained = static_cast<int64_t>(keys.size());
        return result;
    }

    std::string refresh(const Json& posts) {
        std::vector<Item> items;
        for (const Json& post : posts.items) {
            const Json* id_value = post.field("id");
            if (!id_value) continue;
            const Json* created_value = post.field("created_at");
            items.push_back({id_value->as_int(),
                             created_value ? created_value->as_string()
                                           : "",
                             estimate(post)});
        }
        Result r = refresh_items(items);
        return result_json(r.inserted, r.evicted, r.retained);
    }
};

}  // namespace

// ------------------------------------------------------------------
// C ABI
// ------------------------------------------------------------------

FH_EXPORT const char* fh_version() { return "1"; }

FH_EXPORT void fh_free(char* ptr) { std::free(ptr); }

FH_EXPORT char* fh_parse_posts(const char* html, int64_t topic_id,
                               int64_t category_id, int64_t page,
                               int64_t per_page, const char* now_date) {
    if (!html || !now_date) return nullptr;
    return dup_cstr(parse_posts_json(html, topic_id, category_id, page,
                                     per_page, now_date));
}

FH_EXPORT char* fh_parse_posts_v2(const char* html, int64_t topic_id,
                                  int64_t category_id, int64_t page,
                                  int64_t per_page, const char* now_date,
                                  int64_t include_bbcode) {
    if (!html || !now_date) return nullptr;
    return dup_cstr(parse_posts_json(html, topic_id, category_id, page,
                                     per_page, now_date,
                                     include_bbcode != 0));
}

FH_EXPORT char* fh_parse_topic_list(const char* html, int64_t category_id,
                                    const char* now_date) {
    if (!html || !now_date) return nullptr;
    return dup_cstr(parse_topic_list_json(html, category_id, now_date));
}

FH_EXPORT char* fh_parse_categories(const char* html,
                                    const char* now_date) {
    if (!html || !now_date) return nullptr;
    return dup_cstr(parse_categories_json(html, now_date));
}

FH_EXPORT char* fh_parse_topic_title(const char* html) {
    if (!html) return nullptr;
    return dup_cstr(parse_topic_title(html));
}

FH_EXPORT int64_t fh_max_page(const char* html) {
    return html ? max_page(html) : 1;
}

FH_EXPORT char* fh_normalize_date(const char* text, const char* now_date) {
    if (!text || !now_date) return nullptr;
    return dup_cstr(normalize_date(text, now_date));
}

FH_EXPORT char* fh_html_fragment_to_bbcode(const char* html) {
    if (!html) return nullptr;
    Dom dom = parse_dom(html);
    return dup_cstr(html_to_bbcode(dom.root));
}

FH_EXPORT char* fh_html_fragment_to_text(const char* html) {
    if (!html) return nullptr;
    Dom dom = parse_dom(html);
    return dup_cstr(node_text(dom.root));
}

FH_EXPORT char* fh_dedupe_json(const char* json, const char* key) {
    if (!json || !key) return nullptr;
    std::string out = dedupe_json(json, key);
    return out.empty() ? nullptr : dup_cstr(out);
}

FH_EXPORT void* fh_cache_create(int64_t max_bytes, int64_t body_chars) {
    return new CacheIndex{std::max<int64_t>(1, max_bytes), body_chars};
}

FH_EXPORT void fh_cache_destroy(void* handle) {
    delete static_cast<CacheIndex*>(handle);
}

FH_EXPORT char* fh_cache_add(void* handle, const char* posts_json) {
    if (!handle || !posts_json) return nullptr;
    Json posts;
    if (!parse_json(posts_json, posts) || posts.type != Json::Array)
        return nullptr;
    return dup_cstr(static_cast<CacheIndex*>(handle)->add(posts));
}

FH_EXPORT char* fh_cache_refresh(void* handle, const char* posts_json) {
    if (!handle || !posts_json) return nullptr;
    Json posts;
    if (!parse_json(posts_json, posts) || posts.type != Json::Array)
        return nullptr;
    return dup_cstr(static_cast<CacheIndex*>(handle)->refresh(posts));
}

FH_EXPORT char* fh_cache_latest_ids(void* handle, int64_t limit,
                                    int64_t offset) {
    if (!handle) return nullptr;
    auto* cache = static_cast<CacheIndex*>(handle);
    std::string out = "[";
    int64_t skipped = 0, taken = 0;
    bool first = true;
    for (auto it = cache->keys.rbegin();
         it != cache->keys.rend() && taken < limit; ++it) {
        if (skipped++ < offset) continue;
        if (!first) out += ",";
        first = false;
        out += std::to_string(it->first.second);
        taken++;
    }
    return dup_cstr(out + "]");
}

FH_EXPORT char* fh_cache_ordered_ids(void* handle,
                                     const char* stop_created,
                                     int64_t stop_id, int has_stop) {
    if (!handle) return nullptr;
    auto* cache = static_cast<CacheIndex*>(handle);
    auto stop = std::make_pair(std::string(stop_created ? stop_created : ""),
                               stop_id);
    std::string out = "[";
    bool first = true;
    for (auto it = cache->keys.rbegin(); it != cache->keys.rend(); ++it) {
        if (has_stop && it->first <= stop) break;
        if (!first) out += ",";
        first = false;
        out += std::to_string(it->first.second);
    }
    return dup_cstr(out + "]");
}

// Binary cache input: Python passes parallel arrays instead of JSON
// (serialising 60k post bodies to JSON cost more than the Python
// cache it replaced). Body fields arrive as precomputed trimmed
// UTF-8 byte lengths; created_at values arrive as one joined blob
// with per-item lengths. other_bytes is the size estimate excluding
// the two body fields. flags: bit0 = a body was cut by trimming,
// bit1 = post already carries a "truncated" field.
static std::vector<CacheIndex::Item> cache_items_from_binary(
        int64_t n, const int64_t* ids, const char* created_blob,
        const int64_t* created_lens, const int64_t* text_bytes,
        const int64_t* bbcode_bytes, const int64_t* other_bytes,
        const int64_t* flags) {
    std::vector<CacheIndex::Item> items;
    items.reserve(n);
    size_t offset = 0;
    for (int64_t i = 0; i < n; i++) {
        std::string created(created_blob + offset, created_lens[i]);
        offset += created_lens[i];
        int64_t size = other_bytes[i] + text_bytes[i] + bbcode_bytes[i];
        if ((flags[i] & 1) && !(flags[i] & 2)) size += 32;
        items.push_back({ids[i], created, size});
    }
    return items;
}

// Binary-result variants: inserted indices and evicted IDs are
// written to caller buffers (evicted capacity must be >= current
// count + n); counts = {inserted, evicted, retained, count, bytes}.
static void write_result(const CacheIndex& cache,
                         const CacheIndex::Result& result,
                         int64_t* out_inserted, int64_t* out_evicted,
                         int64_t* counts) {
    for (size_t i = 0; i < result.inserted.size(); i++)
        out_inserted[i] = result.inserted[i];
    for (size_t i = 0; i < result.evicted.size(); i++)
        out_evicted[i] = result.evicted[i];
    counts[0] = static_cast<int64_t>(result.inserted.size());
    counts[1] = static_cast<int64_t>(result.evicted.size());
    counts[2] = result.retained;
    counts[3] = static_cast<int64_t>(cache.keys.size());
    counts[4] = cache.bytes;
}

FH_EXPORT int64_t fh_cache_add_bin2(
        void* handle, int64_t n, const int64_t* ids,
        const char* created_blob, const int64_t* created_lens,
        const int64_t* text_bytes, const int64_t* bbcode_bytes,
        const int64_t* other_bytes, const int64_t* flags,
        int64_t* out_inserted, int64_t* out_evicted,
        int64_t* counts) {
    if (!handle || n < 0) return -1;
    auto* cache = static_cast<CacheIndex*>(handle);
    write_result(*cache,
                 cache->add_items(cache_items_from_binary(
                     n, ids, created_blob, created_lens, text_bytes,
                     bbcode_bytes, other_bytes, flags)),
                 out_inserted, out_evicted, counts);
    return 0;
}

FH_EXPORT int64_t fh_cache_refresh_bin2(
        void* handle, int64_t n, const int64_t* ids,
        const char* created_blob, const int64_t* created_lens,
        const int64_t* text_bytes, const int64_t* bbcode_bytes,
        const int64_t* other_bytes, const int64_t* flags,
        int64_t* out_inserted, int64_t* out_evicted,
        int64_t* counts) {
    if (!handle || n < 0) return -1;
    auto* cache = static_cast<CacheIndex*>(handle);
    write_result(*cache,
                 cache->refresh_items(cache_items_from_binary(
                     n, ids, created_blob, created_lens, text_bytes,
                     bbcode_bytes, other_bytes, flags)),
                 out_inserted, out_evicted, counts);
    return 0;
}

// Dedupe int64 IDs: writes winner indices (first-insertion order,
// last occurrence wins) to out_indices, returns winner count.
FH_EXPORT int64_t fh_dedupe_ids(const int64_t* ids, int64_t n,
                                int64_t* out_indices) {
    if (!ids || !out_indices || n < 0) return -1;
    std::unordered_map<int64_t, int64_t> slot;
    slot.reserve(n * 2);
    int64_t winners = 0;
    for (int64_t i = 0; i < n; i++) {
        auto found = slot.find(ids[i]);
        if (found == slot.end()) {
            slot[ids[i]] = winners;
            out_indices[winners++] = i;
        } else {
            out_indices[found->second] = i;
        }
    }
    return winners;
}

FH_EXPORT char* fh_cache_stats(void* handle) {
    if (!handle) return nullptr;
    auto* cache = static_cast<CacheIndex*>(handle);
    return dup_cstr("{\"count\":" +
                    std::to_string(cache->keys.size()) +
                    ",\"bytes\":" + std::to_string(cache->bytes) + "}");
}
