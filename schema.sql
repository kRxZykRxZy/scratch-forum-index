CREATE TABLE IF NOT EXISTS categories (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        description TEXT DEFAULT '',
        group_name TEXT DEFAULT '',
        topic_count INTEGER DEFAULT 0,
        post_count INTEGER DEFAULT 0,
        last_post_at TEXT DEFAULT '',
        last_post_by TEXT DEFAULT '',
        updated_at TEXT DEFAULT ''
    );

CREATE TABLE IF NOT EXISTS topics (
        id INTEGER PRIMARY KEY,
        category_id INTEGER DEFAULT 0,
        title TEXT NOT NULL DEFAULT '',
        author TEXT DEFAULT '',
        replies INTEGER DEFAULT 0,
        views INTEGER DEFAULT 0,
        sticky INTEGER DEFAULT 0,
        closed INTEGER DEFAULT 0,
        last_post_at TEXT DEFAULT '',
        last_post_by TEXT DEFAULT '',
        scraped_at TEXT DEFAULT ''
    );

CREATE TABLE IF NOT EXISTS posts (
        id INTEGER PRIMARY KEY,
        topic_id INTEGER NOT NULL DEFAULT 0,
        category_id INTEGER DEFAULT 0,
        author TEXT DEFAULT '',
        body_text TEXT DEFAULT '',
        body_bbcode TEXT DEFAULT '',
        created_at TEXT DEFAULT '',
        edited_at TEXT DEFAULT '',
        position INTEGER DEFAULT 0,
        scraped_at TEXT DEFAULT ''
    );

CREATE INDEX IF NOT EXISTS idx_posts_created ON posts(created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_posts_topic ON posts(topic_id, position, id);

CREATE INDEX IF NOT EXISTS idx_posts_author ON posts(author);

CREATE INDEX IF NOT EXISTS idx_topics_category ON topics(category_id, last_post_at DESC);

CREATE INDEX IF NOT EXISTS idx_topics_title ON topics(title);

CREATE INDEX IF NOT EXISTS idx_posts_author_created ON posts(author, created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_posts_category_created ON posts(category_id, created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_topics_last_post ON topics(last_post_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_topics_category_sticky ON topics(category_id, sticky DESC, last_post_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS scrape_state (
        key TEXT PRIMARY KEY,
        value TEXT DEFAULT '',
        updated_at TEXT DEFAULT ''
    );

CREATE TABLE IF NOT EXISTS scrape_runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        started_at TEXT DEFAULT '',
        finished_at TEXT DEFAULT '',
        mode TEXT DEFAULT '',
        pages INTEGER DEFAULT 0,
        topics INTEGER DEFAULT 0,
        posts INTEGER DEFAULT 0,
        errors INTEGER DEFAULT 0,
        note TEXT DEFAULT ''
    );
