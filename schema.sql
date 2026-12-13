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

-- Full-text search index (FTS5). The app creates these best-effort in
-- Database._init_fts() and backfills existing rows once with
--   INSERT INTO posts_fts(posts_fts) VALUES('rebuild');
--   INSERT INTO topics_fts(topics_fts) VALUES('rebuild');
-- (gated by the scrape_state key 'fts_backfill_v1'). If FTS5 is
-- unavailable on the database (e.g. a Turso/libSQL build without it),
-- creation fails, the triggers are dropped again, and search falls
-- back to LIKE -- so applying this file manually is optional.
-- External-content + detail='none': only the inverted index is
-- stored, no second copy of the text and no term positions.
CREATE VIRTUAL TABLE IF NOT EXISTS posts_fts USING fts5(
        body_text, body_bbcode, author,
        content='posts', content_rowid='id',
        tokenize='unicode61 remove_diacritics 2', detail='none'
    );

CREATE VIRTUAL TABLE IF NOT EXISTS topics_fts USING fts5(
        title, author,
        content='topics', content_rowid='id',
        tokenize='unicode61 remove_diacritics 2', detail='none'
    );

CREATE TRIGGER IF NOT EXISTS posts_fts_ai
        AFTER INSERT ON posts BEGIN
            INSERT INTO posts_fts(rowid, body_text, body_bbcode, author)
            VALUES (new.id, new.body_text, new.body_bbcode, new.author);
        END;

CREATE TRIGGER IF NOT EXISTS posts_fts_ad
        AFTER DELETE ON posts BEGIN
            INSERT INTO posts_fts(posts_fts, rowid, body_text,
                                  body_bbcode, author)
            VALUES ('delete', old.id, old.body_text, old.body_bbcode,
                    old.author);
        END;

CREATE TRIGGER IF NOT EXISTS posts_fts_au
        AFTER UPDATE ON posts
        WHEN old.body_text IS NOT new.body_text
          OR old.body_bbcode IS NOT new.body_bbcode
          OR old.author IS NOT new.author
        BEGIN
            INSERT INTO posts_fts(posts_fts, rowid, body_text,
                                  body_bbcode, author)
            VALUES ('delete', old.id, old.body_text, old.body_bbcode,
                    old.author);
            INSERT INTO posts_fts(rowid, body_text, body_bbcode, author)
            VALUES (new.id, new.body_text, new.body_bbcode, new.author);
        END;

CREATE TRIGGER IF NOT EXISTS topics_fts_ai
        AFTER INSERT ON topics BEGIN
            INSERT INTO topics_fts(rowid, title, author)
            VALUES (new.id, new.title, new.author);
        END;

CREATE TRIGGER IF NOT EXISTS topics_fts_ad
        AFTER DELETE ON topics BEGIN
            INSERT INTO topics_fts(topics_fts, rowid, title, author)
            VALUES ('delete', old.id, old.title, old.author);
        END;

CREATE TRIGGER IF NOT EXISTS topics_fts_au
        AFTER UPDATE ON topics
        WHEN old.title IS NOT new.title
          OR old.author IS NOT new.author
        BEGIN
            INSERT INTO topics_fts(topics_fts, rowid, title, author)
            VALUES ('delete', old.id, old.title, old.author);
            INSERT INTO topics_fts(rowid, title, author)
            VALUES (new.id, new.title, new.author);
        END;
