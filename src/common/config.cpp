#include "common/types.h"
#include "common/util.h"

#include <algorithm>

Config::Config() {
    port = int(envl("PORT", 10000));
    db_dir = envs("DB_DIR", "/tmp/db");
    rps = std::max(1L, std::min(envl("SCRAPE_RPS", 200), 1000L));
    workers = int(std::max(1L, std::min(envl("WORKERS", 32), 128L)));
    producer_threads =
        int(std::max(1L, std::min(envl("PRODUCER_THREADS", 4), 16L)));
    b2_sync_seconds = std::max(30L, envl("B2_SYNC_SECONDS", 300));
    b2_meta_sync_seconds = std::max(60L, envl("B2_META_SYNC_SECONDS", 600));
    b2_max_categories = std::max(1L, std::min(envl("B2_MAX_CATEGORIES", 4), 64L));

    // B2 names stay supported. S3_* aliases let the same binary use
    // Cloudflare R2 or another S3-compatible store without a rebuild.
    b2_bucket = normalize_b2_bucket(
        envs("B2_BUCKET", envs("S3_BUCKET", "scratch-indexer")));
    b2_endpoint = normalize_b2_endpoint(
        envs("B2_ENDPOINT", envs("S3_ENDPOINT",
             "https://s3.us-east-005.backblazeb2.com")));
    b2_region = trim(envs("B2_REGION", envs("S3_REGION", "us-east-005")));
    b2_key = envs("B2_KEY_ID", envs("S3_KEY_ID", envs("AWS_ACCESS_KEY_ID")));
    b2_secret = envs("B2_APPLICATION_KEY",
                     envs("S3_SECRET", envs("AWS_SECRET_ACCESS_KEY")));
    b2_retries = std::max(1L, std::min(envl("B2_RETRIES", 4), 8L));
    b2_unsigned_payload = envb("B2_UNSIGNED_PAYLOAD", false);

    geonix = envl("PROXIES", 0) != 0;
    geonix_limit = std::max(1L, std::min(envl("GEONIX_LIMIT", 200), 1000L));
    hedge_ms = std::max(0L, envl("HEDGE_MS", 0));

    warp = envl("WARP", 1) != 0;
    warp_port = std::max(1L, std::min(envl("WARP_PORT", 1080), 65000L));
    warp_tunnels = int(std::max(1L, std::min(envl("WARP_TUNNELS", 1), 8L)));
    warp_rotate_fails = std::max(1L, envl("WARP_ROTATE_FAILS", 30));
    warp_min_rotate_s = std::max(10L, envl("WARP_MIN_ROTATE_S", 60));
    proxy_urls = envs("PROXY_URLS");
    cors_lol_key = envs("CORS_LOL_KEY", envs("CORS_LOL_API_KEY"));
    scrape = envl("SCRAPE", 1) != 0;

    // Body storage is the largest CPU and disk cost. The live API only
    // serves counts and health, so the default is metadata-only.
    store_bodies = envb("STORE_BODIES", false);
    store_html = envb("STORE_HTML", false);
    store_bbcode = envb("STORE_BBCODE", false);
    store_title = envb("STORE_TITLE", false);
    sqlite_sync_off = envb("SQLITE_SYNC_OFF", false);

    queue_gate = std::max(500L, std::min(envl("QUEUE_GATE", 4000), 30000L));
    reindex_pages = std::max(1L, std::min(envl("REINDEX_PAGES", 1), 20L));
    reindex_seconds = std::max(30L, envl("REINDEX_SECONDS", 60));
    reindex_topics_per_category = std::max(
        1L, std::min(envl("REINDEX_TOPICS_PER_CATEGORY", 25), 200L));
    direct_sample = envb("DIRECT_SAMPLE", true);

    // --- File-based storage architecture ---
    // Sync local JSONL files to S3/B2 every N seconds (default 60).
    file_sync_seconds = std::max(10L, envl("FILE_SYNC_SECONDS", 60));
    // After a successful S3 sync, delete local JSONL files.
    file_delete_after_sync = envb("FILE_DELETE_AFTER_SYNC", true);
    // Central coordinator assigns sequential post IDs to workers.
    coordinator_enabled = envb("COORDINATOR_ENABLED", true);
    // Start scraping from this post ID (1 = from the beginning).
    start_post_id = std::max(1LL, (long long)envl("START_POST_ID", 1));
    // Maximum post ID to scrape (0 = unlimited).
    max_post_id = std::max(0LL, (long long)envl("MAX_POST_ID", 0));
}
