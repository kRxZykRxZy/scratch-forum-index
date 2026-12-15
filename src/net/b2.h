#pragma once

#include <string>

bool b2_enabled();
void b2_start();
void b2_stop();
void b2_restore_all();
void b2_sync_all();
std::string b2_manifest_json();

// Upload a single object to the configured S3/B2 bucket.
// Returns true on success.
bool s3_put(const std::string& key, const std::string& body,
            const std::string& content_type);
