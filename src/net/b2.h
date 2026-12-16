#pragma once

#include <string>

bool b2_enabled();
void b2_start();
void b2_stop();
// 1 = restored; 0 = new/disabled; -1 = configured storage failure.
int b2_restore_counter();
bool b2_sync_counter();
bool b2_sync_counter(const std::string& checkpoint);
void b2_restore_all();
void b2_sync_all();
std::string b2_manifest_json();
bool s3_put(const std::string& key, const std::string& body,
            const std::string& content_type);
