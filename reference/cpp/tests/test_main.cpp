// Storage Lab / CONTRACT TEST
// Role: 固定公开行为；实现时不要通过删改断言让测试变绿。
// Spec: docs/ROADMAP.md
// Check: ctest --test-dir reference/cpp/build --output-on-failure
#include "storage/engine.hpp"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <sys/wait.h>
#include <unistd.h>

namespace {

namespace fs = std::filesystem;
using storage::DB;
using storage::ErrorCode;
using storage::Options;

constexpr std::string_view kCrashWriterFlag = "--crash-writer";
constexpr int kCrashWriterCount = 64;

std::vector<fs::path> g_temp_dirs;

fs::path fresh_temp_dir(std::string_view name) {
  const auto stamp =
      std::chrono::high_resolution_clock::now().time_since_epoch().count();
  const auto dir = fs::temp_directory_path() /
                   ("storage-lab-cpp-" + std::to_string(getpid()) + "-" +
                    std::to_string(stamp) + "-" + std::string(name));
  std::error_code ignored;
  fs::remove_all(dir, ignored);
  fs::create_directories(dir);
  g_temp_dirs.push_back(dir);
  return dir;
}

void cleanup_temp_dirs() {
  for (const auto& dir : g_temp_dirs) {
    std::error_code ignored;
    fs::remove_all(dir, ignored);
  }
}

bool check(bool condition, const char* expression, const char* file, int line) {
  if (condition) {
    return true;
  }
  std::cerr << file << ':' << line << ": check failed: " << expression << '\n';
  return false;
}

#define CHECK(expression) \
  do {                    \
    if (!check((expression), #expression, __FILE__, __LINE__)) { \
      return false;       \
    }                     \
  } while (false)

bool open_ok(const fs::path& dir, const Options& options,
             storage::OpenResult* result) {
  *result = DB::open(dir, options);
  if (!result->status.is_ok()) {
    std::cerr << "DB::open failed: " << result->status.to_string() << '\n';
    return false;
  }
  return result->db != nullptr;
}

bool put_ok(DB& db, std::string_view key, std::string_view value) {
  const storage::Status status = db.put(key, value);
  if (!status.is_ok()) {
    std::cerr << "put(" << key << ") failed: " << status.to_string() << '\n';
    return false;
  }
  return true;
}

bool get_string(DB& db, std::string_view key, std::string* value,
                bool* found) {
  storage::GetResult result = db.get(key);
  if (!result.status.is_ok()) {
    std::cerr << "get(" << key << ") failed: " << result.status.to_string()
              << '\n';
    return false;
  }
  *value = std::move(result.value);
  *found = result.found;
  return true;
}

bool basic_crud_and_clean_reopen() {
  const fs::path dir = fresh_temp_dir("basic");
  storage::OpenResult opened;
  CHECK(open_ok(dir, {}, &opened));
  CHECK(opened.db->put({}, "value").code() == ErrorCode::invalid_argument);
  CHECK(put_ok(*opened.db, "alpha", "one"));
  CHECK(put_ok(*opened.db, "alpha", "two"));
  CHECK(put_ok(*opened.db, "beta", "three"));
  CHECK(opened.db->erase("alpha").is_ok());

  std::string value;
  bool found = false;
  CHECK(get_string(*opened.db, "alpha", &value, &found));
  CHECK(!found);
  CHECK(get_string(*opened.db, "beta", &value, &found));
  CHECK(found && value == "three");
  CHECK(opened.db->close().is_ok());
  CHECK(opened.db->close().is_ok());
  CHECK(opened.db->get("beta").status.code() == ErrorCode::closed);

  CHECK(open_ok(dir, {}, &opened));
  CHECK(get_string(*opened.db, "alpha", &value, &found));
  CHECK(!found);
  CHECK(get_string(*opened.db, "beta", &value, &found));
  CHECK(found && value == "three");
  CHECK(opened.db->close().is_ok());
  return true;
}

bool batch_snapshot_and_iterator() {
  const fs::path dir = fresh_temp_dir("mvcc");
  storage::OpenResult opened;
  CHECK(open_ok(dir, {}, &opened));
  DB& db = *opened.db;
  CHECK(put_ok(db, "old", "remove-me"));

  storage::WriteBatch invalid;
  CHECK(invalid.put("must-not-appear", "x").is_ok());
  CHECK(invalid.put({}, "bad").code() == ErrorCode::invalid_argument);
  CHECK(db.write(invalid).code() == ErrorCode::invalid_argument);
  std::string value;
  bool found = true;
  CHECK(get_string(db, "must-not-appear", &value, &found));
  CHECK(!found);

  storage::WriteBatch batch;
  std::string key = "stable";
  std::string payload = "v1";
  CHECK(batch.put(key, payload).is_ok());
  CHECK(batch.put("new", "v2").is_ok());
  CHECK(batch.erase("old").is_ok());
  key[0] = 'X';
  payload[0] = 'Y';
  CHECK(db.write(batch).is_ok());

  CHECK(put_ok(db, "a", "old-a"));
  CHECK(put_ok(db, std::string_view("a\0", 2), "nul-suffix"));
  CHECK(put_ok(db, "b", "old-b"));
  storage::SnapshotResult snapshot = db.snapshot();
  CHECK(snapshot.status.is_ok() && snapshot.snapshot != nullptr);

  CHECK(put_ok(db, "a", "new-a"));
  CHECK(db.erase("b").is_ok());
  CHECK(put_ok(db, "c", "new-c"));

  storage::GetResult snap_get = snapshot.snapshot->get("a");
  CHECK(snap_get.status.is_ok() && snap_get.found && snap_get.value == "old-a");
  storage::IteratorResult iter_result = snapshot.snapshot->iterate();
  CHECK(iter_result.status.is_ok() && iter_result.iterator != nullptr);
  auto& iter = *iter_result.iterator;
  std::vector<std::string> keys;
  for (iter.seek_to_first(); iter.valid(); iter.next()) {
    keys.emplace_back(iter.key());
  }
  CHECK(iter.status().is_ok());
  CHECK((keys == std::vector<std::string>{"a", std::string("a\0", 2), "b",
                                          "new", "stable"}));
  CHECK(iter.close().is_ok());

  storage::IteratorResult current = db.iterate();
  CHECK(current.status.is_ok() && current.iterator != nullptr);
  current.iterator->seek(std::string_view("a\0", 2));
  std::vector<std::string> suffix;
  for (; current.iterator->valid(); current.iterator->next()) {
    suffix.emplace_back(current.iterator->key());
  }
  CHECK(current.iterator->status().is_ok());
  CHECK((suffix ==
         std::vector<std::string>{std::string("a\0", 2), "c", "new",
                                  "stable"}));
  CHECK(current.iterator->close().is_ok());

  CHECK(snapshot.snapshot->close().is_ok());
  CHECK(snapshot.snapshot->close().is_ok());
  CHECK(snapshot.snapshot->get("a").status.code() == ErrorCode::closed);
  CHECK(db.close().is_ok());

  CHECK(open_ok(dir, {}, &opened));
  CHECK(get_string(*opened.db, "stable", &value, &found));
  CHECK(found && value == "v1");
  CHECK(get_string(*opened.db, "old", &value, &found));
  CHECK(!found);
  CHECK(opened.db->close().is_ok());
  return true;
}

bool flush_compaction_and_reopen() {
  const fs::path dir = fresh_temp_dir("flush");
  Options options;
  options.memtable_bytes = 512;
  storage::OpenResult opened;
  CHECK(open_ok(dir, options, &opened));

  constexpr int count = 2000;
  for (int i = 0; i < count; ++i) {
    const std::string key =
        "key-" + std::to_string(100000 + static_cast<unsigned>(i)).substr(1);
    const std::string value =
        "value-" + std::to_string(100000 + static_cast<unsigned>(i)).substr(1);
    CHECK(put_ok(*opened.db, key, value));
    if (i % 9 == 0) {
      CHECK(opened.db->erase(key).is_ok());
    }
  }
  CHECK(opened.db->flush().is_ok());
  CHECK(opened.db->compact().is_ok());
  const storage::Stats stats = opened.db->stats();
  CHECK(stats.flush_count > 0 && stats.sstable_count > 0);
  CHECK(opened.db->close().is_ok());

  CHECK(open_ok(dir, options, &opened));
  for (int i = 0; i < count; ++i) {
    const std::string n =
        std::to_string(100000 + static_cast<unsigned>(i)).substr(1);
    const std::string key = "key-" + n;
    std::string value;
    bool found = false;
    CHECK(get_string(*opened.db, key, &value, &found));
    if (i % 9 == 0) {
      CHECK(!found);
    } else {
      CHECK(found && value == "value-" + n);
    }
  }
  CHECK(opened.db->close().is_ok());
  return true;
}

bool active_snapshot_survives_compaction() {
  const fs::path dir = fresh_temp_dir("snapshot-compaction");
  storage::OpenResult opened;
  CHECK(open_ok(dir, {}, &opened));
  CHECK(put_ok(*opened.db, "a", "old-a"));
  CHECK(put_ok(*opened.db, "b", "old-b"));
  storage::SnapshotResult snapshot = opened.db->snapshot();
  CHECK(snapshot.status.is_ok() && snapshot.snapshot != nullptr);

  CHECK(put_ok(*opened.db, "a", "new-a"));
  CHECK(opened.db->erase("b").is_ok());
  CHECK(put_ok(*opened.db, "c", "new-c"));
  CHECK(opened.db->flush().is_ok());
  CHECK(opened.db->compact().is_ok());

  storage::GetResult old_a = snapshot.snapshot->get("a");
  CHECK(old_a.status.is_ok() && old_a.found && old_a.value == "old-a");
  storage::GetResult old_b = snapshot.snapshot->get("b");
  CHECK(old_b.status.is_ok() && old_b.found && old_b.value == "old-b");

  storage::IteratorResult iterator =
      opened.db->iterate(snapshot.snapshot.get());
  CHECK(iterator.status.is_ok() && iterator.iterator != nullptr);
  std::vector<std::string> keys;
  for (iterator.iterator->seek_to_first(); iterator.iterator->valid();
       iterator.iterator->next()) {
    keys.emplace_back(iterator.iterator->key());
  }
  CHECK(iterator.iterator->status().is_ok());
  CHECK((keys == std::vector<std::string>{"a", "b"}));
  CHECK(iterator.iterator->close().is_ok());

  CHECK(snapshot.snapshot->close().is_ok());
  CHECK(opened.db->compact().is_ok());
  CHECK(opened.db->close().is_ok());

  CHECK(open_ok(dir, {}, &opened));
  std::string value;
  bool found = false;
  CHECK(get_string(*opened.db, "a", &value, &found));
  CHECK(found && value == "new-a");
  CHECK(get_string(*opened.db, "b", &value, &found));
  CHECK(!found);
  CHECK(get_string(*opened.db, "c", &value, &found));
  CHECK(found && value == "new-c");
  CHECK(opened.db->close().is_ok());
  return true;
}

bool concurrent_writers() {
  const fs::path dir = fresh_temp_dir("concurrent");
  storage::OpenResult opened;
  CHECK(open_ok(dir, {}, &opened));

  constexpr int writers = 8;
  constexpr int per_writer = 250;
  std::atomic<bool> failed = false;
  std::vector<std::thread> threads;
  threads.reserve(writers);
  for (int writer = 0; writer < writers; ++writer) {
    threads.emplace_back([&, writer] {
      for (int i = 0; i < per_writer; ++i) {
        const std::string key = "w" + std::to_string(writer) + "-" +
                                std::to_string(10000 + static_cast<unsigned>(i))
                                    .substr(1);
        const std::string value = "v" + std::to_string(writer) + "-" +
                                  std::to_string(10000 +
                                                 static_cast<unsigned>(i))
                                      .substr(1);
        if (!opened.db->put(key, value).is_ok()) {
          failed.store(true);
          return;
        }
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  CHECK(!failed.load());
  CHECK(opened.db->close().is_ok());

  CHECK(open_ok(dir, {}, &opened));
  for (int writer = 0; writer < writers; ++writer) {
    for (int i = 0; i < per_writer; ++i) {
      const std::string suffix =
          std::to_string(10000 + static_cast<unsigned>(i)).substr(1);
      const std::string key = "w" + std::to_string(writer) + "-" + suffix;
      const std::string want = "v" + std::to_string(writer) + "-" + suffix;
      std::string value;
      bool found = false;
      CHECK(get_string(*opened.db, key, &value, &found));
      CHECK(found && value == want);
    }
  }
  CHECK(opened.db->close().is_ok());
  return true;
}

int run_crash_writer(const fs::path& dir) {
  Options options;
  options.sync_writes = true;
  storage::OpenResult opened = DB::open(dir, options);
  if (!opened.status.is_ok() || opened.db == nullptr) {
    std::cerr << "crash writer Open failed: " << opened.status.to_string()
              << '\n';
    return 2;
  }
  for (int i = 0; i < kCrashWriterCount; ++i) {
    const std::string suffix =
        std::to_string(100 + static_cast<unsigned>(i)).substr(1);
    const std::string key = "crash-" + suffix;
    const std::string value = "durable-" + suffix;
    if (!opened.db->put(key, value).is_ok()) {
      std::cerr << "crash writer put failed\n";
      return 2;
    }
  }
  // Return from main after _exit below so no destructor or close() runs.
  return 0;
}

bool recovery_without_clean_close() {
  const fs::path dir = fresh_temp_dir("crash");
  // Avoid duplicating buffered output inherited by the forked child.
  std::cout.flush();
  std::cerr.flush();
  const pid_t child = fork();
  CHECK(child >= 0);
  if (child == 0) {
    const int rc = run_crash_writer(dir);
    _exit(rc);
  }

  int status = 0;
  CHECK(waitpid(child, &status, 0) == child);
  CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);

  storage::OpenResult opened;
  CHECK(open_ok(dir, {}, &opened));
  for (int i = 0; i < kCrashWriterCount; ++i) {
    const std::string suffix =
        std::to_string(100 + static_cast<unsigned>(i)).substr(1);
    const std::string key = "crash-" + suffix;
    const std::string want = "durable-" + suffix;
    std::string value;
    bool found = false;
    CHECK(get_string(*opened.db, key, &value, &found));
    CHECK(found && value == want);
  }
  CHECK(opened.db->close().is_ok());
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc == 3 && argv[1] == kCrashWriterFlag) {
    return run_crash_writer(argv[2]);
  }

  using Test = bool (*)();
  const std::vector<std::pair<const char*, Test>> tests = {
      {"basic_crud_and_clean_reopen", basic_crud_and_clean_reopen},
      {"batch_snapshot_and_iterator", batch_snapshot_and_iterator},
      {"flush_compaction_and_reopen", flush_compaction_and_reopen},
      {"active_snapshot_survives_compaction",
       active_snapshot_survives_compaction},
      {"concurrent_writers", concurrent_writers},
      {"recovery_without_clean_close", recovery_without_clean_close},
  };

  int failures = 0;
  for (const auto& [name, test] : tests) {
    const bool passed = test();
    if (passed) {
      std::cout << "[PASS] " << name << '\n';
    } else {
      ++failures;
      std::cout << "[FAIL] " << name << '\n';
    }
  }
  cleanup_temp_dirs();

  std::cout << (tests.size() - static_cast<std::size_t>(failures)) << '/'
            << tests.size() << " tests passed\n";
  return failures == 0 ? 0 : 1;
}

