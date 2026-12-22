// Storage Lab / FOLLOW-ALONG
// Stage: public-api
// Role: C++ 题面公共契约，不在这里写存储实现。
// Spec: docs/ROADMAP.md（数据与并发语义）
// Reference: reference/cpp/include/storage/engine.hpp
// Check: ctest --test-dir cpp/build --output-on-failure
#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace storage {

enum class ErrorCode {
  ok,
  invalid_argument,
  closed,
  not_implemented,
  io,
  corruption,
  internal,
};

class Status {
 public:
  Status() = default;
  Status(ErrorCode code, std::string message);

  static Status success();
  static Status invalid_argument(std::string message);
  static Status closed(std::string message);
  static Status not_implemented(std::string message);
  static Status io_error(std::string message);
  static Status corruption(std::string message);
  static Status internal_error(std::string message);

  [[nodiscard]] bool is_ok() const noexcept;
  [[nodiscard]] ErrorCode code() const noexcept;
  [[nodiscard]] const std::string& message() const noexcept;
  [[nodiscard]] std::string to_string() const;

 private:
  ErrorCode code_ = ErrorCode::ok;
  std::string message_;
};

struct Options {
  // Approximate encoded bytes at which the active memtable is frozen.
  // Zero uses the implementation's default.
  std::size_t memtable_bytes = 0;

  // If true, a successful mutation must survive fsync before it returns.
  bool sync_writes = false;
};

struct Stats {
  std::uint64_t flush_count = 0;
  std::uint64_t compaction_count = 0;
  std::uint64_t sstable_count = 0;
  std::uint64_t disk_bytes = 0;
};

// One atomic mutation batch. The last operation for a key wins when applied.
// put() and erase() copy caller-owned bytes.
class WriteBatch {
 public:
  enum class Type {
    put,
    erase,
  };

  struct Operation {
    Type type;
    std::string key;
    std::string value;
  };

  Status put(std::string_view key, std::string_view value);
  Status erase(std::string_view key);

  [[nodiscard]] const std::vector<Operation>& operations() const noexcept;

 private:
  std::vector<Operation> operations_;
};

struct GetResult {
  Status status;
  bool found = false;
  std::string value;
};

// Forward-only iterator over one fixed snapshot.
//
// valid() is false until seek_to_first() or seek() is called, and becomes false
// after the end. key() and value() stay valid until the next movement or
// close(). close() is idempotent.
class Iterator {
 public:
  virtual ~Iterator() = default;

  [[nodiscard]] virtual bool valid() const noexcept = 0;
  virtual void seek_to_first() = 0;
  virtual void seek(std::string_view key) = 0;
  virtual void next() = 0;

  [[nodiscard]] virtual std::string_view key() const noexcept = 0;
  [[nodiscard]] virtual std::string_view value() const noexcept = 0;
  [[nodiscard]] virtual Status status() const = 0;
  virtual Status close() = 0;
};

struct IteratorResult {
  Status status;
  std::unique_ptr<Iterator> iterator;
};

class Snapshot {
 public:
  virtual ~Snapshot() = default;

  virtual GetResult get(std::string_view key) = 0;
  virtual IteratorResult iterate() = 0;
  virtual Status close() = 0;
};

struct SnapshotResult {
  Status status;
  std::unique_ptr<Snapshot> snapshot;
};

class DB;

struct OpenResult {
  Status status;
  std::unique_ptr<DB> db;
};

// Durable, ordered key-value database.
class DB {
 public:
  static OpenResult open(const std::filesystem::path& dir,
                         const Options& options = {});

  virtual ~DB() = default;

  virtual Status put(std::string_view key, std::string_view value) = 0;
  virtual Status erase(std::string_view key) = 0;

  // Validates and atomically commits all operations. The batch is not consumed.
  virtual Status write(const WriteBatch& batch) = 0;

  // Returns a caller-owned copy of the latest visible value.
  virtual GetResult get(std::string_view key) = 0;

  // Captures a stable committed view.
  virtual SnapshotResult snapshot() = 0;

  // Iterates over a fixed view. If snapshot is null, captures the latest
  // committed view when iterate() is called.
  virtual IteratorResult iterate(const Snapshot* snapshot = nullptr) = 0;

  // Runs synchronously. compact() performs one complete compaction pass.
  virtual Status flush() = 0;
  virtual Status compact() = 0;

  // Synchronously shuts down the database and is idempotent.
  virtual Status close() = 0;
  virtual Stats stats() const = 0;
};

}  // namespace storage

