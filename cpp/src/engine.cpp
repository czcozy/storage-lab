// Storage Lab / FOLLOW-ALONG
// Stage: public-api | 01-wal | 02-memtable | 03-sstable | 04-manifest | 05-iterator | 06-engine
// Task: 只保留公共桩；与 reference/cpp/src/engine.cpp 一样在本文件完成核心模块。
// Spec: docs/ROADMAP.md
// Reference: reference/cpp/src/engine.cpp
// Check: ctest --test-dir cpp/build --output-on-failure
#include "storage/engine.hpp"

#include <utility>

namespace storage {

Status::Status(ErrorCode code, std::string message)
    : code_(code), message_(std::move(message)) {}

Status Status::success() {
  return {};
}

Status Status::invalid_argument(std::string message) {
  return {ErrorCode::invalid_argument, std::move(message)};
}

Status Status::closed(std::string message) {
  return {ErrorCode::closed, std::move(message)};
}

Status Status::not_implemented(std::string message) {
  return {ErrorCode::not_implemented, std::move(message)};
}

Status Status::io_error(std::string message) {
  return {ErrorCode::io, std::move(message)};
}

Status Status::corruption(std::string message) {
  return {ErrorCode::corruption, std::move(message)};
}

Status Status::internal_error(std::string message) {
  return {ErrorCode::internal, std::move(message)};
}

bool Status::is_ok() const noexcept {
  return code_ == ErrorCode::ok;
}

ErrorCode Status::code() const noexcept {
  return code_;
}

const std::string& Status::message() const noexcept {
  return message_;
}

std::string Status::to_string() const {
  if (is_ok()) {
    return "OK";
  }
  return "error(" + std::to_string(static_cast<int>(code_)) + "): " + message_;
}

Status WriteBatch::put(std::string_view key, std::string_view value) {
  (void)key;
  (void)value;
  // TODO(01-wal): validate, copy and append a put operation.
  return Status::not_implemented("WriteBatch::put is not implemented");
}

Status WriteBatch::erase(std::string_view key) {
  (void)key;
  // TODO(01-wal): validate, copy and append a tombstone operation.
  return Status::not_implemented("WriteBatch::erase is not implemented");
}

const std::vector<WriteBatch::Operation>& WriteBatch::operations() const
    noexcept {
  // TODO(01-wal): expose the copied operations for Apply.
  return operations_;
}

OpenResult DB::open(const std::filesystem::path& dir,
                    const Options& options) {
  (void)dir;
  (void)options;
  // TODO(06-engine): recover Manifest/WAL and construct the database state.
  return {Status::not_implemented("DB::open is not implemented"), nullptr};
}

// TODO(01-wal): add WAL frame encoding, append, recovery and tail truncation.
// TODO(02-memtable): add versioned memory state and visibility.
// TODO(03-sstable): add block, Bloom, sparse index and SSTable lookup.
// TODO(04-manifest): add atomic Manifest/CURRENT installation.
// TODO(05-iterator): add snapshot and ordered iterator.
// TODO(06-engine): add Open, read/write, Flush, Compaction and Close state.

}  // namespace storage

