// Storage Lab / REFERENCE
// Stage: 01-wal | 02-memtable | 03-sstable | 04-manifest | 05-iterator | 06-engine
// Role: C++ 标准答案完整实现；章节顺序与 Go 参考文件一致。
// Spec: docs/ROADMAP.md
// Check: ctest --test-dir reference/cpp/build --output-on-failure
#include "format.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <sys/stat.h>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <unistd.h>

namespace storage {

using detail::Bytes;
using detail::Decoder;
using detail::Manifest;
using detail::Record;
using detail::TableMeta;
using detail::UniqueFd;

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
  return "error(" + std::to_string(static_cast<int>(code_)) + "): " +
         message_;
}

Status WriteBatch::put(std::string_view key, std::string_view value) {
  if (key.empty()) {
    operations_.push_back(Operation{Type::put, {}, {}});
    return Status::invalid_argument("key must not be empty");
  }
  operations_.push_back(
      Operation{Type::put, std::string(key), std::string(value)});
  return Status::success();
}

Status WriteBatch::erase(std::string_view key) {
  if (key.empty()) {
    operations_.push_back(Operation{Type::erase, {}, {}});
    return Status::invalid_argument("key must not be empty");
  }
  operations_.push_back(Operation{Type::erase, std::string(key), {}});
  return Status::success();
}

const std::vector<WriteBatch::Operation>& WriteBatch::operations() const
    noexcept {
  return operations_;
}

namespace {

constexpr std::uint64_t kFnvOffset = 14695981039346656037ull;
constexpr std::uint64_t kFnvPrime = 1099511628211ull;

Status decode_failed(const std::filesystem::path& path,
                     std::string_view reason) {
  return Status::corruption(path.string() + ": " + std::string(reason));
}

Status io_errno(std::string_view operation,
                const std::filesystem::path& path,
                int error_number) {
  return Status::io_error(std::string(operation) + " " + path.string() + ": " +
                          std::strerror(error_number));
}

Status close_fd(UniqueFd* fd) {
  if (!*fd) {
    return Status::success();
  }
  const int raw = fd->release();
  if (close(raw) == 0) {
    return Status::success();
  }
  return Status::io_error("close: " + std::string(std::strerror(errno)));
}

Status encode_wal_batch(const std::vector<Record>& records, Bytes* out) {
  out->clear();
  if (records.empty()) {
    return Status::success();
  }
  Bytes payload;
  payload.reserve(16 + records.size() * 17);
  if (records.size() > std::numeric_limits<std::uint32_t>::max()) {
    return Status::invalid_argument("WAL batch has too many operations");
  }
  detail::append_u32(payload, static_cast<std::uint32_t>(records.size()));
  for (const Record& record : records) {
    if (record.key.empty()) {
      return Status::invalid_argument("key must not be empty");
    }
    if (record.key.size() > std::numeric_limits<std::uint32_t>::max() ||
        record.value.size() > std::numeric_limits<std::uint32_t>::max()) {
      return Status::invalid_argument("key or value exceeds 4 GiB");
    }
    detail::append_u64(payload, record.seq);
    payload.push_back(record.deleted ? 1 : 0);
    detail::append_u32(payload, static_cast<std::uint32_t>(record.key.size()));
    detail::append_u32(payload,
                       static_cast<std::uint32_t>(record.value.size()));
    detail::append_string(payload, record.key);
    detail::append_string(payload, record.value);
  }
  if (payload.size() > detail::kMaxWalFrameSize) {
    return Status::invalid_argument("WAL batch exceeds maximum frame size");
  }

  Bytes prefix;
  prefix.reserve(9);
  detail::append_u32(prefix, detail::kWalMagic);
  prefix.push_back(detail::kWalRecordBatch);
  detail::append_u32(prefix, static_cast<std::uint32_t>(payload.size()));

  out->reserve(detail::kWalHeaderSize + payload.size());
  detail::append_bytes(*out, prefix);
  detail::append_u32(*out, detail::checksum(prefix, payload));
  detail::append_bytes(*out, payload);
  return Status::success();
}

Status decode_wal_payload(std::span<const std::uint8_t> payload,
                          std::vector<Record>* records) {
  records->clear();
  try {
    Decoder decoder(payload);
    const std::uint32_t count = decoder.u32();
    if (count > 1'000'000u) {
      return Status::corruption("WAL record has too many operations");
    }
    records->reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
      Record record;
      record.seq = decoder.u64();
      if (record.seq == 0) {
        return Status::corruption("WAL operation has sequence zero");
      }
      const std::uint8_t kind = decoder.u8();
      if (kind != 0 && kind != 1) {
        return Status::corruption("WAL operation has an invalid kind");
      }
      record.deleted = kind == 1;
      const std::uint32_t key_size = decoder.u32();
      const std::uint32_t value_size = decoder.u32();
      if (key_size == 0 ||
          static_cast<std::uint64_t>(key_size) +
                  static_cast<std::uint64_t>(value_size) >
              decoder.remaining()) {
        return Status::corruption("WAL operation length is invalid");
      }
      const auto key = decoder.take(key_size);
      const auto value = decoder.take(value_size);
      record.key.assign(reinterpret_cast<const char*>(key.data()), key.size());
      record.value.assign(reinterpret_cast<const char*>(value.data()),
                          value.size());
      records->push_back(std::move(record));
    }
    if (decoder.remaining() != 0) {
      return Status::corruption("WAL record has trailing bytes");
    }
  } catch (const std::out_of_range&) {
    return Status::corruption("WAL record is truncated");
  }
  return Status::success();
}

struct WalScan {
  std::string path;
  std::uint64_t id = 0;
  std::uint64_t max_seq = 0;
  std::vector<std::vector<Record>> batches;
};

Status truncate_wal_tail(int fd, const std::filesystem::path& path,
                         std::uint64_t offset) {
  if (offset > static_cast<std::uint64_t>(
                   std::numeric_limits<off_t>::max())) {
    return Status::io_error(path.string() + ": WAL is too large");
  }
  if (ftruncate(fd, static_cast<off_t>(offset)) != 0) {
    return io_errno("truncate", path, errno);
  }
  if (fsync(fd) != 0) {
    return io_errno("fsync", path, errno);
  }
  return Status::success();
}

Status scan_wal(const std::filesystem::path& path, std::uint64_t id,
                WalScan* result) {
  *result = WalScan{path.string(), id, 0, {}};
  const int raw = open(path.c_str(), O_RDWR | O_CLOEXEC);
  if (raw < 0) {
    return io_errno("open", path, errno);
  }
  UniqueFd file(raw);
  struct stat info {};
  if (fstat(file.get(), &info) != 0) {
    return io_errno("fstat", path, errno);
  }
  if (info.st_size < 0) {
    return Status::io_error(path.string() + ": negative file size");
  }
  const auto size = static_cast<std::uint64_t>(info.st_size);
  std::uint64_t offset = 0;

  while (offset < size) {
    if (size - offset < detail::kWalHeaderSize) {
      return truncate_wal_tail(file.get(), path, offset);
    }
    std::array<std::uint8_t, detail::kWalHeaderSize> header{};
    Status status = [&] {
      std::size_t consumed = 0;
      while (consumed < header.size()) {
        const std::uint64_t current =
            offset + static_cast<std::uint64_t>(consumed);
        const ssize_t count =
            pread(file.get(), header.data() + consumed,
                  header.size() - consumed, static_cast<off_t>(current));
        if (count > 0) {
          consumed += static_cast<std::size_t>(count);
          continue;
        }
        if (count < 0 && errno == EINTR) {
          continue;
        }
        return io_errno("pread", path, count < 0 ? errno : EIO);
      }
      return Status::success();
    }();
    if (!status.is_ok()) {
      return status;
    }

    const std::uint32_t magic = detail::load_u32(
        std::span<const std::uint8_t>(header.data(), 4));
    const std::uint8_t kind = header[4];
    const auto payload_size =
        static_cast<std::uint64_t>(detail::load_u32(
            std::span<const std::uint8_t>(header.data() + 5, 4)));
    if (magic != detail::kWalMagic || kind != detail::kWalRecordBatch ||
        payload_size > detail::kMaxWalFrameSize ||
        payload_size > size - offset - detail::kWalHeaderSize) {
      return truncate_wal_tail(file.get(), path, offset);
    }

    Bytes payload(static_cast<std::size_t>(payload_size));
    status = detail::pread_full(
        file.get(), payload,
        offset + static_cast<std::uint64_t>(detail::kWalHeaderSize));
    if (!status.is_ok()) {
      return status;
    }
    const std::uint32_t stored_crc = detail::load_u32(
        std::span<const std::uint8_t>(header.data() + 9, 4));
    if (detail::checksum(
            std::span<const std::uint8_t>(header.data(), 9), payload) !=
        stored_crc) {
      return truncate_wal_tail(file.get(), path, offset);
    }

    std::vector<Record> records;
    status = decode_wal_payload(payload, &records);
    if (!status.is_ok()) {
      return truncate_wal_tail(file.get(), path, offset);
    }
    for (const Record& record : records) {
      result->max_seq = std::max(result->max_seq, record.seq);
    }
    result->batches.push_back(std::move(records));
    offset += detail::kWalHeaderSize + payload_size;
  }
  return Status::success();
}

Status append_wal(int fd, std::span<const std::uint8_t> frame,
                  bool sync_write) {
  Status status = detail::write_all(fd, frame);
  if (!status.is_ok()) {
    return status;
  }
  if (sync_write && fsync(fd) != 0) {
    return Status::io_error("fsync WAL: " + std::string(std::strerror(errno)));
  }
  return Status::success();
}

Status open_new_wal(const std::filesystem::path& dir, std::uint64_t id,
                    UniqueFd* out, std::filesystem::path* out_path) {
  const std::string name = detail::format_name("wal-", id, ".wal");
  const std::filesystem::path path = dir / name;
  const int raw = open(path.c_str(),
                       O_CREAT | O_EXCL | O_RDWR | O_APPEND | O_CLOEXEC, 0644);
  if (raw < 0) {
    return io_errno("create WAL", path, errno);
  }
  UniqueFd file(raw);
  if (fsync(file.get()) != 0) {
    const Status status = io_errno("fsync WAL", path, errno);
    std::error_code ignored;
    std::filesystem::remove(path, ignored);
    return status;
  }
  Status status = detail::fsync_dir(dir);
  if (!status.is_ok()) {
    std::error_code ignored;
    std::filesystem::remove(path, ignored);
    return status;
  }
  *out = std::move(file);
  *out_path = path;
  return Status::success();
}

struct NamedFile {
  std::uint64_t id = 0;
  std::filesystem::path path;
};

Status list_wal_files(const std::filesystem::path& dir,
                      std::vector<NamedFile>* result) {
  result->clear();
  std::error_code error;
  for (std::filesystem::directory_iterator iterator(dir, error), end;
       iterator != end && !error; iterator.increment(error)) {
    if (!iterator->is_regular_file(error) || error) {
      if (error) {
        break;
      }
      continue;
    }
    const auto id =
        detail::parse_file_id(iterator->path().filename().string(), "wal-",
                              ".wal");
    if (id.has_value()) {
      result->push_back(NamedFile{*id, iterator->path()});
    }
  }
  if (error) {
    return Status::io_error("list WAL files: " + error.message());
  }
  std::sort(result->begin(), result->end(),
            [](const NamedFile& lhs, const NamedFile& rhs) {
              return lhs.id < rhs.id;
            });
  return Status::success();
}

Status remove_wals_except(const std::filesystem::path& dir,
                          const std::filesystem::path& keep) {
  std::vector<NamedFile> files;
  Status status = list_wal_files(dir, &files);
  if (!status.is_ok()) {
    return status;
  }
  bool removed = false;
  for (const NamedFile& file : files) {
    if (file.path == keep) {
      continue;
    }
    std::error_code error;
    const bool did_remove = std::filesystem::remove(file.path, error);
    if (error && !did_remove) {
      return Status::io_error("remove WAL " + file.path.string() + ": " +
                              error.message());
    }
    removed = removed || did_remove;
  }
  return removed ? detail::fsync_dir(dir) : Status::success();
}

std::pair<std::uint64_t, std::uint64_t> bloom_hashes(std::string_view key) {
  std::uint64_t hash = kFnvOffset;
  for (const unsigned char byte : key) {
    hash ^= byte;
    hash *= kFnvPrime;
  }
  std::uint64_t mixed = hash;
  mixed ^= mixed >> 33;
  mixed *= 0xff51afd7ed558ccdull;
  mixed ^= mixed >> 33;
  mixed *= 0xc4ceb9fe1a85ec53ull;
  mixed ^= mixed >> 33;
  return {hash, mixed | 1ull};
}

void build_bloom(const std::vector<Record>& records, Bytes* filter,
                 std::uint64_t* bits) {
  std::uint64_t unique = 0;
  std::string last;
  bool first = true;
  for (const Record& record : records) {
    if (first || record.key != last) {
      ++unique;
      last = record.key;
      first = false;
    }
  }
  *bits = std::max<std::uint64_t>(64, unique * 10);
  *bits = (*bits + 63u) & ~std::uint64_t{63};
  filter->assign(static_cast<std::size_t>(*bits / 8), 0);
  for (const Record& record : records) {
    const auto [h1, h2] = bloom_hashes(record.key);
    for (std::uint64_t i = 0; i < 4; ++i) {
      const std::uint64_t position = (h1 + i * h2) % *bits;
      (*filter)[static_cast<std::size_t>(position / 8)] |=
          static_cast<std::uint8_t>(1u << (position % 8));
    }
  }
}

bool bloom_may_contain(std::span<const std::uint8_t> filter,
                       std::uint64_t bits, std::string_view key) {
  if (bits == 0 || filter.size() != bits / 8) {
    return false;
  }
  const auto [h1, h2] = bloom_hashes(key);
  for (std::uint64_t i = 0; i < 4; ++i) {
    const std::uint64_t position = (h1 + i * h2) % bits;
    if ((filter[static_cast<std::size_t>(position / 8)] &
         static_cast<std::uint8_t>(1u << (position % 8))) == 0) {
      return false;
    }
  }
  return true;
}

Status encode_sst_entry(const Record& record, Bytes* out) {
  if (record.key.empty() || record.seq == 0) {
    return Status::corruption("invalid in-memory SST record");
  }
  if (record.key.size() > std::numeric_limits<std::uint32_t>::max() ||
      record.value.size() > std::numeric_limits<std::uint32_t>::max()) {
    return Status::invalid_argument("key or value exceeds 4 GiB");
  }
  out->clear();
  out->reserve(detail::kSstEntryHeader + record.key.size() +
               record.value.size());
  detail::append_u32(*out, static_cast<std::uint32_t>(record.key.size()));
  detail::append_u32(*out,
                     static_cast<std::uint32_t>(record.value.size()));
  detail::append_u64(*out, record.seq);
  out->push_back(record.deleted ? 1 : 0);
  detail::append_string(*out, record.key);
  detail::append_string(*out, record.value);
  return Status::success();
}

Status decode_sst_entries(std::span<const std::uint8_t> payload,
                          std::vector<Record>* records) {
  records->clear();
  try {
    Decoder decoder(payload);
    while (decoder.remaining() != 0) {
      Record record;
      const std::uint32_t key_size = decoder.u32();
      const std::uint32_t value_size = decoder.u32();
      record.seq = decoder.u64();
      const std::uint8_t kind = decoder.u8();
      if (key_size == 0 || record.seq == 0 || (kind != 0 && kind != 1) ||
          static_cast<std::uint64_t>(key_size) +
                  static_cast<std::uint64_t>(value_size) >
              decoder.remaining()) {
        return Status::corruption("invalid SST block entry");
      }
      record.deleted = kind == 1;
      const auto key = decoder.take(key_size);
      const auto value = decoder.take(value_size);
      record.key.assign(reinterpret_cast<const char*>(key.data()), key.size());
      record.value.assign(reinterpret_cast<const char*>(value.data()),
                          value.size());
      records->push_back(std::move(record));
    }
  } catch (const std::out_of_range&) {
    return Status::corruption("truncated SST block");
  }
  return Status::success();
}

struct IndexEntry {
  std::string last_key;
  std::uint64_t offset = 0;
  std::uint32_t framed_length = 0;
};

Bytes encode_sst_index(const std::vector<IndexEntry>& index) {
  Bytes result;
  for (const IndexEntry& entry : index) {
    detail::append_u32(result,
                       static_cast<std::uint32_t>(entry.last_key.size()));
    detail::append_string(result, entry.last_key);
    detail::append_u64(result, entry.offset);
    detail::append_u32(result, entry.framed_length);
  }
  return result;
}

Status decode_sst_index(std::span<const std::uint8_t> data,
                        std::vector<IndexEntry>* index) {
  index->clear();
  try {
    Decoder decoder(data);
    while (decoder.remaining() != 0) {
      IndexEntry entry;
      const std::uint32_t key_size = decoder.u32();
      if (key_size == 0) {
        return Status::corruption("SST index has an empty key");
      }
      const auto key = decoder.take(key_size);
      entry.last_key.assign(reinterpret_cast<const char*>(key.data()),
                            key.size());
      entry.offset = decoder.u64();
      entry.framed_length = decoder.u32();
      if (entry.framed_length < 8) {
        return Status::corruption("SST index block is too short");
      }
      index->push_back(std::move(entry));
    }
  } catch (const std::out_of_range&) {
    return Status::corruption("truncated SST index");
  }
  if (index->empty()) {
    return Status::corruption("SST index is empty");
  }
  return Status::success();
}

class SSTable {
 public:
  TableMeta meta;
  std::filesystem::path path;
  UniqueFd file;
  std::uint64_t size = 0;
  std::vector<IndexEntry> index;
  Bytes bloom;
  std::uint64_t bloom_bits = 0;
  std::uint64_t entry_count = 0;

  Status read_block(const IndexEntry& index_entry, Bytes* payload) const {
    if (!file) {
      return Status::closed("SSTable is closed");
    }
    Bytes frame(index_entry.framed_length);
    Status status =
        detail::pread_full(file.get(), frame, index_entry.offset);
    if (!status.is_ok()) {
      return Status::io_error("read SST block: " + status.message());
    }
    if (detail::load_u32(std::span<const std::uint8_t>(frame.data(), 4)) !=
        static_cast<std::uint64_t>(frame.size() - 8)) {
      return Status::corruption("SST block length mismatch");
    }
    const auto payload_bytes =
        std::span<const std::uint8_t>(frame.data() + 8, frame.size() - 8);
    const std::uint32_t stored_crc = detail::load_u32(
        std::span<const std::uint8_t>(frame.data() + 4, 4));
    if (detail::checksum(payload_bytes) != stored_crc) {
      return Status::corruption("SST block checksum mismatch");
    }
    payload->assign(payload_bytes.begin(), payload_bytes.end());
    return Status::success();
  }

  Status get(std::string_view key, std::uint64_t read_seq, Record* record,
             bool* found) const {
    *found = false;
    if (detail::compare_bytes(key, meta.min_key) < 0 ||
        detail::compare_bytes(key, meta.max_key) > 0 ||
        !bloom_may_contain(bloom, bloom_bits, key)) {
      return Status::success();
    }
    auto iterator = std::lower_bound(
        index.begin(), index.end(), key,
        [](const IndexEntry& entry, std::string_view target) {
          return detail::compare_bytes(entry.last_key, target) < 0;
        });
    for (; iterator != index.end(); ++iterator) {
      Bytes payload;
      Status status = read_block(*iterator, &payload);
      if (!status.is_ok()) {
        return status;
      }
      std::vector<Record> records;
      status = decode_sst_entries(payload, &records);
      if (!status.is_ok()) {
        return status;
      }
      for (const Record& candidate : records) {
        const int order = detail::compare_bytes(candidate.key, key);
        if (order < 0) {
          continue;
        }
        if (order > 0) {
          return Status::success();
        }
        if (candidate.seq <= read_seq) {
          *record = candidate;
          *found = true;
          return Status::success();
        }
      }
    }
    return Status::success();
  }

  Status all_entries(std::vector<Record>* records) const {
    records->clear();
    records->reserve(static_cast<std::size_t>(entry_count));
    for (const IndexEntry& entry : index) {
      Bytes payload;
      Status status = read_block(entry, &payload);
      if (!status.is_ok()) {
        return status;
      }
      std::vector<Record> block_records;
      status = decode_sst_entries(payload, &block_records);
      if (!status.is_ok()) {
        return status;
      }
      records->insert(records->end(),
                      std::make_move_iterator(block_records.begin()),
                      std::make_move_iterator(block_records.end()));
    }
    return Status::success();
  }
};

Status open_sstable(const std::filesystem::path& dir, const TableMeta& meta,
                    std::unique_ptr<SSTable>* out) {
  const std::filesystem::path path =
      dir / detail::format_name("sst-", meta.id, ".sst");
  const int raw = open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (raw < 0) {
    return io_errno("open SSTable", path, errno);
  }
  UniqueFd file(raw);
  struct stat info {};
  if (fstat(file.get(), &info) != 0) {
    return io_errno("fstat SSTable", path, errno);
  }
  const auto file_size = static_cast<std::uint64_t>(info.st_size);
  if (file_size < detail::kSstFooterSize) {
    return decode_failed(path, "file is shorter than the footer");
  }
  const std::uint64_t footer_start = file_size - detail::kSstFooterSize;
  Bytes footer(detail::kSstFooterSize);
  Status status =
      detail::pread_full(file.get(), footer, footer_start);
  if (!status.is_ok()) {
    return status;
  }
  if (std::string_view(reinterpret_cast<const char*>(footer.data()), 8) !=
      detail::kSstMagic) {
    return decode_failed(path, "bad SST magic");
  }
  const std::uint64_t index_offset =
      detail::load_u64(std::span<const std::uint8_t>(footer.data() + 8, 8));
  const std::uint64_t index_size =
      detail::load_u64(std::span<const std::uint8_t>(footer.data() + 16, 8));
  const std::uint64_t bloom_offset =
      detail::load_u64(std::span<const std::uint8_t>(footer.data() + 24, 8));
  const std::uint64_t bloom_size =
      detail::load_u64(std::span<const std::uint8_t>(footer.data() + 32, 8));
  const std::uint64_t entry_count =
      detail::load_u64(std::span<const std::uint8_t>(footer.data() + 40, 8));
  if (index_offset > footer_start || index_size != footer_start - index_offset ||
      bloom_offset > index_offset || bloom_size != index_offset - bloom_offset ||
      bloom_size == 0 || bloom_size % 8 != 0 || entry_count == 0) {
    return decode_failed(path, "invalid SST footer offsets");
  }

  Bytes index_bytes(static_cast<std::size_t>(index_size));
  status = detail::pread_full(file.get(), index_bytes, index_offset);
  if (!status.is_ok()) {
    return status;
  }
  std::vector<IndexEntry> index;
  status = decode_sst_index(index_bytes, &index);
  if (!status.is_ok()) {
    return status;
  }
  std::uint64_t previous_end = 0;
  std::string previous_key;
  for (std::size_t i = 0; i < index.size(); ++i) {
    const IndexEntry& entry = index[i];
    if (entry.offset < previous_end ||
        entry.offset > bloom_offset ||
        static_cast<std::uint64_t>(entry.framed_length) >
            bloom_offset - entry.offset ||
        (i != 0 && detail::compare_bytes(entry.last_key, previous_key) < 0)) {
      return decode_failed(path, "invalid SST index entry");
    }
    previous_end = entry.offset + entry.framed_length;
    previous_key = entry.last_key;
  }
  if (previous_end != bloom_offset) {
    return decode_failed(path, "SST data and Bloom filter are not contiguous");
  }

  Bytes bloom(static_cast<std::size_t>(bloom_size));
  status = detail::pread_full(file.get(), bloom, bloom_offset);
  if (!status.is_ok()) {
    return status;
  }

  auto table = std::make_unique<SSTable>();
  table->meta = meta;
  table->path = path;
  table->file = std::move(file);
  table->size = file_size;
  table->index = std::move(index);
  table->bloom = std::move(bloom);
  table->bloom_bits = bloom_size * 8;
  table->entry_count = entry_count;
  *out = std::move(table);
  return Status::success();
}

Status write_sstable(const std::filesystem::path& dir, std::uint64_t id,
                     std::uint32_t level, std::vector<Record> records,
                     std::unique_ptr<SSTable>* out) {
  if (records.empty()) {
    return Status::invalid_argument("refusing to write an empty SSTable");
  }
  detail::sort_records(records);
  if (records.size() > std::numeric_limits<std::uint32_t>::max()) {
    return Status::invalid_argument("too many SST entries");
  }

  Bytes blocks;
  std::vector<IndexEntry> index;
  Bytes block;
  block.reserve(detail::kSstBlockTarget);
  std::string last_key;
  auto flush_block = [&]() -> Status {
    if (block.empty()) {
      return Status::success();
    }
    Bytes frame;
    frame.reserve(8 + block.size());
    detail::append_u32(frame, static_cast<std::uint32_t>(block.size()));
    detail::append_u32(frame, detail::checksum(block));
    detail::append_bytes(frame, block);
    index.push_back(IndexEntry{
        last_key, static_cast<std::uint64_t>(blocks.size()),
        static_cast<std::uint32_t>(frame.size())});
    detail::append_bytes(blocks, frame);
    block.clear();
    return Status::success();
  };

  for (const Record& record : records) {
    Bytes encoded;
    Status status = encode_sst_entry(record, &encoded);
    if (!status.is_ok()) {
      return status;
    }
    if (!block.empty() &&
        block.size() + encoded.size() > detail::kSstBlockTarget) {
      status = flush_block();
      if (!status.is_ok()) {
        return status;
      }
    }
    detail::append_bytes(block, encoded);
    last_key = record.key;
  }
  Status status = flush_block();
  if (!status.is_ok()) {
    return status;
  }

  Bytes bloom;
  std::uint64_t bloom_bits = 0;
  build_bloom(records, &bloom, &bloom_bits);
  const Bytes index_bytes = encode_sst_index(index);
  const std::uint64_t bloom_offset = blocks.size();
  const std::uint64_t index_offset = bloom_offset + bloom.size();

  Bytes file_bytes;
  file_bytes.reserve(static_cast<std::size_t>(index_offset) +
                     index_bytes.size() + detail::kSstFooterSize);
  detail::append_bytes(file_bytes, blocks);
  detail::append_bytes(file_bytes, bloom);
  detail::append_bytes(file_bytes, index_bytes);
  detail::append_string(file_bytes, detail::kSstMagic);
  detail::append_u64(file_bytes, index_offset);
  detail::append_u64(file_bytes, index_bytes.size());
  detail::append_u64(file_bytes, bloom_offset);
  detail::append_u64(file_bytes, bloom.size());
  detail::append_u64(file_bytes, records.size());

  const std::string name = detail::format_name("sst-", id, ".sst");
  status = detail::atomic_write(dir, name, file_bytes);
  if (!status.is_ok()) {
    return status;
  }
  const TableMeta meta{id, level, records.front().key, records.back().key};
  return open_sstable(dir, meta, out);
}

Bytes encode_manifest(std::uint64_t last_seq,
                      const std::vector<TableMeta>& tables) {
  Bytes body;
  body.reserve(20 + tables.size() * 64);
  detail::append_u32(body, detail::kManifestMagic);
  detail::append_u32(body, detail::kManifestVersion);
  detail::append_u64(body, last_seq);
  detail::append_u32(body, static_cast<std::uint32_t>(tables.size()));
  for (const TableMeta& table : tables) {
    detail::append_u64(body, table.id);
    detail::append_u32(body, table.level);
    detail::append_u32(body,
                       static_cast<std::uint32_t>(table.min_key.size()));
    detail::append_string(body, table.min_key);
    detail::append_u32(body,
                       static_cast<std::uint32_t>(table.max_key.size()));
    detail::append_string(body, table.max_key);
  }
  detail::append_u32(body, detail::checksum(body));
  return body;
}

Status decode_manifest(std::span<const std::uint8_t> data,
                       std::uint64_t* last_seq,
                       std::vector<TableMeta>* tables) {
  if (data.size() < 24) {
    return Status::corruption("manifest is too short");
  }
  const auto body = data.first(data.size() - 4);
  const std::uint32_t stored_crc = detail::load_u32(data.last(4));
  if (detail::checksum(body) != stored_crc) {
    return Status::corruption("manifest checksum mismatch");
  }
  try {
    Decoder decoder(body);
    if (decoder.u32() != detail::kManifestMagic ||
        decoder.u32() != detail::kManifestVersion) {
      return Status::corruption("unsupported manifest header");
    }
    *last_seq = decoder.u64();
    const std::uint32_t count = decoder.u32();
    if (count > 1'000'000u) {
      return Status::corruption("manifest has too many tables");
    }
    tables->clear();
    tables->reserve(count);
    std::unordered_set<std::uint64_t> seen;
    for (std::uint32_t i = 0; i < count; ++i) {
      TableMeta table;
      table.id = decoder.u64();
      if (table.id == 0 || !seen.insert(table.id).second) {
        return Status::corruption("manifest has an invalid table id");
      }
      table.level = decoder.u32();
      const std::uint32_t min_size = decoder.u32();
      if (min_size == 0 || min_size > decoder.remaining()) {
        return Status::corruption("manifest min key is invalid");
      }
      const auto min_key = decoder.take(min_size);
      table.min_key.assign(reinterpret_cast<const char*>(min_key.data()),
                           min_key.size());
      const std::uint32_t max_size = decoder.u32();
      if (max_size == 0 || max_size > decoder.remaining()) {
        return Status::corruption("manifest max key is invalid");
      }
      const auto max_key = decoder.take(max_size);
      table.max_key.assign(reinterpret_cast<const char*>(max_key.data()),
                           max_key.size());
      if (detail::compare_bytes(table.max_key, table.min_key) < 0) {
        return Status::corruption("manifest key range is reversed");
      }
      tables->push_back(std::move(table));
    }
    if (decoder.remaining() != 0) {
      return Status::corruption("manifest has trailing bytes");
    }
  } catch (const std::out_of_range&) {
    return Status::corruption("manifest is truncated");
  }
  return Status::success();
}

std::string manifest_name(std::uint64_t generation) {
  return detail::format_name("manifest-", generation, ".bin");
}

Status write_manifest(const std::filesystem::path& dir,
                      const Manifest& manifest) {
  const Bytes data = encode_manifest(manifest.last_seq, manifest.tables);
  const std::string current_name = manifest_name(manifest.generation);
  Status status =
      detail::atomic_write(dir, current_name, data);
  if (!status.is_ok()) {
    return status;
  }
  const Bytes current(current_name.begin(), current_name.end());
  return detail::atomic_write(dir, "CURRENT", current);
}

Status read_manifest(const std::filesystem::path& dir, Manifest* manifest,
                     bool* found) {
  *found = false;
  std::error_code error;
  const bool current_exists =
      std::filesystem::exists(dir / "CURRENT", error);
  if (error) {
    return Status::io_error("stat CURRENT: " + error.message());
  }
  if (!current_exists) {
    return Status::success();
  }
  Bytes current;
  Status status = detail::read_file(dir / "CURRENT", &current);
  if (!status.is_ok()) {
    return status;
  }
  std::string name(reinterpret_cast<const char*>(current.data()),
                   current.size());
  while (!name.empty() &&
         (name.back() == '\n' || name.back() == '\r')) {
    name.pop_back();
  }
  const auto generation =
      detail::parse_file_id(name, "manifest-", ".bin");
  if (!generation.has_value()) {
    return Status::corruption("CURRENT contains an invalid manifest name");
  }
  Bytes encoded;
  status = detail::read_file(dir / name, &encoded);
  if (!status.is_ok()) {
    return status;
  }
  manifest->generation = *generation;
  manifest->tables.clear();
  status = decode_manifest(encoded, &manifest->last_seq, &manifest->tables);
  if (!status.is_ok()) {
    return status;
  }
  *found = true;
  return Status::success();
}

Status cleanup_old_manifests(const std::filesystem::path& dir,
                             std::uint64_t keep) {
  bool removed = false;
  std::error_code error;
  for (std::filesystem::directory_iterator iterator(dir, error), end;
       iterator != end && !error; iterator.increment(error)) {
    if (!iterator->is_regular_file(error) || error) {
      if (error) {
        break;
      }
      continue;
    }
    const std::string name = iterator->path().filename().string();
    const bool temporary =
        !name.empty() && name.front() == '.' &&
        name.size() >= 4 && name.substr(name.size() - 4) == ".tmp";
    const auto id =
        detail::parse_file_id(name, "manifest-", ".bin");
    if (temporary || (id.has_value() && *id != keep)) {
      const bool did_remove =
          std::filesystem::remove(iterator->path(), error);
      if (error && !did_remove) {
        return Status::io_error("remove old manifest: " + error.message());
      }
      removed = removed || did_remove;
    }
  }
  if (error) {
    return Status::io_error("clean manifests: " + error.message());
  }
  return removed ? detail::fsync_dir(dir) : Status::success();
}

Status scan_file_ids(const std::filesystem::path& dir,
                     std::uint64_t* max_table_id,
                     std::uint64_t* max_manifest_id,
                     std::uint64_t* max_wal_id) {
  *max_table_id = 0;
  *max_manifest_id = 0;
  *max_wal_id = 0;
  std::error_code error;
  for (std::filesystem::directory_iterator iterator(dir, error), end;
       iterator != end && !error; iterator.increment(error)) {
    if (!iterator->is_regular_file(error) || error) {
      if (error) {
        break;
      }
      continue;
    }
    const std::string name = iterator->path().filename().string();
    if (const auto id = detail::parse_file_id(name, "sst-", ".sst")) {
      *max_table_id = std::max(*max_table_id, *id);
    }
    if (const auto id =
            detail::parse_file_id(name, "manifest-", ".bin")) {
      *max_manifest_id = std::max(*max_manifest_id, *id);
    }
    if (const auto id = detail::parse_file_id(name, "wal-", ".wal")) {
      *max_wal_id = std::max(*max_wal_id, *id);
    }
  }
  if (error) {
    return Status::io_error("scan database files: " + error.message());
  }
  return Status::success();
}

struct EngineState {
  mutable std::mutex mu;
  std::filesystem::path dir;
  Options options;
  bool closed = false;

  std::uint64_t last_seq = 0;
  std::uint64_t persisted_seq = 0;
  std::uint64_t manifest_generation = 0;
  std::uint64_t next_table_id = 1;
  std::uint64_t next_wal_id = 1;
  std::uint64_t next_manifest_id = 1;

  UniqueFd wal;
  std::filesystem::path wal_path;

  std::unordered_map<std::string, std::vector<Record>> mem;
  std::int64_t mem_bytes = 0;
  std::vector<std::unique_ptr<SSTable>> tables;
  std::size_t active_snapshots = 0;

  std::uint64_t flush_count = 0;
  std::uint64_t compaction_count = 0;

  Status initialize(const std::filesystem::path& database_dir,
                    const Options& requested_options);
  Status check_open_locked() const;
  void insert_mem_locked(const Record& record);
  Status cleanup_orphans_locked();
  Status apply_locked(const std::vector<WriteBatch::Operation>& operations);
  Status get_at_locked(std::string_view key, std::uint64_t read_seq,
                       Record* record, bool* found) const;
  Status collect_visible_locked(std::uint64_t read_seq,
                                std::vector<Record>* records) const;
  Status flush_locked();
  Status compact_locked();
  Status close_locked();
};

Status EngineState::check_open_locked() const {
  return closed ? Status::closed("database is closed") : Status::success();
}

void EngineState::insert_mem_locked(const Record& record) {
  auto& versions = mem[record.key];
  for (const Record& existing : versions) {
    if (existing.seq == record.seq) {
      return;
    }
  }
  versions.push_back(record);
  mem_bytes += static_cast<std::int64_t>(
      17 + record.key.size() + record.value.size());
}

Status EngineState::initialize(const std::filesystem::path& database_dir,
                               const Options& requested_options) {
  dir = database_dir;
  options = requested_options;
  if (options.memtable_bytes == 0) {
    options.memtable_bytes = 4u << 20;
  }

  std::error_code error;
  std::filesystem::create_directories(dir, error);
  if (error) {
    return Status::io_error("create database directory: " + error.message());
  }

  Manifest manifest;
  bool found = false;
  Status status = read_manifest(dir, &manifest, &found);
  if (!status.is_ok()) {
    return status;
  }
  if (!found) {
    manifest = Manifest{1, 0, {}};
    status = write_manifest(dir, manifest);
    if (!status.is_ok()) {
      return status;
    }
  }
  manifest_generation = manifest.generation;
  persisted_seq = manifest.last_seq;
  last_seq = manifest.last_seq;

  for (const TableMeta& meta : manifest.tables) {
    std::unique_ptr<SSTable> table;
    status = open_sstable(dir, meta, &table);
    if (!status.is_ok()) {
      tables.clear();
      return status;
    }
    tables.push_back(std::move(table));
  }

  std::uint64_t max_table = 0;
  std::uint64_t max_manifest = 0;
  std::uint64_t max_wal = 0;
  status = scan_file_ids(dir, &max_table, &max_manifest, &max_wal);
  if (!status.is_ok()) {
    tables.clear();
    return status;
  }
  next_table_id = max_table + 1;
  next_manifest_id = max_manifest + 1;
  next_wal_id = max_wal + 1;

  std::vector<NamedFile> wals;
  status = list_wal_files(dir, &wals);
  if (!status.is_ok()) {
    tables.clear();
    return status;
  }
  bool removed_wal = false;
  for (const NamedFile& entry : wals) {
    WalScan scanned;
    status = scan_wal(entry.path, entry.id, &scanned);
    if (!status.is_ok()) {
      tables.clear();
      return status;
    }
    for (const auto& batch : scanned.batches) {
      for (const Record& record : batch) {
        if (record.seq <= persisted_seq) {
          continue;
        }
        insert_mem_locked(record);
        last_seq = std::max(last_seq, record.seq);
      }
    }
    if (scanned.max_seq <= persisted_seq) {
      std::error_code remove_error;
      removed_wal =
          std::filesystem::remove(entry.path, remove_error) || removed_wal;
      if (remove_error) {
        tables.clear();
        return Status::io_error("remove obsolete WAL: " +
                                remove_error.message());
      }
    }
  }
  if (removed_wal) {
    status = detail::fsync_dir(dir);
    if (!status.is_ok()) {
      tables.clear();
      return status;
    }
  }

  status = cleanup_orphans_locked();
  if (!status.is_ok()) {
    tables.clear();
    return status;
  }

  UniqueFd new_wal;
  std::filesystem::path path;
  status = open_new_wal(dir, next_wal_id, &new_wal, &path);
  if (!status.is_ok()) {
    tables.clear();
    return status;
  }
  ++next_wal_id;
  wal = std::move(new_wal);
  wal_path = std::move(path);
  return Status::success();
}

Status EngineState::cleanup_orphans_locked() {
  std::unordered_set<std::string> referenced;
  for (const auto& table : tables) {
    referenced.insert(table->path.filename().string());
  }

  bool removed = false;
  std::error_code error;
  for (std::filesystem::directory_iterator iterator(dir, error), end;
       iterator != end && !error; iterator.increment(error)) {
    if (!iterator->is_regular_file(error) || error) {
      if (error) {
        break;
      }
      continue;
    }
    const std::string name = iterator->path().filename().string();
    const bool stale_sst =
        detail::parse_file_id(name, "sst-", ".sst").has_value() &&
        referenced.find(name) == referenced.end();
    const bool temporary =
        !name.empty() && name.front() == '.' && name.size() >= 4 &&
        name.substr(name.size() - 4) == ".tmp";
    if (stale_sst || temporary) {
      const bool did_remove =
          std::filesystem::remove(iterator->path(), error);
      if (error && !did_remove) {
        return Status::io_error("remove orphan file: " + error.message());
      }
      removed = removed || did_remove;
    }
  }
  if (error) {
    return Status::io_error("clean orphan files: " + error.message());
  }
  Status status = cleanup_old_manifests(dir, manifest_generation);
  if (!status.is_ok()) {
    return status;
  }
  return removed ? detail::fsync_dir(dir) : Status::success();
}

Status EngineState::apply_locked(
    const std::vector<WriteBatch::Operation>& operations) {
  Status status = check_open_locked();
  if (!status.is_ok()) {
    return status;
  }
  for (const WriteBatch::Operation& operation : operations) {
    if (operation.key.empty()) {
      return Status::invalid_argument("key must not be empty");
    }
  }
  if (operations.empty()) {
    return Status::success();
  }
  if (static_cast<std::uint64_t>(operations.size()) >
      std::numeric_limits<std::uint64_t>::max() - last_seq) {
    return Status::internal_error("sequence number overflow");
  }

  std::vector<Record> records;
  records.reserve(operations.size());
  std::uint64_t sequence = last_seq;
  for (const WriteBatch::Operation& operation : operations) {
    ++sequence;
    records.push_back(Record{operation.key, sequence,
                             operation.type == WriteBatch::Type::erase,
                             operation.value});
  }
  Bytes frame;
  status = encode_wal_batch(records, &frame);
  if (!status.is_ok()) {
    return status;
  }
  status = append_wal(wal.get(), frame, options.sync_writes);
  if (!status.is_ok()) {
    return status;
  }
  for (const Record& record : records) {
    insert_mem_locked(record);
    last_seq = std::max(last_seq, record.seq);
  }
  if (mem_bytes >= static_cast<std::int64_t>(options.memtable_bytes)) {
    return flush_locked();
  }
  return Status::success();
}

Status EngineState::get_at_locked(std::string_view key,
                                  std::uint64_t read_seq, Record* record,
                                  bool* found) const {
  *found = false;
  Record best;
  const auto memory = mem.find(std::string(key));
  if (memory != mem.end()) {
    for (const Record& candidate : memory->second) {
      if (candidate.seq <= read_seq &&
          (!*found || candidate.seq > best.seq)) {
        best = candidate;
        *found = true;
      }
    }
  }
  for (const auto& table : tables) {
    Record candidate;
    bool table_found = false;
    Status status = table->get(key, read_seq, &candidate, &table_found);
    if (!status.is_ok()) {
      return status;
    }
    if (table_found && (!*found || candidate.seq > best.seq)) {
      best = std::move(candidate);
      *found = true;
    }
  }
  if (*found) {
    *record = std::move(best);
  }
  return Status::success();
}

Status EngineState::collect_visible_locked(
    std::uint64_t read_seq, std::vector<Record>* records) const {
  std::unordered_map<std::string, Record> latest;
  auto consider = [&](const Record& record) {
    if (record.seq > read_seq) {
      return;
    }
    auto found = latest.find(record.key);
    if (found == latest.end() || record.seq > found->second.seq) {
      latest[record.key] = record;
    }
  };
  for (const auto& [key, versions] : mem) {
    (void)key;
    for (const Record& record : versions) {
      consider(record);
    }
  }
  for (const auto& table : tables) {
    std::vector<Record> entries;
    Status status = table->all_entries(&entries);
    if (!status.is_ok()) {
      return status;
    }
    for (const Record& record : entries) {
      consider(record);
    }
  }

  records->clear();
  records->reserve(latest.size());
  for (auto& [key, record] : latest) {
    (void)key;
    if (!record.deleted) {
      records->push_back(std::move(record));
    }
  }
  detail::sort_records(*records);
  return Status::success();
}

Status EngineState::flush_locked() {
  if (mem.empty()) {
    return Status::success();
  }
  std::vector<Record> records;
  for (const auto& [key, versions] : mem) {
    (void)key;
    records.insert(records.end(), versions.begin(), versions.end());
  }

  std::unique_ptr<SSTable> table;
  const std::uint64_t table_id = next_table_id;
  Status status = write_sstable(dir, table_id, 0, records, &table);
  if (!status.is_ok()) {
    return status;
  }

  UniqueFd new_wal;
  std::filesystem::path new_wal_path;
  const std::uint64_t wal_id = next_wal_id;
  status = open_new_wal(dir, wal_id, &new_wal, &new_wal_path);
  if (!status.is_ok()) {
    const std::filesystem::path stale = table->path;
    table.reset();
    std::error_code ignored;
    std::filesystem::remove(stale, ignored);
    return status;
  }

  std::vector<TableMeta> table_metas;
  table_metas.reserve(tables.size() + 1);
  for (const auto& existing : tables) {
    table_metas.push_back(existing->meta);
  }
  table_metas.push_back(table->meta);
  Manifest new_manifest{next_manifest_id, last_seq, std::move(table_metas)};
  status = write_manifest(dir, new_manifest);
  if (!status.is_ok()) {
    new_wal.reset();
    std::error_code ignored;
    std::filesystem::remove(new_wal_path, ignored);
    const std::filesystem::path stale = table->path;
    table.reset();
    std::filesystem::remove(stale, ignored);
    return status;
  }

  ++next_table_id;
  ++next_wal_id;
  ++next_manifest_id;
  manifest_generation = new_manifest.generation;
  wal = std::move(new_wal);
  wal_path = std::move(new_wal_path);
  tables.push_back(std::move(table));
  mem.clear();
  mem_bytes = 0;
  persisted_seq = last_seq;
  ++flush_count;

  status = remove_wals_except(dir, wal_path);
  if (!status.is_ok()) {
    return status;
  }
  return cleanup_old_manifests(dir, manifest_generation);
}

Status EngineState::compact_locked() {
  Status status = check_open_locked();
  if (!status.is_ok()) {
    return status;
  }
  status = flush_locked();
  if (!status.is_ok()) {
    return status;
  }
  if (tables.empty()) {
    return Status::success();
  }

  std::vector<Record> records;
  for (const auto& table : tables) {
    std::vector<Record> entries;
    status = table->all_entries(&entries);
    if (!status.is_ok()) {
      return status;
    }
    records.insert(records.end(),
                   std::make_move_iterator(entries.begin()),
                   std::make_move_iterator(entries.end()));
  }
  detail::sort_records(records);

  if (active_snapshots == 0) {
    std::vector<Record> collapsed;
    collapsed.reserve(records.size());
    std::string last_key;
    bool first = true;
    for (Record& record : records) {
      if (!first && record.key == last_key) {
        continue;
      }
      first = false;
      last_key = record.key;
      if (!record.deleted) {
        collapsed.push_back(std::move(record));
      }
    }
    records = std::move(collapsed);
  }

  std::unique_ptr<SSTable> new_table;
  if (!records.empty()) {
    status = write_sstable(dir, next_table_id, 1, records, &new_table);
    if (!status.is_ok()) {
      return status;
    }
    ++next_table_id;
  }

  std::vector<TableMeta> table_metas;
  if (new_table != nullptr) {
    table_metas.push_back(new_table->meta);
  }
  Manifest new_manifest{next_manifest_id, last_seq,
                        std::move(table_metas)};
  status = write_manifest(dir, new_manifest);
  if (!status.is_ok()) {
    if (new_table != nullptr) {
      const std::filesystem::path stale = new_table->path;
      new_table.reset();
      std::error_code ignored;
      std::filesystem::remove(stale, ignored);
    }
    return status;
  }
  ++next_manifest_id;
  manifest_generation = new_manifest.generation;

  std::vector<std::unique_ptr<SSTable>> old_tables =
      std::move(tables);
  tables.clear();
  if (new_table != nullptr) {
    tables.push_back(std::move(new_table));
  }
  for (const auto& old_table : old_tables) {
    std::error_code ignored;
    std::filesystem::remove(old_table->path, ignored);
  }
  old_tables.clear();
  ++compaction_count;

  status = detail::fsync_dir(dir);
  if (!status.is_ok()) {
    return status;
  }
  return cleanup_old_manifests(dir, manifest_generation);
}

Status EngineState::close_locked() {
  if (closed) {
    return Status::success();
  }
  if (!mem.empty()) {
    const Status status = flush_locked();
    if (!status.is_ok()) {
      return status;
    }
  }
  if (wal) {
    if (fsync(wal.get()) != 0) {
      return Status::io_error("fsync WAL on close: " +
                              std::string(std::strerror(errno)));
    }
    Status status = close_fd(&wal);
    if (!status.is_ok()) {
      return status;
    }
  }
  tables.clear();
  closed = true;
  return Status::success();
}

class SnapshotImpl final : public Snapshot {
 public:
  SnapshotImpl(std::shared_ptr<EngineState> state, std::uint64_t sequence)
      : state_(std::move(state)), sequence_(sequence) {}

  GetResult get(std::string_view key) override {
    GetResult result;
    if (key.empty()) {
      result.status = Status::invalid_argument("key must not be empty");
      return result;
    }
    std::lock_guard<std::mutex> lock(state_->mu);
    if (closed_ || state_->closed) {
      result.status = Status::closed("snapshot or database is closed");
      return result;
    }
    Record record;
    bool found = false;
    result.status =
        state_->get_at_locked(key, sequence_, &record, &found);
    if (result.status.is_ok() && found && !record.deleted) {
      result.found = true;
      result.value = std::move(record.value);
    }
    return result;
  }

  IteratorResult iterate() override;

  Status close() override {
    std::lock_guard<std::mutex> lock(state_->mu);
    if (!closed_) {
      closed_ = true;
      if (state_->active_snapshots != 0) {
        --state_->active_snapshots;
      }
    }
    return Status::success();
  }

  [[nodiscard]] const EngineState* state_pointer() const noexcept {
    return state_.get();
  }
  [[nodiscard]] std::uint64_t sequence() const noexcept {
    return sequence_;
  }
  [[nodiscard]] bool closed_unlocked() const noexcept {
    return closed_;
  }

 private:
  std::shared_ptr<EngineState> state_;
  std::uint64_t sequence_ = 0;
  bool closed_ = false;
};

class MaterializedIterator final : public Iterator {
 public:
  explicit MaterializedIterator(std::vector<Record> records)
      : records_(std::move(records)) {}

  [[nodiscard]] bool valid() const noexcept override {
    return !closed_ && position_ < records_.size();
  }

  void seek_to_first() override {
    if (!closed_) {
      position_ = 0;
    }
  }

  void seek(std::string_view key) override {
    if (closed_) {
      return;
    }
    const auto found = std::lower_bound(
        records_.begin(), records_.end(), key,
        [](const Record& record, std::string_view target) {
          return detail::compare_bytes(record.key, target) < 0;
        });
    position_ = static_cast<std::size_t>(found - records_.begin());
  }

  void next() override {
    if (!closed_ && position_ < records_.size()) {
      ++position_;
    }
  }

  [[nodiscard]] std::string_view key() const noexcept override {
    return valid() ? std::string_view(records_[position_].key)
                   : std::string_view{};
  }

  [[nodiscard]] std::string_view value() const noexcept override {
    return valid() ? std::string_view(records_[position_].value)
                   : std::string_view{};
  }

  [[nodiscard]] Status status() const override {
    return status_;
  }

  Status close() override {
    closed_ = true;
    position_ = records_.size();
    return Status::success();
  }

 private:
  std::vector<Record> records_;
  std::size_t position_ = std::numeric_limits<std::size_t>::max();
  bool closed_ = false;
  Status status_;
};

IteratorResult SnapshotImpl::iterate() {
  IteratorResult result;
  std::lock_guard<std::mutex> lock(state_->mu);
  if (closed_ || state_->closed) {
    result.status = Status::closed("snapshot or database is closed");
    return result;
  }
  std::vector<Record> records;
  result.status = state_->collect_visible_locked(sequence_, &records);
  if (result.status.is_ok()) {
    result.iterator =
        std::make_unique<MaterializedIterator>(std::move(records));
  }
  return result;
}

class DBImpl final : public DB {
 public:
  explicit DBImpl(std::shared_ptr<EngineState> state)
      : state_(std::move(state)) {}

  ~DBImpl() override {
    (void)close();
  }

  Status put(std::string_view key, std::string_view value) override {
    if (key.empty()) {
      return Status::invalid_argument("key must not be empty");
    }
    WriteBatch batch;
    Status status = batch.put(key, value);
    if (!status.is_ok()) {
      return status;
    }
    return write(batch);
  }

  Status erase(std::string_view key) override {
    if (key.empty()) {
      return Status::invalid_argument("key must not be empty");
    }
    WriteBatch batch;
    Status status = batch.erase(key);
    if (!status.is_ok()) {
      return status;
    }
    return write(batch);
  }

  Status write(const WriteBatch& batch) override {
    std::lock_guard<std::mutex> lock(state_->mu);
    return state_->apply_locked(batch.operations());
  }

  GetResult get(std::string_view key) override {
    GetResult result;
    if (key.empty()) {
      result.status = Status::invalid_argument("key must not be empty");
      return result;
    }
    std::lock_guard<std::mutex> lock(state_->mu);
    result.status = state_->check_open_locked();
    if (!result.status.is_ok()) {
      return result;
    }
    Record record;
    bool found = false;
    result.status =
        state_->get_at_locked(key, state_->last_seq, &record, &found);
    if (result.status.is_ok() && found && !record.deleted) {
      result.found = true;
      result.value = std::move(record.value);
    }
    return result;
  }

  SnapshotResult snapshot() override {
    SnapshotResult result;
    std::lock_guard<std::mutex> lock(state_->mu);
    result.status = state_->check_open_locked();
    if (!result.status.is_ok()) {
      return result;
    }
    ++state_->active_snapshots;
    result.snapshot =
        std::make_unique<SnapshotImpl>(state_, state_->last_seq);
    return result;
  }

  IteratorResult iterate(const Snapshot* snapshot) override {
    IteratorResult result;
    const auto* implementation =
        dynamic_cast<const SnapshotImpl*>(snapshot);
    if (snapshot != nullptr &&
        (implementation == nullptr ||
         implementation->state_pointer() != state_.get())) {
      result.status =
          Status::invalid_argument("snapshot belongs to another database");
      return result;
    }
    std::lock_guard<std::mutex> lock(state_->mu);
    result.status = state_->check_open_locked();
    if (!result.status.is_ok()) {
      return result;
    }
    std::uint64_t read_seq = state_->last_seq;
    if (implementation != nullptr) {
      if (implementation->closed_unlocked()) {
        result.status = Status::closed("snapshot is closed");
        return result;
      }
      read_seq = implementation->sequence();
    }
    std::vector<Record> records;
    result.status =
        state_->collect_visible_locked(read_seq, &records);
    if (result.status.is_ok()) {
      result.iterator =
          std::make_unique<MaterializedIterator>(std::move(records));
    }
    return result;
  }

  Status flush() override {
    std::lock_guard<std::mutex> lock(state_->mu);
    Status status = state_->check_open_locked();
    return status.is_ok() ? state_->flush_locked() : status;
  }

  Status compact() override {
    std::lock_guard<std::mutex> lock(state_->mu);
    return state_->compact_locked();
  }

  Status close() override {
    std::lock_guard<std::mutex> lock(state_->mu);
    return state_->close_locked();
  }

  Stats stats() const override {
    std::lock_guard<std::mutex> lock(state_->mu);
    Stats result;
    result.flush_count = state_->flush_count;
    result.compaction_count = state_->compaction_count;
    result.sstable_count = state_->tables.size();
    for (const auto& table : state_->tables) {
      result.disk_bytes += table->size;
    }
    return result;
  }

 private:
  std::shared_ptr<EngineState> state_;
};

}  // namespace

OpenResult DB::open(const std::filesystem::path& dir,
                    const Options& options) {
  OpenResult result;
  try {
    auto state = std::make_shared<EngineState>();
    result.status = state->initialize(dir, options);
    if (result.status.is_ok()) {
      result.db = std::make_unique<DBImpl>(std::move(state));
    }
  } catch (const std::exception& exception) {
    result.status = Status::internal_error(
        std::string("open database: ") + exception.what());
  }
  return result;
}

}  // namespace storage


