// Storage Lab / REFERENCE
// Stage: 00-codec
// Role: 小端编码、CRC32、短读写、原子替换与目录同步。
// Spec: docs/ROADMAP.md（磁盘与崩溃语义）
// Check: ctest --test-dir reference/cpp/build --output-on-failure
#include "format.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <system_error>
#include <unistd.h>

namespace storage::detail {
namespace {

Status io_error(std::string_view operation,
                const std::filesystem::path& path,
                int error_number) {
  return Status::io_error(std::string(operation) + " " + path.string() + ": " +
                          std::strerror(error_number));
}

Status close_status(int fd) {
  if (close(fd) == 0) {
    return Status::success();
  }
  return Status::io_error(std::string("close: ") + std::strerror(errno));
}

}  // namespace

UniqueFd::~UniqueFd() {
  reset();
}

UniqueFd::UniqueFd(UniqueFd&& other) noexcept : fd_(other.release()) {}

UniqueFd& UniqueFd::operator=(UniqueFd&& other) noexcept {
  if (this != &other) {
    reset(other.release());
  }
  return *this;
}

int UniqueFd::get() const noexcept {
  return fd_;
}

UniqueFd::operator bool() const noexcept {
  return fd_ >= 0;
}

int UniqueFd::release() noexcept {
  const int fd = fd_;
  fd_ = -1;
  return fd;
}

void UniqueFd::reset(int fd) noexcept {
  if (fd_ >= 0) {
    close(fd_);
  }
  fd_ = fd;
}

void Crc32::update(std::span<const std::uint8_t> data) noexcept {
  for (const std::uint8_t byte : data) {
    state_ ^= byte;
    for (int bit = 0; bit < 8; ++bit) {
      const std::uint32_t mask = 0u - (state_ & 1u);
      state_ = (state_ >> 1) ^ (0xedb88320u & mask);
    }
  }
}

std::uint32_t Crc32::finish() const noexcept {
  return ~state_;
}

std::size_t Decoder::remaining() const noexcept {
  return data_.size() - offset_;
}

std::span<const std::uint8_t> Decoder::take(std::size_t size) {
  if (size > remaining()) {
    throw std::out_of_range("truncated binary record");
  }
  const auto value = data_.subspan(offset_, size);
  offset_ += size;
  return value;
}

std::uint8_t Decoder::u8() {
  return take(1)[0];
}

std::uint32_t Decoder::u32() {
  return load_u32(take(4));
}

std::uint64_t Decoder::u64() {
  return load_u64(take(8));
}

void append_u32(Bytes& out, std::uint32_t value) {
  out.push_back(static_cast<std::uint8_t>(value));
  out.push_back(static_cast<std::uint8_t>(value >> 8));
  out.push_back(static_cast<std::uint8_t>(value >> 16));
  out.push_back(static_cast<std::uint8_t>(value >> 24));
}

void append_u64(Bytes& out, std::uint64_t value) {
  for (int shift = 0; shift < 64; shift += 8) {
    out.push_back(static_cast<std::uint8_t>(value >> shift));
  }
}

void append_bytes(Bytes& out, std::span<const std::uint8_t> data) {
  out.insert(out.end(), data.begin(), data.end());
}

void append_string(Bytes& out, std::string_view data) {
  out.insert(out.end(), data.begin(), data.end());
}

std::uint32_t load_u32(std::span<const std::uint8_t> data) noexcept {
  return static_cast<std::uint32_t>(data[0]) |
         (static_cast<std::uint32_t>(data[1]) << 8) |
         (static_cast<std::uint32_t>(data[2]) << 16) |
         (static_cast<std::uint32_t>(data[3]) << 24);
}

std::uint64_t load_u64(std::span<const std::uint8_t> data) noexcept {
  std::uint64_t value = 0;
  for (int shift = 0; shift < 64; shift += 8) {
    value |= static_cast<std::uint64_t>(data[static_cast<std::size_t>(shift / 8)])
             << shift;
  }
  return value;
}

std::uint32_t checksum(std::span<const std::uint8_t> first,
                       std::span<const std::uint8_t> second) {
  Crc32 crc;
  crc.update(first);
  crc.update(second);
  return crc.finish();
}

int compare_bytes(std::string_view lhs, std::string_view rhs) noexcept {
  const std::size_t common = std::min(lhs.size(), rhs.size());
  if (common != 0) {
    const int compared = std::memcmp(lhs.data(), rhs.data(), common);
    if (compared != 0) {
      return compared < 0 ? -1 : 1;
    }
  }
  if (lhs.size() == rhs.size()) {
    return 0;
  }
  return lhs.size() < rhs.size() ? -1 : 1;
}

void sort_records(std::vector<Record>& records) {
  std::sort(records.begin(), records.end(),
            [](const Record& lhs, const Record& rhs) {
              const int key_order = compare_bytes(lhs.key, rhs.key);
              if (key_order != 0) {
                return key_order < 0;
              }
              return lhs.seq > rhs.seq;
            });
}

Status write_all(int fd, std::span<const std::uint8_t> data) {
  std::size_t offset = 0;
  while (offset < data.size()) {
    const ssize_t written = write(fd, data.data() + offset, data.size() - offset);
    if (written > 0) {
      offset += static_cast<std::size_t>(written);
      continue;
    }
    if (written < 0 && errno == EINTR) {
      continue;
    }
    return Status::io_error("write: " + std::string(std::strerror(errno)));
  }
  return Status::success();
}

Status pread_full(int fd, std::span<std::uint8_t> data, std::uint64_t offset) {
  std::size_t consumed = 0;
  while (consumed < data.size()) {
    const std::uint64_t current =
        offset + static_cast<std::uint64_t>(consumed);
    if (current > static_cast<std::uint64_t>(
                      std::numeric_limits<off_t>::max())) {
      return Status::io_error("pread: file offset exceeds off_t");
    }
    const ssize_t count =
        pread(fd, data.data() + consumed, data.size() - consumed,
              static_cast<off_t>(current));
    if (count > 0) {
      consumed += static_cast<std::size_t>(count);
      continue;
    }
    if (count < 0 && errno == EINTR) {
      continue;
    }
    if (count == 0) {
      return Status::io_error("pread: unexpected end of file");
    }
    return Status::io_error("pread: " + std::string(std::strerror(errno)));
  }
  return Status::success();
}

Status fsync_dir(const std::filesystem::path& dir) {
  const int fd = open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) {
    return io_error("open directory", dir, errno);
  }
  UniqueFd handle(fd);
  if (fsync(handle.get()) != 0) {
    return io_error("fsync directory", dir, errno);
  }
  return Status::success();
}

Status atomic_write(const std::filesystem::path& dir,
                    std::string_view name,
                    std::span<const std::uint8_t> data) {
  const std::string name_string(name);
  const std::filesystem::path final_path = dir / name_string;
  const std::filesystem::path temp_path = dir / ("." + name_string + ".tmp");

  const int fd = open(temp_path.c_str(),
                      O_CREAT | O_TRUNC | O_WRONLY | O_CLOEXEC, 0644);
  if (fd < 0) {
    return io_error("create", temp_path, errno);
  }
  UniqueFd handle(fd);
  Status status = write_all(handle.get(), data);
  if (!status.is_ok()) {
    std::error_code ignored;
    std::filesystem::remove(temp_path, ignored);
    return status;
  }
  if (fsync(handle.get()) != 0) {
    status = io_error("fsync", temp_path, errno);
    std::error_code ignored;
    std::filesystem::remove(temp_path, ignored);
    return status;
  }
  const int released = handle.release();
  status = close_status(released);
  if (!status.is_ok()) {
    std::error_code ignored;
    std::filesystem::remove(temp_path, ignored);
    return status;
  }
  if (rename(temp_path.c_str(), final_path.c_str()) != 0) {
    status = io_error("rename", temp_path, errno);
    std::error_code ignored;
    std::filesystem::remove(temp_path, ignored);
    return status;
  }
  return fsync_dir(dir);
}

Status read_file(const std::filesystem::path& path, Bytes* out) {
  const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return io_error("open", path, errno);
  }
  UniqueFd handle(fd);
  std::error_code error;
  const std::uintmax_t size = std::filesystem::file_size(path, error);
  if (error) {
    return Status::io_error("stat " + path.string() + ": " + error.message());
  }
  if (size > static_cast<std::uintmax_t>(
                 std::numeric_limits<std::size_t>::max())) {
    return Status::io_error(path.string() + ": file is too large");
  }
  out->resize(static_cast<std::size_t>(size));
  if (out->empty()) {
    return Status::success();
  }
  return pread_full(handle.get(), *out, 0);
}

std::string format_name(std::string_view prefix,
                        std::uint64_t id,
                        std::string_view suffix) {
  char number[32];
  std::snprintf(number, sizeof(number), "%016llu",
                static_cast<unsigned long long>(id));
  std::string result;
  result.reserve(prefix.size() + 16 + suffix.size());
  result.append(prefix);
  result.append(number);
  result.append(suffix);
  return result;
}

std::optional<std::uint64_t> parse_file_id(std::string_view name,
                                           std::string_view prefix,
                                           std::string_view suffix) {
  if (name.size() <= prefix.size() + suffix.size() ||
      name.substr(0, prefix.size()) != prefix ||
      name.substr(name.size() - suffix.size()) != suffix) {
    return std::nullopt;
  }
  const std::string_view digits =
      name.substr(prefix.size(), name.size() - prefix.size() - suffix.size());
  std::uint64_t value = 0;
  for (const char ch : digits) {
    if (ch < '0' || ch > '9') {
      return std::nullopt;
    }
    const auto digit = static_cast<std::uint64_t>(ch - '0');
    if (value > (std::numeric_limits<std::uint64_t>::max() - digit) / 10) {
      return std::nullopt;
    }
    value = value * 10 + digit;
  }
  return value;
}

}  // namespace storage::detail

