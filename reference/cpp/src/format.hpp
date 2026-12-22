// Storage Lab / REFERENCE
// Stage: 00-codec
// Role: 参考实现内部编码、校验、完整读写和文件系统辅助声明。
// Spec: docs/ROADMAP.md（磁盘与崩溃语义）
// Check: ctest --test-dir reference/cpp/build --output-on-failure
#pragma once

#include "storage/engine.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace storage::detail {

using Bytes = std::vector<std::uint8_t>;

constexpr std::uint32_t kWalMagic = 0x57414c31u;
constexpr std::uint8_t kWalRecordBatch = 1;
constexpr std::size_t kWalHeaderSize = 13;
constexpr std::size_t kMaxWalFrameSize = 64u << 20;

constexpr std::uint32_t kManifestMagic = 0x4d414e31u;
constexpr std::uint32_t kManifestVersion = 1;

constexpr std::size_t kSstBlockTarget = 4096;
constexpr std::size_t kSstFooterSize = 48;
constexpr std::size_t kSstEntryHeader = 17;
constexpr std::string_view kSstMagic = "LSMSST01";

struct Record {
  std::string key;
  std::uint64_t seq = 0;
  bool deleted = false;
  std::string value;
};

struct TableMeta {
  std::uint64_t id = 0;
  std::uint32_t level = 0;
  std::string min_key;
  std::string max_key;
};

struct Manifest {
  std::uint64_t generation = 0;
  std::uint64_t last_seq = 0;
  std::vector<TableMeta> tables;
};

class UniqueFd {
 public:
  UniqueFd() = default;
  explicit UniqueFd(int fd) noexcept : fd_(fd) {}
  ~UniqueFd();

  UniqueFd(const UniqueFd&) = delete;
  UniqueFd& operator=(const UniqueFd&) = delete;

  UniqueFd(UniqueFd&& other) noexcept;
  UniqueFd& operator=(UniqueFd&& other) noexcept;

  [[nodiscard]] int get() const noexcept;
  [[nodiscard]] explicit operator bool() const noexcept;
  int release() noexcept;
  void reset(int fd = -1) noexcept;

 private:
  int fd_ = -1;
};

class Crc32 {
 public:
  void update(std::span<const std::uint8_t> data) noexcept;
  [[nodiscard]] std::uint32_t finish() const noexcept;

 private:
  std::uint32_t state_ = 0xffffffffu;
};

class Decoder {
 public:
  explicit Decoder(std::span<const std::uint8_t> data) : data_(data) {}

  [[nodiscard]] std::size_t remaining() const noexcept;
  [[nodiscard]] std::span<const std::uint8_t> take(std::size_t size);
  [[nodiscard]] std::uint8_t u8();
  [[nodiscard]] std::uint32_t u32();
  [[nodiscard]] std::uint64_t u64();

 private:
  std::span<const std::uint8_t> data_;
  std::size_t offset_ = 0;
};

void append_u32(Bytes& out, std::uint32_t value);
void append_u64(Bytes& out, std::uint64_t value);
void append_bytes(Bytes& out, std::span<const std::uint8_t> data);
void append_string(Bytes& out, std::string_view data);

[[nodiscard]] std::uint32_t load_u32(std::span<const std::uint8_t> data) noexcept;
[[nodiscard]] std::uint64_t load_u64(std::span<const std::uint8_t> data) noexcept;
[[nodiscard]] std::uint32_t checksum(
    std::span<const std::uint8_t> first,
    std::span<const std::uint8_t> second = {});

[[nodiscard]] int compare_bytes(std::string_view lhs,
                                std::string_view rhs) noexcept;
void sort_records(std::vector<Record>& records);

[[nodiscard]] Status write_all(int fd, std::span<const std::uint8_t> data);
[[nodiscard]] Status pread_full(int fd, std::span<std::uint8_t> data,
                                std::uint64_t offset);
[[nodiscard]] Status fsync_dir(const std::filesystem::path& dir);
[[nodiscard]] Status atomic_write(const std::filesystem::path& dir,
                                  std::string_view name,
                                  std::span<const std::uint8_t> data);
[[nodiscard]] Status read_file(const std::filesystem::path& path, Bytes* out);

[[nodiscard]] std::string format_name(std::string_view prefix,
                                      std::uint64_t id,
                                      std::string_view suffix);
[[nodiscard]] std::optional<std::uint64_t> parse_file_id(
    std::string_view name,
    std::string_view prefix,
    std::string_view suffix);

}  // namespace storage::detail

