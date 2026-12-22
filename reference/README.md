# 标准答案说明

`reference/go` 和 `reference/cpp` 实现的是同一套用户语义与磁盘格式。标准答案优先保证崩溃恢复、版本可见性和边界行为正确；性能优化与后台并发属于进阶方向。

## 文件布局

一个数据库目录可能包含：

- `CURRENT`：只保存当前 Manifest 文件名。
- `manifest-<id>.bin`：当前 SSTable 集合、层级和已经持久化的最大序列号。
- `wal-<id>.wal`：追加式 WAL。
- `sst-<id>.sst`：不可变有序数据文件。

所有整数采用小端序，CRC32 使用 IEEE 多项式 `0xedb88320`，Go 与 C++ 可以生成相同字节。

## WAL 格式

每条批次记录由 13 字节 Header 和变长 Payload 组成：

```text
magic:u32 | type:u8 | payload_len:u32 | crc32:u32 | payload
```

- `magic = 0x57414c31`
- `type = 1`，表示一个原子 WriteBatch
- CRC 覆盖 `magic + type + payload_len + payload`
- Payload 内包含记录数和多条 `seq/kind/key_len/value_len/key/value`

恢复时从头逐帧校验。尾部不足一帧、Magic 错误、长度越界、CRC 错误或 Payload 不完整，都会把文件截断到上一条合法记录。序列号不大于 Manifest `last_seq` 的记录已经进入 SSTable，恢复时直接跳过。

## SSTable 格式

SSTable 按以下顺序写入：

1. 若干 Data Block，每块为 `payload_len:u32 | crc32:u32 | sorted_entries`
2. Bloom Filter
3. 稀疏索引：每个 Data Block 一项，保存该块最后一个 key 和文件偏移
4. 48 字节 Footer，包含 Magic、索引/Bloom 的偏移与长度和 Entry 数

块内记录按 `key` 无符号字节序升序、`seq` 降序排列。点查先用 Bloom Filter 排除确定不存在的 key，再查稀疏索引，只读取命中的 Block 并验证 CRC。

## Manifest 与提交顺序

Manifest 每次完整重写并通过以下原子序列替换：

```text
写临时文件 → fsync → rename → fsync 目录 → 原子替换 CURRENT
```

Flush 的顺序是：

1. 写 SSTable 并 `fsync`
2. 创建新的空 WAL
3. 写携带新 SSTable 和 `last_seq` 的 Manifest
4. 切换当前 WAL
5. 删除已经被新 Manifest 覆盖的旧 WAL

任何位置崩溃后都只会暴露旧版本或新版本。新 SSTable 在进入 Manifest 前是孤儿文件；旧 WAL 在新 Manifest 生效前不会被删除。

Compaction 也先写新的 SSTable 和 Manifest，成功后才删除旧 SSTable。存在活跃快照时，参考实现保留全部历史版本；没有活跃快照时，只保留每个 key 的最新版本并丢弃 tombstone。

## 参考版有意采用的简化

- Go 与 C++ 都用一个数据库级互斥锁串行化状态修改，便于先证明正确性。
- MemTable 在内存中保存版本列表，Flush/迭代时再做统一排序，没有实现 SkipList。
- 迭代结果在创建时物化，因此自动获得稳定快照，也不会长时间持有数据库锁。
- `Compact` 是一次全量合并到 L1，没有实现按容量挑选重叠文件的增量 Leveled Compaction。
- Flush 和 Compaction 当前同步执行，没有单独的后台线程池。

这些简化不改变公开语义和磁盘安全顺序。完成标准答案后，可依次把 SkipList、增量 Leveled Compaction、后台任务与 Group Commit 作为性能优化加入。

## 代码索引

Go：

- `engine/api.go`：公开类型与错误
- `engine/wal.go`：WAL 编解码、追加和尾记录截断
- `engine/sstable.go`：Block、Bloom、索引、CRC 和点查
- `engine/manifest.go`：Manifest 与 CURRENT 原子替换
- `engine/engine.go`：恢复、写入、快照、Flush、Compaction

C++：

- `include/storage/engine.hpp`：公开接口
- `src/format.cpp`：CRC、小端编码、短读写、原子写与目录同步
- `src/engine.cpp`：格式实现、数据库状态机、RAII 文件生命周期
- `tests/test_main.cpp`：与题面一致的黑盒测试

