# 实现路线与验收标准

## 总目标

交付一个嵌入式的有序键值存储引擎，行为与磁盘格式由你自行设计，但必须满足本文的持久化、快照和迭代语义。Go 与 C++ 版本应保持相同的用户可见行为。

## 数据与并发语义

- key 和 value 都是任意二进制字节串；key 不能为空。
- key 按无符号字节的字典序排序。
- 一次 `WriteBatch` 是一个原子写入单元；批内同一 key 的最后一条操作生效。
- `Put`、`Delete` 和 `WriteBatch` 成功返回，表示写入已进入引擎；当 `SyncWrites=true` 时，返回前还必须通过 `fsync` 持久化。
- `Close` 是正常关闭：必须同步待处理的 WAL 写入、等待后台任务退出，并保证关闭前成功的写入可恢复。重复 `Close` 应成功。
- 关闭后的普通操作返回“已关闭”错误，不能 panic 或访问已释放内存。
- 读和写可以并发调用。一个 Get 看到它开始前已经成功返回的写入，不能看到撕裂的批次。
- `Snapshot` 固定在创建瞬间的提交序列上。后续覆盖和删除不能改变该快照；创建迭代器后，迭代也必须基于一个固定视图，不能混入迭代期间的新写入。
- 迭代器按键递增输出当前可见的最新版本，并隐藏 tombstone。空迭代器第一次 `Next`/`Seek` 前表现为无效。

## 磁盘与崩溃语义

1. 每条 WAL 记录必须包含长度、记录类型、序列号边界和校验和；批次整体占同一条记录。
2. 打开数据库时扫描 WAL。遇到不完整或校验失败的尾部，只允许截断该尾部，不能把半条记录应用进去。
3. `SyncWrites=true` 必须同步 WAL；新建文件、替换 Manifest 后还要同步父目录，否则掉电后目录项可能丢失。
4. SSTable 必须有分块校验和、稀疏索引和 Footer。Footer 写完后才能把文件原子地加入当前版本。
5. Manifest 更新采用“写临时文件 → fsync 文件 → rename → fsync 目录”。崩溃后只能看到旧版本或新版本，不能看到半个版本。
6. 被当前版本和活跃快照引用的 SSTable 绝不能删除。删除文件前先提交不含它的新 Manifest。
7. Flush/Compaction 失败不得破坏旧版本；失败任务可以重试，已经写出的垃圾 SST 可安全回收。

## 分阶段任务

### 第 1 关：WAL

任务：

- 设计并实现帧格式。
- 支持批记录的编码、增量解码、校验和完整验证。
- 实现追加、轮转、恢复、尾部截断。
- 用故障测试覆盖：空文件、截断 header、截断 payload、位翻转、合法记录后跟垃圾字节。

验收：

- 正常关闭与不关闭进程两种情况下都能重放已同步记录。
- 同一批次不会只恢复前一半。
- 坏尾记录不会影响它之前的合法记录。

必须自己回答：

- 校验和覆盖哪些字节？为什么不能只覆盖 payload？
- 当写入长度合法但 CRC 错误时，应该报 corruption 还是停下并截尾？规则是什么？
- 一次 `write` 只写出一部分时，重试逻辑如何处理？

### 第 2 关：MemTable

任务：

- 在 Go 和 C++ 中各实现一个有序 KV 容器，推荐 SkipList 或 B-Tree。
- 每条内部记录包含 `userKey`、递增 `sequence`、类型 `Put/Delete` 和 value。
- 写入先进入 MemTable，再变为 immutable MemTable 等待 Flush。
- Get 从最大且不超过目标序列的版本取值。

验收：

- 相同 key 的旧版本不会被新版本遮住，因为快照仍可能读取旧版本。
- tombstone 可以被较旧快照看到时，不能提前压缩掉。
- 达到 `MemTableBytes` 后不再接收新写入，触发轮转和 Flush。

### 第 3 关：SSTable

任务：

- 把有序内部记录按 Data Block 写成不可变文件。
- 为每个 Block 写校验和，文件尾写稀疏索引和 Footer。
- 实现 `Get`、有序遍历和 `SeekGE`。
- 加入 Bloom Filter；明确它只允许减少读取，不能取代精确判断。

验收：

- 任意 Block 的位翻转都能被发现。
- Footer 损坏时必须返回 corruption，不能继续猜测偏移。
- 大 value 和二进制 key 不依赖以换行、`\0` 或文本编码作为分隔。
- 打开损坏 SSTable 时不能静默返回“not found”。

### 第 4 关：Manifest 与文件生命周期

任务：

- 定义 Version：每个层级包含哪些 SSTable、每个 SSTable 的最小/最大 key 和文件号。
- 实现追加式 Manifest 或带快照的重写。
- Flush/Compaction 完成后原子替换 `CURRENT`。
- 启动时清理不在当前版本、也没有被活跃读者引用的孤儿文件。

验收：

- 在写临时 Manifest、fsync、rename、fsync 目录的各个环节注入失败，重启结果都一致。
- 文件号永不回退；删除旧 Manifest 前必须先让新版本落稳。
- 活跃快照引用的文件不会因为 Compaction 清理而失效。

### 第 5 关：快照与合并迭代器

任务：

- 为 DB 分配单调递增 sequence；批次的最后序列成为快照边界。
- 实现 MemTable 迭代器、immutable MemTable 迭代器、SSTable 迭代器。
- 实现最小堆 k-way merge：先按 user key，再按 sequence 从大到小。
- 对普通范围扫描隐藏 tombstone；迭代过程中只向前移动，不重复返回同一键。

验收：

- 覆盖、删除、多代 Flush 之后，旧快照仍能读回正确版本。
- 迭代器创建后继续写入、Flush、Compaction，当前迭代输出不变。
- `SeekGE` 可跳到第一个大于等于目标字节串的可见 key，并跳过 tombstone。
- 内部 I/O 或 checksum 错误在 `Iterator.Err()` / `iterator.status()` 中暴露。

### 第 6 关：Flush 与 Leveled Compaction

任务：

- 单写者协调 WAL 轮转、MemTable 冻结、Flush 排队。
- 设计 L0 和 L1+ 容量倍数、文件大小、重叠规则。
- 合并输入 SSTable，丢弃被更低层完全遮住的旧版本与 tombstone。
- 只有在所有活跃快照都晚于某版本时才可丢弃该版本。
- 后台任务可被 Close 安全等待，不能出现死锁或悬挂 goroutine/thread。

验收：

- 小 `MemTableBytes` 下连续写一百万条，随机覆盖和删除后全量校验一致。
- 当前活跃快照存在时，覆盖和删除不得使快照结果变化。
- Compaction 期间同时读、写、Flush、Close，race detector 无报告。
- 失败或丢弃的 Compaction 不改变当前 Manifest。

### 第 7 关：工程化与故障注入

任务：

- 增加 WAL `sync`、group commit、可配置 I/O 延迟和并发度。
- 加入 fsync 失败、短写、ENOSPC、校验失败、进程中途退出等测试。
- 加入 Bloom/索引/Block 缓存命中率、放大写、放大读、P99 延迟统计。
- 用相同负载分别测 Go 和 C++，解释差异而非只看总吞吐。

最终交付物：

- 两套可编译、可测试的实现与一致的磁盘行为。
- 一份 crash matrix：每个关键写入点掉电后的合法状态。
- 一份 benchmark：顺序写、随机写、点查、范围扫描、压缩期读写。
- 一份设计说明：WAL 格式、SSTable 格式、Manifest 状态机、并发模型和已知限制。

## 进阶加练

完成基础目标后再考虑：

- Group Commit 合并 fsync。
- 有界 LRU Block Cache 和 Index Cache。
- Range Tombstone。
- 原子 `CompareAndSwap`。
- 可恢复的事务辅助日志。
- 单机多列族（Column Family）。

