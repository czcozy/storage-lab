# Storage Engine 数据路径与函数调用图

本文按 `reference/go/engine` 的完整参考实现整理；`go/engine` 是跟练版本，部分函数尚未填完，因此不作为调用图依据。

函数名与主要调用关系使用 `gopls v0.25.0` 的 `call_hierarchy` 对 `reference/go/engine` 校验，布局与 SVG 渲染使用 Graphviz `dot`。源码和渲染结果都在 [`diagrams`](diagrams/) 中。

```bash
cd reference/go
gopls call_hierarchy engine/engine.go:16:6       # Open
gopls call_hierarchy engine/engine.go:211:15     # Apply
gopls call_hierarchy engine/engine.go:265:15     # Get
gopls call_hierarchy engine/engine.go:428:15     # flushLocked
gopls call_hierarchy engine/engine.go:491:15     # Compact

cd ../..
dot -Tsvg docs/diagrams/engine-data-path.dot \
  -o docs/diagrams/engine-data-path.svg
```

## 磁盘布局

```text
<dir>/
├── CURRENT
├── manifest-0000000000000001.bin
├── sst-0000000000000001.sst
├── wal-0000000000000002.wal
├── .CURRENT.tmp                    # atomicWrite 执行期间的临时文件
├── .manifest-...bin.tmp
└── .sst-...sst.tmp
```

各类文件的职责：

| 文件 | 内容 | 生产者 | 消费者 |
| --- | --- | --- | --- |
| `CURRENT` | 当前 Manifest 文件名和换行符 | `writeManifest` | `readManifest` |
| `manifest-*.bin` | magic、格式版本、`lastSeq`、SSTable 元数据和校验和 | `writeManifest` | `readManifest` |
| `wal-*.wal` | 带 magic、类型、长度、校验和的批次帧 | `appendWAL` | `scanWAL` |
| `sst-*.sst` | 数据块、Bloom Filter、稀疏索引、Footer | `writeSSTable` | `openSSTable`、`readBlock` |

## 数据路径

![Storage engine data paths](diagrams/engine-data-path.svg)

### 写入路径

1. `DB.Put`、`DB.Delete` 或 `DB.Apply` 在 `db.mu` 保护下检查状态并分配递增的 `seq`。
2. `encodeWALBatch` 将整批记录编码为一条 WAL 帧。
3. `appendWAL` 先写 WAL；当 `SyncWrites=true` 时执行 `file.Sync()`。
4. WAL 写成功后，记录才进入 `db.mem`。
5. 达到 `MemTableBytes` 后，`flushLocked` 把内存记录写入新的 L0 SSTable。

关键顺序是“先 WAL，后内存发布”。WAL 短写或同步失败时，本次写入不会被放进当前内存表。

### Flush 路径

```text
DB.mem
  -> writeSSTable
  -> 写入 .sst-id.sst.tmp
  -> fsync 文件
  -> rename 为 sst-id.sst
  -> fsync 目录
  -> writeManifest（写 manifest 文件，再原子替换 CURRENT）
  -> 创建并切换到一个新 WAL
  -> 内存表切换为已发布的新状态
  -> 删除旧 WAL 和旧 Manifest
```

`writeManifest` 内部会调用两次 `atomicWrite`：一次写新的 `manifest-*.bin`，一次替换 `CURRENT`。

### 打开与恢复路径

```text
Open
  -> readManifest
       -> CURRENT
       -> manifest-*.bin
  -> openSSTable（读取 Footer、Index、Bloom）
  -> listWALFiles + scanWAL
       -> 校验每一帧
       -> 遇到不完整或损坏的尾部时截断到最后一帧结束位置
       -> 仅重放 seq > manifest.lastSeq 的记录
  -> cleanupOrphansLocked（删除未被 Manifest 引用的 SST 和旧 Manifest）
  -> openNewWAL
```

`openSSTable` 启动时不读取所有数据块，只读取 Footer、稀疏索引和 Bloom Filter；数据块在查询或全表扫描时按需读取。

### 读取路径

```text
DB.Get
  -> getAtLocked(key, db.lastSeq)
       -> 扫描 MemTable
       -> 遍历 db.tables
            -> sstable.get
                 -> min/max key
                 -> Bloom Filter
                 -> 二分稀疏索引
                 -> readBlock + checksum
                 -> decodeSSTEntries
       -> 选择 seq <= readSeq 中最大的版本
       -> tombstone 对调用方表现为 not found
```

Snapshot 和新 Iterator 使用固定的 `readSeq`，因此后续 Flush、Compaction 和覆盖写入不会改变它看到的数据版本。

### Compaction 路径

1. 先执行 `flushLocked`，确保内存表已经落到 L0。
2. `allEntries` 读取所有当前 SSTable。
3. 没有活跃 Snapshot 时，折叠同一 key 的旧版本并移除 tombstone；有 Snapshot 时保留全部版本。
4. `writeSSTable` 生成新的 L1 SSTable。
5. `writeManifest` 发布只包含新 SSTable 的版本。
6. 新版本落稳后关闭并删除旧 SSTable。
7. 清理旧 Manifest，并同步目录。

## 函数调用图

![Storage engine function call graph](diagrams/engine-call-graph.svg)

实线表示调用；虚线表示条件调用。图中省略了标准库调用，以及错误处理、参数检查等简单分支，保留持久化和数据读取的主要调用链。

## 主要不变量

- 一个写入批次在一条 WAL 帧中提交；损坏或不完整的尾部不会进入 MemTable。
- `manifest.lastSeq` 已覆盖的记录不会在恢复时重复：
  `record.seq <= db.persistedSeq` 的 WAL 记录会被跳过。
- SSTable 和 Manifest 都通过临时文件、文件 `fsync`、`rename`、目录 `fsync` 发布。
- 只有在新的 `CURRENT` 已经原子切换后，旧 SSTable 才会被删除。
- 点查和迭代都按 `seq <= readSeq` 选择版本；删除记录通过 tombstone 遮蔽旧版本。
- `SyncWrites=false` 时，WAL 帧写入成功不代表已经掉电持久化；`SyncWrites=true` 时每批提交执行文件同步。
