# 跟敲文件规范

跟敲文件必须与参考目录一一对应。跟敲版只放框架，不放标准答案。

## 一、文件一一对应

### Go

| 跟敲文件 | 参考文件 | 文件职责 |
|---|---|---|
| `go/engine/api.go` | `reference/go/engine/api.go` | 公开类型、错误和接口框架 |
| `go/engine/codec.go` | `reference/go/engine/codec.go` | 编码、CRC、短读写和目录同步 |
| `go/engine/wal.go` | `reference/go/engine/wal.go` | WAL 帧、追加与恢复 |
| `go/engine/sstable.go` | `reference/go/engine/sstable.go` | SSTable、Block、索引和 Bloom |
| `go/engine/manifest.go` | `reference/go/engine/manifest.go` | Manifest 与 CURRENT |
| `go/engine/engine.go` | `reference/go/engine/engine.go` | MemTable、快照、迭代、Flush、Compaction、DB |
| `go/engine/api_test.go` | `reference/go/engine/api_test.go` | 公共行为验收 |

### C++

| 跟敲文件 | 参考文件 | 文件职责 |
|---|---|---|
| `cpp/include/storage/engine.hpp` | `reference/cpp/include/storage/engine.hpp` | 公开类型和接口框架 |
| `cpp/src/format.hpp` | `reference/cpp/src/format.hpp` | 内部编码与 I/O 辅助声明 |
| `cpp/src/format.cpp` | `reference/cpp/src/format.cpp` | 编码、CRC、短读写和目录同步 |
| `cpp/src/engine.cpp` | `reference/cpp/src/engine.cpp` | WAL、MemTable、SSTable、Manifest、迭代、DB |
| `cpp/tests/test_main.cpp` | `reference/cpp/tests/test_main.cpp` | 公共行为验收 |

不要额外创建 `db.go`、`memtable.go`、`iterator.go`、`wal.cpp`、`memtable.cpp` 等参考目录中不存在的实现文件。需要细分内部结构时，先同步调整跟敲版和参考版两边。

## 二、跟敲版只放框架

跟敲文件可以包含：

- 公开类型、枚举、接口和函数签名。
- 必须存在才能编译的空结构体、空实现和 `ErrNotImplemented`/`not_implemented` 桩。
- `TODO(stage)` 形式的任务提示。
- 指向规格和参考文件的文件头。

跟敲文件不能包含：

- WAL、SSTable、Manifest 的编码或解码实现。
- CRC、短读写、分支、排序、合并、恢复或 Compaction 算法。
- 已实现正确的 `WriteBatch`、快照或数据库状态机。
- 从参考文件拷贝过来的辅助函数实现。

验收测试属于固定契约，不计入“跟敲实现”，允许完整存在，但不要为了变绿而修改断言。

## 三、统一文件头

跟敲文件：

```text
// Storage Lab / FOLLOW-ALONG
// Stage: 阶段名
// Task: 本文件要补完的职责。
// Spec: docs/ROADMAP.md 中的对应章节。
// Reference: 与它一一对应的参考文件。
// Check: 验收命令。
```

参考文件：

```text
// Storage Lab / REFERENCE
// Stage: 阶段名
// Role: 标准答案职责。
// Spec: 对应规格。
// Check: 验收命令。
```

契约测试：

```text
// Storage Lab / CONTRACT TEST
// Role: 固定公开行为。
// Spec: 对应规格。
// Check: 验收命令。
```

## 四、推进方式

1. 打开一对同路径文件，例如 `go/engine/wal.go` 与 `reference/go/engine/wal.go`。
2. 先只根据规格补框架中的函数，不看参考实现。
3. 测试失败时，再对照参考文件中的同名职责区。
4. Go 完成后，用相同顺序处理 C++ 对应文件。
5. 每次只增加一个阶段的实现，不改公开签名，不新建与参考目录不一致的文件。

验收命令：

```bash
cd go
go test ./...
go test -race ./...
```

```bash
cmake -S cpp -B cpp/build
cmake --build cpp/build
ctest --test-dir cpp/build --output-on-failure
```

