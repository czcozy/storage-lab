# Storage Lab：手写嵌入式 LSM 存储引擎

这个仓库是一套高难度、可验收的存储工程训练题。目标不是调用现成数据库，而是分别用 Go 和 C++ 从零实现一个可落盘的嵌入式 LSM KV 引擎。

两套实现遵守同一份行为规格，并逐步覆盖：

- 带校验和的二进制 WAL 与不完整尾记录恢复
- 有序、多版本的 MemTable
- 带块校验、稀疏索引和 Bloom Filter 的 SSTable
- 原子切换的 Manifest、文件生命周期和崩溃恢复
- 基于序列号的快照隔离与有序迭代器
- Flush、后台 Compaction、SSTable 合并和旧版本回收
- 并发安全、显式 `fsync`、目录同步和故障注入

## 仓库布局

```text
.
├── README.md
├── docs/
│   ├── ROADMAP.md       # 分阶段实现路线与验收点
│   └── FOLLOW_ALONG.md  # Go/C++ 跟敲文件映射与统一文件头
├── go/
│   ├── go.mod
│   └── engine/          # Go 分阶段跟敲文件与契约测试
├── cpp/
│   ├── CMakeLists.txt
│   ├── include/storage/ # C++ 公开 API
│   ├── src/             # C++ 分阶段跟敲文件
│   └── tests/           # C++ 验收测试
└── reference/
    ├── README.md        # 标准答案的格式与并发设计
    ├── go/              # Go 完整参考实现
    └── cpp/             # C++ 完整参考实现
```

## 当前状态

`go/` 与 `cpp/` 是题面：接口已经固定，核心函数故意返回 `not implemented`，所以它们的验收测试应当是红灯。`reference/go/` 与 `reference/cpp/` 是完整参考实现，测试应当全绿。

题面测试：

```bash
cd go
go test ./...
```

```bash
cmake -S cpp -B cpp/build
cmake --build cpp/build
ctest --test-dir cpp/build --output-on-failure
```

参考实现测试：

```bash
cd reference/go
go test -race ./...
```

```bash
cmake -S reference/cpp -B reference/cpp/build
cmake --build reference/cpp/build
ctest --test-dir reference/cpp/build --output-on-failure
```

## 约束

1. Go 只使用标准库；C++ 只使用标准库和 POSIX syscall。
2. 禁止直接调用 RocksDB、LevelDB、Pebble、BadgerDB 或 SQLite 完成核心功能。
3. 每个阶段先写实现，再开启对应的临时调试日志；日志不能作为正确性的唯一证据。
4. 所有校验必须能通过“正常重启”和“进程未调用 Close 就退出”两类测试。
5. 完成后分别用 Go race detector 和 AddressSanitizer/UBSan 跑一遍。

## 建议的跟敲方式

参考实现用于卡住时对照，不建议先通读再抄。Go 和 C++ 各建一套进度，按 `docs/ROADMAP.md` 的关卡交替实现；两套跟敲文件使用同一阶段编号和模块划分，具体映射见 `docs/FOLLOW_ALONG.md`：

1. 在 Go 中完成 WAL，理解字节布局与恢复边界。
2. 在 C++ 中重做 WAL，重点处理 RAII、短读、`pread`/`pwrite` 和错误传播。
3. 回到 Go 完成 MemTable 与 SSTable。
4. 在 C++ 中实现同样的磁盘格式，并比较两种语言的所有权与并发复杂度。

每关的标准动作是：读规格 → 写失败测试 → 敲最小实现 → 补边界 → 跑完整测试 → 记录设计取舍。

