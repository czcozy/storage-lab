// Storage Lab / FOLLOW-ALONG
// Stage: public-api
// Role: Go 题面公共契约，不在这里写存储实现。
// Spec: docs/ROADMAP.md（数据与并发语义）
// Reference: reference/go/engine/api.go
// Check: go test ./...
package storage

import (
	"errors"
)

// 定义错误
var (
	ErrClosed         = errors.New("storage: database or snapshot is closed")
	ErrInvalidKey     = errors.New("storage: key must not be empty")
	ErrNotImplemented = errors.New("storage: not implemented")
)

// 定义选项
type Options struct {
	// memtable 冻结时的大致大小
	MemTableBytes int64

	// 每次写持久化
	SyncWrites bool
}

// 默认选项
func DefaultOptions() Options {
	return Options{
		MemTableBytes: 4 << 20,
		SyncWrites:    false,
	}
}

// 定义一次操作的构成
type Operation struct {
	Delete bool
	Key    []byte
	Value  []byte
}

// WriteBatch 是一串要原子提交的操作
type WriteBatch struct {
	ops []Operation
}

// 初始化一个空的WriteBatch
func NewWriteBatch() *WriteBatch {
	return &WriteBatch{}
}

// Put 添加一个put操作，最后一次操作才生效
func (b *WriteBatch) Put(key, value []byte) error {
	if len(key) == 0 {
		b.ops = append(b.ops, Operation{})
		return ErrInvalidKey
	}
	b.ops = append(b.ops, Operation{
		Key:   append([]byte(nil), key...),
		Value: append([]byte(nil), value...), //增加一次复制多一个语义保证对性能没什么影响，大部分情况只是增加cpu占用率
	})
	return nil
}

// Delete 添加一个墓碑操作
func (b *WriteBatch) Delete(key []byte) error {
	if len(key) == 0 {
		b.ops = append(b.ops, Operation{Delete: true})
		return ErrInvalidKey
	}
	b.ops = append(b.ops, Operation{
		Delete: true,
		Key:    append([]byte(nil), key...),
	})
	return nil
}

// 这是本包使用的，外面的改不了内部batch结构
func (b *WriteBatch) ordered() []Operation {
	return b.ops
}

// 快照
type Stats struct {
	FlushCount      uint64
	CompactionCount uint64
	SSTableCount    uint64
	DiskBytes       int64
}

// Iterator 是一个只能向前、快照一致的有序迭代器。
//
// 在调用 SeekToFirst 或 SeekGE 之前，以及在迭代器到达末尾之后，Valid 为 false。
// Key 和 Value 在下一次移动调用或 Close 之前保持有效。Close 是幂等（可以重复做）的。
type Iterator interface {
	Valid() bool
	SeekToFirst()
	SeekGE(key []byte)
	Next()
	Key() []byte
	Value() []byte
	Err() error
	Close() error
}

// 版本记录
type versionedRecord struct {
	key     string
	seq     uint64
	deleted bool
	value   []byte
}
