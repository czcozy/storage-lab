// Storage Lab / REFERENCE
// Stage: public-api | 00-codec | 06-engine
// Role: Go 标准答案的公共契约与内部状态。
// Spec: docs/ROADMAP.md
// Check: go test -race ./...
package storage

import (
	"errors"
	"os"
	"sync"
)

var (
	ErrClosed         = errors.New("storage: database or snapshot is closed")
	ErrInvalidKey     = errors.New("storage: key must not be empty")
	ErrNotImplemented = errors.New("storage: not implemented")
)

type Options struct {
	MemTableBytes int64
	SyncWrites    bool
}

func DefaultOptions() Options {
	return Options{MemTableBytes: 4 << 20}
}

type Operation struct {
	Delete bool
	Key    []byte
	Value  []byte
}

type WriteBatch struct {
	ops []Operation
}

func NewWriteBatch() *WriteBatch {
	return &WriteBatch{}
}

func (b *WriteBatch) Put(key, value []byte) error {
	if len(key) == 0 {
		b.ops = append(b.ops, Operation{})
		return ErrInvalidKey
	}
	b.ops = append(b.ops, Operation{
		Key:   append([]byte(nil), key...),
		Value: append([]byte(nil), value...),
	})
	return nil
}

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

func (b *WriteBatch) ordered() []Operation {
	return b.ops
}

type Stats struct {
	FlushCount      uint64
	CompactionCount uint64
	SSTableCount    uint64
	DiskBytes       int64
}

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

type versionedRecord struct {
	key     string
	seq     uint64
	deleted bool
	value   []byte
}

type DB struct {
	mu sync.Mutex

	dir    string
	opts   Options
	closed bool

	lastSeq        uint64
	persistedSeq   uint64
	manifestGen    uint64
	nextTableID    uint64
	nextWALID      uint64
	nextManifestID uint64

	wal     *os.File
	walPath string

	mem      map[string][]versionedRecord
	memBytes int64
	tables   []*sstable

	snapshots map[*Snapshot]struct{}

	flushCount      uint64
	compactionCount uint64
}

type Snapshot struct {
	db     *DB
	seq    uint64
	closed bool
}
