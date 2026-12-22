// Storage Lab / FOLLOW-ALONG
// Stage: 02-memtable | 05-iterator | 06-engine
// Task: DB/Snapshot 骨架；实现 MemTable、快照、迭代、Flush、Compaction 和 Close。
// Spec: docs/ROADMAP.md（第 2、5、6 关）
// Reference: reference/go/engine/engine.go
// Check: go test ./...
package storage

import (
	"os"
	"sync"
)

// DB is a durable, ordered key-value database.
type DB struct {
	mu sync.Mutex

	dir    string  //所在目录
	opts   Options //选项
	closed bool

	lastSeq        uint64
	persistedSeq   uint64
	manifestGen    uint64
	nextTableID    uint64 //SSTABLED的编号
	nextWALID      uint64
	nextManifestID uint64

	wal     *os.File
	walPath string

	mem      map[string][]versionedRecord //记录key到版本
	memBytes int64                        //mem的大小
	tables   []*sstable

	snapshots map[*Snapshot]struct{}

	flushCount      uint64
	compactionCount uint64
}

// Open opens or creates the database in dir.
func Open(dir string, opts Options) (*DB, error) {
	if opts.MemTableBytes <= 0 {
		opts.MemTableBytes = DefaultOptions().MemTableBytes
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	db := &DB{
		dir:       dir,
		opts:      opts,
		mem:       make(map[string][]versionedRecord), //值为versionedRecord切片的map
		snapshots: make(map[*Snapshot]struct{}),
	}

	mf, err := readManifest(dir)

}

// 把record放到memtable里面
func (db *DB) insertMemLocked(record versionedRecord) {
	versions := db.mem[record.key]
	for i := range versions {
		if versions[i].seq == record.seq {
			return
		} //去重所以要versions
	}
	copied := record
	copied.value = append([]byte(nil), record.value...) //也是避免共享底层数组
	db.mem[record.key] = append(versions, copied)
	db.memBytes += int64(17 + len(record.key) + len(record.value))

}

// Put atomically commits one put operation.
func (db *DB) Put(key, value []byte) error {
	// TODO(06-engine): route through an atomic WriteBatch.
	return ErrNotImplemented
}

// Delete atomically commits one delete operation.
func (db *DB) Delete(key []byte) error {
	// TODO(06-engine): route through an atomic WriteBatch.
	return ErrNotImplemented
}

// Apply validates and atomically commits all operations in batch.
func (db *DB) Apply(batch *WriteBatch) error {
	// TODO(06-engine): append WAL, update MemTable and honor MemTableBytes.
	return ErrNotImplemented
}

// Get returns a caller-owned copy of the latest visible value.
func (db *DB) Get(key []byte) (value []byte, found bool, err error) {
	// TODO(02-memtable): combine MemTable and SSTable visibility.
	return nil, false, ErrNotImplemented
}

// Snapshot captures a stable committed view of the database.
func (db *DB) Snapshot() (*Snapshot, error) {
	// TODO(05-iterator): pin the current committed sequence.
	return nil, ErrNotImplemented
}

// NewIterator returns an iterator over a fixed view.
func (db *DB) NewIterator(snapshot *Snapshot) (Iterator, error) {
	// TODO(05-iterator): merge visible versions and hide tombstones.
	return nil, ErrNotImplemented
}

// Flush synchronously flushes the active memtable.
func (db *DB) Flush() error {
	// TODO(06-engine): install an SSTable through Manifest before removing WAL.
	return ErrNotImplemented
}

func (db *DB) flushLocked() error {
	if len(db.mem) == 0 {
		return nil
	}
	records := make([]versionedRecord, 0)
	for _, versions := range db.mem {
		records = append(records, versions...)
	} //map的遍历不保证顺序
	tableID := db.nextTableID
	table, err := writeSSTable(db.dir, tableID, 0, records)
	if err != nil {
		return err
	}
	db.nextTableID++

}

// Compact synchronously runs one complete compaction pass.
func (db *DB) Compact() error {
	// TODO(06-engine): merge SSTables and preserve active snapshot versions.
	return ErrNotImplemented
}

// Close synchronously shuts the database down. It is idempotent.
func (db *DB) Close() error {
	// TODO(06-engine): synchronize pending writes and release resources.
	return ErrNotImplemented
}

// Stats returns a consistent snapshot of the current counters.
func (db *DB) Stats() Stats {
	// TODO(06-engine): collect counters under the same synchronization.
	return Stats{}
}

// Snapshot is a stable, read-only database view.
type Snapshot struct {
	// TODO(05-iterator): add its owning DB and committed sequence.
}

// Get returns a caller-owned copy from this snapshot.
func (s *Snapshot) Get(key []byte) (value []byte, found bool, err error) {
	// TODO(05-iterator): read at this snapshot's sequence.
	return nil, false, ErrNotImplemented
}

// NewIterator creates an ordered iterator fixed at this snapshot.
func (s *Snapshot) NewIterator() (Iterator, error) {
	// TODO(05-iterator): create an iterator at this snapshot's sequence.
	return nil, ErrNotImplemented
}

// Close releases resources pinned by the snapshot. It is idempotent.
func (s *Snapshot) Close() error {
	// TODO(05-iterator): release the pinned snapshot once.
	return ErrNotImplemented
}
