// Storage Lab / FOLLOW-ALONG
// Stage: 03-sstable
// Task: 实现 Data Block、CRC、稀疏索引、Bloom Filter、Footer 和点查。
// Spec: docs/ROADMAP.md（第 3 关：SSTable）
// Reference: reference/go/engine/sstable.go
// Check: go test -run 'Flush' ./...
package storage

import (
	"errors"
	"os"
	"sort"

	"storj.io/common/ranger"
)

const (
	sstBlockTarget = 4096
	sstFooterSize  = 48
	sstEntryHeader = 17
	sstMagic       = "LSMSST01"
)

var sstMagicBytes = []byte(sstMagic)

type tableMeta struct {
	id     uint64
	level  uint32
	minKey string
	maxKey string
}

type sstIndexEntry struct {
	lastKey   string
	offset    uint64
	framedLen uint32
}

type sstable struct {
	meta tableMeta

	path       string
	file       *os.File
	size       int64
	index      []sstIndexEntry
	bloom      []byte
	bloomBits  uint64
	entryCount uint64
	closed     bool
}

func writeSSTable(dir string, id uint64, level uint32, records []versionedRecord) (*sstable, error) {
	if len(records) == 0 {
		return nil, errors.New("storage:refusing to write an empty SSTable")
	}
	sorted := make([]versionedRecord, len(records))
	copy(sorted, records)
	sortRecords(sorted)
	for _,record:=range sorted{
		if record.key==""{
			return nil,ErrInvalidKey
		}
		if uint64(len(record.key))>uint64(^uint32(0))
	}
}

func sortRecords(records []versionedRecord) {
	sort.Slice(records, func(i, j int) bool {
		if records[i].key != records[j].key {
		}
		return records[i].seq > records[j].seq
	})
}
