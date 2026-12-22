// Storage Lab / REFERENCE
// Stage: 03-sstable
// Role: 参考实现 Data Block、Bloom Filter、稀疏索引与校验。
// Spec: docs/ROADMAP.md（第 3 关：SSTable）
// Check: go test -race ./...
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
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

func encodeSSTEntry(record versionedRecord) []byte {
	out := make([]byte, 0, sstEntryHeader+len(record.key)+len(record.value))
	out = appendU32(out, uint32(len(record.key)))
	out = appendU32(out, uint32(len(record.value)))
	out = appendU64(out, record.seq)
	if record.deleted {
		out = append(out, 1)
	} else {
		out = append(out, 0)
	}
	out = append(out, record.key...)
	out = append(out, record.value...)
	return out
}

func decodeSSTEntries(payload []byte) ([]versionedRecord, error) {
	d := decoder{data: payload}
	var result []versionedRecord
	for d.remaining() != 0 {
		keyLen, err := d.u32()
		if err != nil || keyLen == 0 {
			return nil, errCorruption
		}
		valueLen, err := d.u32()
		if err != nil {
			return nil, errCorruption
		}
		seq, err := d.u64()
		if err != nil || seq == 0 {
			return nil, errCorruption
		}
		kind, err := d.u8()
		if err != nil || (kind != 0 && kind != 1) {
			return nil, errCorruption
		}
		if uint64(keyLen)+uint64(valueLen) > uint64(d.remaining()) {
			return nil, errCorruption
		}
		key, err := d.take(int(keyLen))
		if err != nil {
			return nil, err
		}
		value, err := d.take(int(valueLen))
		if err != nil {
			return nil, err
		}
		result = append(result, versionedRecord{
			key:     string(key),
			seq:     seq,
			deleted: kind == 1,
			value:   append([]byte(nil), value...),
		})
	}
	return result, nil
}

func sortRecords(records []versionedRecord) {
	sort.Slice(records, func(i, j int) bool {
		if records[i].key != records[j].key {
			return records[i].key < records[j].key
		}
		return records[i].seq > records[j].seq
	})
}

func bloomHashes(key string) (uint64, uint64) {
	hash := uint64(14695981039346656037)
	for i := 0; i < len(key); i++ {
		hash ^= uint64(key[i])
		hash *= 1099511628211
	}
	mixed := hash
	mixed ^= mixed >> 33
	mixed *= 0xff51afd7ed558ccd
	mixed ^= mixed >> 33
	mixed *= 0xc4ceb9fe1a85ec53
	mixed ^= mixed >> 33
	return hash, mixed | 1
}

func buildBloom(records []versionedRecord) ([]byte, uint64) {
	unique := uint64(0)
	last := ""
	first := true
	for _, record := range records {
		if first || record.key != last {
			unique++
			last = record.key
			first = false
		}
	}
	bits := unique * 10
	if bits < 64 {
		bits = 64
	}
	bits = (bits + 63) &^ 63
	filter := make([]byte, bits/8)
	for _, record := range records {
		h1, h2 := bloomHashes(record.key)
		for i := uint64(0); i < 4; i++ {
			position := (h1 + i*h2) % bits
			filter[position/8] |= 1 << (position % 8)
		}
	}
	return filter, bits
}

func bloomMayContain(filter []byte, bits uint64, key string) bool {
	if bits == 0 {
		return false
	}
	h1, h2 := bloomHashes(key)
	for i := uint64(0); i < 4; i++ {
		position := (h1 + i*h2) % bits
		if filter[position/8]&(1<<(position%8)) == 0 {
			return false
		}
	}
	return true
}

func encodeSSTIndex(index []sstIndexEntry) []byte {
	out := make([]byte, 0, len(index)*32)
	for _, entry := range index {
		out = appendU32(out, uint32(len(entry.lastKey)))
		out = append(out, entry.lastKey...)
		out = appendU64(out, entry.offset)
		out = appendU32(out, entry.framedLen)
	}
	return out
}

func decodeSSTIndex(data []byte) ([]sstIndexEntry, error) {
	d := decoder{data: data}
	var result []sstIndexEntry
	for d.remaining() != 0 {
		keyLen, err := d.u32()
		if err != nil || keyLen == 0 {
			return nil, errCorruption
		}
		key, err := d.take(int(keyLen))
		if err != nil {
			return nil, err
		}
		offset, err := d.u64()
		if err != nil {
			return nil, err
		}
		framedLen, err := d.u32()
		if err != nil || framedLen < 8 {
			return nil, errCorruption
		}
		result = append(result, sstIndexEntry{
			lastKey:   string(key),
			offset:    offset,
			framedLen: framedLen,
		})
	}
	if len(result) == 0 {
		return nil, errCorruption
	}
	return result, nil
}

func writeSSTable(dir string, id uint64, level uint32, records []versionedRecord) (*sstable, error) {
	if len(records) == 0 {
		return nil, errors.New("storage: refusing to write an empty SSTable")
	}
	sorted := make([]versionedRecord, len(records))
	copy(sorted, records)
	sortRecords(sorted)
	for _, record := range sorted {
		if record.key == "" {
			return nil, ErrInvalidKey
		}
		if uint64(len(record.key)) > uint64(^uint32(0)) ||
			uint64(len(record.value)) > uint64(^uint32(0)) {
			return nil, errors.New("storage: key or value exceeds 4 GiB")
		}
	}

	var blocks []byte
	var index []sstIndexEntry
	block := make([]byte, 0, sstBlockTarget)
	lastKey := ""
	flushBlock := func() {
		if len(block) == 0 {
			return
		}
		frame := make([]byte, 8, 8+len(block))
		binary.LittleEndian.PutUint32(frame[0:4], uint32(len(block)))
		binary.LittleEndian.PutUint32(frame[4:8], checksum(block))
		frame = append(frame, block...)
		index = append(index, sstIndexEntry{
			lastKey:   lastKey,
			offset:    uint64(len(blocks)),
			framedLen: uint32(len(frame)),
		})
		blocks = append(blocks, frame...)
		block = block[:0]
	}

	for _, record := range sorted {
		encoded := encodeSSTEntry(record)
		if len(block) != 0 && len(block)+len(encoded) > sstBlockTarget {
			flushBlock()
		}
		block = append(block, encoded...)
		lastKey = record.key
	}
	flushBlock()

	bloom, bloomBits := buildBloom(sorted)
	indexBytes := encodeSSTIndex(index)
	bloomOffset := uint64(len(blocks))
	indexOffset := bloomOffset + uint64(len(bloom))
	fileBytes := make([]byte, 0, int(indexOffset)+len(indexBytes)+sstFooterSize)
	fileBytes = append(fileBytes, blocks...)
	fileBytes = append(fileBytes, bloom...)
	fileBytes = append(fileBytes, indexBytes...)
	fileBytes = append(fileBytes, sstMagicBytes...)
	fileBytes = appendU64(fileBytes, indexOffset)
	fileBytes = appendU64(fileBytes, uint64(len(indexBytes)))
	fileBytes = appendU64(fileBytes, bloomOffset)
	fileBytes = appendU64(fileBytes, uint64(len(bloom)))
	fileBytes = appendU64(fileBytes, uint64(len(sorted)))

	name := formatName("sst-", id, ".sst")
	if err := atomicWrite(dir, name, fileBytes); err != nil {
		return nil, err
	}
	meta := tableMeta{
		id:     id,
		level:  level,
		minKey: sorted[0].key,
		maxKey: sorted[len(sorted)-1].key,
	}
	table, err := openSSTable(dir, meta)
	if err != nil {
		return nil, err
	}
	if table.bloomBits != bloomBits {
		table.close()
		return nil, errCorruption
	}
	return table, nil
}

func openSSTable(dir string, meta tableMeta) (*sstable, error) {
	path := filepath.Join(dir, formatName("sst-", meta.id, ".sst"))
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*sstable, error) {
		_ = file.Close()
		return nil, fmt.Errorf("open SSTable %s: %w", path, err)
	}

	info, err := file.Stat()
	if err != nil {
		return fail(err)
	}
	if info.Size() < sstFooterSize {
		return fail(errCorruption)
	}
	footerStart := info.Size() - sstFooterSize
	footer := make([]byte, sstFooterSize)
	if err := readAtFull(file, footer, footerStart); err != nil {
		return fail(err)
	}
	if string(footer[:8]) != sstMagic {
		return fail(errCorruption)
	}
	indexOffset := binary.LittleEndian.Uint64(footer[8:16])
	indexSize := binary.LittleEndian.Uint64(footer[16:24])
	bloomOffset := binary.LittleEndian.Uint64(footer[24:32])
	bloomSize := binary.LittleEndian.Uint64(footer[32:40])
	entryCount := binary.LittleEndian.Uint64(footer[40:48])
	if uint64(footerStart) != indexOffset+indexSize ||
		indexOffset != bloomOffset+bloomSize ||
		bloomSize == 0 || bloomSize%8 != 0 ||
		entryCount == 0 {
		return fail(errCorruption)
	}

	indexBytes := make([]byte, indexSize)
	if err := readAtFull(file, indexBytes, int64(indexOffset)); err != nil {
		return fail(err)
	}
	index, err := decodeSSTIndex(indexBytes)
	if err != nil {
		return fail(err)
	}
	for i, entry := range index {
		end := entry.offset + uint64(entry.framedLen)
		if end > bloomOffset {
			return fail(errCorruption)
		}
		if i != 0 && entry.offset < index[i-1].offset+uint64(index[i-1].framedLen) {
			return fail(errCorruption)
		}
		if i != 0 && entry.lastKey < index[i-1].lastKey {
			return fail(errCorruption)
		}
	}
	if index[len(index)-1].offset+uint64(index[len(index)-1].framedLen) != bloomOffset {
		return fail(errCorruption)
	}

	bloom := make([]byte, bloomSize)
	if err := readAtFull(file, bloom, int64(bloomOffset)); err != nil {
		return fail(err)
	}
	return &sstable{
		meta:       meta,
		path:       path,
		file:       file,
		size:       info.Size(),
		index:      index,
		bloom:      bloom,
		bloomBits:  bloomSize * 8,
		entryCount: entryCount,
	}, nil
}

func (s *sstable) close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.file.Close()
}

func (s *sstable) readBlock(indexEntry sstIndexEntry) ([]byte, error) {
	if s.closed {
		return nil, ErrClosed
	}
	if indexEntry.framedLen < 8 {
		return nil, errCorruption
	}
	frame := make([]byte, indexEntry.framedLen)
	if err := readAtFull(s.file, frame, int64(indexEntry.offset)); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, errCorruption
		}
		return nil, err
	}
	payloadLen := binary.LittleEndian.Uint32(frame[0:4])
	if uint64(payloadLen) != uint64(len(frame))-8 {
		return nil, errCorruption
	}
	payload := frame[8:]
	if checksum(payload) != binary.LittleEndian.Uint32(frame[4:8]) {
		return nil, errCorruption
	}
	return payload, nil
}

func (s *sstable) get(key string, readSeq uint64) (versionedRecord, bool, error) {
	if key < s.meta.minKey || key > s.meta.maxKey ||
		!bloomMayContain(s.bloom, s.bloomBits, key) {
		return versionedRecord{}, false, nil
	}
	first := sort.Search(len(s.index), func(i int) bool {
		return s.index[i].lastKey >= key
	})
	for i := first; i < len(s.index); i++ {
		if i != first && s.index[i].lastKey < key {
			continue
		}
		payload, err := s.readBlock(s.index[i])
		if err != nil {
			return versionedRecord{}, false, err
		}
		records, err := decodeSSTEntries(payload)
		if err != nil {
			return versionedRecord{}, false, err
		}
		for _, record := range records {
			if record.key < key {
				continue
			}
			if record.key > key {
				return versionedRecord{}, false, nil
			}
			if record.seq <= readSeq {
				return record, true, nil
			}
		}
	}
	return versionedRecord{}, false, nil
}

func (s *sstable) allEntries() ([]versionedRecord, error) {
	if s.closed {
		return nil, ErrClosed
	}
	result := make([]versionedRecord, 0, s.entryCount)
	for _, index := range s.index {
		payload, err := s.readBlock(index)
		if err != nil {
			return nil, err
		}
		records, err := decodeSSTEntries(payload)
		if err != nil {
			return nil, err
		}
		result = append(result, records...)
	}
	return result, nil
}
