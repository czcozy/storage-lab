// Storage Lab / REFERENCE
// Stage: 01-wal
// Role: 参考实现 WAL 帧编码、追加、恢复与尾记录截断。
// Spec: docs/ROADMAP.md（第 1 关：WAL）
// Check: go test -race ./...
package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

const (
	walMagic        = uint32(0x57414c31) // "WAL1" in little-endian order.
	walRecordBatch  = uint8(1)
	walHeaderSize   = 13
	maxWALFrameSize = 64 << 20
)

func encodeWALBatch(records []versionedRecord) ([]byte, error) {
	if len(records) == 0 {
		return nil, nil
	}

	payload := make([]byte, 0, 16+len(records)*17)
	payload = appendU32(payload, uint32(len(records)))
	for _, record := range records {
		if record.key == "" {
			return nil, ErrInvalidKey
		}
		payload = appendU64(payload, record.seq)
		if record.deleted {
			payload = append(payload, 1)
		} else {
			payload = append(payload, 0)
		}
		payload = appendU32(payload, uint32(len(record.key)))
		payload = appendU32(payload, uint32(len(record.value)))
		payload = append(payload, record.key...)
		payload = append(payload, record.value...)
	}
	if len(payload) > maxWALFrameSize {
		return nil, errors.New("storage: WAL batch exceeds the maximum frame size")
	}

	headerPrefix := make([]byte, 0, 9)
	headerPrefix = appendU32(headerPrefix, walMagic)
	headerPrefix = append(headerPrefix, walRecordBatch)
	headerPrefix = appendU32(headerPrefix, uint32(len(payload)))

	frame := make([]byte, 0, walHeaderSize+len(payload))
	frame = append(frame, headerPrefix...)
	frame = appendU32(frame, checksum(headerPrefix, payload))
	frame = append(frame, payload...)
	return frame, nil
}

func decodeWALPayload(payload []byte) ([]versionedRecord, error) {
	d := decoder{data: payload}
	count, err := d.u32()
	if err != nil || count > 1_000_000 {
		return nil, errCorruption
	}

	records := make([]versionedRecord, 0, count)
	for i := uint32(0); i < count; i++ {
		seq, err := d.u64()
		if err != nil || seq == 0 {
			return nil, errCorruption
		}
		kind, err := d.u8()
		if err != nil || (kind != 0 && kind != 1) {
			return nil, errCorruption
		}
		keyLen, err := d.u32()
		if err != nil || keyLen == 0 || uint64(keyLen) > uint64(d.remaining()) {
			return nil, errCorruption
		}
		valueLen, err := d.u32()
		if err != nil || uint64(valueLen) > uint64(d.remaining()) {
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
		records = append(records, versionedRecord{
			key:     string(key),
			seq:     seq,
			deleted: kind == 1,
			value:   append([]byte(nil), value...),
		})
	}
	if d.remaining() != 0 {
		return nil, errCorruption
	}
	return records, nil
}

func appendWAL(file *os.File, frame []byte, syncWrite bool) error {
	if err := writeAll(file, frame); err != nil {
		return err
	}
	if syncWrite {
		return file.Sync()
	}
	return nil
}

type scannedWAL struct {
	path    string
	id      uint64
	maxSeq  uint64
	batches [][]versionedRecord
}

func scanWAL(path string, id uint64) (*scannedWAL, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	var offset int64
	result := &scannedWAL{path: path, id: id}

	for offset < size {
		header := make([]byte, walHeaderSize)
		if err := readAtFull(file, header, offset); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return result, truncateWALTail(file, offset)
			}
			return nil, err
		}

		if decoderEndianU32(header[0:4]) != walMagic ||
			header[4] != walRecordBatch {
			return result, truncateWALTail(file, offset)
		}
		payloadLen := decoderEndianU32(header[5:9])
		if payloadLen > maxWALFrameSize ||
			int64(payloadLen) > size-offset-walHeaderSize {
			return result, truncateWALTail(file, offset)
		}
		payload := make([]byte, payloadLen)
		if err := readAtFull(file, payload, offset+walHeaderSize); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return result, truncateWALTail(file, offset)
			}
			return nil, err
		}
		if checksum(header[0:9], payload) != decoderEndianU32(header[9:13]) {
			return result, truncateWALTail(file, offset)
		}
		records, err := decodeWALPayload(payload)
		if err != nil {
			return result, truncateWALTail(file, offset)
		}
		for _, record := range records {
			if record.seq > result.maxSeq {
				result.maxSeq = record.seq
			}
		}
		result.batches = append(result.batches, records)
		offset += int64(walHeaderSize) + int64(payloadLen)
	}
	return result, nil
}

func decoderEndianU32(data []byte) uint32 {
	return uint32(data[0]) |
		uint32(data[1])<<8 |
		uint32(data[2])<<16 |
		uint32(data[3])<<24
}

func truncateWALTail(file *os.File, offset int64) error {
	if err := file.Truncate(offset); err != nil {
		return err
	}
	return file.Sync()
}

func openNewWAL(dir string, id uint64) (*os.File, string, error) {
	name := formatName("wal-", id, ".wal")
	path := filepath.Join(dir, name)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, "", err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return nil, "", err
	}
	if err := syncDir(dir); err != nil {
		_ = file.Close()
		return nil, "", err
	}
	return file, path, nil
}

type walFileEntry struct {
	id   uint64
	path string
}

func listWALFiles(dir string) ([]walFileEntry, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var result []walFileEntry
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if id, ok := parseFileID(entry.Name(), "wal-", ".wal"); ok {
			result = append(result, walFileEntry{
				id:   id,
				path: filepath.Join(dir, entry.Name()),
			})
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].id < result[j].id })
	return result, nil
}

func removeWALsExcept(dir, keep string) error {
	files, err := listWALFiles(dir)
	if err != nil {
		return err
	}
	removed := false
	for _, file := range files {
		if file.path == keep {
			continue
		}
		if err := os.Remove(file.path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove old WAL %s: %w", file.path, err)
		}
		removed = true
	}
	if removed {
		return syncDir(dir)
	}
	return nil
}
