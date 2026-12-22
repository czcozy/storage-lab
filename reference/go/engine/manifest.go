// Storage Lab / REFERENCE
// Stage: 04-manifest
// Role: 参考实现 Manifest 编码与 CURRENT 原子切换。
// Spec: docs/ROADMAP.md（第 4 关：Manifest 与文件生命周期）
// Check: go test -race ./...
package storage

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const (
	manifestMagic   = uint32(0x4d414e31) // "MAN1" in little-endian order.
	manifestVersion = uint32(1)
)

type manifest struct {
	gen     uint64
	lastSeq uint64
	tables  []tableMeta
}

func encodeManifest(lastSeq uint64, tables []tableMeta) []byte {
	body := make([]byte, 0, 20+len(tables)*64)
	body = appendU32(body, manifestMagic)
	body = appendU32(body, manifestVersion)
	body = appendU64(body, lastSeq)
	body = appendU32(body, uint32(len(tables)))
	for _, table := range tables {
		body = appendU64(body, table.id)
		body = appendU32(body, table.level)
		body = appendU32(body, uint32(len(table.minKey)))
		body = append(body, table.minKey...)
		body = appendU32(body, uint32(len(table.maxKey)))
		body = append(body, table.maxKey...)
	}
	return appendU32(body, checksum(body))
}

func decodeManifest(data []byte) (uint64, []tableMeta, error) {
	if len(data) < 24 {
		return 0, nil, errCorruption
	}
	body := data[:len(data)-4]
	storedChecksum := binary.LittleEndian.Uint32(data[len(data)-4:])
	if checksum(body) != storedChecksum {
		return 0, nil, errCorruption
	}
	d := decoder{data: body}
	magic, err := d.u32()
	if err != nil || magic != manifestMagic {
		return 0, nil, errCorruption
	}
	version, err := d.u32()
	if err != nil || version != manifestVersion {
		return 0, nil, errCorruption
	}
	lastSeq, err := d.u64()
	if err != nil {
		return 0, nil, errCorruption
	}
	count, err := d.u32()
	if err != nil || count > 1_000_000 {
		return 0, nil, errCorruption
	}
	tables := make([]tableMeta, 0, count)
	seen := make(map[uint64]struct{}, count)
	for i := uint32(0); i < count; i++ {
		id, err := d.u64()
		if err != nil || id == 0 {
			return 0, nil, errCorruption
		}
		if _, ok := seen[id]; ok {
			return 0, nil, errCorruption
		}
		seen[id] = struct{}{}
		level, err := d.u32()
		if err != nil {
			return 0, nil, errCorruption
		}
		minLen, err := d.u32()
		if err != nil || minLen == 0 || uint64(minLen) > uint64(d.remaining()) {
			return 0, nil, errCorruption
		}
		minKey, err := d.take(int(minLen))
		if err != nil {
			return 0, nil, err
		}
		maxLen, err := d.u32()
		if err != nil || maxLen == 0 || uint64(maxLen) > uint64(d.remaining()) {
			return 0, nil, errCorruption
		}
		maxKey, err := d.take(int(maxLen))
		if err != nil {
			return 0, nil, err
		}
		if string(maxKey) < string(minKey) {
			return 0, nil, errCorruption
		}
		tables = append(tables, tableMeta{
			id:     id,
			level:  level,
			minKey: string(minKey),
			maxKey: string(maxKey),
		})
	}
	if d.remaining() != 0 {
		return 0, nil, errCorruption
	}
	return lastSeq, tables, nil
}

func manifestName(gen uint64) string {
	return formatName("manifest-", gen, ".bin")
}

func writeManifest(dir string, mf manifest) error {
	body := encodeManifest(mf.lastSeq, mf.tables)
	if err := atomicWrite(dir, manifestName(mf.gen), body); err != nil {
		return err
	}
	return atomicWrite(dir, "CURRENT", []byte(manifestName(mf.gen)+"\n"))
}

func readManifest(dir string) (*manifest, error) {
	current, err := os.ReadFile(filepath.Join(dir, "CURRENT"))
	if err != nil {
		return nil, err
	}
	name := strings.TrimSpace(string(current))
	gen, ok := parseFileID(name, "manifest-", ".bin")
	if !ok {
		return nil, errCorruption
	}
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return nil, err
	}
	lastSeq, tables, err := decodeManifest(data)
	if err != nil {
		return nil, err
	}
	return &manifest{gen: gen, lastSeq: lastSeq, tables: tables}, nil
}

func listManifestIDs(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var result []uint64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if id, ok := parseFileID(entry.Name(), "manifest-", ".bin"); ok {
			result = append(result, id)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	return result, nil
}

func cleanupOldManifests(dir string, keep uint64) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	removed := false
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".") && strings.HasSuffix(name, ".tmp") {
			if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			removed = true
			continue
		}
		if id, ok := parseFileID(name, "manifest-", ".bin"); ok && id != keep {
			if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			removed = true
		}
	}
	if removed {
		return syncDir(dir)
	}
	return nil
}
