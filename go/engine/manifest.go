// Storage Lab / FOLLOW-ALONG
// Stage: 04-manifest
// Task: 实现 Manifest 编码、CURRENT 原子替换和孤儿文件清理。
// Spec: docs/ROADMAP.md（第 4 关：Manifest 与文件生命周期）
// Reference: reference/go/engine/manifest.go
// Check: go test -run 'Reopen|Recovery|Compaction' ./...
package storage

import "encoding/binary"

const (
	manifestMagic   = uint32(0x4d414e31) //魔数
	manifestVersion = uint32(1)          //版本号
)

type manifest struct {
	gen     uint64
	lastSeq uint64
	tables  []tableMeta
}

// 给定table编码manifest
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
}
