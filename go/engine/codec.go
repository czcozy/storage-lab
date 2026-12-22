// Storage Lab / FOLLOW-ALONG
// Stage: 00-codec
// Task: 在这里放小端整数、长度前缀、CRC32、短写处理和目录 fsync。
// Spec: docs/ROADMAP.md（磁盘与崩溃语义）
// Reference: reference/go/engine/codec.go
// Check: go test ./...
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

var errCorruption = errors.New("storage: on-disk data is corrupted")

// 统一用小端序保证不同机器一致性
func appendU32(dst []byte, value uint32) []byte {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], value)
	return append(dst, buf[:]...)
}

func appendU64(dst []byte, value uint64) []byte {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], value)
	return append(dst, buf[:]...)
}

type decoder struct {
	data []byte
	off  int
}

// 还剩多少字节
func (d *decoder) remaining() int {
	return len(d.data) - d.off
}

// 拿n个字节出来
func (d *decoder) take(n int) ([]byte, error) {
	if n < 0 || n > d.remaining() {
		return nil, errCorruption
	}
	value := d.data[d.off : d.off+n]
	d.off += n
	return value, nil
}

// 拿一个字节出来
func (d *decoder) u8() (uint8, error) {
	value, err := d.take(1)
	if err != nil {
		return 0, err
	}
	return value[0], nil
}

// 拿4个
func (d *decoder) u32() (uint32, error) {
	value, err := d.take(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(value), nil
}

// 拿8个
func (d *decoder) u64() (uint64, error) {
	value, err := d.take(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(value), nil
}

// 把二维切片的数据算成crc32码
func checksum(parts ...[]byte) uint32 {
	hash := crc32.NewIEEE()
	for _, part := range parts {
		hash.Write(part)
	}
	return hash.Sum32()
}

// 从当前偏移量把字节切片写进文件
func writeAll(file *os.File, data []byte) error {
	for len(data) != 0 {
		n, err := file.Write(data)
		if n > 0 {
			data = data[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

// 给一个偏移量按这个把偏移量后的文件的所有内容读入
func readAtFull(file *os.File, data []byte, offset int64) error {
	for len(data) != 0 {
		n, err := file.ReadAt(data, offset)
		if n > 0 {
			data = data[n:]
			offset += int64(n)
		}
		if err != nil {
			if err == io.EOF && len(data) == 0 {
				return nil
			}
			return err
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

// 持久化目录
func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := handle.Sync()
	closeErr := handle.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// 原子性将切片的数据写入
func atomicWrite(dir, name string, data []byte) error {
	finalPath := filepath.Join(dir, name)
	tempPath := filepath.Join(dir, "."+name+".tmp")

	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		_ = file.Close()
		if !ok {
			_ = os.Remove(tempPath)
		}
	}()

	if err := writeAll(file, data); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, finalPath); err != nil {
		return err
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	ok = true
	return nil
}

// 把文件名里面的数字id提取出来
func parseFileID(name, prefix, suffix string) (uint64, bool) {
	if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
		return 0, false
	}
	raw := strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix)
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

// 输出名字
func formatName(prefix string, id uint64, suffix string) string {
	return fmt.Sprintf("%s%016d%s", prefix, id, suffix)
}
