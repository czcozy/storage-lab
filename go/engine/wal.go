// Storage Lab / FOLLOW-ALONG
// Stage: 01-wal
// Task: 实现 WAL 帧编码、批次追加、恢复扫描和损坏尾记录截断。
// Spec: docs/ROADMAP.md（第 1 关：WAL）
// Reference: reference/go/engine/wal.go
// Check: go test -run 'Basic|Batch|Recovery' ./...
package storage

import (
	"errors"
	"os"
)

const (
	walMagic        = uint32(0x57414c31) // WAL的魔数
	walRecordBatch  = uint8(1)           //版本号
	walHeaderSize   = 13
	maxWALFrameSize = 64 << 20 //wal的最大字节数
)

// 把record编码为WAL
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
		payload = append(payload, record.key...) //省略号是展开的意思
		payload = append(payload, record.value...)
	}
	if len(payload) > maxWALFrameSize {
		return nil, errors.New("storage:WAL batch exceeds the maximum frame size")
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

func decodeWALPayload(payload []byte)([]versionedRecord,error){
	d:=decoder{data:payload}
	count,err:=d.u32()
	if err
}

//把编码好的WAL写入指定文件
func appendWAL(file *os.File,frame []byte,syncWrite bool)error{
	if err:=writeAll(file,frame);err!=nil{
		return err
	}
	if syncWrite{
		return file.Sync()
	}
	return nil
}


