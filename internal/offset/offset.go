package offset

// package offset

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// OffsetStore 用于持久化 topic+subscription 的已提交 offset
type OffsetStore struct {
	dir string
	mu  sync.Mutex
}

// New 创建 OffsetStore
func New(dir string) (*OffsetStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &OffsetStore{dir: dir}, nil
}

func fname(dir, topic, subscription string) string {
	safe := fmt.Sprintf("%s_%s.offset", topic, subscription)
	return filepath.Join(dir, safe)
}

// Get 返回当前 committed offset（如果不存在返回 1）
func (s *OffsetStore) Get(topic, subscription string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := fname(s.dir, topic, subscription)
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 1, nil
		}
		return 0, err
	}
	if len(b) < 8 {
		return 1, nil
	}
	off := binary.LittleEndian.Uint64(b[:8])
	if off == 0 {
		off = 1
	}
	return off, nil
}

// Commit 持久化 offset（原子替换文件）
func (s *OffsetStore) Commit(topic, subscription string, offset uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := fname(s.dir, topic, subscription)
	tmp := path + ".tmp"
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], offset)
	if err := os.WriteFile(tmp, b[:], 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
