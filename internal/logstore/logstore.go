// package logstore
package logstore

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Entry 是日志条目
type Entry struct {
	Offset    uint64
	Timestamp int64
	Payload   []byte
}

// LogStore 提供最小的 append-only 日志接口
type LogStore struct {
	baseDir   string
	topics    map[string]*topicLog
	mu        sync.Mutex
	syncEvery int // 每写入 N 条做一次 fsync
	// 背景定时刷盘
	flushInterval time.Duration
	done          chan struct{}
	wg            sync.WaitGroup
	closeOnce     sync.Once
}

type topicLog struct {
	mu         sync.Mutex
	file       *os.File
	writer     *bufio.Writer
	index      map[uint64]int64 // offset -> file pos
	nextOffset uint64
	pending    int // 未 fsync 的条数
}

// New 创建 LogStore，baseDir 用于存放 topic 文件
func New(baseDir string, syncEvery int) (*LogStore, error) {
	if syncEvery <= 0 {
		syncEvery = 100
	}
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return nil, err
	}
	ls := &LogStore{baseDir: baseDir, topics: make(map[string]*topicLog), syncEvery: syncEvery, flushInterval: time.Second, done: make(chan struct{})}
	ls.wg.Add(1)
	go ls.flushLoop()
	return ls, nil
}

func (ls *LogStore) flushLoop() {
	defer ls.wg.Done()
	ticker := time.NewTicker(ls.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			// copy topic list under lock
			ls.mu.Lock()
			topics := make([]*topicLog, 0, len(ls.topics))
			for _, t := range ls.topics {
				topics = append(topics, t)
			}
			ls.mu.Unlock()
			for _, tl := range topics {
				tl.mu.Lock()
				if tl.pending > 0 {
					_ = tl.writer.Flush()
					_ = tl.file.Sync()
					tl.pending = 0
				}
				tl.mu.Unlock()
			}
		case <-ls.done:
			return
		}
	}
}

// OpenTopic 打开或创建 topic 的日志文件并重建索引
func (ls *LogStore) OpenTopic(topic string) (*topicLog, error) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if tl, ok := ls.topics[topic]; ok {
		return tl, nil
	}
	path := filepath.Join(ls.baseDir, topic+".log")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	tl := &topicLog{file: f, writer: bufio.NewWriterSize(f, 64*1024), index: make(map[uint64]int64)}
	if err := tl.rebuildIndex(); err != nil {
		f.Close()
		return nil, err
	}
	ls.topics[topic] = tl
	return tl, nil
}

// Append 将 payload 写入 topic，返回分配的 offset
func (ls *LogStore) Append(topic string, payload []byte) (uint64, error) {
	tl, err := ls.OpenTopic(topic)
	if err != nil {
		return 0, err
	}
	tl.mu.Lock()
	defer tl.mu.Unlock()

	// 获取当前文件末尾位置
	pos, err := tl.file.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, err
	}
	offset := tl.nextOffset
	if offset == 0 {
		offset = 1
	}
	// 记录格式: totalLen(uint32) | offset(uint64) | timestamp(int64) | payload
	timestamp := time.Now().UnixNano()
	totalLen := uint32(8 + 8 + len(payload))
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], totalLen)
	if _, err := tl.writer.Write(hdr[:]); err != nil {
		return 0, err
	}
	var buf8 [8]byte
	binary.LittleEndian.PutUint64(buf8[:], offset)
	if _, err := tl.writer.Write(buf8[:]); err != nil {
		return 0, err
	}
	binary.LittleEndian.PutUint64(buf8[:], uint64(timestamp))
	if _, err := tl.writer.Write(buf8[:]); err != nil {
		return 0, err
	}
	if _, err := tl.writer.Write(payload); err != nil {
		return 0, err
	}

	// 更新索引与 offset
	tl.index[offset] = pos
	tl.nextOffset = offset + 1
	tl.pending++

	if tl.pending >= ls.syncEvery {
		if err := tl.writer.Flush(); err != nil {
			return 0, err
		}
		if err := tl.file.Sync(); err != nil {
			return 0, err
		}
		tl.pending = 0
	}
	return offset, nil
}

// Read 从 offset 开始读取最多 maxBytes 的条目，返回条目和下一个 offset
func (ls *LogStore) Read(topic string, offset uint64, maxBytes int) ([]Entry, uint64, error) {
	tl, err := ls.OpenTopic(topic)
	if err != nil {
		return nil, 0, err
	}
	tl.mu.Lock()
	defer tl.mu.Unlock()
	if offset == 0 {
		offset = 1
	}
	startPos, ok := tl.index[offset]
	if !ok {
		return nil, offset, errors.New("offset not found")
	}
	// flush writer to ensure readers see up-to-date data
	if err := tl.writer.Flush(); err != nil {
		return nil, 0, err
	}
	var out []Entry
	var readBytes int
	f := tl.file
	pos := startPos
	for readBytes < maxBytes {
		var szBuf [4]byte
		if _, err := f.ReadAt(szBuf[:], pos); err != nil {
			if err == io.EOF {
				break
			}
			return out, offset, err
		}
		recLen := binary.LittleEndian.Uint32(szBuf[:])
		// read rest of record
		rec := make([]byte, recLen)
		if _, err := f.ReadAt(rec, pos+4); err != nil {
			return out, offset, err
		}
		off := binary.LittleEndian.Uint64(rec[0:8])
		ts := int64(binary.LittleEndian.Uint64(rec[8:16]))
		payload := make([]byte, int(recLen)-16)
		copy(payload, rec[16:])
		out = append(out, Entry{Offset: off, Timestamp: ts, Payload: payload})
		readBytes += int(4 + recLen)
		pos += int64(4 + recLen)
		offset = off + 1
		// stop if next offset not in index
		if _, ok := tl.index[offset]; !ok {
			break
		}
	}
	return out, offset, nil
}

// Truncate 将 topic 中小于等于 upToOffset 的条目删除（简单实现：重写文件）
func (ls *LogStore) Truncate(topic string, upToOffset uint64) error {
	tl, err := ls.OpenTopic(topic)
	if err != nil {
		return err
	}
	tl.mu.Lock()
	defer tl.mu.Unlock()
	// flush pending
	if err := tl.writer.Flush(); err != nil {
		return err
	}
	// 如果没有条目或 upToOffset < first offset, nothing to do
	if len(tl.index) == 0 {
		return nil
	}
	// 找到第一个保留的 offset
	var keepOffset uint64
	for o := range tl.index {
		if o > upToOffset {
			if keepOffset == 0 || o < keepOffset {
				keepOffset = o
			}
		}
	}
	if keepOffset == 0 {
		// 删除整个文件
		name := tl.file.Name()
		tl.file.Close()
		if err := os.Remove(name); err != nil {
			return err
		}
		// recreate empty file
		f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			return err
		}
		tl.file = f
		tl.writer = bufio.NewWriterSize(f, 64*1024)
		tl.index = make(map[uint64]int64)
		tl.nextOffset = 1
		return nil
	}
	// 重写文件：从 keepOffset 开始拷贝到临时文件
	keepPos := tl.index[keepOffset]
	name := tl.file.Name()
	tmp := name + ".tmp"
	rf, err := os.Open(name)
	if err != nil {
		return err
	}
	defer rf.Close()
	wf, err := os.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer wf.Close()
	if _, err := rf.Seek(keepPos, io.SeekStart); err != nil {
		return err
	}
	if _, err := io.Copy(wf, rf); err != nil {
		return err
	}
	if err := wf.Sync(); err != nil {
		return err
	}
	if err := rf.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, name); err != nil {
		return err
	}
	// reopen file and rebuild index
	f, err := os.OpenFile(name, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	tl.file = f
	tl.writer = bufio.NewWriterSize(f, 64*1024)
	tl.index = make(map[uint64]int64)
	if err := tl.rebuildIndex(); err != nil {
		return err
	}
	return nil
}

// Close flushes并关闭所有 topic 文件
func (ls *LogStore) Close() error {
	fmt.Println("closing logstore...")
	// stop background flush loop first
	ls.closeOnce.Do(func() {
		if ls.done != nil {
			close(ls.done)
		}
		ls.wg.Wait()
	})
	ls.mu.Lock()
	defer ls.mu.Unlock()
	var lastErr error
	for _, tl := range ls.topics {
		tl.mu.Lock()
		if tl.writer != nil {
			_ = tl.writer.Flush()
		}
		if tl.file != nil {
			if err := tl.file.Sync(); err != nil {
				lastErr = err
			}
			if err := tl.file.Close(); err != nil {
				lastErr = err
			}
		}
		tl.mu.Unlock()
	}
	return lastErr
}

// rebuildIndex 从文件头扫描记录，建立 offset->pos 的索引
func (tl *topicLog) rebuildIndex() error {
	if tl.file == nil {
		return errors.New("nil file")
	}
	if _, err := tl.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	pos := int64(0)
	var hdr [4]byte
	for {
		if _, err := tl.file.ReadAt(hdr[:], pos); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return err
		}
		recLen := binary.LittleEndian.Uint32(hdr[:])
		rec := make([]byte, recLen)
		if _, err := tl.file.ReadAt(rec, pos+4); err != nil {
			return err
		}
		off := binary.LittleEndian.Uint64(rec[0:8])
		tl.index[off] = pos
		pos += int64(4 + recLen)
		if off >= tl.nextOffset {
			tl.nextOffset = off + 1
		}
	}
	return nil
}
