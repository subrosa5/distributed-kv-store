package raft

import (
	"bufio"
	"encoding/json"
	"io"
	"os"
	"sync"
)

// persistentLog stores Raft log entries as newline-delimited JSON.
// It is the source of truth for crash recovery: replaying the log
// rebuilds the KV state machine without a separate WAL.
type persistentLog struct {
	mu      sync.Mutex
	entries []LogEntry
	file    *os.File
}

func openLog(path string) (*persistentLog, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}

	pl := &persistentLog{file: file}
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var e LogEntry
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil {
			break // truncated or corrupt tail — stop here
		}
		pl.entries = append(pl.entries, e)
	}

	if _, err := file.Seek(0, io.SeekEnd); err != nil {
		file.Close()
		return nil, err
	}
	return pl, nil
}

func (pl *persistentLog) append(entries ...LogEntry) error {
	pl.mu.Lock()
	defer pl.mu.Unlock()

	bw := bufio.NewWriter(pl.file)
	for _, e := range entries {
		data, err := json.Marshal(e)
		if err != nil {
			return err
		}
		data = append(data, '\n')
		if _, err := bw.Write(data); err != nil {
			return err
		}
		pl.entries = append(pl.entries, e)
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	return pl.file.Sync()
}

// truncateFrom removes all entries at index i and beyond (1-based).
func (pl *persistentLog) truncateFrom(idx int) error {
	pl.mu.Lock()
	defer pl.mu.Unlock()

	if idx < 1 || idx > len(pl.entries)+1 {
		return nil
	}
	pl.entries = pl.entries[:idx-1]

	// Rewrite the entire file — truncation is infrequent in Raft.
	if err := pl.file.Truncate(0); err != nil {
		return err
	}
	if _, err := pl.file.Seek(0, 0); err != nil {
		return err
	}
	bw := bufio.NewWriter(pl.file)
	for _, e := range pl.entries {
		data, _ := json.Marshal(e)
		data = append(data, '\n')
		bw.Write(data)
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	return pl.file.Sync()
}

func (pl *persistentLog) len() int {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	return len(pl.entries)
}

func (pl *persistentLog) at(index int) LogEntry { // 1-based
	pl.mu.Lock()
	defer pl.mu.Unlock()
	return pl.entries[index-1]
}

func (pl *persistentLog) slice(from int) []LogEntry { // 1-based, inclusive
	pl.mu.Lock()
	defer pl.mu.Unlock()
	if from > len(pl.entries) {
		return nil
	}
	cp := make([]LogEntry, len(pl.entries)-from+1)
	copy(cp, pl.entries[from-1:])
	return cp
}

func (pl *persistentLog) all() []LogEntry {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	cp := make([]LogEntry, len(pl.entries))
	copy(cp, pl.entries)
	return cp
}

func (pl *persistentLog) close() error {
	return pl.file.Close()
}
