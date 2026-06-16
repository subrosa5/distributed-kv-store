package store

import (
	"sort"
	"sync"
)

// KVStore is a pure in-memory key-value state machine.
// It is rebuilt on startup by replaying the Raft persistent log.
type KVStore struct {
	mu   sync.RWMutex
	data map[string]string
}

func New() *KVStore {
	return &KVStore{data: make(map[string]string)}
}

func (kv *KVStore) Get(key string) (string, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	v, ok := kv.data[key]
	return v, ok
}

func (kv *KVStore) Keys() []string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	keys := make([]string, 0, len(kv.data))
	for k := range kv.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (kv *KVStore) Len() int {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	return len(kv.data)
}

func (kv *KVStore) Snapshot() map[string]string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	snap := make(map[string]string, len(kv.data))
	for k, v := range kv.data {
		snap[k] = v
	}
	return snap
}

// Apply is called by the Raft apply loop for every committed command.
func (kv *KVStore) Apply(op, key, value string) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	switch op {
	case "set":
		kv.data[key] = value
	case "delete":
		delete(kv.data, key)
	}
}
