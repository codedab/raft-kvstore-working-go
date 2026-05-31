// Package kvstore implements a key-value store backed by Raft consensus.
package kvstore

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"raft-kvstore/internal/raft"
)

// Command represents a single KV operation.
type Command struct {
	Op    string // "set" or "delete"
	Key   string
	Value string
}

// Store is a fault-tolerant key-value store backed by a Raft node.
type Store struct {
	mu      sync.RWMutex
	data    map[string]string
	node    *raft.Node
	applyCh chan raft.ApplyMsg

	// pending tracks in-flight Submit calls waiting for commit.
	pendingMu sync.Mutex
	pending   map[int]chan struct{}
}

// NewStore creates a Store backed by the given Raft node.
func NewStore(node *raft.Node, applyCh chan raft.ApplyMsg) *Store {
	s := &Store{
		data:    make(map[string]string),
		node:    node,
		applyCh: applyCh,
		pending: make(map[int]chan struct{}),
	}
	go s.applyLoop()
	return s
}

// applyLoop reads from applyCh and applies committed commands to the store.
func (s *Store) applyLoop() {
	for msg := range s.applyCh {
		if !msg.CommandValid {
			continue
		}
		raw, err := json.Marshal(msg.Command)
		if err != nil {
			continue
		}
		var cmd Command
		if err := json.Unmarshal(raw, &cmd); err != nil {
			continue
		}
		s.mu.Lock()
		switch cmd.Op {
		case "set":
			s.data[cmd.Key] = cmd.Value
		case "delete":
			delete(s.data, cmd.Key)
		}
		s.mu.Unlock()

		// Signal any waiter for this index.
		s.pendingMu.Lock()
		if ch, ok := s.pending[msg.CommandIndex]; ok {
			close(ch)
			delete(s.pending, msg.CommandIndex)
		}
		s.pendingMu.Unlock()
	}
}

// Set writes a key-value pair through Raft and waits for it to commit.
func (s *Store) Set(key, value string) error {
	cmd := Command{Op: "set", Key: key, Value: value}
	return s.submit(cmd)
}

// Delete removes a key through Raft and waits for it to commit.
func (s *Store) Delete(key string) error {
	cmd := Command{Op: "delete", Key: key}
	return s.submit(cmd)
}

// submit sends a command through Raft and waits for it to be applied.
func (s *Store) submit(cmd Command) error {
	idx, _, isLeader := s.node.Submit(cmd)
	if !isLeader {
		return fmt.Errorf("not leader")
	}
	ch := make(chan struct{})
	s.pendingMu.Lock()
	s.pending[idx] = ch
	s.pendingMu.Unlock()

	select {
	case <-ch:
		return nil
	case <-time.After(5 * time.Second):
		return fmt.Errorf("timeout waiting for commit at index %d", idx)
	}
}

// Get reads a key from the local state machine.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// RegisterHandlers registers HTTP handlers for KV operations on the given mux.
func (s *Store) RegisterHandlers(mux *http.ServeMux) {
	mux.HandleFunc("/kv/get", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		val, ok := s.Get(key)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"key":   key,
			"value": val,
			"found": ok,
		})
	})

	mux.HandleFunc("/kv/set", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := s.Set(req.Key, req.Value); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	mux.HandleFunc("/kv/delete", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Key string `json:"key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := s.Delete(req.Key); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})
}
