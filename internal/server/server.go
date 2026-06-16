package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/subrosa5/distributed-kv-store/internal/raft"
	"github.com/subrosa5/distributed-kv-store/internal/store"
)

// Server exposes three surfaces on a single HTTP port:
//   - /raft/*         — Raft RPC (internal, node-to-node)
//   - /api/*          — REST API (external, client-facing)
//   - / and /ui/*     — Web dashboard (browser)
type Server struct {
	http   *http.Server
	node   *raft.Node
	store  *store.KVStore
	logger *slog.Logger
}

func New(addr string, node *raft.Node, kv *store.KVStore) *Server {
	s := &Server{
		node:   node,
		store:  kv,
		logger: slog.Default(),
	}

	mux := http.NewServeMux()

	// Raft RPC (POST only, called by peer nodes)
	mux.HandleFunc("POST /raft/vote", s.raftVote)
	mux.HandleFunc("POST /raft/append", s.raftAppend)

	// REST API
	mux.HandleFunc("GET /api/keys", s.listKeys)
	mux.HandleFunc("GET /api/keys/{key}", s.getKey)
	mux.HandleFunc("PUT /api/keys/{key}", s.setKey)
	mux.HandleFunc("DELETE /api/keys/{key}", s.deleteKey)
	mux.HandleFunc("GET /api/status", s.getStatus)
	mux.HandleFunc("GET /api/log", s.getLog)

	// Web UI
	mux.HandleFunc("GET /", s.uiDashboard)
	mux.HandleFunc("GET /ui/status", s.uiStatus)
	mux.HandleFunc("GET /ui/keys", s.uiKeys)
	mux.HandleFunc("GET /ui/log", s.uiLog)
	mux.HandleFunc("PUT /ui/keys/{key}", s.uiSetKey)
	mux.HandleFunc("DELETE /ui/keys/{key}", s.uiDeleteKey)

	s.http = &http.Server{Addr: addr, Handler: mux}
	return s
}

func (s *Server) Start() error {
	s.logger.Info("server listening", "addr", s.http.Addr)
	return s.http.ListenAndServe()
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.http.Shutdown(ctx)
}

// ── Raft RPC handlers ────────────────────────────────────────────────────────

func (s *Server) raftVote(w http.ResponseWriter, r *http.Request) {
	var args raft.RequestVoteArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, s.node.HandleRequestVote(args))
}

func (s *Server) raftAppend(w http.ResponseWriter, r *http.Request) {
	var args raft.AppendEntriesArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, s.node.HandleAppendEntries(args))
}

// ── REST API handlers ────────────────────────────────────────────────────────

func (s *Server) listKeys(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, map[string]any{
		"keys":  s.store.Keys(),
		"count": s.store.Len(),
	})
}

func (s *Server) getKey(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	val, ok := s.store.Get(key)
	if !ok {
		http.Error(w, `{"error":"key not found"}`, http.StatusNotFound)
		return
	}
	writeJSON(w, map[string]string{"key": key, "value": val})
}

func (s *Server) setKey(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	var body struct {
		Value string `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.node.Submit(raft.Command{Op: "set", Key: key, Value: body.Value}); err != nil {
		s.submitError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) deleteKey(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := s.node.Submit(raft.Command{Op: "delete", Key: key}); err != nil {
		s.submitError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) getStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, s.node.Status())
}

func (s *Server) getLog(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, s.node.GetLog())
}

// ── Helpers ──────────────────────────────────────────────────────────────────

func (s *Server) submitError(w http.ResponseWriter, err error) {
	if nle, ok := err.(*raft.NotLeaderError); ok {
		w.Header().Set("X-Raft-Leader", nle.LeaderID)
		http.Error(w, err.Error(), http.StatusMisdirectedRequest)
		return
	}
	http.Error(w, err.Error(), http.StatusInternalServerError)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
