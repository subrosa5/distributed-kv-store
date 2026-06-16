package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/subrosa5/distributed-kv-store/internal/raft"
	"github.com/subrosa5/distributed-kv-store/internal/server"
	"github.com/subrosa5/distributed-kv-store/internal/store"
)

func main() {
	id := flag.String("id", "", "unique node ID (required)")
	addr := flag.String("addr", ":8001", "HTTP listen address (Raft RPC + API + UI share one port)")
	peers := flag.String("peers", "", "comma-separated list of id=http://addr pairs, e.g. node2=http://localhost:8002,node3=http://localhost:8003")
	dataDir := flag.String("data", "./data", "directory for persistent Raft log")
	flag.Parse()

	if *id == "" {
		fmt.Fprintln(os.Stderr, "error: --id is required")
		flag.Usage()
		os.Exit(1)
	}

	dir := *dataDir + "/" + *id
	if err := os.MkdirAll(dir, 0755); err != nil {
		slog.Error("mkdir", "err", err)
		os.Exit(1)
	}

	peerMap := parsePeers(*peers)

	kv := store.New()
	node, err := raft.NewNode(*id, peerMap, kv, dir)
	if err != nil {
		slog.Error("init node", "err", err)
		os.Exit(1)
	}

	srv := server.New(*addr, node, kv)

	node.Start()

	go func() {
		if err := srv.Start(); err != nil {
			slog.Info("server stopped", "err", err)
		}
	}()

	slog.Info("node started",
		"id", *id,
		"addr", *addr,
		"peers", len(peerMap),
		"data", dir,
	)

	// Wait for SIGINT / SIGTERM.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	slog.Info("shutting down…")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
	node.Stop()
}

// parsePeers converts "node2=http://localhost:8002,node3=http://localhost:8003"
// into a map[id]addr.
func parsePeers(s string) map[string]string {
	m := make(map[string]string)
	if s == "" {
		return m
	}
	for _, pair := range strings.Split(s, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) != 2 {
			slog.Warn("ignoring malformed peer entry", "entry", pair)
			continue
		}
		m[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
	}
	return m
}
