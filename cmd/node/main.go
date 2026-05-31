// Command node starts a single Raft KV-store node.
//
// Usage:
//
//	./raft-kv -id <node-id> -addr <host:port> -peers <peer1,peer2,...>
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"raft-kvstore/internal/kvstore"
	"raft-kvstore/internal/raft"
)

func main() {
	id := flag.String("id", "", "unique node ID (required)")
	addr := flag.String("addr", "", "listen address, e.g. localhost:8001 (required)")
	peersFlag := flag.String("peers", "", "comma-separated list of peer addresses")
	flag.Parse()

	if *id == "" || *addr == "" {
		fmt.Fprintln(os.Stderr, "usage: raft-kv -id <id> -addr <addr> [-peers <peer1,peer2>]")
		os.Exit(1)
	}

	var peers []string
	if *peersFlag != "" {
		for _, p := range strings.Split(*peersFlag, ",") {
			p = strings.TrimSpace(p)
			if p != "" {
				peers = append(peers, p)
			}
		}
	}

	applyCh := make(chan raft.ApplyMsg, 1024)
	node := raft.NewNode(*id, peers, applyCh)
	store := kvstore.NewStore(node, applyCh)

	mux := http.NewServeMux()
	node.RegisterHandlers(mux)
	store.RegisterHandlers(mux)

	// /state endpoint — used by the harness to detect leader election.
	mux.HandleFunc("/state", func(w http.ResponseWriter, r *http.Request) {
		state, term := node.State()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"id":    *id,
			"state": state.String(),
			"term":  term,
		})
	})

	srv := &http.Server{
		Addr:    *addr,
		Handler: mux,
	}

	go func() {
		log.Printf("node %s listening on %s (peers: %v)", *id, *addr, peers)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	// Wait for termination signal.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Printf("node %s shutting down", *id)
	node.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(ctx)
}
