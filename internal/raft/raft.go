// Package raft implements the Raft consensus algorithm.
package raft

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

// NodeState represents the current role of a Raft node.
type NodeState int

const (
	Follower  NodeState = iota
	Candidate NodeState = iota
	Leader    NodeState = iota
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

// LogEntry is a single entry in the Raft log.
type LogEntry struct {
	Term    int
	Command interface{}
}

// ApplyMsg is sent on the apply channel when an entry is committed.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

// RequestVoteArgs holds the arguments for the RequestVote RPC.
type RequestVoteArgs struct {
	Term         int
	CandidateID  string
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply holds the reply for the RequestVote RPC.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs holds the arguments for the AppendEntries RPC.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     string
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply holds the reply for the AppendEntries RPC.
type AppendEntriesReply struct {
	Term    int
	Success bool
}

// Node is a single Raft consensus node.
type Node struct {
	mu sync.Mutex

	id      string
	peers   []string
	state   NodeState
	applyCh chan ApplyMsg

	// Persistent state
	currentTerm int
	votedFor    string
	log         []LogEntry

	// Volatile state
	commitIndex int
	lastApplied int

	// Leader-only volatile state
	nextIndex  map[string]int
	matchIndex map[string]int

	// Election timer management
	electionTimeout  time.Duration
	lastHeartbeat    time.Time
	electionResetCh  chan struct{}

	stopCh chan struct{}
}

// NewNode creates and starts a new Raft node.
func NewNode(id string, peers []string, applyCh chan ApplyMsg) *Node {
	n := &Node{
		id:              id,
		peers:           peers,
		state:           Follower,
		applyCh:         applyCh,
		currentTerm:     0,
		votedFor:        "",
		log:             []LogEntry{},
		commitIndex:     -1,
		lastApplied:     -1,
		nextIndex:       make(map[string]int),
		matchIndex:      make(map[string]int),
		electionResetCh: make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
	}
	n.resetElectionTimeout()
	go n.runElectionTimer()
	return n
}

// resetElectionTimeout sets a new randomised election timeout (150–300ms).
func (n *Node) resetElectionTimeout() {
	n.electionTimeout = time.Duration(150+rand.Intn(150)) * time.Millisecond
	n.lastHeartbeat = time.Now()
}

// runElectionTimer fires an election when the timeout elapses.
func (n *Node) runElectionTimer() {
	for {
		select {
		case <-n.stopCh:
			return
		default:
		}

		n.mu.Lock()
		timeout := n.electionTimeout
		lastHB := n.lastHeartbeat
		state := n.state
		n.mu.Unlock()

		if state == Leader {
			time.Sleep(10 * time.Millisecond)
			continue
		}

		elapsed := time.Since(lastHB)
		if elapsed >= timeout {
			n.startElection()
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// startElection transitions to candidate and requests votes from peers.
func (n *Node) startElection() {
	n.mu.Lock()
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.id
	term := n.currentTerm
	lastLogIndex := len(n.log) - 1
	lastLogTerm := -1
	if lastLogIndex >= 0 {
		lastLogTerm = n.log[lastLogIndex].Term
	}
	n.resetElectionTimeout()
	n.mu.Unlock()

	log.Printf("[%s] starting election for term %d", n.id, term)

	votes := 1
	var voteMu sync.Mutex
	majority := (len(n.peers)+2)/2 // +1 for self, majority of total

	var wg sync.WaitGroup
	for _, peer := range n.peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			args := RequestVoteArgs{
				Term:         term,
				CandidateID:  n.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			reply, err := sendRequestVote(peer, args)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
				return
			}
			if n.state != Candidate || n.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				voteMu.Lock()
				votes++
				v := votes
				voteMu.Unlock()
				if v >= majority {
					n.becomeLeader()
				}
			}
		}(peer)
	}
}

// becomeFollower transitions the node to follower state.
// Must be called with n.mu held.
func (n *Node) becomeFollower(term int) {
	n.state = Follower
	n.currentTerm = term
	n.votedFor = ""
	n.resetElectionTimeout()
}

// becomeLeader transitions the node to leader state and starts heartbeats.
// Must be called with n.mu held.
func (n *Node) becomeLeader() {
	if n.state != Candidate {
		return
	}
	log.Printf("[%s] became leader for term %d", n.id, n.currentTerm)
	n.state = Leader
	for _, peer := range n.peers {
		n.nextIndex[peer] = len(n.log)
		n.matchIndex[peer] = -1
	}
	go n.sendHeartbeats()
}

// sendHeartbeats periodically sends AppendEntries to all peers while leader.
func (n *Node) sendHeartbeats() {
	for {
		n.mu.Lock()
		if n.state != Leader {
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()

		n.replicateEntries()
		time.Sleep(50 * time.Millisecond)
	}
}

// replicateEntries sends AppendEntries RPCs to all peers.
func (n *Node) replicateEntries() {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	leaderID := n.id
	commitIndex := n.commitIndex
	peers := append([]string{}, n.peers...)
	n.mu.Unlock()

	for _, peer := range peers {
		go func(peer string) {
			n.mu.Lock()
			nextIdx := n.nextIndex[peer]
			prevLogIndex := nextIdx - 1
			prevLogTerm := -1
			if prevLogIndex >= 0 && prevLogIndex < len(n.log) {
				prevLogTerm = n.log[prevLogIndex].Term
			}
			entries := []LogEntry{}
			if nextIdx < len(n.log) {
				entries = append(entries, n.log[nextIdx:]...)
			}
			n.mu.Unlock()

			args := AppendEntriesArgs{
				Term:         term,
				LeaderID:     leaderID,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: commitIndex,
			}

			reply, err := sendAppendEntries(peer, args)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
				return
			}
			if n.state != Leader || n.currentTerm != term {
				return
			}
			if reply.Success {
				newMatch := prevLogIndex + len(entries)
				if newMatch > n.matchIndex[peer] {
					n.matchIndex[peer] = newMatch
				}
				n.nextIndex[peer] = n.matchIndex[peer] + 1
				n.advanceCommitIndex()
			} else {
				if n.nextIndex[peer] > 0 {
					n.nextIndex[peer]--
				}
			}
		}(peer)
	}
}

// advanceCommitIndex updates commitIndex if a majority have replicated an entry.
// Must be called with n.mu held.
func (n *Node) advanceCommitIndex() {
	for idx := len(n.log) - 1; idx > n.commitIndex; idx-- {
		if n.log[idx].Term != n.currentTerm {
			continue
		}
		count := 1 // self
		for _, peer := range n.peers {
			if n.matchIndex[peer] >= idx {
				count++
			}
		}
		majority := (len(n.peers) + 2) / 2
		if count >= majority {
			n.commitIndex = idx
			// Release mutex before sending to applyCh to avoid deadlock.
			go n.applyCommitted()
			break
		}
	}
}

// applyCommitted sends newly committed entries to the apply channel.
func (n *Node) applyCommitted() {
	n.mu.Lock()
	var toApply []ApplyMsg
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		toApply = append(toApply, ApplyMsg{
			CommandValid: true,
			Command:      n.log[n.lastApplied].Command,
			CommandIndex: n.lastApplied,
		})
	}
	n.mu.Unlock()

	for _, msg := range toApply {
		n.applyCh <- msg
	}
}

// Submit appends a new command to the log if this node is leader.
// Returns (index, term, isLeader).
func (n *Node) Submit(command interface{}) (int, int, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Leader {
		return -1, -1, false
	}
	entry := LogEntry{Term: n.currentTerm, Command: command}
	n.log = append(n.log, entry)
	index := len(n.log) - 1
	n.matchIndex[n.id] = index
	return index, n.currentTerm, true
}

// State returns the current state and term of the node.
func (n *Node) State() (NodeState, int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state, n.currentTerm
}

// HandleRequestVote processes an incoming RequestVote RPC.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := RequestVoteReply{Term: n.currentTerm}

	if args.Term < n.currentTerm {
		return reply
	}
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}

	lastLogIndex := len(n.log) - 1
	lastLogTerm := -1
	if lastLogIndex >= 0 {
		lastLogTerm = n.log[lastLogIndex].Term
	}

	upToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	if (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		n.resetElectionTimeout()
		reply.VoteGranted = true
	}
	reply.Term = n.currentTerm
	return reply
}

// HandleAppendEntries processes an incoming AppendEntries RPC.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := AppendEntriesReply{Term: n.currentTerm}

	if args.Term < n.currentTerm {
		return reply
	}
	if args.Term > n.currentTerm || n.state != Follower {
		n.becomeFollower(args.Term)
	}
	n.resetElectionTimeout()

	// Check prevLogIndex consistency.
	if args.PrevLogIndex >= 0 {
		if args.PrevLogIndex >= len(n.log) {
			return reply
		}
		if n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
			n.log = n.log[:args.PrevLogIndex]
			return reply
		}
	}

	// Append new entries.
	insertIdx := args.PrevLogIndex + 1
	for i, entry := range args.Entries {
		logIdx := insertIdx + i
		if logIdx < len(n.log) {
			if n.log[logIdx].Term != entry.Term {
				n.log = n.log[:logIdx]
				n.log = append(n.log, args.Entries[i:]...)
				break
			}
		} else {
			n.log = append(n.log, args.Entries[i:]...)
			break
		}
	}

	if args.LeaderCommit > n.commitIndex {
		lastNew := args.PrevLogIndex + len(args.Entries)
		if args.LeaderCommit < lastNew {
			n.commitIndex = args.LeaderCommit
		} else {
			n.commitIndex = lastNew
		}
		go n.applyCommitted()
	}

	reply.Success = true
	reply.Term = n.currentTerm
	return reply
}

// Stop shuts down the node's background goroutines.
func (n *Node) Stop() {
	close(n.stopCh)
}

// RegisterHandlers registers HTTP handlers for Raft RPCs on the given mux.
func (n *Node) RegisterHandlers(mux *http.ServeMux) {
	mux.HandleFunc("/raft/request-vote", func(w http.ResponseWriter, r *http.Request) {
		var args RequestVoteArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		reply := n.HandleRequestVote(args)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(reply)
	})

	mux.HandleFunc("/raft/append-entries", func(w http.ResponseWriter, r *http.Request) {
		var args AppendEntriesArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		reply := n.HandleAppendEntries(args)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(reply)
	})
}

// sendRequestVote sends a RequestVote RPC to a peer via HTTP.
func sendRequestVote(peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	var reply RequestVoteReply
	err := httpPost(fmt.Sprintf("http://%s/raft/request-vote", peer), args, &reply)
	return reply, err
}

// sendAppendEntries sends an AppendEntries RPC to a peer via HTTP.
func sendAppendEntries(peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	var reply AppendEntriesReply
	err := httpPost(fmt.Sprintf("http://%s/raft/append-entries", peer), args, &reply)
	return reply, err
}
