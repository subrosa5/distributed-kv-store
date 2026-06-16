package raft

import (
	"errors"
	"log/slog"
	"math/rand"
	"sync"
	"time"

	"github.com/subrosa5/distributed-kv-store/internal/store"
)

const (
	electionMin   = 150 * time.Millisecond
	electionMax   = 300 * time.Millisecond
	heartbeatTick = 50 * time.Millisecond
)

type nodeState int

const (
	follower nodeState = iota
	candidate
	leader
)

func (s nodeState) String() string {
	return [...]string{"follower", "candidate", "leader"}[s]
}

// pendingWrite is a client write waiting for its log entry to be committed.
type pendingWrite struct {
	index int
	ch    chan error
}

// Node is a single participant in a Raft cluster.
type Node struct {
	mu sync.Mutex

	id    string
	peers map[string]string // peerID → HTTP address

	state       nodeState
	currentTerm int
	votedFor    string
	plog        *persistentLog

	commitIndex int
	lastApplied int

	// Leader volatile state (reset on every election win)
	nextIndex  map[string]int
	matchIndex map[string]int

	leaderID string
	pending  []pendingWrite

	lastHeard time.Time

	kv     *store.KVStore
	applyCh chan struct{}
	stopCh  chan struct{}
	logger  *slog.Logger
}

// NewNode creates a Node, replays the persistent log into kv, and returns.
// Call Start() to begin Raft processing.
func NewNode(id string, peers map[string]string, kv *store.KVStore, dataDir string) (*Node, error) {
	pl, err := openLog(dataDir + "/raft.log")
	if err != nil {
		return nil, err
	}

	n := &Node{
		id:        id,
		peers:     peers,
		kv:        kv,
		plog:      pl,
		state:     follower,
		lastHeard: time.Now(),
		applyCh:   make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
		logger:    slog.Default().With("node", id),
	}

	// Replay persisted log to rebuild in-memory KV state.
	for _, e := range pl.all() {
		kv.Apply(e.Command.Op, e.Command.Key, e.Command.Value)
		n.commitIndex = e.Index
		n.lastApplied = e.Index
	}

	return n, nil
}

func (n *Node) Start() {
	go n.electionLoop()
	go n.applyLoop()
}

func (n *Node) Stop() {
	close(n.stopCh)
	n.plog.close()
}

// electionLoop fires when the election timeout expires and this node has not
// heard from a leader.
func (n *Node) electionLoop() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.mu.Lock()
			timeout := electionMin + time.Duration(rand.Int63n(int64(electionMax-electionMin)))
			if n.state != leader && time.Since(n.lastHeard) > timeout {
				n.startElection()
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) startElection() {
	n.state = candidate
	n.currentTerm++
	n.votedFor = n.id
	n.lastHeard = time.Now()

	term := n.currentTerm
	lastIdx, lastTerm := n.lastLogInfo()
	n.logger.Info("election started", "term", term)

	votes := 1
	majority := (len(n.peers)+1)/2 + 1
	var once sync.Once
	var vmu sync.Mutex

	for peerID, addr := range n.peers {
		go func(id, addr string) {
			reply, err := callRequestVote(addr, RequestVoteArgs{
				Term:         term,
				CandidateID:  n.id,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			})
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if reply.Term > n.currentTerm {
				n.stepDown(reply.Term)
				return
			}
			if !reply.VoteGranted || n.state != candidate || n.currentTerm != term {
				return
			}
			vmu.Lock()
			votes++
			won := votes >= majority
			vmu.Unlock()
			if won {
				once.Do(n.becomeLeader)
			}
		}(peerID, addr)
	}
}

func (n *Node) becomeLeader() {
	n.state = leader
	n.leaderID = n.id
	n.logger.Info("became leader", "term", n.currentTerm)

	nextIdx := n.plog.len() + 1
	n.nextIndex = make(map[string]int, len(n.peers))
	n.matchIndex = make(map[string]int, len(n.peers))
	for id := range n.peers {
		n.nextIndex[id] = nextIdx
		n.matchIndex[id] = 0
	}
	go n.heartbeatLoop()
}

func (n *Node) stepDown(term int) {
	n.state = follower
	n.currentTerm = term
	n.votedFor = ""
	n.lastHeard = time.Now()
}

func (n *Node) heartbeatLoop() {
	ticker := time.NewTicker(heartbeatTick)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.mu.Lock()
			if n.state != leader {
				n.mu.Unlock()
				return
			}
			for id, addr := range n.peers {
				go n.replicateTo(id, addr)
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) replicateTo(peerID, addr string) {
	n.mu.Lock()
	if n.state != leader {
		n.mu.Unlock()
		return
	}
	ni := n.nextIndex[peerID]
	prevIdx := ni - 1
	prevTerm := 0
	if prevIdx > 0 {
		prevTerm = n.plog.at(prevIdx).Term
	}
	entries := n.plog.slice(ni)
	args := AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	reply, err := callAppendEntries(addr, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.currentTerm {
		n.stepDown(reply.Term)
		return
	}
	if n.state != leader {
		return
	}
	if reply.Success {
		match := prevIdx + len(entries)
		if match > n.matchIndex[peerID] {
			n.matchIndex[peerID] = match
			n.nextIndex[peerID] = match + 1
		}
		n.maybeAdvanceCommit()
	} else {
		if reply.ConflictIndex > 0 {
			n.nextIndex[peerID] = reply.ConflictIndex
		} else if n.nextIndex[peerID] > 1 {
			n.nextIndex[peerID]--
		}
	}
}

func (n *Node) maybeAdvanceCommit() {
	logLen := n.plog.len()
	for idx := logLen; idx > n.commitIndex; idx-- {
		if n.plog.at(idx).Term != n.currentTerm {
			continue
		}
		replicated := 1
		for _, mi := range n.matchIndex {
			if mi >= idx {
				replicated++
			}
		}
		if replicated > (len(n.peers)+1)/2 {
			n.commitIndex = idx
			n.notifyApply()
			break
		}
	}
}

func (n *Node) notifyApply() {
	select {
	case n.applyCh <- struct{}{}:
	default:
	}
}

// applyLoop is the single goroutine that advances lastApplied.
// Keeping applies sequential guarantees state machine ordering.
func (n *Node) applyLoop() {
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.applyCh:
			n.drainApply()
		}
	}
}

func (n *Node) drainApply() {
	for {
		n.mu.Lock()
		if n.lastApplied >= n.commitIndex {
			n.mu.Unlock()
			return
		}
		n.lastApplied++
		entry := n.plog.at(n.lastApplied)
		idx := n.lastApplied
		n.mu.Unlock()

		n.kv.Apply(entry.Command.Op, entry.Command.Key, entry.Command.Value)

		n.mu.Lock()
		var remaining []pendingWrite
		for _, pw := range n.pending {
			if pw.index == idx {
				pw.ch <- nil
			} else {
				remaining = append(remaining, pw)
			}
		}
		n.pending = remaining
		n.mu.Unlock()
	}
}

// HandleRequestVote handles an incoming RequestVote RPC from a candidate.
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := RequestVoteReply{Term: n.currentTerm}
	if args.Term < n.currentTerm {
		return reply
	}
	if args.Term > n.currentTerm {
		n.stepDown(args.Term)
	}

	lastIdx, lastTerm := n.lastLogInfo()
	logOK := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)

	if (n.votedFor == "" || n.votedFor == args.CandidateID) && logOK {
		n.votedFor = args.CandidateID
		n.lastHeard = time.Now()
		reply.VoteGranted = true
	}
	reply.Term = n.currentTerm
	return reply
}

// HandleAppendEntries handles an incoming AppendEntries RPC from the leader.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := AppendEntriesReply{Term: n.currentTerm}
	if args.Term < n.currentTerm {
		return reply
	}
	if args.Term >= n.currentTerm {
		n.stepDown(args.Term)
	}
	n.leaderID = args.LeaderID
	n.lastHeard = time.Now()

	logLen := n.plog.len()

	// Consistency check on prev entry.
	if args.PrevLogIndex > 0 {
		if args.PrevLogIndex > logLen {
			reply.ConflictIndex = logLen + 1
			reply.ConflictTerm = -1
			return reply
		}
		if n.plog.at(args.PrevLogIndex).Term != args.PrevLogTerm {
			ct := n.plog.at(args.PrevLogIndex).Term
			reply.ConflictTerm = ct
			reply.ConflictIndex = args.PrevLogIndex
			for i := 1; i <= args.PrevLogIndex; i++ {
				if n.plog.at(i).Term == ct {
					reply.ConflictIndex = i
					break
				}
			}
			n.plog.truncateFrom(args.PrevLogIndex)
			return reply
		}
	}

	// Merge incoming entries.
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + i + 1
		if idx <= n.plog.len() {
			if n.plog.at(idx).Term != entry.Term {
				n.plog.truncateFrom(idx)
				n.plog.append(args.Entries[i:]...)
				break
			}
		} else {
			n.plog.append(args.Entries[i:]...)
			break
		}
	}

	if args.LeaderCommit > n.commitIndex {
		logLen = n.plog.len()
		if args.LeaderCommit < logLen {
			n.commitIndex = args.LeaderCommit
		} else {
			n.commitIndex = logLen
		}
		n.notifyApply()
	}

	reply.Success = true
	return reply
}

// Submit proposes a command. Blocks until committed on a majority or timeout.
// Returns NotLeaderError if this node is not the current leader.
func (n *Node) Submit(cmd Command) error {
	n.mu.Lock()
	if n.state != leader {
		leaderID := n.leaderID
		n.mu.Unlock()
		return &NotLeaderError{LeaderID: leaderID}
	}

	entry := LogEntry{
		Term:  n.currentTerm,
		Index: n.plog.len() + 1,
		Command: cmd,
	}
	if err := n.plog.append(entry); err != nil {
		n.mu.Unlock()
		return err
	}

	// Single-node fast path: commit immediately.
	if len(n.peers) == 0 {
		n.commitIndex = entry.Index
		n.mu.Unlock()
		n.notifyApply()
		// Wait for apply.
		for i := 0; i < 200; i++ {
			time.Sleep(5 * time.Millisecond)
			n.mu.Lock()
			applied := n.lastApplied >= entry.Index
			n.mu.Unlock()
			if applied {
				return nil
			}
		}
		return errors.New("apply timeout")
	}

	ch := make(chan error, 1)
	n.pending = append(n.pending, pendingWrite{index: entry.Index, ch: ch})
	peers := make(map[string]string, len(n.peers))
	for id, addr := range n.peers {
		peers[id] = addr
	}
	n.mu.Unlock()

	for id, addr := range peers {
		go n.replicateTo(id, addr)
	}

	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		return errors.New("consensus timeout: could not replicate to a majority")
	case <-n.stopCh:
		return errors.New("node stopped")
	}
}

func (n *Node) lastLogInfo() (int, int) {
	l := n.plog.len()
	if l == 0 {
		return 0, 0
	}
	e := n.plog.at(l)
	return e.Index, e.Term
}

// Status returns a consistent snapshot for monitoring and the web UI.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	peers := make([]string, 0, len(n.peers))
	for id := range n.peers {
		peers = append(peers, id)
	}
	return Status{
		ID:          n.id,
		State:       n.state.String(),
		Term:        n.currentTerm,
		LeaderID:    n.leaderID,
		LogLength:   n.plog.len(),
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		Peers:       peers,
	}
}

func (n *Node) GetLog() []LogEntry {
	return n.plog.all()
}
