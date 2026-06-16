package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// LogEntry is a single record in the replicated log.
type LogEntry struct {
	Term    int     `json:"term"`
	Index   int     `json:"index"`
	Command Command `json:"command"`
}

// Command is the operation forwarded to the KV state machine on commit.
type Command struct {
	Op    string `json:"op"`             // "set" | "delete"
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

type RequestVoteArgs struct {
	Term         int    `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex int    `json:"last_log_index"`
	LastLogTerm  int    `json:"last_log_term"`
}

type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"vote_granted"`
}

type AppendEntriesArgs struct {
	Term         int        `json:"term"`
	LeaderID     string     `json:"leader_id"`
	PrevLogIndex int        `json:"prev_log_index"`
	PrevLogTerm  int        `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leader_commit"`
}

type AppendEntriesReply struct {
	Term          int  `json:"term"`
	Success       bool `json:"success"`
	ConflictIndex int  `json:"conflict_index"`
	ConflictTerm  int  `json:"conflict_term"`
}

// NotLeaderError is returned by Submit when this node is not the leader.
type NotLeaderError struct {
	LeaderID string
}

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("not leader (current leader: %q)", e.LeaderID)
}

// Status is a snapshot of the node's observable state.
type Status struct {
	ID          string   `json:"id"`
	State       string   `json:"state"`
	Term        int      `json:"term"`
	LeaderID    string   `json:"leader_id"`
	LogLength   int      `json:"log_length"`
	CommitIndex int      `json:"commit_index"`
	LastApplied int      `json:"last_applied"`
	Peers       []string `json:"peers"`
}

// HTTP transport — thin wrappers around http.Client.
var raftClient = &http.Client{Timeout: 200 * time.Millisecond}

func callRequestVote(addr string, args RequestVoteArgs) (RequestVoteReply, error) {
	var reply RequestVoteReply
	return reply, rpcPost(addr+"/raft/vote", args, &reply)
}

func callAppendEntries(addr string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	var reply AppendEntriesReply
	return reply, rpcPost(addr+"/raft/append", args, &reply)
}

func rpcPost(url string, body, reply any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	resp, err := raftClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("rpc %s: status %d", url, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(reply)
}
