package raft

import (
	"os"
	"path/filepath"
	"testing"
)

type offline struct{}

func (offline) Call(string, interface{}, interface{}) bool { return false }

func TestDurableVoteAndConflict(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	open := func() *Raft {
		rf, err := Open([]Endpoint{offline{}, offline{}, offline{}}, 0, make(chan ApplyCommand, 8), path, 64)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(rf.Stop)
		return rf
	}
	rf := open()
	var vote RequestVoteReply
	rf.RequestVote(&RequestVoteArgs{Term: 8, CandidateID: 1}, &vote)
	if !vote.VoteGranted {
		t.Fatal("first vote denied")
	}
	rf.Stop()
	rf = open()
	rf.RequestVote(&RequestVoteArgs{Term: 8, CandidateID: 2}, &vote)
	if vote.VoteGranted || vote.Term != 8 {
		t.Fatal("double vote after restart")
	}
	var reply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{Term: 8, Entries: []LogEntry{{7, "a"}, {8, "b"}, {8, "c"}}, LeaderCommit: 1}, &reply)
	if !reply.Success {
		t.Fatal("initial log rejected")
	}
	rf.AppendEntries(&AppendEntriesArgs{Term: 9, PrevLogIndex: 1, PrevLogTerm: 7, Entries: []LogEntry{{9, "replacement"}}, LeaderCommit: 2}, &reply)
	if !reply.Success {
		t.Fatal("repair rejected")
	}
	rf.Stop()
	rf = open()
	rf.Stop()
	if rf.commitIndex != 2 || len(rf.log) != 3 || rf.log[1].Command != "a" || rf.log[2].Command != "replacement" {
		t.Fatal("incorrect WAL replay")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if bad, err := Open([]Endpoint{offline{}, offline{}, offline{}}, 0, make(chan ApplyCommand, 8), path, 64); err == nil {
		bad.Stop()
		t.Fatal("corrupt frame accepted")
	}
}
