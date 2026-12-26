// Package raft implements fixed-membership Raft consensus.
package raft

import (
	"github.com/cmu440/rpc"
	"math/rand"
	"sync"
	"time"
)

type ApplyCommand struct {
	Index   int
	Command interface{}
}

// Raft struct
// ===========
//
// A Go object implementing a single Raft peer
const (
	follower  = 0
	candidate = 1
	leader    = 2
)

const heartbeatInterval = 120 * time.Millisecond

type LogEntry struct {
	Term    int
	Command interface{}
}

type Raft struct {
	mux         sync.Mutex // Lock to protect shared access to this peer's state
	peers       []Endpoint
	me          int
	store       *journal
	commitIndex int
	applyCh     chan ApplyCommand
	applyWake   chan struct{}
	done        chan struct{}
	wake        []chan struct{}
	batch       int
	storageErr  error
	currentTerm int // Current election term.
	votedFor    int // Peer voted for in this term; -1 means nobody.
	state       int // follower, candidate, or leader.

	electionDeadline time.Time

	stopped bool
	log     []LogEntry

	heartbeatDeadline time.Time
	nextIndex         []int // Next log position to send per peer.
	matchIndex        []int // Highest confirmed matching position per peer.
}

func (rf *Raft) resetElectionDeadlineLocked() {
	// Choose a fresh random delay.
	// Set electionDeadline to now plus that delay.

	timeout := time.Duration(450+rand.Intn(301)) * time.Millisecond

	rf.electionDeadline = time.Now().Add(timeout)
}

// Caller must hold rf.mux.
func (rf *Raft) startElectionLocked() {
	// 1. Become a candidate.
	rf.state = candidate
	// 2. Increase the current term by one.
	rf.currentTerm += 1
	// 3. Vote for this peer itself.
	rf.votedFor = rf.me
	// 4. Reset the election deadline.
	rf.resetElectionDeadlineLocked()

	if !rf.saveLocked(len(rf.log)) {
		return
	}
	term := rf.currentTerm
	votes := 1
	majority := len(rf.peers)/2 + 1

	lastIndex := len(rf.log) - 1

	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  rf.me,
		LastLogIndex: lastIndex,
		LastLogTerm:  rf.log[lastIndex].Term,
	}

	if votes >= majority {
		rf.becomeLeaderLocked()
		return
	}

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}

		go func(server int) {
			var reply RequestVoteReply
			ok := rf.sendRequestVote(server, &args, &reply)
			if !ok {
				return
			}

			rf.mux.Lock()
			defer rf.mux.Unlock()
			if rf.stopped {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.state = follower
				rf.currentTerm = reply.Term
				rf.votedFor = -1
				rf.saveLocked(len(rf.log))
				return
			}

			if rf.state != candidate || rf.currentTerm != term {
				return
			}

			if reply.Term == term && reply.VoteGranted {
				votes += 1
			}
			if majority <= votes {
				rf.becomeLeaderLocked()
			}
		}(peer)
	}
}

// Caller must hold rf.mux.
func (rf *Raft) becomeLeaderLocked() {
	rf.state = leader
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	for peer := range rf.peers {
		rf.nextIndex[peer] = len(rf.log)
	}
	// A current-term barrier commits inherited entries after a restart.
	if rf.store != nil {
		if _, ok := rf.appendLocked(nil); !ok {
			return
		}
	} else {
		rf.matchIndex[rf.me] = len(rf.log) - 1
	}
	rf.broadcastHeartbeatLocked()
}

// Each worker owns one outstanding RPC. Coalesce additional wakeups.
func (rf *Raft) broadcastHeartbeatLocked() {
	rf.heartbeatDeadline = time.Now().Add(heartbeatInterval)
	for _, ch := range rf.wake {
		signal(ch)
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (rf *Raft) replicate(server int) {
	for {
		select {
		case <-rf.done:
			return
		case <-rf.wake[server]:
		}
		rf.mux.Lock()
		if rf.stopped || rf.state != leader {
			rf.mux.Unlock()
			continue
		}
		next := rf.nextIndex[server]
		end := len(rf.log)
		if end-next > rf.batch {
			end = next + rf.batch
		}
		args := AppendEntriesArgs{
			Term: rf.currentTerm, LeaderID: rf.me, PrevLogIndex: next - 1,
			PrevLogTerm: rf.log[next-1].Term, LeaderCommit: rf.commitIndex,
			Entries: append([]LogEntry(nil), rf.log[next:end]...),
		}
		rf.mux.Unlock()
		var reply AppendEntriesReply
		if !rf.sendAppendEntries(server, &args, &reply) {
			continue
		}
		rf.mux.Lock()
		rf.handleReplyLocked(server, args, reply)
		rf.mux.Unlock()
	}
}

func (rf *Raft) handleReplyLocked(server int, args AppendEntriesArgs, reply AppendEntriesReply) {
	if rf.stopped {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.state = follower
		rf.votedFor = -1
		rf.saveLocked(len(rf.log))
		return
	}
	if rf.state != leader || rf.currentTerm != args.Term || reply.Term != args.Term {
		return
	}
	if reply.Success {
		matched := args.PrevLogIndex + len(args.Entries)
		if matched > rf.matchIndex[server] {
			rf.matchIndex[server] = matched
			rf.nextIndex[server] = matched + 1
			rf.advanceLocked()
		}
	} else if args.PrevLogIndex > rf.matchIndex[server] {
		rf.nextIndex[server] = args.PrevLogIndex
	}
	if rf.nextIndex[server] < len(rf.log) {
		signal(rf.wake[server])
	}
}

func (rf *Raft) electionLoop() {
	for {
		time.Sleep(10 * time.Millisecond)

		rf.mux.Lock()
		if rf.stopped {
			rf.mux.Unlock()
			return
		}

		if rf.state == leader {
			if time.Now().After(rf.heartbeatDeadline) {
				rf.broadcastHeartbeatLocked()
			}
		} else if time.Now().After(rf.electionDeadline) {
			rf.startElectionLocked()
		}

		rf.mux.Unlock()
	}
}

// GetState()
// ==========
//
// Return "me", current term and whether this peer
// believes it is the leader
func (rf *Raft) GetState() (int, int, bool) {
	rf.mux.Lock()
	defer rf.mux.Unlock()
	return rf.me, rf.currentTerm, rf.state == leader && !rf.stopped
}

type RequestVoteArgs struct {
	// Your data here (3A, 3B)
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply
// ================
//
// Example RequestVote RPC reply structure.
//
// Please note
// ===========
// Field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A)
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mux.Lock()
	defer rf.mux.Unlock()
	reply.Term = rf.currentTerm
	reply.Success = false

	if rf.stopped {
		return
	}

	if rf.currentTerm > args.Term {
		return
	}

	oldTerm, oldCommit, from := rf.currentTerm, rf.commitIndex, len(rf.log)
	defer func() {
		if oldTerm != rf.currentTerm || oldCommit != rf.commitIndex || from < len(rf.log) {
			if !rf.saveLocked(from) {
				reply.Success = false
			}
		}
	}()
	if rf.currentTerm < args.Term {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}

	rf.state = follower
	reply.Term = rf.currentTerm
	rf.resetElectionDeadlineLocked()

	if args.PrevLogIndex < 0 || args.PrevLogIndex >= len(rf.log) {
		return
	}

	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return
	}

	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i
		if index >= len(rf.log) {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
		if rf.log[index].Term != entry.Term {
			// Preserve the matching prefix and replace the conflicting suffix.
			if index <= rf.commitIndex {
				return
			}
			from = index
			rf.log = append(rf.log[:index], args.Entries[i:]...)
			break
		}
	}

	// Never commit beyond the prefix verified by this RPC.
	limit := args.PrevLogIndex + len(args.Entries)
	if args.LeaderCommit < limit {
		limit = args.LeaderCommit
	}
	if limit > rf.commitIndex {
		rf.commitIndex = limit
		signal(rf.applyWake)
	}
	reply.Success = true

}

// RequestVote
// ===========
//
// Example RequestVote RPC handler
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B)
	rf.mux.Lock()
	defer rf.mux.Unlock()

	reply.VoteGranted = false
	reply.Term = rf.currentTerm

	if rf.stopped {
		return
	}
	oldTerm, oldVote := rf.currentTerm, rf.votedFor
	defer func() {
		if oldTerm != rf.currentTerm || oldVote != rf.votedFor {
			if !rf.saveLocked(len(rf.log)) {
				reply.VoteGranted = false
			}
		}
	}()
	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = follower
		rf.votedFor = -1

	}

	lastIndex := len(rf.log) - 1
	lastTerm := rf.log[lastIndex].Term

	var upToDate bool

	if lastTerm < args.LastLogTerm {
		upToDate = true
	} else if args.LastLogTerm == lastTerm && lastIndex <= args.LastLogIndex {
		upToDate = true
	}

	reply.Term = rf.currentTerm
	canVote := (rf.votedFor == -1) || (rf.votedFor == args.CandidateID)

	if canVote && upToDate {
		rf.votedFor = args.CandidateID
		reply.VoteGranted = true
		rf.resetElectionDeadlineLocked()
	}

}

func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return rf.peers[server].Call("Raft.AppendEntries", args, reply)
}

// PutCommand accepts a proposal. Only ApplyCommand signals commitment.
func (rf *Raft) PutCommand(command interface{}) (int, int, bool) {
	rf.mux.Lock()
	defer rf.mux.Unlock()
	term := rf.currentTerm
	if rf.stopped || rf.state != leader {
		return -1, term, false
	}
	index, ok := rf.appendLocked(command)
	return index, term, ok
}

func (rf *Raft) appendLocked(command interface{}) (int, bool) {
	index := len(rf.log)
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	if !rf.saveLocked(index) {
		return -1, false
	}
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1
	if len(rf.peers) == 1 {
		rf.advanceLocked()
	}
	for _, ch := range rf.wake {
		signal(ch)
	}
	return index, true
}

func (rf *Raft) advanceLocked() {
	// A quorum must confirm an entry from this leader's own term.
	for n := len(rf.log) - 1; n > rf.commitIndex && rf.log[n].Term == rf.currentTerm; n-- {
		count := 0
		for _, m := range rf.matchIndex {
			if m >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			if rf.saveLocked(len(rf.log)) {
				signal(rf.applyWake)
			}
			return
		}
	}
}

// One consumer preserves order. Never block application delivery under mux.
func (rf *Raft) apply() {
	for i := 1; ; {
		select {
		case <-rf.done:
			return
		case <-rf.applyWake:
		}
		for {
			rf.mux.Lock()
			if rf.stopped || i > rf.commitIndex {
				rf.mux.Unlock()
				break
			}
			msg := ApplyCommand{Index: i, Command: rf.log[i].Command}
			rf.mux.Unlock()
			select {
			case <-rf.done:
				return
			case rf.applyCh <- msg:
				i++
			}
		}
	}
}

func (rf *Raft) Stop() {
	rf.mux.Lock()
	defer rf.mux.Unlock()
	rf.stopLocked()
}
func (rf *Raft) stopLocked() {
	if !rf.stopped {
		rf.stopped = true
		close(rf.done)
		if rf.store != nil {
			rf.store.f.Close()
		}
	}
}

type Endpoint interface {
	Call(string, interface{}, interface{}) bool
}

// NewPeer preserves the original in-memory simulator API.
func NewPeer(peers []*rpc.ClientEnd, me int, ch chan ApplyCommand) *Raft {
	ends := make([]Endpoint, len(peers))
	for i, p := range peers {
		ends[i] = p
	}
	rf, err := Open(ends, me, ch, "", 64)
	if err != nil {
		panic(err)
	}
	return rf
}
