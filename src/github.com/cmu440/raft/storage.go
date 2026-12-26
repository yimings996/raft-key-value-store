package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

type journal struct{ f *os.File }
type record struct {
	Peer, Size, Term, Vote, Commit, From int
	Entries                              []LogEntry
}

// Open replays a node's journal before starting RPC workers. A blank path
// selects volatile storage. Register concrete command types with gob first.
func Open(peers []Endpoint, me int, ch chan ApplyCommand, path string, batch int) (*Raft, error) {
	if me < 0 || me >= len(peers) || batch < 1 || ch == nil {
		return nil, errors.New("invalid Raft configuration")
	}
	rf := &Raft{peers: peers, me: me, applyCh: ch, batch: batch, log: []LogEntry{{}}, votedFor: -1,
		done: make(chan struct{}), applyWake: make(chan struct{}, 1), wake: make([]chan struct{}, len(peers))}
	if path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, err
		}
		rf.store = &journal{f}
		if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
			err = rf.recoverLog()
		}
		if err == nil {
			var dir *os.File
			dir, err = os.Open(filepath.Dir(path))
			if err == nil {
				err = dir.Sync()
				dir.Close()
			}
		}
		if err != nil {
			f.Close()
			return nil, err
		}
	}
	rf.resetElectionDeadlineLocked()
	for i := range peers {
		if i != me {
			rf.wake[i] = make(chan struct{}, 1)
		}
	}
	for i := range peers {
		if i != me {
			go rf.replicate(i)
		}
	}
	go rf.apply()
	signal(rf.applyWake)
	go rf.electionLoop()
	return rf, nil
}

// Err reports a fail-stop storage error. A node must never acknowledge
// a changed vote, term or log until the record is durable.
func (rf *Raft) Err() error { rf.mux.Lock(); defer rf.mux.Unlock(); return rf.storageErr }
func (rf *Raft) saveLocked(from int) bool {
	if rf.store == nil {
		return true
	}
	r := record{rf.me, len(rf.peers), rf.currentTerm, rf.votedFor, rf.commitIndex, from, rf.log[from:]}
	if err := rf.store.write(r); err != nil {
		rf.storageErr = err
		rf.stopLocked()
		return false
	}
	return true
}

const maxRecord = 64 << 20

func (j *journal) write(r record) error {
	var b bytes.Buffer
	b.Write(make([]byte, 12))
	if err := gob.NewEncoder(&b).Encode(r); err != nil {
		return err
	}
	data := b.Bytes()
	n := uint32(len(data) - 12)
	if n > maxRecord {
		return errors.New("oversize WAL record")
	}
	binary.BigEndian.PutUint32(data, n)
	binary.BigEndian.PutUint32(data[4:], ^n)
	binary.BigEndian.PutUint32(data[8:], crc32.ChecksumIEEE(data[12:]))
	if _, err := j.f.Write(data); err != nil {
		return err
	}
	return j.f.Sync()
}

// Each record replaces the suffix starting at From, including an empty
// suffix for metadata-only updates. Discard only an incomplete final frame.
func (rf *Raft) recoverLog() error {
	f := rf.store.f
	var offset int64
	for {
		var header [12]byte
		_, err := io.ReadFull(f, header[:])
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
		n := binary.BigEndian.Uint32(header[:])
		if n > maxRecord || n != ^binary.BigEndian.Uint32(header[4:]) {
			return fmt.Errorf("invalid WAL header at %d", offset)
		}
		data := make([]byte, n)
		_, err = io.ReadFull(f, data)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
		if crc32.ChecksumIEEE(data) != binary.BigEndian.Uint32(header[8:]) {
			return fmt.Errorf("invalid WAL checksum at %d", offset)
		}
		var r record
		if err = gob.NewDecoder(bytes.NewReader(data)).Decode(&r); err != nil {
			return err
		}
		if r.Peer != rf.me || r.Size != len(rf.peers) || r.Term < rf.currentTerm || r.From <= rf.commitIndex || r.From > len(rf.log) || r.Commit < rf.commitIndex || r.Commit >= r.From+len(r.Entries) {
			return fmt.Errorf("invalid WAL state at %d", offset)
		}
		rf.log = append(rf.log[:r.From], r.Entries...)
		rf.currentTerm, rf.votedFor, rf.commitIndex = r.Term, r.Vote, r.Commit
		offset += 12 + int64(n)
	}
	if err := f.Truncate(offset); err != nil {
		return err
	}
	if _, err := f.Seek(offset, 0); err != nil {
		return err
	}
	return f.Sync()
}
