// Package kv orders reads and writes through a replicated Raft state machine.
package kv

import (
	"context"
	"crypto/rand"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"github.com/cmu440/raft"
	"sync"
	"time"
)

func init() { gob.Register(Request{}) }

type Request struct{ ID, Op, Key, Value string }
type Result struct {
	Value  string
	Found  bool
	Status string
}
type outcome struct {
	request Request
	result  Result
}
type Store struct {
	peer    *raft.Raft
	mu      sync.Mutex
	values  map[string]string
	seen    map[string]outcome
	pending map[string]map[chan outcome]struct{}
	done    chan struct{}
	once    sync.Once
}

func Open(peers []raft.Endpoint, id int, path string, batch int) (*Store, error) {
	ch := make(chan raft.ApplyCommand, 128)
	peer, err := raft.Open(peers, id, ch, path, batch)
	if err != nil {
		return nil, err
	}
	s := &Store{peer: peer, values: make(map[string]string), seen: make(map[string]outcome), pending: make(map[string]map[chan outcome]struct{}), done: make(chan struct{})}
	go func() {
		for {
			select {
			case <-s.done:
				return
			case m := <-ch:
				if m.Command != nil {
					s.apply(m.Command.(Request))
				}
			}
		}
	}()
	return s, nil
}

func (s *Store) Close() { s.once.Do(func() { s.peer.Stop(); close(s.done) }) }

func (s *Store) apply(req Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out, exists := s.seen[req.ID]
	if !exists {
		out = outcome{request: req, result: Result{Status: "ok"}}
		if req.Op == "put" {
			s.values[req.Key] = req.Value
		} else {
			out.result.Value, out.result.Found = s.values[req.Key]
		}
		s.seen[req.ID] = out
	}
	for ch := range s.pending[req.ID] {
		ch <- out
	}
	delete(s.pending, req.ID)
}

func resolve(r Request, out outcome) Result {
	if r != out.request {
		return Result{Status: "id conflict"}
	}
	return out.result
}

// Execute never serves a new read from a local cache. Even a Get must be
// committed. Replays with the same ID receive the original result.
func (s *Store) Execute(req Request, reply *Result) error {
	if req.ID == "" || len(req.ID) > 128 || len(req.Key)+len(req.Value) > 65536 || (req.Op != "put" && req.Op != "get") {
		*reply = Result{Status: "invalid request"}
		return nil
	}
	*reply = Result{Status: "retry"}
	s.mu.Lock()
	if old, ok := s.seen[req.ID]; ok {
		s.mu.Unlock()
		*reply = resolve(req, old)
		return nil
	}
	ch := make(chan outcome, 1)
	if s.pending[req.ID] == nil {
		s.pending[req.ID] = make(map[chan outcome]struct{})
	}
	s.pending[req.ID][ch] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.pending[req.ID], ch)
		if len(s.pending[req.ID]) == 0 {
			delete(s.pending, req.ID)
		}
		s.mu.Unlock()
	}()
	if _, _, ok := s.peer.PutCommand(req); !ok {
		return nil
	}
	timer := time.NewTimer(900 * time.Millisecond)
	defer timer.Stop()
	select {
	case out := <-ch:
		*reply = resolve(req, out)
	case <-timer.C:
	case <-s.done:
	}
	return nil
}

type Client struct {
	addresses []string
	mu        sync.Mutex
	leader    int
}

func NewClient(addresses []string) *Client {
	return &Client{addresses: append([]string(nil), addresses...)}
}

func NewRequest(op, key, value string) Request {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(err)
	}
	return Request{hex.EncodeToString(id[:]), op, key, value}
}

func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.Do(ctx, NewRequest("put", key, value))
	return err
}
func (c *Client) Get(ctx context.Context, key string) (string, bool, error) {
	r, err := c.Do(ctx, NewRequest("get", key, ""))
	return r.Value, r.Found, err
}

// Do retries one logical operation. Reuse req after an ambiguous timeout.
func (c *Client) Do(ctx context.Context, req Request) (Result, error) {
	if len(c.addresses) == 0 {
		return Result{}, errors.New("no servers")
	}
	c.mu.Lock()
	i := c.leader
	c.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		var res Result
		if call(ctx, c.addresses[i], "KV.Execute", &req, &res, 1500*time.Millisecond) {
			if res.Status == "ok" {
				c.mu.Lock()
				c.leader = i
				c.mu.Unlock()
				return res, nil
			}
			if res.Status != "retry" {
				return res, errors.New(res.Status)
			}
		}
		i = (i + 1) % len(c.addresses)
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}
