package kv

import (
	"context"
	"github.com/cmu440/raft"
	"net"
	"net/rpc"
	"time"
)

func call(ctx context.Context, addr, name string, args, reply interface{}, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	deadline, _ := ctx.Deadline()
	conn.SetDeadline(deadline)
	client := rpc.NewClient(conn)
	defer client.Close()
	select {
	case done := <-client.Go(name, args, reply, nil).Done:
		return done.Error == nil
	case <-ctx.Done():
		return false
	}
}

type remote string

func (r remote) Call(name string, args, reply interface{}) bool {
	return call(context.Background(), string(r), name, args, reply, 350*time.Millisecond)
}

// net/rpc expects exported methods returning error. Keep the lab handlers intact.
type consensus struct{ peer *raft.Raft }

func (c consensus) RequestVote(a *raft.RequestVoteArgs, r *raft.RequestVoteReply) error {
	c.peer.RequestVote(a, r)
	return c.peer.Err()
}
func (c consensus) AppendEntries(a *raft.AppendEntriesArgs, r *raft.AppendEntriesReply) error {
	c.peer.AppendEntries(a, r)
	return c.peer.Err()
}

type Node struct {
	*Store
	listener net.Listener
}

func (n *Node) Close() { n.listener.Close(); n.Store.Close() }

// Start serves a fixed cluster on trusted TCP addresses. Each node owns a separate WAL.
func Start(l net.Listener, addresses []string, id int, path string, batch int) (*Node, error) {
	peers := make([]raft.Endpoint, len(addresses))
	for i, a := range addresses {
		peers[i] = remote(a)
	}
	return serve(l, peers, id, path, batch)
}
func serve(l net.Listener, peers []raft.Endpoint, id int, path string, batch int) (*Node, error) {
	s, err := Open(peers, id, path, batch)
	if err != nil {
		l.Close()
		return nil, err
	}
	srv := rpc.NewServer()
	if err = srv.RegisterName("Raft", consensus{s.peer}); err == nil {
		err = srv.RegisterName("KV", s)
	}
	if err != nil {
		s.Close()
		l.Close()
		return nil, err
	}
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go srv.ServeConn(conn)
		}
	}()
	return &Node{s, l}, nil
}
