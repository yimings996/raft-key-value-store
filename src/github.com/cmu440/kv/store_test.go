package kv

import (
	"context"
	"fmt"
	"github.com/cmu440/raft"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type link struct {
	from, to  int
	partition *int32
	addr      string
}

func (l link) Call(method string, a, b interface{}) bool {
	isolated := int(atomic.LoadInt32(l.partition))
	if l.from == isolated || l.to == isolated {
		return false
	}
	return remote(l.addr).Call(method, a, b)
}

type cluster struct {
	nodes     []*Node
	addresses []string
	dir       string
	partition int32
}

func setup(t *testing.T) *cluster {
	c := &cluster{nodes: make([]*Node, 5), dir: t.TempDir(), partition: -1}
	var ls []net.Listener
	for range c.nodes {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		c.addresses = append(c.addresses, l.Addr().String())
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			if n != nil {
				n.Close()
			}
		}
	})
	for i, l := range ls {
		c.start(t, i, l)
	}
	return c
}
func (c *cluster) path(i int) string { return filepath.Join(c.dir, fmt.Sprint(i)) }
func (c *cluster) start(t *testing.T, i int, l net.Listener) {
	var err error
	if l == nil {
		l, err = net.Listen("tcp", c.addresses[i])
		if err != nil {
			t.Fatal(err)
		}
	}
	var ends []raft.Endpoint
	for j, a := range c.addresses {
		ends = append(ends, link{i, j, &c.partition, a})
	}
	c.nodes[i], err = serve(l, ends, i, c.path(i), 64)
	if err != nil {
		t.Fatal(err)
	}
}
func (c *cluster) leader(t *testing.T) int {
	for _, n := range c.nodes {
		if n != nil {
			if i, _, ok := n.peer.GetState(); ok {
				return i
			}
		}
	}
	t.Fatal("missing leader")
	return -1
}

func TestFailoverAndReplay(t *testing.T) {
	c := setup(t)
	cli := NewClient(c.addresses)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	original := NewRequest("put", "x", "first")
	do := func(req Request) Result {
		r, err := cli.Do(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	do(original)
	read := NewRequest("get", "x", "")
	if do(read).Value != "first" {
		t.Fatal("read")
	}
	i := c.leader(t)
	c.nodes[i].Close()
	c.nodes[i] = nil
	do(NewRequest("put", "x", "second"))
	do(original)
	if do(read).Value != "first" || do(NewRequest("get", "x", "")).Value != "second" {
		t.Fatal("retry after election")
	}
	c.start(t, i, nil)
	for _, n := range c.nodes {
		n.Close()
	}
	for j := range c.nodes {
		f, err := os.OpenFile(c.path(j), os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write([]byte{0, 0, 0}); err != nil {
			t.Fatal(err)
		}
		f.Close()
		c.start(t, j, nil)
	}
	do(original)
	if do(read).Value != "first" || do(NewRequest("get", "x", "")).Value != "second" {
		t.Fatal("replay lost data or duplicate suppression")
	}
}

// Check real-time precedence and the sequential specification for one key.
type event struct {
	start, end time.Time
	op, value  string
}

func linear(history []event, used int, state string) bool {
	if used == (1<<len(history))-1 {
		return true
	}
outer:
	for i, e := range history {
		if used&(1<<i) != 0 {
			continue
		}
		for j, p := range history {
			if used&(1<<j) == 0 && p.end.Before(e.start) {
				continue outer
			}
		}
		next := state
		if e.op == "put" {
			next = e.value
		} else if state != e.value {
			continue
		}
		if linear(history, used|1<<i, next) {
			return true
		}
	}
	return false
}

func TestRandomPartitions(t *testing.T) {
	c := setup(t)
	cli := NewClient(c.addresses)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	rng := rand.New(rand.NewSource(7321))
	for round := 0; round < 5; round++ {
		key := fmt.Sprint(round)
		if err := cli.Put(ctx, key, "init"); err != nil {
			t.Fatal(err)
		}
		isolated := rng.Intn(5)
		if round%2 == 0 {
			isolated = c.leader(t)
		}
		atomic.StoreInt32(&c.partition, int32(isolated))
		history := make([]event, 8)
		var wg sync.WaitGroup
		for j := range history {
			wg.Add(1)
			go func(i, delay int) {
				defer wg.Done()
				time.Sleep(time.Duration(delay) * time.Millisecond)
				e := event{start: time.Now(), op: "put", value: fmt.Sprint(i)}
				var err error
				if i%2 == 0 {
					err = cli.Put(ctx, key, e.value)
				} else {
					e.op = "get"
					e.value, _, err = cli.Get(ctx, key)
				}
				if err != nil {
					t.Error(err)
				}
				e.end = time.Now()
				history[i] = e
			}(j, rng.Intn(140))
		}
		wg.Wait()
		atomic.StoreInt32(&c.partition, -1)
		if !linear(history, 0, "init") {
			t.Fatalf("round %d history %+v", round, history)
		}
		time.Sleep(220 * time.Millisecond)
	}
}
