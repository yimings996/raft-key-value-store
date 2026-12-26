package kv

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Run an actual subprocess so the first node cannot flush on graceful shutdown.
func TestProcessCrash(t *testing.T) {
	if path := os.Getenv("RAFT_TEST_CHILD_WAL"); path != "" {
		l, err := net.Listen("tcp", os.Getenv("RAFT_TEST_CHILD_ADDR"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = Start(l, []string{l.Addr().String()}, 0, path, 64)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Second)
		return
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	path := filepath.Join(t.TempDir(), "node.wal")
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcessCrash$")
	cmd.Env = append(os.Environ(), "RAFT_TEST_CHILD_WAL="+path, "RAFT_TEST_CHILD_ADDR="+addr)
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	c := NewClient([]string{addr})
	if err = c.Put(ctx, "x", "durable"); err != nil {
		t.Fatal(err)
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	cmd.Wait()
	l, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	n, err := Start(l, []string{addr}, 0, path, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if v, ok, err := c.Get(ctx, "x"); err != nil || !ok || v != "durable" {
		t.Fatal("lost acknowledged put", v, ok, err)
	}
}
