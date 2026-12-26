// Run a paired closed-loop TCP benchmark against fresh five-node clusters.
package main

import (
	"context"
	"flag"
	"fmt"
	"github.com/cmu440/kv"
	"log"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

var workers = flag.Int("clients", 32, "concurrent clients")
var count = flag.Int("writes", 2000, "total measured puts per run")
var rounds = flag.Int("rounds", 3, "paired rounds")

type sample struct{ rate, p99 float64 }

func run(batch int) sample {
	dir, err := os.MkdirTemp("", "raft-bench")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)
	var ls []net.Listener
	var addrs []string
	for i := 0; i < 5; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			log.Fatal(err)
		}
		ls = append(ls, l)
		addrs = append(addrs, l.Addr().String())
	}
	for i, l := range ls {
		node, err := kv.Start(l, addrs, i, filepath.Join(dir, fmt.Sprintf("%d.wal", i)), batch)
		if err != nil {
			log.Fatal(err)
		}
		defer node.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	c := kv.NewClient(addrs)
	for i := 0; i < 32; i++ {
		if err := c.Put(ctx, "warmup", "ready"); err != nil {
			log.Fatal(err)
		}
	}
	latency := make([]time.Duration, *count)
	var wg sync.WaitGroup
	begin := time.Now()
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			for j := k; j < *count; j += *workers {
				start := time.Now()
				if err := c.Put(ctx, fmt.Sprintf("key-%d", j%256), fmt.Sprintf("%064d", j)); err != nil {
					log.Fatal(err)
				}
				latency[j] = time.Since(start)
			}
		}(i)
	}
	wg.Wait()
	rate := float64(*count) / time.Since(begin).Seconds()
	sort.Slice(latency, func(i, j int) bool { return latency[i] < latency[j] })
	p99 := float64(latency[(*count*99-1)/100]) / 1e6
	fmt.Printf("batch=%d ops/s=%.2f p99_ms=%.2f\n", batch, rate, p99)
	return sample{rate, p99}
}
func main() {
	flag.Parse()
	if *count < 1 || *rounds < 1 || *workers < 1 {
		log.Fatal("positive counts required")
	}
	for i := 0; i < *rounds; i++ {
		if i%2 == 0 {
			run(1)
			run(64)
		} else {
			run(64)
			run(1)
		}
	}
}
