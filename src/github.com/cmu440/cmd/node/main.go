package main

import (
	"flag"
	"github.com/cmu440/kv"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

func main() {
	id := flag.Int("id", -1, "zero-based peer index")
	peers := flag.String("peers", "", "ordered comma-separated addresses")
	wal := flag.String("wal", "", "path to this node's durable log")
	batch := flag.Int("batch", 64, "max entries per RPC (1..512)")
	flag.Parse()
	addresses := strings.Split(*peers, ",")
	if *peers == "" || *id < 0 || *id >= len(addresses) || *wal == "" || *batch < 1 || *batch > 512 {
		flag.Usage()
		os.Exit(2)
	}
	l, err := net.Listen("tcp", addresses[*id])
	if err != nil {
		log.Fatal(err)
	}
	n, err := kv.Start(l, addresses, *id, *wal, *batch)
	if err != nil {
		log.Fatal(err)
	}
	defer n.Close()
	log.Printf("peer %d listening on %s", *id, l.Addr())
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
}
