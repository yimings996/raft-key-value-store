package main

import (
	"context"
	"flag"
	"fmt"
	"github.com/cmu440/kv"
	"log"
	"strings"
	"time"
)

func main() {
	peers := flag.String("peers", "", "comma-separated node addresses")
	id := flag.String("id", "", "reuse only to retry the same operation")
	flag.Parse()
	args := flag.Args()
	if *peers == "" || !(len(args) == 2 && args[0] == "get" || len(args) == 3 && args[0] == "put") {
		log.Fatal("usage: client -peers addresses [-id requestID] get key | put key value")
	}
	req := kv.NewRequest(args[0], args[1], "")
	if len(args) == 3 {
		req.Value = args[2]
	}
	if *id != "" {
		req.ID = *id
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := kv.NewClient(strings.Split(*peers, ",")).Do(ctx, req)
	if err != nil {
		log.Fatalf("request %s: %v", req.ID, err)
	}
	if req.Op == "put" {
		fmt.Println("OK")
	} else if result.Found {
		fmt.Println(result.Value)
	} else {
		fmt.Println("missing")
	}
}
