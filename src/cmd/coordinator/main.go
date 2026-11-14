// coordinator -config coord.json
// prints one "EVENT <time> <event>" line per event; the harness parses these.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"p3/coordinator"
)

func main() {
	path := flag.String("config", "", "path to the coordinator's JSON config")
	flag.Parse()
	if *path == "" {
		log.Fatal("coordinator: -config is required")
	}
	b, err := os.ReadFile(*path)
	if err != nil {
		log.Fatal(err)
	}
	var fc coordinator.FileConfig
	if err := json.Unmarshal(b, &fc); err != nil {
		log.Fatalf("coordinator: parse %s: %v", *path, err)
	}
	cfg := fc.Config()
	cfg.OnEvent = func(e coordinator.Event) {
		fmt.Printf("EVENT %s %s\n", e.Time.Format(time.RFC3339Nano), e)
	}
	c, err := coordinator.Start(cfg)
	if err != nil {
		log.Fatal(err)
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	c.Close()
}
