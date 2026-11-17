// node runs one pipeline node: node -config node.json
package main

import (
	"flag"
	"log"
	"os"
	"path/filepath"
	"time"

	"p3/messaging"
	"p3/pipeline"
)

func main() {
	path := flag.String("config", "", "path to the node's JSON config")
	flag.Parse()
	var cfg pipeline.NodeConfig
	if err := pipeline.ReadJSON(*path, &cfg); err != nil {
		log.Fatalf("node: read config: %v", err)
	}
	log.SetPrefix(string(cfg.ID) + " ")

	app, err := pipeline.NewApp(cfg.ID, cfg.Params)
	if err != nil {
		log.Fatal(err)
	}
	if s, ok := app.(*pipeline.SourceApp); ok {
		s.Rate = cfg.SourceRate
	}

	node, err := messaging.NewNode(cfg.ID, cfg.ListenAddr, cfg.Peers, app,
		messaging.Config{CoordID: cfg.Coord, SnapshotDir: cfg.Dir})
	if err != nil {
		log.Fatal(err)
	}

	go heartbeats(node, cfg)

	if l, ok := app.(*pipeline.LedgerApp); ok {
		go func() {
			<-l.Done()
			out := filepath.Join(cfg.Dir, pipeline.ResultFile)
			if err := pipeline.WriteJSON(out, l.State()); err != nil {
				log.Printf("write result: %v", err)
			}
			log.Printf("ledger done: %s", out)
		}()
	}

	err = app.Run(node)
	log.Printf("run stopped: %v", err)
	os.Exit(1)
}

func heartbeats(node *messaging.Node, cfg pipeline.NodeConfig) {
	t := time.NewTicker(cfg.HeartbeatInterval)
	defer t.Stop()
	for range t.C {
		if err := node.SendMessage(messaging.NewHeartbeat(cfg.ID, cfg.Coord)); err != nil {
			log.Printf("heartbeat: %v", err)
		}
	}
}
