// p3 -id <S|F1|F2|L|coord> -config cluster.json runs one process of the cluster.
package main

import (
	"encoding/json"
	"flag"
	"log"
	"os"
	"path/filepath"

	"p3/cluster"
	"p3/coordinator"
	"p3/messaging"
	"p3/pipeline"
)

func main() {
	idFlag := flag.String("id", "", "process to run: S, F1, F2, L or coord")
	path := flag.String("config", "", "cluster config (json)")
	flag.Parse()
	b, err := os.ReadFile(*path)
	if err != nil {
		log.Fatal(err)
	}
	var cfg cluster.Config
	if err := json.Unmarshal(b, &cfg); err != nil {
		log.Fatal(err)
	}
	id := messaging.NodeID(*idFlag)
	dir := filepath.Join(cfg.Dir, *idFlag)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Fatal(err)
	}
	// microseconds: the harness times crash detection from coordinator log lines
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	if id == pipeline.CoordID {
		node, err := messaging.NewNode(id, cfg.Addrs[id], cfg.Peers(id), nil, messaging.Config{})
		if err != nil {
			log.Fatal(err)
		}
		coordinator.Run(node, coordinator.Config{
			ID: id, Dir: dir, Nodes: pipeline.Nodes, Initiator: pipeline.Source,
			SnapshotInterval: cfg.SnapshotInterval, SnapshotTimeout: cfg.SnapshotTimeout,
			HeartbeatInterval: cfg.HeartbeatInterval, HeartbeatTimeout: cfg.HeartbeatTimeout,
		})
	}

	app := pipeline.NewApp(id, cfg.Params, dir)
	node, err := messaging.NewNode(id, cfg.Addrs[id], cfg.Peers(id), app, messaging.Config{
		CoordID: pipeline.CoordID, SnapshotDir: dir, HeartbeatInterval: cfg.HeartbeatInterval,
	})
	if err != nil {
		log.Fatal(err)
	}
	app.Run(node)
}
