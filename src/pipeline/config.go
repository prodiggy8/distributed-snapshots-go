package pipeline

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"p3/messaging"
)

// NodeConfig is written by the harness and read by cmd/node. Peers
// (coordinator included) are proxy addresses in tests.
type NodeConfig struct {
	ID         messaging.NodeID
	ListenAddr string
	Peers      map[messaging.NodeID]string
	Coord      messaging.NodeID // also a key in Peers
	Dir        string

	HeartbeatInterval time.Duration
	Params            Params
	SourceRate        float64 // source only, 0 = unlimited
}

// ResultFile is where the ledger writes its final state.
const ResultFile = "ledger-result.json"

func WriteJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func ReadJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}
