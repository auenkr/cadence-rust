package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"

	farm "github.com/dgryski/go-farm"
)

func readJSON(path string, value any) {
	file, err := os.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()
	if err := json.NewDecoder(file).Decode(value); err != nil {
		log.Fatal(err)
	}
}

func main() {
	if len(os.Args) < 3 {
		log.Fatal("usage: runtime-scheduling-shards SDK-samples.json owner.json [owner.json...]")
	}
	var samples []struct {
		WorkflowID string `json:"workflow_id"`
	}
	readJSON(os.Args[1], &samples)
	const shardCount = 16
	owners := make(map[uint32]string)
	counts := make(map[string]int)
	for _, path := range os.Args[2:] {
		var owner struct {
			Address string   `json:"address"`
			Shards  []uint32 `json:"shardIDs"`
		}
		readJSON(path, &owner)
		if owner.Address == "" || len(owner.Shards) == 0 {
			log.Fatalf("missing address or shards in %s", path)
		}
		counts[owner.Address] = 0
		for _, shard := range owner.Shards {
			if _, exists := owners[shard]; exists || shard >= shardCount {
				log.Fatalf("invalid owner assignment for shard %d", shard)
			}
			owners[shard] = owner.Address
		}
	}
	if len(owners) != shardCount {
		log.Fatalf("missing shard coverage: %v", owners)
	}
	for _, sample := range samples {
		if sample.WorkflowID == "" {
			log.Fatal("empty workflow ID in SDK samples")
		}
		shard := farm.Fingerprint32([]byte(sample.WorkflowID)) % shardCount
		counts[owners[shard]]++
	}
	for address, count := range counts {
		if count == 0 {
			log.Fatalf("SDK samples did not cover owner %s", address)
		}
	}
	if err := json.NewEncoder(os.Stdout).Encode(counts); err != nil {
		log.Fatal(fmt.Errorf("writing ownership coverage: %w", err))
	}
}
