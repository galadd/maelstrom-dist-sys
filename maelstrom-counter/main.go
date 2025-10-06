package main

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	node := maelstrom.NewNode()

	var counters = make(map[string]int)
	var counterMu sync.Mutex

	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			counterMu.Lock()
			state := make(map[string]int)
			for k, v := range counters {
				state[k] = v
			}
			counterMu.Unlock()

			for _, dest := range node.NodeIDs() {
				if dest != node.ID() {
					node.Send(dest, map[string]any{
						"type":    "replicate",
						"counter": state,
					})
				}
			}
		}
	}()

	node.Handle("add", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		delta := int(body["delta"].(float64))

		counterMu.Lock()
		counters[node.ID()] += delta
		counterMu.Unlock()

		return node.Reply(msg, map[string]any{
			"type": "add_ok",
		})
	})

	node.Handle("read", func(msg maelstrom.Message) error {
		counterMu.Lock()
		total := 0
		for _, count := range counters {
			total += count
		}
		counterMu.Unlock()

		return node.Reply(msg, map[string]any{
			"type":  "read_ok",
			"value": total,
		})
	})

	node.Handle("replicate", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		incoming := body["counter"].(map[string]any)

		counterMu.Lock()
		for nodeID, count := range incoming {
			nodeCount := int(count.(float64))

			if nodeCount > counters[nodeID] {
				counters[nodeID] = nodeCount
			}
		}
		counterMu.Unlock()

		return nil
	})

	if err := node.Run(); err != nil {
		log.Fatal(err)
	}
}
