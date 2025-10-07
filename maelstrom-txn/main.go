package main

import (
	"encoding/json"
	"fmt"
	"log"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	store := make(map[int]int)
	var mu sync.RWMutex

	n.Handle("txn", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		txn := body["txn"].([]any)
		result := make([]any, len(txn))
		writes := make(map[int]int)

		for i, opAny := range txn {
			op := opAny.([]any)
			opType := op[0].(string)
			key := int(op[1].(float64))

			switch opType {
			case "r":
				mu.RLock()
				val, exists := store[key]
				if !exists {
					val = 0
				}

				// check if it was written in this txn
				if wval, written := writes[key]; written {
					val = wval
				}
				mu.RUnlock()
				result[i] = []any{"r", key, val}
			case "w":
				val := int(op[2].(float64))
				writes[key] = val
				result[i] = []any{"w", key, val}
			}
		}

		mu.Lock()
		for key, val := range writes {
			store[key] = val
		}
		mu.Unlock()

		// replicate to other nodes
		if len(writes) > 0 {
			for _, nodeID := range n.NodeIDs() {
				if nodeID != n.ID() {
					go n.Send(nodeID, map[string]any{
						"type":   "replicate",
						"writes": writes,
					})
				}
			}
		}

		return n.Reply(msg, map[string]any{
			"type": "txn_ok",
			"txn":  result,
		})
	})

	n.Handle("replicate", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		writesAny := body["writes"].(map[string]any)

		mu.Lock()
		for keyStr, valAny := range writesAny {
			var key int
			fmt.Sscanf(keyStr, "%d", &key)
			val := int(valAny.(float64))
			store[key] = val
		}
		mu.Unlock()

		return nil
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
