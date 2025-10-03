package main

import (
	"encoding/json"
	"log"
	"sort"

	// "slices"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	var messages []any
	var messagesMu sync.Mutex
	var neighbors []string
	var seen = make(map[any]bool)

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		// Unmarshal the message body as a loosely-typed map
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		message := body["message"]
		sender := msg.Src

		messagesMu.Lock()
		if !seen[message] {
			seen[message] = true
			messages = append(messages, message)

			for _, neighbor := range neighbors {
				if neighbor != sender {
					n.Send(neighbor, map[string]any{
						"type":    "broadcast",
						"message": message,
					})
				}
			}
		}
		messagesMu.Unlock()

		return n.Reply(msg, map[string]any{
			"type": "broadcast_ok",
		})
	})

	n.Handle("broadcast_ok", func(msg maelstrom.Message) error {
		return nil
	})

	n.Handle("read", func(msg maelstrom.Message) error {
		// Unmarshal the message body as a loosely-typed map
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		// Update the message type to return back
		body["type"] = "read_ok"
		body["messages"] = messages

		// Echo the orginal message back with the updated message type
		return n.Reply(msg, body)
	})

	n.Handle("topology", func(msg maelstrom.Message) error {
		// Unmarshal the message body as a loosely-typed map
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		topology := body["topology"].(map[string]any)
		allNodes := make([]string, 0)
		for nodeID := range topology {
			allNodes = append(allNodes, nodeID)
		}
		sort.Strings(allNodes)

		myIdx := -1
		for i, node := range allNodes {
			if node == n.ID() {
				myIdx = i
				break
			}
		}

		neighbors = []string{}

		if myIdx > 0 {
			parentIdx := (myIdx - 1) / 5
			neighbors = append(neighbors, allNodes[parentIdx])
		}

		for i := 1; i <= 5; i++ {
			childIdx := (myIdx * 5) + i
			if childIdx < len(allNodes) {
				neighbors = append(neighbors, allNodes[childIdx])
			}
		}

		return n.Reply(msg, map[string]any{
			"type": "topology_ok",
		})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
