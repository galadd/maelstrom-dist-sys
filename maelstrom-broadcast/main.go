package main

import (
	"encoding/json"
	"log"
	"sort"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	var messages []any
	var messagesMu sync.Mutex
	var neighbors []string
	var seen = make(map[any]bool)

	var pending = make(map[string][]any)
	var pendingMu sync.Mutex

	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()

		for range ticker.C {
			pendingMu.Lock()
			for node, msgs := range pending {
				if len(msgs) > 0 {
					n.Send(node, map[string]any{
						"type":     "broadcast_batch",
						"messages": msgs,
					})
					pending[node] = nil
				}
			}
			pendingMu.Unlock()
		}
	}()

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
			messagesMu.Unlock()

			pendingMu.Lock()
			for _, node := range neighbors {
				if node != sender {
					if pending[node] == nil {
						pending[node] = []any{}
					}
					pending[node] = append(pending[node], message)
				}
			}
			pendingMu.Unlock()
		} else {
			messagesMu.Unlock()
		}

		return n.Reply(msg, map[string]any{
			"type": "broadcast_ok",
		})
	})

	n.Handle("broadcast_batch", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		msgs := body["messages"].([]any)
		sender := msg.Src

		messagesMu.Lock()
		newMsgs := []any{}
		for _, message := range msgs {
			if !seen[message] {
				seen[message] = true
				messages = append(messages, message)
				newMsgs = append(newMsgs, message)
			}
		}
		messagesMu.Unlock()

		if len(newMsgs) > 0 {
			pendingMu.Lock()
			for _, node := range neighbors {
				if node != sender {
					if pending[node] == nil {
						pending[node] = []any{}
					}
					pending[node] = append(pending[node], newMsgs...)
				}
			}
			pendingMu.Unlock()
		}

		return nil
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

		log.Printf("All nodes sorted: %v", allNodes)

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

		log.Printf("neighbors %v: ", neighbors)

		return n.Reply(msg, map[string]any{
			"type": "topology_ok",
		})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
