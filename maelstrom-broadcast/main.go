package main

import (
	"encoding/json"
	"log"
	"slices"
	"sync"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()

	var messages []any
	var messagesMu sync.Mutex
	var neighbors []string

	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			messagesMu.Lock()
			currentMsgs := make([]any, len(messages))
			copy(currentMsgs, messages)
			messagesMu.Unlock()

			for _, neighbor := range neighbors {
				go func(dest string, msgs []any) {
					for _, msg := range msgs {
						n.Send(dest, map[string]any{
							"type":    "broadcast",
							"message": msg,
						})
					}
				}(neighbor, currentMsgs)
			}
		}
	}()

	n.Handle("broadcast", func(msg maelstrom.Message) error {
		// Unmarshal the message body as a loosely-typed map
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		message := body["message"]
		messagesMu.Lock()

		seen := false
		if slices.Contains(messages, message) {
			seen = true
		}

		if !seen {
			messages = append(messages, message)
			messagesMu.Unlock()

			for _, neighbor := range neighbors {
				n.Send(neighbor, map[string]any{
					"type":    "broadcast",
					"message": message,
				})
			}
		} else {
			messagesMu.Unlock()
		}

		response := map[string]any{
			"type": "broadcast_ok",
		}

		return n.Reply(msg, response)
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

		if nodeNeighbors, ok := topology[n.ID()]; ok {
			neighborsList := nodeNeighbors.([]any)
			neighbors = make([]string, len(neighborsList))
			for i, neighbor := range neighborsList {
				neighbors[i] = neighbor.(string)
			}
		}

		response := map[string]any{
			"type": "topology_ok",
		}

		return n.Reply(msg, response)
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
