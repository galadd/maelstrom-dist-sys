package main

import (
	"encoding/json"
	"log"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()
	logs := make(map[string][]any)
	var mu sync.RWMutex
	commitedOffsets := make(map[string]int)

	n.Handle("send", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		key := body["key"].(string)
		message := body["msg"]

		mu.Lock()

		offset := len(logs[key])

		logs[key] = append(logs[key], message)

		mu.Unlock()

		return n.Reply(msg, map[string]any{
			"type":   "send_ok",
			"offset": offset,
		})
	})

	n.Handle("poll", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		reqOffsets := body["offsets"].(map[string]any)

		mu.RLock()

		respMsgs := make(map[string][][]any)

		for key, from := range reqOffsets {
			log := logs[key]
			start := int(from.(float64))

			var messages [][]any
			for i := start; i < len(log); i++ {
				messages = append(messages, []any{i, log[i]})
			}

			respMsgs[key] = messages
		}

		mu.RUnlock()

		return n.Reply(msg, map[string]any{
			"type": "poll_ok",
			"msgs": respMsgs,
		})
	})

	n.Handle("commit_offsets", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		offsetsCommit := body["offsets"].(map[string]any)

		mu.Lock()
		for key, offsetPos := range offsetsCommit {
			offset := int(offsetPos.(float64))
			commitedOffsets[key] = offset
		}
		mu.Unlock()

		return n.Reply(msg, map[string]any{
			"type": "commit_offsets_ok",
		})
	})

	n.Handle("list_committed_offsets", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		keys := body["keys"].([]any)

		mu.RLock()
		respCommits := make(map[string]int)

		for _, keyInterface := range keys {
			key := keyInterface.(string)
			respCommits[key] = commitedOffsets[key]
		}
		mu.RUnlock()

		return n.Reply(msg, map[string]any{
			"type":    "list_committed_offsets_ok",
			"offsets": respCommits,
		})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
