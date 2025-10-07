package main

import (
	"context"
	"encoding/json"
	"log"
	"sync"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()
	kv := maelstrom.NewLinKV(n)
	ctx := context.Background()

	logs := make(map[string][]any)
	offsets := make(map[string]int)
	var mu sync.RWMutex

	getLeader := func(key string) string {
		nodeIDs := n.NodeIDs()
		hash := int(key[0]) % len(nodeIDs)
		return nodeIDs[hash]
	}

	isLeader := func(key string) bool {
		return getLeader(key) == n.ID()
	}

	n.Handle("send", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		key := body["key"].(string)
		message := body["msg"]

		if !isLeader(key) {
			leader := getLeader(key)
			resp, err := n.SyncRPC(ctx, leader, body)
			if err != nil {
				return err
			}

			var respBody map[string]any
			if err := json.Unmarshal(resp.Body, &respBody); err != nil {
				return err
			}

			return n.Reply(msg, respBody)
		}

		mu.Lock()
		offset := offsets[key]
		logs[key] = append(logs[key], message)
		offsets[key]++
		mu.Unlock()

		for _, nodeID := range n.NodeIDs() {
			if nodeID != n.ID() {
				go n.Send(nodeID, map[string]any{
					"type":   "replicate",
					"key":    key,
					"offset": offset,
					"msg":    message,
				})
			}
		}

		return n.Reply(msg, map[string]any{
			"type":   "send_ok",
			"offset": offset,
		})
	})

	n.Handle("replicate", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		key := body["key"].(string)
		offset := int(body["offset"].(float64))
		message := body["msg"]

		mu.Lock()
		for len(logs[key]) <= offset {
			logs[key] = append(logs[key], nil)
		}
		logs[key][offset] = message

		if offsets[key] <= offset {
			offsets[key] = offset + 1
		}
		mu.Unlock()

		return nil
	})

	n.Handle("poll", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		reqOffsets := body["offsets"].(map[string]any)
		respMsgs := make(map[string][][]any)

		mu.RLock()
		for key, from := range reqOffsets {
			start := int(from.(float64))
			logForKey := logs[key]

			var messages [][]any
			for i := start; i < len(logForKey); i++ {
				if logForKey[i] != nil {
					messages = append(messages, []any{i, logForKey[i]})
				}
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

		for key, offsetPos := range offsetsCommit {
			offset := int(offsetPos.(float64))
			commitKey := "commit-" + key
			kv.Write(ctx, commitKey, offset)
		}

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

		respCommits := make(map[string]int)

		for _, keyInterface := range keys {
			key := keyInterface.(string)
			commitKey := "commit-" + key

			var offset int
			err := kv.ReadInto(ctx, commitKey, &offset)
			if err == nil {
				respCommits[key] = offset
			}
		}

		return n.Reply(msg, map[string]any{
			"type":    "list_committed_offsets_ok",
			"offsets": respCommits,
		})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
