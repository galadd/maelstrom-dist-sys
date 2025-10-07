package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func main() {
	n := maelstrom.NewNode()
	kv := maelstrom.NewLinKV(n)
	ctx := context.Background()

	n.Handle("send", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		key := body["key"].(string)
		message := body["msg"]

		offsetKey := "offset-" + key

		for {
			var currentOffset int
			err := kv.ReadInto(ctx, offsetKey, &currentOffset)
			if err != nil {
				currentOffset = 0
			}

			err = kv.CompareAndSwap(ctx, offsetKey, currentOffset, currentOffset+1, true)
			if err == nil {
				messageKey := fmt.Sprintf("log-%s-%d", key, currentOffset)
				kv.Write(ctx, messageKey, message)

				return n.Reply(msg, map[string]any{
					"type":   "send_ok",
					"offset": currentOffset,
				})
			}
		}

	})

	n.Handle("poll", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		reqOffsets := body["offsets"].(map[string]any)
		respMsgs := make(map[string][][]any)

		for key, from := range reqOffsets {
			start := int(from.(float64))

			offsetKey := "offset-" + key
			var maxOffset int
			err := kv.ReadInto(ctx, offsetKey, &maxOffset)
			if err != nil {
				respMsgs[key] = [][]any{}
				continue
			}

			var messages [][]any
			for i := start; i < maxOffset; i++ {
				messageKey := fmt.Sprintf("log-%s-%d", key, i)
				var message any
				err := kv.ReadInto(ctx, messageKey, &message)
				if err == nil {
					messages = append(messages, []any{i, message})
				}
			}

			respMsgs[key] = messages
		}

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
			err := kv.ReadInto(ctx, commitKey, offset)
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
