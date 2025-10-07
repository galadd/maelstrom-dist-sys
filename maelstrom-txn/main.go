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

	n.Handle("txn", func(msg maelstrom.Message) error {
		var body map[string]any
		if err := json.Unmarshal(msg.Body, &body); err != nil {
			return err
		}

		txn := body["txn"].([]any)
		result := make([]any, len(txn))

		for i, opAny := range txn {
			op := opAny.([]any)
			opType := op[0].(string)
			key := int(op[1].(float64))

			switch opType {
			case "r":
				var val int
				err := kv.ReadInto(ctx, fmt.Sprintf("key-%d", key), &val)
				if err != nil {
					val = 0
				}
				result[i] = []any{"r", key, val}
			case "w":
				val := int(op[2].(float64))
				if err := kv.Write(ctx, fmt.Sprintf("key-%d", key), val); err != nil {
					return err
				}
				result[i] = []any{"w", key, val}
			}
		}

		return n.Reply(msg, map[string]any{
			"type": "txn_ok",
			"txn":  result,
		})
	})

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
