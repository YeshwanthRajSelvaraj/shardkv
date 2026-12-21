//go:build js && wasm

package main

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/YeshwanthRajSelvaraj/shardkv/cluster"
	"syscall/js"
)

type node struct {
	cluster.Memory
	offline bool
}

func (n *node) Read(ctx context.Context, k string) (cluster.Record, error) {
	if n.offline {
		return cluster.Record{}, errors.New("offline")
	}
	return n.Memory.Read(ctx, k)
}
func (n *node) Apply(ctx context.Context, k string, v cluster.Record) (cluster.Record, error) {
	if n.offline {
		return cluster.Record{}, errors.New("offline")
	}
	return n.Memory.Apply(ctx, k, v)
}
func main() {
	names := []string{"A", "B", "C", "D", "E"}
	c := cluster.Coordinator{Ring: cluster.NewRing(names, 128), Peers: map[string]cluster.Replica{}}
	for _, id := range names {
		c.Peers[id] = &node{}
	}
	js.Global().Set("executeKV", js.FuncOf(func(this js.Value, args []js.Value) any {
		op, key, v := args[0].String(), args[1].String(), args[2].String()
		ctx := context.Background()
		if op == "toggle" {
			n := c.Peers[v].(*node)
			n.offline = !n.offline
		}
		var result cluster.Result
		var err error
		if op == "put" {
			result, err = c.Do(ctx, key, &v)
		} else if op == "get" {
			result, err = c.Do(ctx, key, nil)
		}
		state := map[string]any{}
		for id, p := range c.Peers {
			n := p.(*node)
			r, _ := n.Memory.Read(ctx, key)
			state[id] = map[string]any{"down": n.offline, "record": r}
		}
		data, _ := json.Marshal(map[string]any{"nodes": state, "owners": c.Ring.Owners(key, 3), "result": result, "failed": err != nil})
		return string(data)
	}))
	select {}
}
