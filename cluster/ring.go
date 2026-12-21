// Package cluster provides consistent hashing and a single-writer quorum coordinator.
package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"strconv"
)

type Token struct {
	Position uint32
	Node     string
}
type Ring []Token

func Hash(key string) uint32 { h := sha256.Sum256([]byte(key)); return binary.BigEndian.Uint32(h[:4]) }

// NewRing assigns stable virtual positions independent of membership order.
func NewRing(nodes []string, virtual int) Ring {
	var r Ring
	for _, n := range nodes {
		for i := 0; i < virtual; i++ {
			r = append(r, Token{Hash(n + "#" + strconv.Itoa(i)), n})
		}
	}
	sort.Slice(r, func(i, j int) bool {
		if r[i].Position == r[j].Position {
			return r[i].Node < r[j].Node
		}
		return r[i].Position < r[j].Position
	})
	return r
}

// Owners walks clockwise, skipping duplicate physical nodes.
func (r Ring) Owners(key string, count int) []string {
	h := Hash(key)
	start := sort.Search(len(r), func(i int) bool { return r[i].Position >= h })
	var out []string
	seen := map[string]bool{}
	for i := 0; i < len(r) && len(out) < count; i++ {
		n := r[(start+i)%len(r)].Node
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	return out
}
