package cluster

import (
	"context"
	"errors"
	"sync"
)

type Record struct {
	Value   string
	Version uint64
}
type Replica interface {
	Read(context.Context, string) (Record, error)
	Apply(context.Context, string, Record) (Record, error)
}
type Memory struct {
	mu   sync.RWMutex
	data map[string]Record
}

func (m *Memory) Read(ctx context.Context, k string) (Record, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.data[k], ctx.Err()
}
func (m *Memory) Apply(ctx context.Context, k string, v Record) (Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Record{}, err
	}
	if m.data == nil {
		m.data = map[string]Record{}
	}
	if v.Version > m.data[k].Version {
		m.data[k] = v
	}
	return m.data[k], nil
}

var ErrQuorum = errors.New("fewer than two replicas acknowledged")

type Coordinator struct {
	Ring    Ring
	Peers   map[string]Replica
	mu      sync.Mutex
	version uint64
}
type Result struct {
	Record
	Replies  int
	Repaired int
}
type reply struct {
	node   string
	record Record
	err    error
}

// Do serializes operations. A nil value means GET. A failed write can be
// visible later because some replicas may have accepted it before timeout.
func (c *Coordinator) Do(ctx context.Context, key string, value *string) (Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	owners := c.Ring.Owners(key, 3)
	var result Result
	if value != nil {
		c.version++
		result.Record = Record{*value, c.version}
	}
	ch := make(chan reply, len(owners))
	for _, node := range owners {
		go func() {
			var r Record
			var err error
			if value == nil {
				r, err = c.Peers[node].Read(ctx, key)
			} else {
				r, err = c.Peers[node].Apply(ctx, key, result.Record)
				if err == nil && r != result.Record {
					err = errors.New("version conflict")
				}
			}
			ch <- reply{node, r, err}
		}()
	}
	var reads []reply
	for range owners {
		a := <-ch
		if a.err != nil {
			continue
		}
		result.Replies++
		if value == nil {
			reads = append(reads, a)
			if a.record.Version > result.Version {
				result.Record = a.record
			}
		}
	}
	if result.Replies < 2 {
		return result, ErrQuorum
	}
	for _, a := range reads {
		if a.record.Version < result.Version {
			if r, err := c.Peers[a.node].Apply(ctx, key, result.Record); err == nil && r == result.Record {
				result.Repaired++
			}
		}
	}
	return result, nil
}
