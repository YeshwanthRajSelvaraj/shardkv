package cluster

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

type switchable struct {
	Memory
	down bool
}

func (s *switchable) Read(ctx context.Context, k string) (Record, error) {
	if s.down {
		return Record{}, errors.New("offline")
	}
	return s.Memory.Read(ctx, k)
}
func (s *switchable) Apply(ctx context.Context, k string, v Record) (Record, error) {
	if s.down {
		return Record{}, errors.New("offline")
	}
	return s.Memory.Apply(ctx, k, v)
}
func setup() *Coordinator {
	nodes := []string{"a", "b", "c"}
	c := &Coordinator{Ring: NewRing(nodes, 128), Peers: map[string]Replica{}}
	for _, n := range nodes {
		c.Peers[n] = &switchable{}
	}
	return c
}
func TestOwners(t *testing.T) {
	a := NewRing([]string{"a", "b", "c"}, 128)
	b := NewRing([]string{"c", "a", "b"}, 128)
	if !reflect.DeepEqual(a, b) || len(a.Owners("k", 4)) != 3 {
		t.Fatal("membership or deduplication")
	}
	if (Ring{{0, "a"}, {1, "b"}}).Owners("k", 1)[0] != "a" {
		t.Fatal("wrap")
	}
}
func TestJoin(t *testing.T) {
	a := NewRing([]string{"a", "b", "c"}, 128)
	b := NewRing([]string{"a", "b", "c", "d"}, 128)
	moved := 0
	for i := 0; i < 10000; i++ {
		k := fmt.Sprint(i)
		if n := b.Owners(k, 1)[0]; n != a.Owners(k, 1)[0] {
			if n != "d" {
				t.Fatal(n)
			}
			moved++
		}
	}
	if moved == 0 || moved == 10000 {
		t.Fatal(moved)
	}
	t.Logf("%d of 10000 primaries moved", moved)
}
func TestQuorumAndRepair(t *testing.T) {
	c := setup()
	a := c.Peers["a"].(*switchable)
	a.down = true
	v := "one"
	r, e := c.Do(t.Context(), "x", &v)
	if e != nil || r.Replies != 2 {
		t.Fatal(r, e)
	}
	a.down = false
	r, e = c.Do(t.Context(), "x", nil)
	if e != nil || r.Repaired != 1 || r.Value != v {
		t.Fatal(r, e)
	}
	if got, _ := a.Read(t.Context(), "x"); got != r.Record {
		t.Fatal(got)
	}
	a.down = true
	c.Peers["b"].(*switchable).down = true
	for _, p := range []*string{nil, &v} {
		if _, e = c.Do(t.Context(), "x", p); !errors.Is(e, ErrQuorum) {
			t.Fatal(e)
		}
	}
}
func TestStaleWrite(t *testing.T) {
	var m Memory
	m.Apply(t.Context(), "x", Record{"new", 2})
	r, _ := m.Apply(t.Context(), "x", Record{"old", 1})
	if r.Value != "new" {
		t.Fatal(r)
	}
}
func TestConcurrentWrites(t *testing.T) {
	c := setup()
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			s := fmt.Sprint(i)
			if _, e := c.Do(t.Context(), "key", &s); e != nil {
				t.Error(e)
			}
		})
	}
	wg.Wait()
	r, e := c.Do(t.Context(), "key", nil)
	if e != nil || r.Version != 100 {
		t.Fatal(r, e)
	}
}
func BenchmarkOwners(b *testing.B) {
	c := setup()
	for b.Loop() {
		c.Ring.Owners("cart:42", 3)
	}
}
func BenchmarkPut(b *testing.B) {
	c := setup()
	s := "value"
	ctx := b.Context()
	for b.Loop() {
		if _, err := c.Do(ctx, "cart:42", &s); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkGet(b *testing.B) {
	c := setup()
	s := "value"
	ctx := b.Context()
	c.Do(ctx, "cart:42", &s)
	for b.Loop() {
		if _, err := c.Do(ctx, "cart:42", nil); err != nil {
			b.Fatal(err)
		}
	}
}
