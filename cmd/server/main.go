package main

import (
	"context"
	"encoding/json"
	"flag"
	"github.com/YeshwanthRajSelvaraj/shardkv/api"
	"github.com/YeshwanthRajSelvaraj/shardkv/cluster"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"
)

type server struct {
	api.UnimplementedReplicaServer
	mem cluster.Memory
}

func (s *server) Read(ctx context.Context, k *api.Key) (*api.Record, error) {
	r, e := s.mem.Read(ctx, k.Key)
	return &api.Record{Key: k.Key, Value: r.Value, Version: r.Version}, e
}
func (s *server) Apply(ctx context.Context, k *api.Record) (*api.Record, error) {
	r, e := s.mem.Apply(ctx, k.Key, cluster.Record{Value: k.Value, Version: k.Version})
	return &api.Record{Key: k.Key, Value: r.Value, Version: r.Version}, e
}

type remote struct{ client api.ReplicaClient }

func unpack(r *api.Record, err error) (cluster.Record, error) {
	return cluster.Record{Value: r.GetValue(), Version: r.GetVersion()}, err
}
func (r remote) Read(ctx context.Context, k string) (cluster.Record, error) {
	return unpack(r.client.Read(ctx, &api.Key{Key: k}))
}
func (r remote) Apply(ctx context.Context, k string, v cluster.Record) (cluster.Record, error) {
	return unpack(r.client.Apply(ctx, &api.Record{Key: k, Value: v.Value, Version: v.Version}))
}

func handler(c *cluster.Coordinator) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		var value *string
		switch r.Method {
		case "PUT":
			b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 65536))
			if err != nil {
				http.Error(w, "invalid or oversized body", 413)
				return
			}
			s := string(b)
			value = &s
		case "GET":
		default:
			w.Header().Set("Allow", "GET, PUT")
			http.Error(w, "use GET or PUT", 405)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		result, err := c.Do(ctx, r.PathValue("key"), value)
		if err != nil {
			http.Error(w, "quorum unavailable; write outcome unknown", 503)
			return
		}
		if result.Version == 0 {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(result)
	})
	return mux
}
func main() {
	listen := flag.String("listen", "127.0.0.1:9001", "bind address")
	peers := flag.String("peers", "", "comma-separated replica addresses, enables HTTP coordinator")
	flag.Parse()
	if *peers == "" {
		l, e := net.Listen("tcp", *listen)
		if e != nil {
			log.Fatal(e)
		}
		s := grpc.NewServer()
		api.RegisterReplicaServer(s, &server{})
		log.Fatal(s.Serve(l))
	}
	nodes := strings.Split(*peers, ",")
	c := &cluster.Coordinator{Ring: cluster.NewRing(nodes, 128), Peers: map[string]cluster.Replica{}}
	for _, addr := range nodes {
		if addr == "" || c.Peers[addr] != nil {
			log.Fatal("expected distinct replica addresses")
		}
		conn, e := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if e != nil {
			log.Fatal(e)
		}
		c.Peers[addr] = remote{api.NewReplicaClient(conn)}
	}
	if len(nodes) < 3 {
		log.Fatal("at least three replicas required")
	}
	s := http.Server{Addr: *listen, Handler: handler(c), ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second}
	log.Fatal(s.ListenAndServe())
}
