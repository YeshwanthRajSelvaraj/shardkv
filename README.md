# ShardKV

**[Open the replica lab](https://yeshwanthrajselvaraj.github.io/shardkv/)** | [Run a cluster](#run-a-cluster) | [Benchmarks](#benchmarks) | [Failure tests](smoke.py)

A distributed in-memory key-value store written in Go. Each key maps to three distinct replicas. A single coordinator assigns versions, requires two acknowledgments and repairs stale copies during reads.

**Try a failure in 30 seconds.** Open the lab and take one green owner offline. Change the value to `latte` and press **PUT**. Two replicas advance to version 2. Bring the missing owner online, then press **GET**. Its copy catches up to version 2. Take two owners offline to see a quorum failure.

The [browser lab](cmd/lab/main_js.go) compiles the same [routing and coordination code](cluster) to WebAssembly. It simulates outages in memory on five nodes. The native server uses separate processes and real gRPC calls.

## Preview from a fresh clone

Use Git and Python 3.8+ for this local preview. Substitute `python3` or `py` if needed.

```sh
git clone https://github.com/YeshwanthRajSelvaraj/shardkv.git
cd shardkv
python -m http.server 8789 --bind 127.0.0.1 --directory docs
```

Open [localhost:8789](http://127.0.0.1:8789/). Use **Take offline** on one owner, write a new value, bring that owner back and press **GET**. The included `lab.wasm` runs the Go coordinator in your browser. For real gRPC transport, use the cluster instructions below. Stop the preview with Ctrl+C.

## Architecture

```mermaid
flowchart LR
    Client -->|HTTP PUT or GET| G[Go coordinator]
    G --> R[Consistent hash ring]
    R -->|Three distinct owners| Q[Parallel gRPC calls]
    Q --> A[Replica A]
    Q --> B[Replica B]
    Q --> C[Replica C]
    A --> V[Count replies and compare versions]
    B --> V
    C --> V
    V -->|At least two replies| OK[Success]
    V -->|Fewer than two| Fail[HTTP 503]
```

- **Placement.** [The ring](cluster/ring.go) sorts 128 virtual tokens per physical node. A binary search finds the first token clockwise from the key. The walk skips repeated owners and wraps at the end.
- **Membership experiment.** Adding a fourth node moved **2,545 of 10,000** primary assignments. Every moved key landed on the new node. [TestJoin](cluster/store_test.go) checks placement only. Live data migration is outside this implementation.
- **Coordination.** [The gateway](cmd/server/main.go) serializes operations and fans out requests concurrently within each operation. It waits for every response or RPC deadline before evaluating quorum. A slow replica can affect latency even if two others are healthy.
- **Version selection.** A replica accepts only newer versions. Reads choose the maximum version from successful replies and attempt to repair responding replicas that have older copies.

### What happens when a node returns?

```mermaid
sequenceDiagram
    participant G as Coordinator
    participant A as Owner A
    participant B as Owner B
    participant C as Owner C
    G->>A: Apply v2
    G->>B: Apply v2
    G--xC: Offline
    Note over G,B: Two acknowledgments satisfy PUT
    Note over C: Owner C returns with v1
    G->>A: Read
    G->>B: Read
    G->>C: Read
    A-->>G: v2
    B-->>G: v2
    C-->>G: v1
    G->>C: Apply v2
    C-->>G: Repaired
```

## Run a cluster

Docker Compose starts four replicas and one HTTP gateway. The gateway listens on localhost. Allow a moment for the replicas to start.

```sh
docker compose up --build -d
curl -X PUT http://127.0.0.1:8080/kv/cart -d espresso
curl http://127.0.0.1:8080/kv/cart
docker compose down
```

PUT accepts a raw UTF-8 value up to 64 KiB. GET returns 404 for a missing key. A successful response includes the value, version, number of replies and number of repairs.

```json
{"Value":"espresso","Version":1,"Replies":3,"Repaired":0}
```

### Verify without Docker

Use Go 1.26.4 and Python 3.9+ with localhost ports 19320 through 19323 available. On Windows use `shardkv.exe` as the output name.

```sh
go test -v ./...
go vet ./...
go build -o shardkv ./cmd/server
python smoke.py
```

The [integration test](smoke.py) starts a gateway and three replicas, writes a value, stops a replica, writes again, restarts the replica and checks read repair. It then stops two replicas and checks for HTTP 503. The test shuts down its child processes on exit.

## Benchmarks

Go 1.26.4 on Windows amd64, Intel Core i5-1135G7. Each row reports the median of three Go benchmark runs and the range of their per-operation averages. [Raw results](bench.txt)

| Operation | Median | Range | Bytes/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: |
| Find three owners | 361.6 ns | 358.3-525.5 ns | 64 | 1 |
| Replicated PUT | 7.87 us | 7.81-9.22 us | 688 | 7 |
| Replicated GET | 31.75 us | 8.06-37.92 us | 1,088 | 10 |

```sh
go test ./cluster -bench=Benchmark -benchmem -count=3
```

The benchmarks reuse one key and three healthy in-memory replicas with 128 tokens each. They exclude HTTP, gRPC and disk I/O. GET varied considerably between runs. Use the script above to measure your machine before drawing comparisons.

## Design limits

This project explores replication on a trusted local network. The native transport uses plaintext gRPC and has no authentication. Keep it on a private development network.

- Replica memory and the coordinator version counter are volatile. Restart the cluster together if the coordinator is lost. A coordinator restart alone can cause version conflicts.
- A failed PUT can leave a partial write that a subsequent read observes and propagates. Quorums here provide overlap without consensus or atomic rollback.
- Membership is static. There is no automatic rebalancing, leader election or background repair. A restarted replica recovers a key only when that key is read from a surviving copy.

## Rebuild the browser lab

```sh
GOOS=js GOARCH=wasm go build -trimpath -o docs/lab.wasm ./cmd/lab
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" docs/
python -m http.server 8789 --bind 127.0.0.1 --directory docs
```

Open [localhost:8789](http://127.0.0.1:8789/). The bundled Go runtime helper is distributed under the [Go license](docs/GO-LICENSE.txt).

---

If you find this project useful, please consider giving it a ⭐ star!
