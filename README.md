***

### One “ingester” service (Rust)

1. **Find a usable NYSE‑style market‑data API**
   - Pick a public financial API that offers:
     - Real‑time or near‑real‑time stock ticks or quotes (e.g., a broker‑provided WebSockets feed, or a financial‑data API with a live stream).  
     - Low‑latency WebSockets or binary format (not JSON polling every few seconds).  
   - Goal: something that pushes `symbol`, `price`, `volume`, `timestamp` events as they happen.

2. **Design the in‑memory state model in Rust**
   - Define a struct like:
     ```rust
     struct LatestTick {
         symbol: String,
         price: f64,
         size: u64,
         timestamp: i64,  // UNIX ns or ms
     }
     ```
   - Keep a global (or per‑thread) `HashMap<String, LatestTick>` that the ingester updates on every incoming tick.

3. **Write a gRPC ingester API (optional but nice)**
   - Define a protobuf service:
     - `UpdateTick(Symbol, Price, Size, Timestamp)`  
   - This lets you either:
     - Push ticks from an external process, or  
     - Run your WebSocket client *inside* the service and have it just update the in‑memory map.

4. **Connect to the NYSE‑style feed and update the map**
   - In Rust, write a WebSocket or async client that:
     - Connects to the feed.  
     - On each incoming tick, deserialises it into your `LatestTick` view and inserts/updates the `HashMap`.  
   - Aim for “never block the network loop” (async/`tokio` or `smol` is fine).

5. **(Optional) Add Kafka / Redpanda log**
   - Install a local Kafka or Redpanda instance.  
   - In the ingester, for each tick:
     - Push the raw message (or your tight protobuf) to a Kafka topic.  
   - This is for replay / testing later, not for latency‑critical reads.

6. **Add metrics and logging**
   - Log tick‑rate (ticks per second, lag vs exchange time).  
   - Expose a simple metrics endpoint (e.g., Prometheus‑style `/metrics`) so you can see how fast ticks are flowing in.

***

### One “view” / “query” service (Rust)

1. **Exposes a gRPC service for latest prices**
   - Define a protobuf service:
     ```protobuf
     service PriceView {
         rpc GetLatestPrice(GetLatestPriceRequest) returns (LatestTick);
         rpc SubscribeLatestPrice(SubscribeRequest) returns (stream LatestTick);
     }
     ```
   - Use `tonic` (Rust gRPC library) to implement this service.

2. **Just read the in‑memory state; no extra round‑trip**
   - The service:
     - Stores a reference to the shared `HashMap<String, LatestTick>` (e.g., inside an `Arc<Mutex<HashMap<…>>>` or `Arc<DashMap<…>>` for zero‑cost concurrent reads).  
     - On `GetLatestPrice`:
       - Looks up the symbol in the map.  
       - Returns the `LatestTick` proto.  
   - Important: no SQL query, no HTTP call to another service, no extra deserialisation on the critical path.

3. **Support streaming for viewers**
   - For `SubscribeLatestPrice`:
     - Accept a `symbol` and return a `tonic` streaming response.  
     - Internally, keep an async channel (e.g., `tokio::sync::broadcast`) where the ingester pushes new ticks for that symbol, and the stream forwards them to the client.  
   - This lets web / terminal UIs watch a symbol in real time.

4. **Use zero‑copy or minimal‑copy deserialisation where possible**
   - For your protobuf messages, either:
     - Use plain `prost` (generated structs) and accept normal alloc‑copy, or  
     - For “extra credit”, experiment with:
       - `flatbuffers` with Rust (zero‑copy byte‑view) for the tick format, or  
       - `serde`‑style thin views over raw bytes if you control the feed format.  
   - This is where you can squeeze microseconds in the ingestion path.

5. **Expose a simple CLI / HTTP proxy on top**
   - Add a tiny CLI that calls `GetLatestPrice` and prints the current price for a symbol.  
   - (Optional) Add an HTTP/REST endpoint (e.g., `GET /latest/:symbol`) that internally calls the gRPC service and serves JSON for web UIs.

***

### Deployment stretch goals

- **Run both services in Docker (optional)**
  - `Dockerfile` for:
    - `ingester` (connects to NYSE‑style API + writes to `HashMap` + optionally Kafka).  
    - `query` (gRPC service reading `HashMap`).  
- **Benchmark latency end‑to‑end**
  - Time from:
    - Tick appearing in the feed → written to `HashMap` → served via `GetLatestPrice`.  
- **“same‑cloud‑region” feeling**
  - Run everything on the same machine at first, then if you want to go further, deploy on the cloud region physically closest to NY (e.g., `us‑east‑1`).


```markdown
## Testing and stress‑test plan

This system will be tested using a separate load‑generation tool that floods the backend from multiple pressure points where real‑time financial services often fail: burst volume, concurrent streams, and background ingestion load. The goal is to validate both correctness and latency stability under production‑like conditions.

### Stress‑test approach

- Use a dedicated load‑generation tool (e.g., `vegeta`, `k6`, or a custom gRPC client in Rust/Go) to:
  - Send a high‑rate stream of `GetLatestPrice` requests to the `view` service.  
  - Open many concurrent `SubscribeLatestPrice` streams across multiple symbols.  
- Configure the load tool to:
  - Ramp up gradually and then spike to maximum concurrent requests and streams.  
  - Run from the same machine first, then from a cloud‑region‑adjacent host to simulate real‑world latency.  

### Pressure points and scenarios

- **Ingestion‑only load**  
  - Start the NYSE‑style feed at high tick‑rate and monitor:
    - Time from tick arrival → in‑memory update → `/metrics`.  
    - Memory and CPU usage of the `ingester` service.  

- **Query‑only load**  
  - Disable the live feed and replay tick data (e.g., from a log) while sending a sustained wave of `GetLatestPrice` calls to the `view` service.  
  - Measure:
    - Median and tail latency (p95, p99) for responses.  
    - Throughput (queries per second).  

- **Mixed load (ingest + query + streaming)**  
  - Run the feed at high tick‑rate while:
    - Simultaneously sending `GetLatestPrice` queries.  
    - Keeping thousands of long‑lived `SubscribeLatestPrice` streams open.  
  - Check:
    - Whether streams stay alive without dropping.  
    - Whether the ingester can keep up without backpressure overwhelming the service.  

- **Resource‑starvation tests**  
  - Run experiments under constrained resources:
    - Limited CPU (e.g., pin to few cores).  
    - Limited memory or high garbage‑pressure environments.  
  - Observe:
    - Latency degradation.  
    - Whether the system degrades “gracefully” (e.g., queues instead of crashes).  

### Correctness and observability

- Alongside latency, confirm:
  - No symbol overwrite bugs (e.g., symbol `AAPL` never shows data from `GOOGL`).  
  - Streaming clients see every tick exactly once (within the bounds of the feed’s guarantees).  
- Use the `/metrics` endpoint and logs to:
  - Track tick‑rate vs query‑rate.  
  - Correlate spikes in load with latency or error‑rate changes.  
```