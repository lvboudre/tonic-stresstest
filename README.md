# tonic-stresstest

A gRPC/HTTP2 traffic generator built with `tonic`.

- Server binary: `tonic-stresstest`
- Client binary: `client`
- Streaming endpoint: server-streaming RPC that emits `TrafficChunk` payloads

## Features

- HTTP/2 gRPC streaming
- Fixed-size or variable-size payloads
- Variable mode uses truncated exponential distribution
- Configurable bitrate (`bps/kbps/mbps/gbps/tbps`) and optional target messages/sec
- Saturation mode (send as fast as possible)
- Optional zstd compression on client
- Multi-subscription client over one shared connection
- Live server metrics panel (active subscriptions, rate, message rate, totals)

## Build

```bash
cargo build
```

If your environment is offline and lockfile is already populated:

```bash
cargo build --offline
```

## Run

### Start server (default)

```bash
cargo run --bin tonic-stresstest
```

Default server behavior:

- listens on `0.0.0.0:9090`
- `bandwidth-mode=capped`
- `chunk-mode=fixed`
- `fixed-chunk-size=4kib`
- `rate-bps=100mbps`

### Start client (default)

```bash
cargo run --bin client
```

Default client behavior:

- connects to `http://127.0.0.1:9090`
- 1 subscription (`--concurrency 1`)
- reports aggregate throughput every second

## Server CLI

```text
--port <PORT>                          (default: 9090)
--rate-bps <RATE_BPS>                  (default: 100mbps)
--chunk-min <CHUNK_MIN>                (default: 500b)
--chunk-max <CHUNK_MAX>                (default: 11mib)
--chunk-mean <CHUNK_MEAN>              (default: 1kib)
--chunk-mode <fixed|variable>          (default: fixed)
--fixed-chunk-size <FIXED_CHUNK_SIZE>  (default: 4kib)
--bandwidth-mode <capped|saturate>     (default: capped)
--target-mps <TARGET_MPS>              (optional)
```

## Client CLI

```text
--target <TARGET>                              (default: http://127.0.0.1:9090)
--chunk-min <CHUNK_MIN>                        (default: 500b)
--chunk-max <CHUNK_MAX>                        (default: 11mib)
--chunk-mean <CHUNK_MEAN>                      (default: 1kib)
--interval-ms <INTERVAL_MS>                    (default: 0)
--max-messages <MAX_MESSAGES>                  (default: 0 = unbounded)
--report-interval-secs <REPORT_INTERVAL_SECS>  (default: 1)
--zstd                                          (flag)
--concurrency <CONCURRENCY>                    (default: 1)
```

## Modes

### `--bandwidth-mode capped`

Server applies pacing.

- If `--target-mps` is not set:
  - pace by `--rate-bps`
- If `--target-mps` is set:
  - pace by messages/sec
  - in `fixed` mode, fixed chunk size is derived from `rate_bps / (target_mps * 8)`
  - in `variable` mode, chunk sizes follow distribution; `rate-bps` is informational

### `--bandwidth-mode saturate`

No pacing cap. Server sends `fixed-chunk-size` as fast as possible.

- `--target-mps` is not supported in this mode.

### `--chunk-mode fixed`

Every message uses `--fixed-chunk-size`.

### `--chunk-mode variable`

Message size is sampled from truncated exponential distribution on `[chunk-min, chunk-max]` with expected mean `chunk-mean`.

## Per-connection balancing

When multiple subscriptions share the same TCP peer connection, capped pacing is split across those active subscriptions on that connection.

## Examples

### 1) Fixed 4 Gbps capped

```bash
cargo run --bin tonic-stresstest -- \
  --bandwidth-mode capped \
  --chunk-mode fixed \
  --rate-bps 4gbps \
  --fixed-chunk-size 256kib
```

### 2) Variable distribution, target message rate

```bash
cargo run --bin tonic-stresstest -- \
  --bandwidth-mode capped \
  --chunk-mode variable \
  --chunk-min 500b \
  --chunk-max 11mib \
  --chunk-mean 1kib \
  --target-mps 10000
```

### 3) Saturate bandwidth

```bash
cargo run --bin tonic-stresstest -- \
  --bandwidth-mode saturate \
  --chunk-mode fixed \
  --fixed-chunk-size 64kib
```

### 4) Client with 8 concurrent subscriptions over one shared connection

```bash
cargo run --bin client -- \
  --target http://127.0.0.1:9090 \
  --concurrency 8
```

### 5) Enable zstd on client

```bash
cargo run --bin client -- --zstd
```

## Throughput notes

If you struggle to reach high Gbps on localhost:

- use `--release`
- increase `--fixed-chunk-size` (for lower message overhead)
- disable zstd for raw transport tests
- try more than one client process/connection

