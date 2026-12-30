# Java SDK benchmarks

The workflow benchmark drives the public SDK API against a real Rust `ferricstore2` (`v0.2.17`)
node. Both Java 17 and Java 21 run the same code path over native TCP or HTTP/1.1 (`json` or
`msgpack`).

Always record the Java SDK commit, `ferricstore2` version, Java version, host CPU, server shard
count, transport and HTTP format, exact command, and whether the data directory was clean. Do not
compare results from a dirty or concurrently used server.

## Workflow benchmark

The workflow benchmark matches the Python SDK's default live state-machine shape: 10,000 flows,
three states, 16 workers, four producers, 16 automatic partitions, 500-item create and claim
batches, 32 in-flight create batches, no payload, and atomic per-shard many-item mutations. Every
generated flow uses priority 0, so claims explicitly target priority 0 instead of scanning unused
priority indexes. It runs the real `FLOW.CREATE`, `FLOW.CLAIM_DUE`, `FLOW.TRANSITION_MANY`,
`FLOW.COMPLETE_MANY`, and sampled `FLOW.GET` lifecycle. A run fails unless all 10,000 flows complete,
exactly 30,000 state actions are claimed, and every sampled record is terminal.

Start a local `ferricstore2` node (for example with `scripts/ensure-ferricstore2.sh`) and run a
single native or HTTP/1.1 pass:

```bash
"$(scripts/ensure-ferricstore2.sh)" --data-dir /tmp/ferricstore2-bench --host 127.0.0.1 --port 6388
mise run benchmark:workflow:tcp:java21

FERRICSTORE_HTTP_URL=https://127.0.0.1:8080 \
FERRICSTORE_USERNAME=sdk-http \
FERRICSTORE_PASSWORD=sdk-http-secret \
mise run benchmark:workflow:http:java21
```

For a private CA, provide it through the JVM trust store, for example with
`JAVA_TOOL_OPTIONS=-Djavax.net.ssl.trustStore=/path/to/truststore.p12` and the corresponding
`javax.net.ssl.trustStorePassword` setting.

Atomic mutation mode is the throughput default because freshly claimed benchmark items are valid
and it exercises the server's true batched transition and completion apply paths. Use
`--mutation-mode independent` to benchmark per-item failure isolation instead; the JSON output
records the selected mode, and lower throughput is expected because the server must preserve an
individual result for every item.

The default topology deliberately mirrors the Python benchmark: four producer clients and separate
claim/apply clients per worker. To measure the native protocol's true one-socket multiplexing path,
run:

```bash
mise run benchmark:workflow:tcp:java21 -- \
  --producers 1 \
  --producer-connection-mode shared \
  --worker-connection-mode shared
```

## Isolated matrix runner

For regression-quality measurements, use the isolated matrix runner instead of selecting one short
sample:

```bash
mise run benchmark:workflow:matrix
```

It builds once and runs five independently isolated samples for each Java 17/21 native, HTTP/1.1
JSON, and HTTP/1.1 MessagePack scenario. Every sample starts a fresh `ferricstore2` (`v0.2.17`)
process with a clean temporary data directory and 16 shards, waits for readiness, performs an
excluded JVM warm-up, and then measures 10,000 flows. This keeps the storage state identical across
samples and prevents completed records from depressing later results. Every sample must create and
complete all workflows, claim exactly three actions per workflow, and pass sampled terminal-state
verification. The JSON artifacts include every run plus median, mean, min, max, standard deviation,
and coefficient of variation for throughput, CPU, and latency. Override the sample count with
`FERRICSTORE_BENCHMARK_SAMPLES=7`; benchmark options remain available after `--`, for example
`mise run benchmark:workflow:matrix -- --warmup-flows 5000`.

For a measurement-only Java Flight Recorder profile, start the recording after the excluded warm-up
instead of at JVM startup:

```bash
mise run benchmark:workflow:series:http:java21 -- \
  --http-format msgpack \
  --warmup-flows 5000 \
  --flows 50000 \
  --measurement-runs 1 \
  --jfr-file target/http-msgpack-measurement-only.jfr
```

The JSON result records the JFR path. This avoids attributing warm-up class loading and TLS setup to
the steady-state command path.

## Transport and encoding design notes

- **Native compact codecs**: Compatible homogeneous `FLOW.CREATE` pipelines use one compact
  `FLOW.CREATE_MANY` request with exact binary-safe semantics; unsupported option shapes retain the
  generic pipeline path. Independent claim workers and many-item mutations are routed across
  independent native lanes so request-ID multiplexing performs concurrent work on one socket.
  Compatible native `FLOW.COMPLETE_MANY` and `FLOW.TRANSITION_MANY` shapes also use compact request
  codecs, and `RETURN OK_ON_SUCCESS` avoids large unused record responses.
- **HTTP/1.1 JSON and MessagePack**: `ferricstore2` serves HTTP/1.1. Binary-safe JSON is the
  compatibility default; MessagePack (`HttpTransportOptions.builder().compact(true)` or
  `--http-format msgpack`) removes Base64 expansion and reduces client allocation and CPU on
  payload-heavy workloads.
- **Zero-copy request publishing and streaming decode**: HTTP responses use a binary-envelope-aware
  streaming decoder, immutable request buffers are published directly without extra JDK array
  copies, and compact claimed jobs reuse canonical immutable empty collections.
