# Working on the SDK

For people who change this repository. To use the SDK, begin with the [quickstart](quickstart.md). The rules for a change are in [CONTRIBUTING.md](../CONTRIBUTING.md).

## Build and test

```bash
mise install
mise run test
mise run test:java17
mise run quality
mise run coverage
```

`mise install` brings Java and Maven in the right versions. The SDK has to run on Java 17, and is built on Java 21.

`mise run coverage` fails when the core module has less than 80 % of its lines or 60 % of its branches tested. It writes a report for each module to `target/site/jacoco/`.

## Against a real server

Integration tests run against the pinned Rust `ferricstore2` (`v0.2.18`) binary. `scripts/ensure-ferricstore2.sh` uses `FERRICSTORE_BINARY` when set and executable, or downloads and SHA-256 verifies the `v0.2.18` release for your OS and architecture into `~/.cache/ferricstore2`.

```bash
mise run integration:java17
mise run integration:java21
```

Or run the native TCP runner directly:

```bash
scripts/run-native-integration.sh
```

The script starts an isolated `ferricstore2` node on `ferric://127.0.0.1:6388` with a temporary data directory and runs the full Flow, worker, push, big-payload, durable-step, concurrency, example, and documentation program integration suites. One test blocks a native lane with a waiting claim and proves that independent lanes on the same connection proceed without stalling.

### Over HTTP

The same Flow and concurrency suites over authenticated TLS HTTP/1.1 (`json` and `msgpack`):

```bash
mise run integration:http:java17
mise run integration:http:java21
```

Or run one wire format with a local binary:

```bash
FERRICSTORE_BINARY=/path/to/ferricstore2 \
  FERRICSTORE_HTTP_FORMAT=json \
  scripts/run-http-integration.sh
```

The script starts `ferricstore2` with an ephemeral certificate authority generated for this run, bootstraps ACL users via `POST /v1/commands`, and gives the tests `FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD`, and `FERRICSTORE_CA_FILE`. It checks that unauthenticated requests get HTTP 401 and that a restricted user gets `noperm` on `FLOW.CREATE`. Then 32 threads share one client for 1,024 concurrent Flow operations, proving every response reaches the right caller and every Flow is claimed once, and 16 blocking HTTP claims wait concurrently at the server. Tests that require a persistent native connection, such as push subscriptions and reconnect tests, run in the native job only.

### Before a release

Java 17 and 21, native and HTTP, against a candidate `ferricstore2` binary:

```bash
FERRICSTORE_CANDIDATE_BINARY=/path/to/ferricstore2 \
  mise run integration:candidate
```

## Documentation

- **Every public item needs a comment.** `mise run quality` runs javadoc's own check over the three published modules and fails when one is missing.
- **Every example is compiled** by `DocumentationExamplesTest`, in comments and in `docs/`, as part of `mise run test`. An example with its own imports is compiled as it is. A shorter one gets common imports and a few names, such as `client`, from `ExampleNames.java`.
- **The examples in the guides also run**, against a real `ferricstore2` node, as part of `scripts/run-native-integration.sh` or directly:

  ```bash
  FERRICSTORE_BINARY=/path/to/ferricstore2 mise exec -- mvn -B -pl ferricstore-examples -am \
    -Dtest=DocumentationProgramsTest -Dsurefire.failIfNoSpecifiedTests=false test
  ```

The API pages in `docs/api` are made at each release, and not by hand:

```bash
mise exec -- mvn -B -DskipTests javadoc:aggregate
rsync -a --delete target/reports/apidocs/ docs/api/
```

## Benchmarks

`mise run benchmark:workflow:tcp` and `mise run benchmark:workflow:http` measure a 10,000-Flow workflow against `ferricstore2`, and `mise run benchmark:workflow:matrix` runs an isolated Java 17/21 matrix. What they do and how to repeat them are in [benchmark.md](benchmark.md).
