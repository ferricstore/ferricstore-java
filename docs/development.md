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

```bash
docker compose up -d ferricstore
scripts/wait-for-ferricstore.sh
mise run integration:java17
mise run integration:java21
docker compose down -v
```

The server listens on `ferric://127.0.0.1:6388`. The same tests run on both Java versions. One of them blocks one lane and proves that the other lanes of the same connection go on.

### Over HTTP

The same commands over HTTPS, signed in as an ACL user:

```bash
mise run integration:http:java17
mise run integration:http:java21
```

Or one combination, with an image of your choice:

```bash
FERRICSTORE_IMAGE=quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d \
  scripts/run-http-integration.sh
```

The script starts the server with a certificate authority made for this run, and gives the tests `FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD` and `FERRICSTORE_CA_FILE`. It checks that nobody gets in without a password, and that a user with fewer rights cannot run `SET`. Then 32 threads share one client for 1,024 rounds, which proves that every answer reaches the right caller, and 16 requests that wait on the server are under way at the same time. Tests that need a connection of their own, such as transactions, run in the native job only.

### Before a release

Java 17 and 21, native and HTTP, against the server version that is about to be released:

```bash
FERRICSTORE_CANDIDATE_IMAGE=ferricstore-sdk-integration:local \
  mise run integration:candidate
```

## Documentation

- **Every public item needs a comment.** `mise run quality` runs javadoc's own check over the three published modules and fails when one is missing.
- **Every example is compiled** by `DocumentationExamplesTest`, in comments and in `docs/`, as part of `mise run test`. An example with its own imports is compiled as it is. A shorter one gets common imports and a few names, such as `client`, from `ExampleNames.java`.
- **The examples in the guides also run**, against a real node, when `FERRICSTORE_BINARY` names one:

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

`mise run benchmark:tcp` and `mise run benchmark:http` measure key-value commands, `mise run benchmark:workflow:tcp` and `mise run benchmark:workflow:http` a workflow with 10,000 Flows. What they do, how to repeat them and the numbers so far are in [benchmark.md](benchmark.md).
