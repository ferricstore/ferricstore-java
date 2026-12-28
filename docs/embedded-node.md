# An embedded node

`ferricstore2` can run as a child process of your program: one binary, one data directory, no server to install or look after. It is used for desktop and command-line programs, for tests, and for services that are small today. Your program talks to it with this same SDK, so moving to a server of its own later changes the address and nothing else.

It serves the full Flow command set (queues, workflows, schedules, governance, and push subscriptions).

The SDK has no launcher of its own. Start the binary and read its port:

```java
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.QueueClient;
import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

public class EmbeddedFlows {
    public static void main(String[] args) throws IOException, InterruptedException {
        String binary = System.getenv().getOrDefault("FERRICSTORE_BINARY", "ferricstore2");
        Path data = args.length > 0 ? Path.of(args[0]) : Files.createTempDirectory("flows");
        Process node = new ProcessBuilder(binary, "--host", "127.0.0.1", "--port", "0",
                        "--data-dir", data.toString(), "--stop-with-stdin", "true")
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        try (BufferedReader output = node.inputReader()) {
            String ready = output.readLine(); // READY port=53124 shards=8
            if (ready == null) {
                throw new IOException("the node did not start, see the error above");
            }
            String port = ready.replaceFirst("^READY port=(\\d+).*", "$1");
            try (FerricStoreClient client =
                    FerricStoreClient.connect("ferric://127.0.0.1:" + port, new JsonCodec())) {
                new QueueClient(client).queue("send-email").enqueue("welcome-ann", "ann@example.com");
                System.out.println(client.get("welcome-ann", null).state());
            }
        } finally {
            node.getOutputStream().close(); // the node stops when its standard input closes
            node.waitFor();
        }
    }
}
```

| Flag | Why |
| --- | --- |
| `--host 127.0.0.1` | only this machine reaches it |
| `--port 0` | the system picks a free port, so two programs never collide |
| `--data-dir` | where the Flows are kept, between runs too. One node for each directory: a second one ends with an error |
| `--stop-with-stdin true` | the node stops when its standard input closes, so it cannot outlive your program, however that ends |

The node takes commands from the moment it prints `READY`. Its log goes to standard error. If it ends before that line, the reason is the last thing it wrote there.

Closing its input stops the node at once, and nothing that was answered is lost: a write is on disk before its answer.

## Get the binary

The [releases page](https://github.com/ferricstore/ferricstore2/releases) has it for Linux and macOS, each for x64 and arm64. The npm package `@ferricstore/ferricstore2` brings the same binary. Ship it with your program, or put it on the `PATH`.

## In tests

Start one node for a test class or for the whole test run, in a temporary directory, and use another partition or another id for each test. [Testing](testing.md) has the code for it, and shows how to test tomorrow's reminder without waiting a day.

## Settings worth knowing

- `--shards` is how many threads serve Flows: one for each CPU unless you say so, 16 at most. A small program is fine with 1 or 2.
- `--max-memory` is how many bytes the node may use: all of the machine's or container's unless you say so. Give it a part when it shares that with your program. Near the limit it refuses new Flows with an `OverloadedException` and goes on with those it has. On macOS the node cannot tell how much it uses, and refuses nothing for it.
- `--min-free-disk` is how many bytes of the disk to leave free. Below that it refuses new Flows in the same way, on every system; `0` turns this off.
- `--client-clock true` makes the node take the time from your `nowMs`. Only for tests that need a fixed clock.
- `--http-enabled true --http-port 0` adds HTTP, so `curl` works on the same node.

`ferricstore2 --help` lists the rest.
