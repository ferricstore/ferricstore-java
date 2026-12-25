package com.ferricstore.examples;

import com.ferricstore.CreateOptions;
import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.Outcomes;
import com.ferricstore.Workflow;
import com.ferricstore.WorkflowClient;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

/**
 * Stores a customer profile once and gives a Flow a reference to it instead of a copy.
 *
 * <p>Useful when many Flows need the same large value. They must be in the value's partition.
 */
public final class ValueRefsExample {
    private static final System.Logger LOG = System.getLogger(ValueRefsExample.class.getName());

    private static final String PARTITION = "accounts";

    private ValueRefsExample() {}

    public static void main(String[] args) {
        String url = System.getenv().getOrDefault("FERRICSTORE_URL", "ferric://127.0.0.1:6388");
        try (FerricStoreClient client = FerricStoreClient.connect(url, new JsonCodec())) {
            Map<String, Object> storedValue =
                    client.valuePut(
                            Map.of("plan", "enterprise", "userId", "user-1"),
                            null,
                            null,
                            PARTITION,
                            3_600_000L);
            Object rawRef = storedValue.get("ref");
            if (rawRef == null) {
                throw new IllegalStateException("FLOW.VALUE.PUT response did not include ref");
            }
            String profileRef =
                    rawRef instanceof byte[] bytes
                            ? new String(bytes, StandardCharsets.UTF_8)
                            : String.valueOf(rawRef);

            Workflow account = new WorkflowClient(client).workflow("account", "hydrate");
            account.state(
                    "hydrate", ctx -> Outcomes.complete(Map.of("profile", ctx.value("profile"))));

            String id = "account-" + System.currentTimeMillis();
            client.create(
                    CreateOptions.builder(id, "account")
                            .state("hydrate")
                            .partitionKey(PARTITION)
                            .idempotent(true)
                            .valueRef("profile", profileRef)
                            .build());

            LOG.log(
                    System.Logger.Level.INFO,
                    "{0}",
                    account.worker("account-worker-1", List.of("hydrate"))
                            .partitionKey(PARTITION)
                            .runOnce());
        }
    }
}
