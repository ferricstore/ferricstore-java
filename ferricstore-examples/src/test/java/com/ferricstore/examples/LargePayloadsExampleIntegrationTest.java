package com.ferricstore.examples;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Runs the documented large-payload example against a live server. */
final class LargePayloadsExampleIntegrationTest {
    @Test
    void indexesSummarizesAndReadsDocumentsOfAbout500Kb() {
        assumeTrue(
                "1".equals(System.getenv("FERRICSTORE_INTEGRATION")),
                "set FERRICSTORE_INTEGRATION=1 to run local FerricStore integration tests");
        String url = System.getenv().getOrDefault("FERRICSTORE_URL", "ferric://127.0.0.1:6388");
        try (FerricStoreClient client = FerricStoreClient.connect(url, new JsonCodec())) {
            String run = UUID.randomUUID().toString();
            Map<String, Map<String, Object>> docs =
                    Map.of(
                            "java-example:doc-1:" + run,
                                    LargePayloadsExample.document("handbook.txt", 500_000),
                            "java-example:doc-2:" + run,
                                    LargePayloadsExample.document("notes.txt", 200_000),
                            "java-example:doc-3:" + run,
                                    LargePayloadsExample.document("memo.txt", 2_000));

            Map<String, Integer> words =
                    LargePayloadsExample.indexDocuments(client, "java-example-index-" + run, docs);
            assertEquals(docs.size(), words.size());
            assertEquals(83_334, words.get("java-example:doc-1:" + run));

            Map<String, Object> summary =
                    LargePayloadsExample.summarizeDocument(
                            client,
                            "java-example-summary-" + run,
                            "java-example:summary:" + run,
                            LargePayloadsExample.document("report.txt", 500_000));
            assertEquals(Map.of("name", "report.txt", "bytes", 500_000), summary);

            assertEquals(
                    docs.get("java-example:doc-1:" + run),
                    LargePayloadsExample.readLargePayload(client, "java-example:doc-1:" + run));
        }
    }
}
