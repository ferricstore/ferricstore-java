package com.ferricstore.examples;

import com.ferricstore.FerricStoreClient;
import com.ferricstore.FlowRecord;
import com.ferricstore.JsonCodec;
import com.ferricstore.Outcomes;
import com.ferricstore.Queue;
import com.ferricstore.QueueClient;
import com.ferricstore.Workflow;
import com.ferricstore.WorkflowClient;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Documents of about 500 KB go through a queue and a workflow as ordinary payloads.
 *
 * <p>Reads return payloads inline up to 64 KiB and the server keeps larger ones on disk. Workers
 * and workflow handlers still get the whole payload: a claim fetches the large ones by reference in
 * one extra request per batch.
 */
public final class LargePayloadsExample {
    private static final System.Logger LOG = System.getLogger(LargePayloadsExample.class.getName());

    private LargePayloadsExample() {}

    /** A document of {@code size} characters, well above the 64 KiB inline limit. */
    public static Map<String, Object> document(String name, int size) {
        String body = "lorem ipsum ".repeat(size / 12 + 1).substring(0, size);
        return Map.of("name", name, "body", body);
    }

    /** Indexes documents through a queue; returns each document's word count by id. */
    public static Map<String, Integer> indexDocuments(
            FerricStoreClient client, String queueName, Map<String, Map<String, Object>> docs) {
        Queue queue = new QueueClient(client).queue(queueName);
        docs.forEach(queue::enqueue);
        Map<String, Integer> words = new ConcurrentHashMap<>();
        for (int round = 0; round < 10 && words.size() < docs.size(); round++) {
            queue.worker("indexer-1")
                    .batchSize(10)
                    .runOnce(
                            job -> {
                                // job.payload() is the whole document, even at 500 KB.
                                String body = (String) ((Map<?, ?>) job.payload()).get("body");
                                int count = body.split(" ").length;
                                words.put(job.id(), count);
                                return Map.of("words", count);
                            });
        }
        return words;
    }

    /** Runs one document through a two-state workflow; every handler sees the whole payload. */
    public static Map<String, Object> summarizeDocument(
            FerricStoreClient client, String type, String id, Map<String, Object> doc) {
        Map<String, Object> summary = new ConcurrentHashMap<>();
        Workflow summaries = new WorkflowClient(client).workflow(type, "received");
        summaries.state("received", ctx -> Outcomes.transition("summarized"));
        summaries.state(
                "summarized",
                ctx -> {
                    Map<?, ?> payload = (Map<?, ?>) ctx.payload();
                    summary.put("name", payload.get("name"));
                    summary.put("bytes", ((String) payload.get("body")).length());
                    return Outcomes.complete(summary);
                });
        summaries.start(id, doc);
        for (int round = 0; round < 10 && summary.isEmpty(); round++) {
            summaries.worker("summarizer-1", List.of("received", "summarized")).runOnce();
        }
        return summary;
    }

    /** Reads a large payload outside a worker: a read names it, and valueMGet reads it. */
    public static Object readLargePayload(FerricStoreClient client, String id) {
        FlowRecord record = client.get(id, null);
        if (record.payload() != null || record.payloadRef() == null) {
            return record.payload();
        }
        return client.valueMGet(List.of(record.payloadRef()), 16L * 1024 * 1024).get(0);
    }

    public static void main(String[] args) {
        String url = System.getenv().getOrDefault("FERRICSTORE_URL", "ferric://127.0.0.1:6388");
        try (FerricStoreClient client = FerricStoreClient.connect(url, new JsonCodec())) {
            Map<String, Integer> words =
                    indexDocuments(
                            client,
                            "index-documents",
                            Map.of(
                                    "doc-1", document("handbook.txt", 500_000),
                                    "doc-2", document("notes.txt", 200_000)));
            LOG.log(System.Logger.Level.INFO, "indexed {0}", words);
            Map<String, Object> summary =
                    summarizeDocument(
                            client, "summarize-document", "doc-3", document("report.txt", 500_000));
            LOG.log(System.Logger.Level.INFO, "summarized {0}", summary);
            Object doc = readLargePayload(client, "doc-1");
            LOG.log(System.Logger.Level.INFO, "doc-1 read by reference: {0}", doc != null);
        }
    }
}
