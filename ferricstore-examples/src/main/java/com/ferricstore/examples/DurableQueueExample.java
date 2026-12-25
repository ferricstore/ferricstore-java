package com.ferricstore.examples;

import com.ferricstore.FerricStoreClient;
import com.ferricstore.JsonCodec;
import com.ferricstore.Queue;
import com.ferricstore.QueueClient;
import com.ferricstore.QueueWorkerResult;
import java.util.Map;

/**
 * Makes one thumbnail with a queue: puts a Flow in it, runs a worker once, and prints the counts.
 *
 * <p>Start here when a job has one step. {@link OrderWorkflowExample} shows a job with several.
 */
public final class DurableQueueExample {
    private static final System.Logger LOG = System.getLogger(DurableQueueExample.class.getName());

    private DurableQueueExample() {}

    public static void main(String[] args) {
        String url = System.getenv().getOrDefault("FERRICSTORE_URL", "ferric://127.0.0.1:6388");
        try (FerricStoreClient client = FerricStoreClient.connect(url, new JsonCodec())) {
            Queue queue = new QueueClient(client).queue("thumbnail");
            String id = "thumbnail-" + System.currentTimeMillis();

            queue.enqueue(id, Map.of("imageId", "img-1", "size", "small"));

            QueueWorkerResult result =
                    queue.worker("thumbnail-worker-1")
                            .runOnce(job -> Map.of("generated", true, "jobId", job.id()));

            LOG.log(System.Logger.Level.INFO, "{0}", result);
        }
    }
}
