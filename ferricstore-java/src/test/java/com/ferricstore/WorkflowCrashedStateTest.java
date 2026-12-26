package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;

/** A claim for one state also brings Flows whose lease ran out in another one. */
final class WorkflowCrashedStateTest {
    private final List<String> ran = Collections.synchronizedList(new ArrayList<>());

    @Test
    void theHandlerOfTheStateTheFlowWasInRuns() {
        CrashedFlow commands = new CrashedFlow("ship");

        assertEquals(1, workflow(commands).worker("worker-1", List.of("charge", "ship")).runOnce());

        assertEquals(List.of("ship for ship"), ran);
        assertEquals(List.of("FLOW.COMPLETE"), commands.changes());
    }

    @Test
    void aFlowGoesBackToAStateThatTheWorkerDoesNotDo() {
        goesBackTo("ship");
        goesBackTo("elsewhere");
    }

    private void goesBackTo(String state) {
        CrashedFlow commands = new CrashedFlow(state);

        assertEquals(0, workflow(commands).worker("cashier-1", List.of("charge")).runOnce());

        assertEquals(List.of(), ran);
        assertEquals(List.of("FLOW.TRANSITION order-1 running " + state), commands.changes());
    }

    @Test
    void bothHoldWithoutBlockingAThread() {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            CrashedFlow own = new CrashedFlow("ship");
            assertEquals(
                    1,
                    workflow(own)
                            .worker("worker-1", List.of("charge", "ship"))
                            .runOnceAsync(pool)
                            .join());
            assertEquals(List.of("ship for ship"), ran);

            CrashedFlow other = new CrashedFlow("elsewhere");
            assertEquals(0, workflow(other).worker("worker-1", null).runOnceAsync(pool).join());
            assertEquals(List.of("ship for ship"), ran);
            assertEquals(List.of("FLOW.TRANSITION order-1 running elsewhere"), other.changes());
        } finally {
            pool.shutdownNow();
        }
    }

    private Workflow workflow(CommandExecutor commands) {
        return new Workflow(FerricStoreClient.fromExecutor(commands), "order", "charge")
                .state("charge", context -> done("charge", context))
                .stateAsync(
                        "ship",
                        context -> CompletableFuture.completedFuture(done("ship", context)));
    }

    private Outcome done(String handler, WorkflowContext context) {
        ran.add(handler + " for " + context.state());
        return Outcomes.complete(null);
    }

    /** Gives the Flow to the first claim, whatever state it asks for. */
    private static final class CrashedFlow implements CommandExecutor {
        private final String state;
        private final List<List<Object>> calls = Collections.synchronizedList(new ArrayList<>());

        private CrashedFlow(String state) {
            this.state = state;
        }

        @Override
        public Object execute(List<Object> args) {
            calls.add(List.copyOf(args));
            if (!"FLOW.CLAIM_DUE".equals(args.get(0))) {
                return "OK";
            }
            return calls.size() > 1
                    ? List.of()
                    : List.of(
                            Resp.testMap(
                                    "id", "order-1",
                                    "type", "order",
                                    "state", "running",
                                    "run_state", state,
                                    "partition_key", "p1",
                                    "lease_token", "lease-2",
                                    "fencing_token", 2L,
                                    "version", 3L));
        }

        private List<String> changes() {
            return calls.stream()
                    .filter(call -> !"FLOW.CLAIM_DUE".equals(call.get(0)))
                    .map(
                            call ->
                                    "FLOW.TRANSITION".equals(call.get(0))
                                            ? String.join(" ", texts(call.subList(0, 4)))
                                            : String.valueOf(call.get(0)))
                    .toList();
        }

        private static List<String> texts(List<Object> values) {
            return values.stream().map(String::valueOf).toList();
        }
    }
}
