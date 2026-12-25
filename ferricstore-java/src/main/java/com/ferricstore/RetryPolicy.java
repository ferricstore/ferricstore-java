package com.ferricstore;

/**
 * How a failed Flow is tried again: how often, how long to wait in between, and where it goes when
 * that did not help.
 *
 * <p>Set it once for a type with {@link FerricStoreClient#installPolicy(String,
 * FlowPolicyOptions)}. A {@code null} leaves that part as it is.
 *
 * <p>Try a payment five times, waiting 2, 4, 8 seconds and so on, then leave it for a person:
 *
 * <pre>{@code
 * RetryPolicy payment = new RetryPolicy(5, "exponential", 2_000L, 60_000L, 20, "needs-help");
 * client.installPolicy("charge-card", FlowPolicyOptions.builder().retry(payment).build());
 * }</pre>
 *
 * @param maxRetries how many times to try again, 0 to 1,000; 3 unless set
 * @param backoff how the wait grows: {@code none}, {@code fixed}, {@code linear} or {@code
 *     exponential}, which is the default
 * @param baseMs the first wait in milliseconds; 1,000 unless set
 * @param maxMs the longest wait in milliseconds; 30,000 unless set
 * @param jitterPct how much to vary each wait, 0 to 100 percent, so that many Flows that failed
 *     together do not come back together; 20 unless set
 * @param exhaustedTo the state for a Flow whose tries are used up; {@code failed} unless set. A
 *     state of your own keeps it from ending
 */
public record RetryPolicy(
        Integer maxRetries,
        String backoff,
        Long baseMs,
        Long maxMs,
        Integer jitterPct,
        String exhaustedTo) {}
