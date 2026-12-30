package com.ferricstore;

/**
 * Notification passed to {@code onLoginExpiring} when a worker's automatic temporary-login
 * self-renewal begins draining because the login reached its maximum lifetime or was revoked or
 * expired.
 *
 * <p>This event never carries a password.
 *
 * <pre>{@code
 * QueueWorker worker = new QueueClient(client)
 *         .queue("send-email")
 *         .worker("mailer-1")
 *         .onLoginExpiring(event -> System.out.println(
 *                 "draining worker for " + event.username() + ": " + event.reason()));
 * }</pre>
 *
 * @param username the temporary login username
 * @param expiresAtMs the last observed expiry timestamp in server epoch milliseconds
 * @param maxExpiresAtMs the hard lifetime ceiling in server epoch milliseconds, or {@code null}
 * @param reason either {@link #REASON_MAX_LIFETIME_REACHED} or {@link #REASON_REVOKED_OR_EXPIRED}
 */
public record LoginExpiringEvent(
        String username, long expiresAtMs, Long maxExpiresAtMs, String reason) {
    /** Reason value when {@code expiresAtMs >= maxExpiresAtMs} on the server clock. */
    public static final String REASON_MAX_LIFETIME_REACHED = "max_lifetime_reached";

    /** Reason value when renewal is permanently refused after self-renewal was active. */
    public static final String REASON_REVOKED_OR_EXPIRED = "revoked_or_expired";

    /**
     * Checks that the event fields and reason value are valid.
     *
     * <pre>{@code
     * LoginExpiringEvent event = new LoginExpiringEvent(
     *         "mailer.abc",
     *         1_700_003_600_000L,
     *         1_700_003_600_000L,
     *         LoginExpiringEvent.REASON_MAX_LIFETIME_REACHED);
     * }</pre>
     *
     * @throws IllegalArgumentException if {@code username} is blank, a timestamp is negative, or
     *     {@code reason} is not one of the two defined constants
     */
    public LoginExpiringEvent {
        FlowValidation.requireText(username, "username");
        FlowValidation.requireNonNegative(expiresAtMs, "expiresAtMs");
        FlowValidation.requireOptionalNonNegative(maxExpiresAtMs, "maxExpiresAtMs");
        if (!REASON_MAX_LIFETIME_REACHED.equals(reason)
                && !REASON_REVOKED_OR_EXPIRED.equals(reason)) {
            throw new IllegalArgumentException(
                    "reason must be '"
                            + REASON_MAX_LIFETIME_REACHED
                            + "' or '"
                            + REASON_REVOKED_OR_EXPIRED
                            + "'");
        }
    }
}
