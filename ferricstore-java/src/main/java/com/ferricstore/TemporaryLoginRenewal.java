package com.ferricstore;

/**
 * The updated expiry timestamps returned by {@link FerricStoreClient#renewTemporaryLogin(String,
 * long)}.
 *
 * <pre>{@code
 * TemporaryLoginRenewal renewed = client.renewTemporaryLogin("mailer.abc", 600);
 * System.out.println(renewed.username() + " now expires at " + renewed.expiresAtMs());
 * }</pre>
 *
 * @param username the renewed temporary login username
 * @param expiresAtMs the new expiry timestamp in server epoch milliseconds
 * @param maxExpiresAtMs the hard lifetime ceiling in server epoch milliseconds, or {@code null}
 *     when the login was issued without {@code MAX}
 */
public record TemporaryLoginRenewal(String username, long expiresAtMs, Long maxExpiresAtMs) {
    /**
     * Checks that the username and timestamps are valid.
     *
     * <pre>{@code
     * TemporaryLoginRenewal renewed =
     *         new TemporaryLoginRenewal("mailer.abc", 1_700_001_200_000L, 1_700_003_600_000L);
     * }</pre>
     *
     * @throws IllegalArgumentException if {@code username} is blank or a timestamp is negative
     */
    public TemporaryLoginRenewal {
        FlowValidation.requireText(username, "username");
        FlowValidation.requireNonNegative(expiresAtMs, "expiresAtMs");
        FlowValidation.requireOptionalNonNegative(maxExpiresAtMs, "maxExpiresAtMs");
    }
}
