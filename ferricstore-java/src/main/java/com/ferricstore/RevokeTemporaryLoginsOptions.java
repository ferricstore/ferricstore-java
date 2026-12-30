package com.ferricstore;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Selects which temporary logins to revoke with {@link
 * FerricStoreClient#revokeTemporaryLogins(RevokeTemporaryLoginsOptions)}.
 *
 * <pre>{@code
 * long revoked = client.revokeTemporaryLogins(
 *         RevokeTemporaryLoginsOptions.usernames("mailer.abc", "mailer.def"));
 * long allMine = client.revokeTemporaryLogins(RevokeTemporaryLoginsOptions.all());
 * long byScaler = client.revokeTemporaryLogins(RevokeTemporaryLoginsOptions.allBy("scaler"));
 * }</pre>
 */
public final class RevokeTemporaryLoginsOptions {
    private static final RevokeTemporaryLoginsOptions ALL =
            new RevokeTemporaryLoginsOptions(List.of(), true, null);

    private final List<String> usernames;
    private final boolean revokeAll;
    private final String issuer;

    private RevokeTemporaryLoginsOptions(List<String> usernames, boolean revokeAll, String issuer) {
        this.usernames = usernames;
        this.revokeAll = revokeAll;
        this.issuer = issuer;
    }

    /**
     * Revokes one or more temporary logins by username ({@code ACL REVOKE <u1> [<u2> ...]}).
     *
     * <pre>{@code
     * long revoked = client.revokeTemporaryLogins(
     *         RevokeTemporaryLoginsOptions.usernames("mailer.abc"));
     * }</pre>
     *
     * @param usernames one or more non-blank temporary login usernames
     * @return options targeting those usernames
     * @throws IllegalArgumentException if {@code usernames} is {@code null}, empty, or contains a
     *     blank entry
     */
    public static RevokeTemporaryLoginsOptions usernames(String... usernames) {
        if (usernames == null || usernames.length == 0) {
            throw new IllegalArgumentException("usernames must not be empty");
        }
        List<String> copy = new ArrayList<>(usernames.length);
        for (String username : usernames) {
            FlowValidation.requireText(username, "username");
            copy.add(username);
        }
        return new RevokeTemporaryLoginsOptions(List.copyOf(copy), false, null);
    }

    /**
     * Revokes one or more temporary logins by username ({@code ACL REVOKE <u1> [<u2> ...]}).
     *
     * <pre>{@code
     * long revoked = client.revokeTemporaryLogins(
     *         RevokeTemporaryLoginsOptions.usernames(List.of("mailer.abc", "mailer.def")));
     * }</pre>
     *
     * @param usernames non-empty list of non-blank temporary login usernames
     * @return options targeting those usernames
     * @throws IllegalArgumentException if {@code usernames} is {@code null}, empty, or contains a
     *     blank entry
     */
    public static RevokeTemporaryLoginsOptions usernames(List<String> usernames) {
        if (usernames == null || usernames.isEmpty()) {
            throw new IllegalArgumentException("usernames must not be empty");
        }
        List<String> copy = new ArrayList<>(usernames.size());
        for (String username : usernames) {
            FlowValidation.requireText(username, "username");
            copy.add(username);
        }
        return new RevokeTemporaryLoginsOptions(List.copyOf(copy), false, null);
    }

    /**
     * Revokes all temporary logins issued by the calling user ({@code ACL REVOKE ALL}).
     *
     * <pre>{@code
     * long revoked = client.revokeTemporaryLogins(RevokeTemporaryLoginsOptions.all());
     * }</pre>
     *
     * @return options revoking all logins owned by the caller
     */
    public static RevokeTemporaryLoginsOptions all() {
        return ALL;
    }

    /**
     * Revokes all temporary logins issued by a specific issuer ({@code ACL REVOKE ALL BY
     * <issuer>}). Requires admin permissions when targeting another issuer.
     *
     * <pre>{@code
     * long revoked = client.revokeTemporaryLogins(RevokeTemporaryLoginsOptions.allBy("scaler"));
     * }</pre>
     *
     * @param issuer the issuer username
     * @return options revoking all logins issued by {@code issuer}
     * @throws IllegalArgumentException if {@code issuer} is blank
     */
    public static RevokeTemporaryLoginsOptions allBy(String issuer) {
        FlowValidation.requireText(issuer, "issuer");
        return new RevokeTemporaryLoginsOptions(List.of(), true, issuer);
    }

    /**
     * The targeted usernames, or empty when revoking all logins.
     *
     * <pre>{@code
     * RevokeTemporaryLoginsOptions options = RevokeTemporaryLoginsOptions.usernames("mailer.abc");
     * System.out.println(options.usernames());
     * }</pre>
     *
     * @return an unmodifiable list of usernames
     */
    public List<String> usernames() {
        return usernames;
    }

    /**
     * Whether these options use {@code ACL REVOKE ALL} (with or without {@code BY <issuer>}).
     *
     * <pre>{@code
     * boolean all = RevokeTemporaryLoginsOptions.all().revokeAll();
     * }</pre>
     *
     * @return {@code true} for {@link #all()} and {@link #allBy(String)}
     */
    public boolean revokeAll() {
        return revokeAll;
    }

    /**
     * The issuer targeted by {@link #allBy(String)}, or {@code null} otherwise.
     *
     * <pre>{@code
     * String issuer = RevokeTemporaryLoginsOptions.allBy("scaler").issuer();
     * }</pre>
     *
     * @return the issuer username, or {@code null}
     */
    public String issuer() {
        return issuer;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof RevokeTemporaryLoginsOptions that)) {
            return false;
        }
        return revokeAll == that.revokeAll
                && usernames.equals(that.usernames)
                && Objects.equals(issuer, that.issuer);
    }

    @Override
    public int hashCode() {
        return Objects.hash(usernames, revokeAll, issuer);
    }

    @Override
    public String toString() {
        return "RevokeTemporaryLoginsOptions[usernames="
                + usernames
                + ", revokeAll="
                + revokeAll
                + ", issuer="
                + issuer
                + "]";
    }
}
