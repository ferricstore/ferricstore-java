package com.ferricstore;

import java.util.Objects;

/**
 * Selects which active temporary logins to list with {@link
 * FerricStoreClient#listTemporaryLogins(ListTemporaryLoginsOptions)}.
 *
 * <pre>{@code
 * client.listTemporaryLogins(ListTemporaryLoginsOptions.own());
 * client.listTemporaryLogins(ListTemporaryLoginsOptions.all());
 * client.listTemporaryLogins(ListTemporaryLoginsOptions.byIssuer("scaler"));
 * }</pre>
 */
public final class ListTemporaryLoginsOptions {
    private static final ListTemporaryLoginsOptions OWN =
            new ListTemporaryLoginsOptions(false, null);
    private static final ListTemporaryLoginsOptions ALL =
            new ListTemporaryLoginsOptions(true, null);

    private final boolean includeAll;
    private final String issuer;

    private ListTemporaryLoginsOptions(boolean includeAll, String issuer) {
        this.includeAll = includeAll;
        this.issuer = issuer;
    }

    /**
     * Lists temporary logins issued by the calling user ({@code ACL ISSUED}).
     *
     * <pre>{@code
     * List<IssuedTemporaryLogin> mine =
     *         client.listTemporaryLogins(ListTemporaryLoginsOptions.own());
     * }</pre>
     *
     * @return options for listing the caller's own issued logins
     */
    public static ListTemporaryLoginsOptions own() {
        return OWN;
    }

    /**
     * Lists temporary logins across all issuers ({@code ACL ISSUED ALL}). Requires admin
     * permissions.
     *
     * <pre>{@code
     * List<IssuedTemporaryLogin> every =
     *         client.listTemporaryLogins(ListTemporaryLoginsOptions.all());
     * }</pre>
     *
     * @return options for listing all active temporary logins
     */
    public static ListTemporaryLoginsOptions all() {
        return ALL;
    }

    /**
     * Lists temporary logins issued by one issuer ({@code ACL ISSUED BY <issuer>}). Requires admin
     * permissions when targeting another issuer.
     *
     * <pre>{@code
     * List<IssuedTemporaryLogin> logins =
     *         client.listTemporaryLogins(ListTemporaryLoginsOptions.byIssuer("scaler"));
     * }</pre>
     *
     * @param issuer the issuer username
     * @return options filtering by {@code issuer}
     * @throws IllegalArgumentException if {@code issuer} is blank
     */
    public static ListTemporaryLoginsOptions byIssuer(String issuer) {
        FlowValidation.requireText(issuer, "issuer");
        return new ListTemporaryLoginsOptions(false, issuer);
    }

    /**
     * Whether these options request {@code ACL ISSUED ALL}.
     *
     * <pre>{@code
     * boolean all = ListTemporaryLoginsOptions.all().includeAll();
     * }</pre>
     *
     * @return {@code true} for {@link #all()}
     */
    public boolean includeAll() {
        return includeAll;
    }

    /**
     * The issuer filter set by {@link #byIssuer(String)}, or {@code null} otherwise.
     *
     * <pre>{@code
     * String issuer = ListTemporaryLoginsOptions.byIssuer("scaler").issuer();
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
        if (!(other instanceof ListTemporaryLoginsOptions that)) {
            return false;
        }
        return includeAll == that.includeAll && Objects.equals(issuer, that.issuer);
    }

    @Override
    public int hashCode() {
        return Objects.hash(includeAll, issuer);
    }

    @Override
    public String toString() {
        return "ListTemporaryLoginsOptions[includeAll=" + includeAll + ", issuer=" + issuer + "]";
    }
}
