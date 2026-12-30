package com.ferricstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

final class TemporaryLoginApiTest {
    @Test
    void temporaryLoginRedactsPasswordInToStringAndReportsCanSelfRenew() {
        TemporaryLogin renewable =
                new TemporaryLogin("mailer.abc123", "s3cr3t-pass-value", 2_000L, 10_000L);
        assertEquals("mailer.abc123", renewable.username());
        assertEquals("s3cr3t-pass-value", renewable.password());
        assertEquals(2_000L, renewable.expiresAtMs());
        assertEquals(10_000L, renewable.maxExpiresAtMs());
        assertTrue(renewable.canSelfRenew());
        assertTrue(renewable.toString().contains("[REDACTED]"));
        assertFalse(renewable.toString().contains("s3cr3t-pass-value"));

        TemporaryLogin fixed = new TemporaryLogin("login.xyz", "another-secret", 5_000L, null);
        assertFalse(fixed.canSelfRenew());
        assertNull(fixed.maxExpiresAtMs());
        assertTrue(fixed.toString().contains("[REDACTED]"));
        assertFalse(fixed.toString().contains("another-secret"));
    }

    @Test
    void issueOptionsValidateAllBoundariesAndFields() {
        assertThrows(
                IllegalArgumentException.class,
                () -> IssueTemporaryLoginOptions.builder(0).rule("+ping").build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IssueTemporaryLoginOptions.builder(-5).rule("+ping").build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IssueTemporaryLoginOptions.builder(604_801L).rule("+ping").build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IssueTemporaryLoginOptions.builder(60).maxSeconds(59).rule("+ping").build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        IssueTemporaryLoginOptions.builder(60)
                                .maxSeconds(604_801L)
                                .rule("+ping")
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IssueTemporaryLoginOptions.builder(60).name("").rule("+ping").build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        IssueTemporaryLoginOptions.builder(60)
                                .name("a".repeat(65))
                                .rule("+ping")
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        IssueTemporaryLoginOptions.builder(60)
                                .name("bad:name")
                                .rule("+ping")
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        IssueTemporaryLoginOptions.builder(60)
                                .name("bad name")
                                .rule("+ping")
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IssueTemporaryLoginOptions.builder(60).name("café").rule("+ping").build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IssueTemporaryLoginOptions.builder(60).type("").rule("+ping").build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        IssueTemporaryLoginOptions.builder(60)
                                .type("t".repeat(129))
                                .rule("+ping")
                                .build());
        // 43 3-byte UTF-8 chars = 129 UTF-8 bytes > 128.
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        IssueTemporaryLoginOptions.builder(60)
                                .type("\u20ac".repeat(43))
                                .rule("+ping")
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IssueTemporaryLoginOptions.builder(60).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IssueTemporaryLoginOptions.builder(60).rule(" ").build());

        IssueTemporaryLoginOptions valid =
                IssueTemporaryLoginOptions.builder()
                        .ttlSeconds(1)
                        .maxSeconds(604_800L)
                        .name("Worker_01.a-b")
                        .type("t".repeat(128))
                        .rule("~acme:*")
                        .rule("+@worker")
                        .build();
        assertEquals(1L, valid.ttlSeconds());
        assertEquals(604_800L, valid.maxSeconds());
        assertEquals("Worker_01.a-b", valid.name());
        assertEquals(List.of("t".repeat(128)), valid.types());
        assertEquals(List.of("~acme:*", "+@worker"), valid.rules());
    }

    @Test
    void issueTemporaryLoginEmitsDecimalStringTtlsAndRepeatedTypePairs() {
        List<List<Object>> sent = new ArrayList<>();
        Map<Object, Object> wireReply = new LinkedHashMap<>();
        wireReply.put(
                "username".getBytes(StandardCharsets.UTF_8),
                "mailer.abc".getBytes(StandardCharsets.UTF_8));
        wireReply.put(
                "password".getBytes(StandardCharsets.UTF_8),
                "top-secret-pw".getBytes(StandardCharsets.UTF_8));
        wireReply.put("expires_at_ms", 1_700_000_600_000L);
        wireReply.put("max_expires_at_ms", 1_700_003_600_000L);

        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        args -> {
                            sent.add(List.copyOf(args));
                            return wireReply;
                        });

        TemporaryLogin issued =
                client.issueTemporaryLogin(
                        IssueTemporaryLoginOptions.builder(600)
                                .maxSeconds(3_600)
                                .name("mailer")
                                .types("mail", "sms")
                                .rules("~acme:*", "+@worker")
                                .build());

        assertEquals(1, sent.size());
        assertEquals(
                List.of(
                        "ACL",
                        "ISSUE",
                        "TTL",
                        "600",
                        "MAX",
                        "3600",
                        "NAME",
                        "mailer",
                        "TYPE",
                        "mail",
                        "TYPE",
                        "sms",
                        "~acme:*",
                        "+@worker"),
                sent.get(0));
        assertInstanceOf(String.class, sent.get(0).get(3));
        assertInstanceOf(String.class, sent.get(0).get(5));
        assertEquals("mailer.abc", issued.username());
        assertEquals("top-secret-pw", issued.password());
        assertEquals(1_700_000_600_000L, issued.expiresAtMs());
        assertEquals(1_700_003_600_000L, issued.maxExpiresAtMs());
        assertTrue(issued.canSelfRenew());
    }

    @Test
    void issueTemporaryLoginWithoutOptionalFieldsHandlesNullMaxExpires() {
        List<List<Object>> sent = new ArrayList<>();
        Map<String, Object> reply = new LinkedHashMap<>();
        reply.put("username", "login.123");
        reply.put("password", "pw-123");
        reply.put("expires_at_ms", 99_000L);
        reply.put("max_expires_at_ms", null);

        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        args -> {
                            sent.add(List.copyOf(args));
                            return reply;
                        });

        TemporaryLogin issued =
                client.issueTemporaryLogin(
                        IssueTemporaryLoginOptions.builder(60)
                                .rules(List.of("~acme:*", "+ping"))
                                .build());

        assertEquals(List.of("ACL", "ISSUE", "TTL", "60", "~acme:*", "+ping"), sent.get(0));
        assertNull(issued.maxExpiresAtMs());
        assertFalse(issued.canSelfRenew());
    }

    @Test
    void renewTemporaryLoginEmitsDecimalStringTtlAndAcceptsOptionalClockFields() {
        List<List<Object>> sent = new ArrayList<>();
        Map<String, Object> reply = new LinkedHashMap<>();
        reply.put("username", "mailer.abc");
        reply.put("expires_at_ms", 200_000L);
        reply.put("max_expires_at_ms", 500_000L);
        reply.put("server_now_ms", 140_000L);
        reply.put("ttl_ms", 60_000L);
        reply.put("remaining_ms", 60_000L);

        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        args -> {
                            sent.add(List.copyOf(args));
                            return reply;
                        });

        TemporaryLoginRenewal renewed = client.renewTemporaryLogin("mailer.abc", 1_200);
        assertEquals(List.of("ACL", "RENEW", "mailer.abc", "TTL", "1200"), sent.get(0));
        assertInstanceOf(String.class, sent.get(0).get(4));
        assertEquals(new TemporaryLoginRenewal("mailer.abc", 200_000L, 500_000L), renewed);

        assertThrows(IllegalArgumentException.class, () -> client.renewTemporaryLogin(" ", 60));
        assertThrows(
                IllegalArgumentException.class, () -> client.renewTemporaryLogin("mailer.abc", 0));
        assertThrows(
                IllegalArgumentException.class,
                () -> client.renewTemporaryLogin("mailer.abc", 604_801));
    }

    @Test
    void revokeTemporaryLoginsEmitsUsernamesAllAndAllBy() {
        List<List<Object>> sent = new ArrayList<>();
        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        args -> {
                            sent.add(List.copyOf(args));
                            return 2L;
                        });

        assertEquals(
                2L,
                client.revokeTemporaryLogins(RevokeTemporaryLoginsOptions.usernames("u1", "u2")));
        assertEquals(2L, client.revokeTemporaryLogins(RevokeTemporaryLoginsOptions.all()));
        assertEquals(
                2L, client.revokeTemporaryLogins(RevokeTemporaryLoginsOptions.allBy("scaler")));

        assertEquals(List.of("ACL", "REVOKE", "u1", "u2"), sent.get(0));
        assertEquals(List.of("ACL", "REVOKE", "ALL"), sent.get(1));
        assertEquals(List.of("ACL", "REVOKE", "ALL", "BY", "scaler"), sent.get(2));

        assertThrows(
                IllegalArgumentException.class,
                () -> RevokeTemporaryLoginsOptions.usernames(List.of()));
        assertThrows(
                IllegalArgumentException.class, () -> RevokeTemporaryLoginsOptions.usernames(" "));
        assertThrows(IllegalArgumentException.class, () -> RevokeTemporaryLoginsOptions.allBy(""));
    }

    @Test
    void listTemporaryLoginsEmitsOwnAllAndByIssuerAndParsesEntries() {
        List<List<Object>> sent = new ArrayList<>();
        Map<String, Object> first = new LinkedHashMap<>();
        first.put("username", "mailer.1");
        first.put("issuer", "scaler");
        first.put("expires_at_ms", 10_000L);
        first.put("max_expires_at_ms", 30_000L);
        first.put("rules", "type mail ~acme:* +@worker");

        Map<String, Object> second = new LinkedHashMap<>();
        second.put("username", "login.2".getBytes(StandardCharsets.UTF_8));
        second.put("issuer", "default".getBytes(StandardCharsets.UTF_8));
        second.put("expires_at_ms", 20_000L);
        second.put("max_expires_at_ms", null);
        second.put("rules", "~acme:* +ping".getBytes(StandardCharsets.UTF_8));

        FerricStoreClient client =
                FerricStoreClient.fromExecutor(
                        args -> {
                            sent.add(List.copyOf(args));
                            return List.of(first, second);
                        });

        List<IssuedTemporaryLogin> own = client.listTemporaryLogins();
        client.listTemporaryLogins(ListTemporaryLoginsOptions.all());
        client.listTemporaryLogins(ListTemporaryLoginsOptions.byIssuer("scaler"));

        assertEquals(List.of("ACL", "ISSUED"), sent.get(0));
        assertEquals(List.of("ACL", "ISSUED", "ALL"), sent.get(1));
        assertEquals(List.of("ACL", "ISSUED", "BY", "scaler"), sent.get(2));
        assertEquals(2, own.size());
        assertEquals(
                new IssuedTemporaryLogin(
                        "mailer.1", "scaler", 10_000L, 30_000L, "type mail ~acme:* +@worker"),
                own.get(0));
        assertEquals(
                new IssuedTemporaryLogin("login.2", "default", 20_000L, null, "~acme:* +ping"),
                own.get(1));

        assertThrows(
                IllegalArgumentException.class, () -> ListTemporaryLoginsOptions.byIssuer(" "));
    }

    @Test
    void olderServerAndUnfinalizedUpgradeErrorsThrowClearNonRetryableExceptions() {
        AtomicInteger calls = new AtomicInteger();
        FerricStoreClient older =
                FerricStoreClient.fromExecutor(
                        args -> {
                            calls.incrementAndGet();
                            throw new NativeServerException(
                                    NativeProtocol.STATUS_ERROR, "ERR unknown subcommand 'issue'");
                        });

        FerricStoreException olderError =
                assertThrows(
                        FerricStoreException.class,
                        () ->
                                older.issueTemporaryLogin(
                                        IssueTemporaryLoginOptions.builder(60)
                                                .rule("+ping")
                                                .build()));
        assertEquals(1, calls.get());
        assertTrue(olderError.getMessage().contains("0.2.17"), olderError.getMessage());
        assertFalse(olderError instanceof OverloadedException);

        FerricStoreClient unfinalized =
                FerricStoreClient.fromExecutor(
                        args -> {
                            throw new NativeServerException(
                                    NativeProtocol.STATUS_ERROR,
                                    "ERR ACL ISSUE needs format level 4; send CLUSTER.UPGRADE FINALIZE");
                        });

        FerricStoreException upgradeError =
                assertThrows(
                        FerricStoreException.class,
                        () ->
                                unfinalized.issueTemporaryLogin(
                                        IssueTemporaryLoginOptions.builder(60)
                                                .rule("+ping")
                                                .build()));
        assertTrue(
                upgradeError.getMessage().contains("CLUSTER.UPGRADE FINALIZE"),
                upgradeError.getMessage());
        assertFalse(upgradeError instanceof OverloadedException);
    }

    @Test
    void loginExpiringEventValidatesReasonAndContainsNoPassword() {
        LoginExpiringEvent maxEvent =
                new LoginExpiringEvent(
                        "mailer.abc",
                        10_000L,
                        10_000L,
                        LoginExpiringEvent.REASON_MAX_LIFETIME_REACHED);
        assertEquals("max_lifetime_reached", maxEvent.reason());

        LoginExpiringEvent revokedEvent =
                new LoginExpiringEvent(
                        "mailer.abc",
                        10_000L,
                        20_000L,
                        LoginExpiringEvent.REASON_REVOKED_OR_EXPIRED);
        assertEquals("revoked_or_expired", revokedEvent.reason());

        assertThrows(
                IllegalArgumentException.class,
                () -> new LoginExpiringEvent("mailer.abc", 10_000L, 20_000L, "unknown"));
    }
}
