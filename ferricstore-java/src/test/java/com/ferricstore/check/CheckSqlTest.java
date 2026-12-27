package com.ferricstore.check;

import static com.ferricstore.check.Checked.agent;
import static com.ferricstore.check.Checked.code;
import static com.ferricstore.check.Checked.contains;
import static com.ferricstore.check.Checked.lacks;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** FLOW103: SQL that is not safe to repeat. */
final class CheckSqlTest {
    private static final String DONE = "return Outcomes.complete(null);";
    private static final String FOUND = "FLOW103 recommendation think";

    private static final String IMPORTS =
            """
            import java.sql.*;
            import org.springframework.dao.*;
            import org.springframework.jdbc.core.JdbcTemplate;
            import org.springframework.jdbc.core.simple.JdbcClient;
            import org.springframework.transaction.support.TransactionTemplate;
            """;

    private static final String GIVEN =
            """
            static Connection db;
            static JdbcTemplate jdbc;
            static JdbcClient spring;
            static TransactionTemplate transaction;
            static jakarta.persistence.EntityManager entities;
            static final String ADD = "UPDATE a SET n = n + 1";
            """;

    private static final String SAVE =
            "jdbc.update(\"INSERT INTO done (key) VALUES (?) ON CONFLICT DO NOTHING\", ctx.id())";
    private static final String SAVE_PLAIN =
            "jdbc.update(\"INSERT INTO done (key) VALUES (?)\", ctx.id())";
    private static final String TAKE =
            "jdbc.update(\"UPDATE accounts SET balance = balance - 100\");";

    private static final String MONEY =
            """
            static void take() { TAKE }
            static boolean isNew(WorkflowContext ctx) { return SAVE == 1; }
            static boolean isAdded(WorkflowContext ctx) {
                try {
                    SAVE_PLAIN;
                    return true;
                } catch (DuplicateKeyException old) {
                    return false;
                }
            }
            record Done(String key) {}
            interface DoneKeys extends org.springframework.data.repository.CrudRepository<Done, String> {}
            static DoneKeys done;
            """;

    private static Checked check(String body, String... more) {
        return code(IMPORTS + agent(body + "\n" + DONE) + GIVEN + String.join("\n", more));
    }

    private static Checked running(String statement) {
        String text = statement.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
        return check("jdbc.update(\"" + text + "\");");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "UPDATE accounts SET balance = balance - 100 WHERE id = ?",
                "update accounts set balance=balance+? where id=?",
                "UPDATE accounts SET balance = ?1 + balance",
                "UPDATE accounts AS a SET balance = a.balance - :total WHERE a.id = :id",
                "UPDATE accounts SET balance = balance - #{total}",
                "UPDATE bank.accounts SET note = 'x', balance = accounts.balance - 1",
                "UPDATE \"accounts\" SET \"balance\" = \"balance\" - 1",
                "UPDATE accounts SET balance = COALESCE(balance, 0) + 1",
                "UPDATE accounts SET balance = (balance - 1)",
                "UPDATE stock SET pieces = pieces - 1 WHERE id = 7 AND pieces > 0",
                "WITH old AS (SELECT 1) UPDATE accounts SET balance = balance - 1",
                "-- take the money\nUPDATE accounts\nSET\n  balance = balance - 1",
                "SELECT 1; UPDATE accounts SET balance = balance - 1",
                "INSERT INTO n (k, n) VALUES (1, 1) ON CONFLICT (k) DO UPDATE SET n = n.n + EXCLUDED.n",
                "INSERT INTO n (k, n) VALUES (1, 1) ON DUPLICATE KEY UPDATE n = n + 1"
            })
    void aChangeByAnAmount(String statement) {
        Diagnostic one = running(statement).only(FOUND);
        contains(one.said().fix(), "ctx.id() + \":think\"", "transaction");
        lacks(one.said().message(), "can \"think\"");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "INSERT INTO payments (total) VALUES (?)",
                "insert into shop.payments values (?) returning id",
                "INSERT INTO payments SELECT * FROM carts",
                "INSERT INTO payments (text) VALUES ('ON CONFLICT DO NOTHING')",
                "INSERT INTO payments (text) VALUES (1) -- ON CONFLICT DO NOTHING"
            })
    void anInsertIsAQuestion(String statement) {
        Diagnostic one = running(statement).only(FOUND);
        contains(one.said().message(), "can \"think\" add a second row to payments?");
        contains(one.said().fix(), "unique", "ON CONFLICT DO NOTHING");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "UPDATE orders SET state = 'paid' WHERE id = ?",
                "UPDATE orders SET total = price + tax",
                "UPDATE orders SET note = 'n = n + 1'",
                "UPDATE orders SET total = (SELECT sum(total) + 1 FROM lines)",
                "UPDATE orders SET seen = GREATEST(seen, ?)",
                // The second run finds no such row any more.
                "UPDATE a SET balance = balance - 1, state = 'paid' WHERE id = 7 AND state = 'open'",
                "UPDATE a SET balance = balance - 1, paid_at = now() WHERE id = 7 AND paid_at IS NULL",
                "INSERT INTO payments (id) VALUES (?) ON CONFLICT DO NOTHING",
                "INSERT INTO payments (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n",
                "INSERT OR IGNORE INTO payments VALUES (?)",
                "INSERT IGNORE INTO payments VALUES (?)",
                "REPLACE INTO payments VALUES (?)",
                "INSERT INTO payments SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM payments WHERE id = 1)",
                "WITH new AS (INSERT INTO done VALUES (1) ON CONFLICT DO NOTHING RETURNING 1)"
                        + " UPDATE a SET n = n + 1 FROM new",
                "DELETE FROM carts WHERE id = ?",
                "SELECT total + 1 FROM orders",
                "insert the card",
                "UPDATE",
                "INSERT INTO",
                "'",
                ""
            })
    void sqlThatIsLeftAlone(String statement) {
        running(statement).finds();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "jdbc.update(ADD);",
                "jdbc.update(\"UPDATE a \" + \"SET n = n + 1\");",
                "jdbc.update(\"\"\"\n    UPDATE a\n    SET n = n + 1\n    \"\"\");",
                "jdbc.batchUpdate(ADD, List.of());",
                "jdbc.queryForObject(\"INSERT INTO a VALUES (1) RETURNING id\", Long.class);",
                "spring.sql(ADD).param(1).update();",
                "db.createStatement().executeUpdate(ADD);",
                "PreparedStatement s = db.prepareStatement(ADD); s.executeUpdate();",
                "try (PreparedStatement s = db.prepareStatement(ADD)) { s.executeUpdate(); }",
                "entities.createNativeQuery(ADD).executeUpdate();",
                "transaction.executeWithoutResult(status -> jdbc.update(ADD));",
                "elsewhere.Library.execute(ADD);",
                "accounts.add(1);",
                "mapper.add(1);",
                "add(jdbc);"
            })
    void whereSqlIsRead(String body) {
        check(
                        body,
                        """
                        interface Accounts {
                            @org.springframework.data.jpa.repository.Query(value = ADD, nativeQuery = true)
                            void add(int n);
                        }
                        interface Mapper {
                            @org.apache.ibatis.annotations.Update({"UPDATE a", "SET n = n + #{n}"})
                            void add(int n);
                        }
                        static Accounts accounts;
                        static Mapper mapper;
                        static void add(JdbcTemplate jdbc) { jdbc.update(ADD); }
                        """)
                .finds(FOUND);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "System.out.println(ADD);",
                "jdbc.update(String.format(\"UPDATE %s SET n = n + 1\", ctx.id()));",
                "jdbc.update(ctx.id());",
                "jdbc.update(\"UPDATE \" + ctx.id() + \" SET n = n + 1\");"
            })
    void whereNoSqlIsRead(String body) {
        check(body).finds();
    }

    // A key that is saved with the change

    private static Checked money(String body) {
        return check(filled(body), filled(MONEY));
    }

    private static String filled(String code) {
        return code.replace("SAVE_PLAIN", SAVE_PLAIN).replace("SAVE", SAVE).replace("TAKE", TAKE);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "if (SAVE == 1) { TAKE }",
                "int added = SAVE;\nif (added == 0) { return Outcomes.complete(1); }\nTAKE",
                "if (isNew(ctx)) { TAKE }",
                "boolean fresh = isNew(ctx); if (fresh) { take(); }",
                "boolean fresh = isNew(ctx); if (!fresh) { return Outcomes.complete(1); } take();",
                "if (isAdded(ctx)) { take(); }",
                "transaction.executeWithoutResult(status -> { if (SAVE == 1) { TAKE } });",
                "return transaction.execute(status -> { if (SAVE == 0) return Outcomes.complete(1);"
                        + " TAKE return Outcomes.complete(2); });",
                // The error of a second row
                "try { SAVE_PLAIN; TAKE } catch (DuplicateKeyException old) { ctx.id(); }",
                "try { SAVE_PLAIN; } catch (DuplicateKeyException old) { return Outcomes.complete(1); }"
                        + "\nTAKE",
                "try { SAVE_PLAIN; } catch (RuntimeException e) {\n"
                        + "if (e.getMessage().contains(\"23505\")) { return Outcomes.complete(1); } throw e; }\nTAKE",
                // It looks for the key first.
                "if (jdbc.queryForObject(\"SELECT count(*) FROM done WHERE key = ?\", Integer.class,"
                        + " ctx.id()) == 0) { SAVE_PLAIN; TAKE }",
                "List<String> old = jdbc.queryForList(\"SELECT key FROM done WHERE key = ?\","
                        + " String.class, ctx.id());\nif (old.isEmpty()) { SAVE_PLAIN; TAKE }",
                "if (!done.existsById(ctx.id())) { done.save(new Done(ctx.id())); TAKE }",
                "if (done.findById(ctx.id()).isPresent()) { return Outcomes.complete(1); }\n"
                        + "done.save(new Done(ctx.id())); TAKE",
                "if (entities.find(Done.class, ctx.id()) == null) { entities.persist(new Done(ctx.id()));"
                        + " TAKE }",
                // JDBC
                "try (PreparedStatement save = db.prepareStatement(\"INSERT INTO done (key) VALUES (?)"
                        + " ON CONFLICT DO NOTHING\")) { save.setString(1, ctx.id());"
                        + " if (save.executeUpdate() == 1) { TAKE } }",
                "String text = SAVE == 1 ? \"new\" : \"old\"; switch (text) { case \"new\" -> take();"
                        + " default -> ctx.id(); }"
            })
    void codeThatDoesWhatTheAdviceSays(String body) {
        money(body).finds();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "SAVE;\nTAKE",
                "SAVE;\nif (ctx.payload() != null) { TAKE }",
                "TAKE\nif (isNew(ctx)) { ctx.id(); }",
                "if (isNew(ctx)) { ctx.id(); }\nTAKE",
                "try { SAVE; } catch (IllegalStateException e) { return Outcomes.complete(1); }\nTAKE",
                "Integer n = jdbc.queryForObject(\"SELECT balance FROM accounts\", Integer.class);\n"
                        + "if (n > 100) { TAKE }",
                "take();\nif (isNew(ctx)) { take(); }",
                "if (done.existsById(ctx.id())) { ctx.id(); }\nTAKE"
            })
    void aKeyThatProtectsNothing(String body) {
        money(body).finds(FOUND);
    }

    @Test
    void aStatementIsReadByItsParts() {
        List<Statement> all =
                Sql.statementsIn(
                        "INSERT INTO `a` VALUES (1); update only [b] set [n] = [n] * 2; select 1;"
                                + " MERGE INTO c USING d ON 1 = 1; insert into c values (1)");
        assertEquals(
                List.of(
                        new Statement("insert", "a", null, false, false),
                        new Statement("update", "b", "[n] = [n] * 2", false, false),
                        new Statement("insert", "c", null, false, false)),
                all);
    }
}
