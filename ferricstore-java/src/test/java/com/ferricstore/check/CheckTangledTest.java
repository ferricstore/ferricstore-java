package com.ferricstore.check;

import static com.ferricstore.check.Checked.code;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.time.Duration;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Code with more ways through it than anybody can follow. */
final class CheckTangledTest {
    private static final String SHIP = "return Outcomes.transition(\"ship\");";

    /** Checks a handler that has this body, and other methods next to it. */
    private static Checked quickly(String body, String methods) {
        String members =
                """
                static void main() {
                    flows.workflow("order", "charge")
                        .state("charge", App::charge)
                        .state("ship", ctx -> Outcomes.complete(null));
                }
                static void post(String key) throws Exception {
                    java.net.http.HttpClient.newHttpClient().send(
                        java.net.http.HttpRequest.newBuilder(java.net.URI.create("https://a.example"))
                            .header("Idempotency-Key", key)
                            .POST(java.net.http.HttpRequest.BodyPublishers.ofString("x"))
                            .build(),
                        java.net.http.HttpResponse.BodyHandlers.ofString());
                }
                static Outcome charge(WorkflowContext ctx) throws Exception {
                """
                        + body
                        + "\n}\n"
                        + methods;
        return assertTimeoutPreemptively(Duration.ofSeconds(60), () -> code(members));
    }

    private static String each(int count, IntFunction<String> line) {
        return IntStream.range(0, count).mapToObj(line).collect(Collectors.joining("\n"));
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "to             | ''",
                "\"b\"          | ''",
                "to + \"x\"     | ''",
                "to + to        | 'post(to);'",
                "to.concat(to)  | 'post(to);'",
            })
    void helpersThatAllCallEachOtherAreReadQuickly(String given, String before) {
        String methods =
                each(
                        12,
                        from ->
                                "static Outcome f"
                                        + from
                                        + "(WorkflowContext ctx, String to) throws Exception {\n"
                                        + "if (ctx.id().isEmpty()) { "
                                        + before
                                        + SHIP
                                        + " }\n"
                                        + each(
                                                12,
                                                to ->
                                                        "if (ctx.id().equals(\"%d\")) return f%d(ctx, %s);"
                                                                .formatted(to, to, given))
                                        + "\n"
                                        + SHIP
                                        + "\n}");
        quickly("return f0(ctx, \"a\");", methods).finds().goes("charge", "ship");
    }

    @Test
    void helpersThatNeverEndAreReadQuickly() {
        String methods =
                each(
                        24,
                        from ->
                                "static Outcome f%d(WorkflowContext ctx) {%n".formatted(from)
                                        + each(
                                                23,
                                                to ->
                                                        "if (ctx.id().equals(\"%d\")) return f%d(ctx);"
                                                                .formatted(
                                                                        to, (from + to + 1) % 24))
                                        + "%nreturn f%d(ctx);%n}".formatted((from + 1) % 24));
        quickly("return f0(ctx);", methods).finds().notChecked(1);
    }

    @Test
    void namesThatHelpersMakeOfEachOtherAreReadQuickly() {
        String methods =
                each(
                        12,
                        from ->
                                "static String f%d(WorkflowContext ctx) {%n".formatted(from)
                                        + each(
                                                12,
                                                to ->
                                                        "if (ctx.id().equals(\"%d\")) return f%d(ctx);"
                                                                .formatted(to, to))
                                        + "\nreturn \"ship\";\n}");
        quickly("return Outcomes.transition(f0(ctx));", methods).only("FLOW005 warning charge");
    }

    @Test
    void aLongChainOfVariablesIsReadQuickly() {
        String lines =
                each(
                        40,
                        step ->
                                "String x%d = ctx.id().equals(\"%d\") ? x%d : made(x%d, x%d);"
                                        .formatted(step + 1, step, step, step, step));
        quickly(
                        "String x0 = ctx.id();\n"
                                + lines
                                + "\npost(x40);\nreturn Outcomes.transition(x40);",
                        "static String made(String a, String b) { return a + b; }")
                .only("FLOW005 warning charge");
    }

    @Test
    void aHandlerThatGoesThroughVeryManyMethodsIsNotGuessedAt() {
        String methods =
                each(
                        60,
                        step ->
                                "static Outcome f%d(WorkflowContext ctx) { return f%d(ctx); }"
                                        .formatted(step, step + 1));
        quickly(
                        "return f0(ctx);",
                        methods + "\nstatic Outcome f60(WorkflowContext ctx) { " + SHIP + " }")
                .finds()
                .notChecked(1);
    }
}
