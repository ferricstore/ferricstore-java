package com.ferricstore.check;

import static com.ferricstore.check.Checked.agent;
import static com.ferricstore.check.Checked.code;
import static com.ferricstore.check.Checked.contains;
import static com.ferricstore.check.Checked.lacks;
import static com.ferricstore.check.Checked.state;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * FLOW101 and FLOW102. These rules only recommend. Advice that is wrong for the place does harm all
 * the same: a key that is the same for two payments makes the second one disappear.
 */
final class CheckRepeatsTest {
    /** What the code of these tests uses, by name: some libraries have types with the same one. */
    static final String LIBRARIES =
            """
            import com.stripe.model.Charge;
            import com.stripe.param.ChargeCreateParams;
            import com.stripe.net.RequestOptions;
            import elsewhere.Library;
            import java.net.URI;
            import java.net.http.HttpClient;
            import java.net.http.HttpRequest;
            import java.net.http.HttpRequest.*;
            import java.net.http.HttpResponse.BodyHandlers;
            import java.time.*;
            import okhttp3.OkHttpClient;
            import okhttp3.Request;
            import org.apache.hc.client5.http.classic.methods.HttpGet;
            import org.apache.hc.client5.http.classic.methods.HttpPost;
            import org.springframework.http.HttpEntity;
            import org.springframework.http.HttpHeaders;
            import org.springframework.http.HttpMethod;
            import org.springframework.http.RequestEntity;
            import org.springframework.web.client.RestClient;
            import org.springframework.web.client.RestTemplate;
            """;

    private static final String DONE = "return Outcomes.complete(null);";
    private static final String CALL = "FLOW101 recommendation think";
    private static final String KEY = "FLOW102 recommendation think";

    /** Things that the code of a test may use without making them. */
    private static final String GIVEN =
            """
            static final HttpClient http = HttpClient.newHttpClient();
            static final URI bank = URI.create("https://bank");
            static final OkHttpClient ok = new OkHttpClient();
            static final RestTemplate template = new RestTemplate();
            static final RestClient rest = RestClient.builder().baseUrl("https://bank").build();
            static org.apache.hc.client5.http.classic.HttpClient apache;
            static jakarta.ws.rs.client.WebTarget target;
            static com.stripe.service.ChargeService charges;
            static com.resend.services.emails.Emails emails;
            static com.slack.api.methods.MethodsClient slack;
            static org.springframework.mail.javamail.JavaMailSender mail;
            static software.amazon.awssdk.services.sesv2.SesV2Client ses;

            static HttpRequest.Builder toBank() {
                return HttpRequest.newBuilder(bank).POST(BodyPublishers.ofString("1"));
            }

            static void post() throws Exception { http.send(toBank().build(), BodyHandlers.ofString()); }
            """;

    /** A workflow whose only state does this. */
    static String thinking(String body, String... more) {
        return LIBRARIES + agent(body + "\n" + DONE) + GIVEN + String.join("\n", more);
    }

    private static Checked check(String body, String... more) {
        return code(thinking(body, more));
    }

    // FLOW101: a call that is not safe to repeat

    @ParameterizedTest
    @ValueSource(
            strings = {
                "http.send(HttpRequest.newBuilder(bank).POST(BodyPublishers.ofString(\"1\")).build(),"
                        + " BodyHandlers.ofString());",
                "http.sendAsync(HttpRequest.newBuilder().uri(bank).POST(BodyPublishers.noBody())"
                        + ".header(\"Accept\", \"json\").build(), BodyHandlers.discarding()).join();",
                "HttpRequest r = HttpRequest.newBuilder(bank).method(\"PATCH\","
                        + " BodyPublishers.noBody()).build(); http.send(r, BodyHandlers.ofString());",
                "HttpRequest.Builder r = HttpRequest.newBuilder(bank).POST(BodyPublishers.noBody());"
                        + " r.header(\"Accept\", \"json\");"
                        + " http.send(r.build(), BodyHandlers.ofString());",
                "http.send(toBank().build(), BodyHandlers.ofString());",
                "ok.newCall(new Request.Builder().url(\"u\").post(null).build()).execute();",
                "Request r = new Request.Builder().url(\"u\").method(\"POST\", null).build();"
                        + " ok.newCall(r).enqueue(() -> {});",
                "HttpPost r = new HttpPost(\"u\"); r.setHeader(\"Accept\", \"json\"); apache.execute(r);",
                "template.postForObject(\"u\", ctx.payload(), String.class);",
                "template.postForObject(\"u\", new HttpEntity<>(\"1\", new HttpHeaders()), String.class);",
                "template.exchange(\"u\", HttpMethod.POST, new HttpEntity<>(\"1\"), String.class);",
                "template.exchange(RequestEntity.post(\"u\").body(\"1\"), String.class);",
                "rest.post().uri(\"/charges/{id}\", ctx.id()).body(\"1\").retrieve().toBodilessEntity();",
                "rest.method(HttpMethod.POST).uri(\"/charges\").retrieve();",
                "target.request().header(\"Accept\", \"json\").post(\"1\");",
                "Charge.create(ChargeCreateParams.builder().setAmount(1L).build());",
                "Charge.create(ChargeCreateParams.builder().putMetadata(\"order\", ctx.id()).build(),"
                        + " RequestOptions.builder().setApiKey(\"k\").build());",
                "charges.create(ChargeCreateParams.builder().build());",
                "emails.send(\"mail\");",
                "com.twilio.rest.api.v2010.account.Message.creator(\"a\", \"b\", \"c\").create();",
                "slack.chatPostMessage(message -> message.append(\"paid\"));",
                "jakarta.mail.Transport.send(\"mail\");",
                "mail.send(new org.springframework.mail.SimpleMailMessage());",
                "ses.sendEmail(request -> request.append(\"paid\"));",
                "if (http.send(toBank().build(), BodyHandlers.ofString()).statusCode() != 200)"
                        + " return Outcomes.retry(\"no\");",
                "try { post(); } catch (java.io.IOException e) { return Outcomes.retry(\"no\"); }",
                "CompletableFuture.runAsync(() -> { try { post(); } catch (Exception e) {} }).join();"
            })
    void aKnownCallWithoutAKey(String body) {
        Diagnostic one = check(body).only(CALL);
        contains(one.said().fix(), "ctx.id() + \":think\"");
        contains(one.said().why(), "runs again");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                // The key is there.
                "http.send(toBank().header(\"Idempotency-Key\", KEY).build(), BodyHandlers.ofString());",
                "http.send(toBank().setHeader(\"idempotency-key\", KEY).build(), BodyHandlers.ofString());",
                "http.send(toBank().headers(\"Accept\", \"json\", \"Idempotency-Key\", KEY).build(),"
                        + " BodyHandlers.ofString());",
                "http.send(toBank().header(\"PayPal-Request-Id\", KEY).build(), BodyHandlers.ofString());",
                "final String name = \"Idempotency-Key\";"
                        + " http.send(toBank().header(name, KEY).build(), BodyHandlers.ofString());",
                "HttpRequest.Builder r = toBank(); r.header(\"Accept\", \"json\")"
                        + ".header(\"Idempotency-Key\", KEY);"
                        + " http.send(r.build(), BodyHandlers.ofString());",
                "HttpRequest.Builder r = toBank(); with(r, \"Accept\", \"json\");"
                        + " with(r, \"Idempotency-Key\", KEY);"
                        + " http.send(r.build(), BodyHandlers.ofString());",
                "http.send(withKey(ctx), BodyHandlers.ofString());",
                "ok.newCall(new Request.Builder().url(\"u\").post(null).addHeader(\"Idempotency-Key\","
                        + " KEY).build()).execute();",
                "ok.newCall(new Request.Builder().post(null).headers(okhttp3.Headers.of(\"A\", \"b\","
                        + " \"Idempotency-Key\", KEY)).build()).execute();",
                "HttpPost r = new HttpPost(\"u\"); r.setHeader(\"Idempotency-Key\", KEY);"
                        + " apache.execute(r);",
                "HttpHeaders h = new HttpHeaders(); h.set(\"Idempotency-Key\", KEY);"
                        + " template.postForObject(\"u\", new HttpEntity<>(\"1\", h), String.class);",
                "HttpHeaders h = new HttpHeaders(); h.setAll(Map.of(\"Idempotency-Key\", KEY));"
                        + " template.exchange(\"u\", HttpMethod.POST, new HttpEntity<>(1, h), String.class);",
                "template.postForObject(\"u\", new HttpEntity<>(1, headersFor(ctx)), String.class);",
                "template.postForObject(\"u\", new HttpEntity<>(1, new HttpHeaders() {{"
                        + " set(\"Idempotency-Key\", KEY); }}), String.class);",
                "template.exchange(RequestEntity.post(\"u\").header(\"Idempotency-Key\", KEY).body(1),"
                        + " String.class);",
                "rest.post().uri(\"/c\").header(\"Idempotency-Key\", KEY).body(1).retrieve();",
                "rest.post().uri(\"/c\").headers(h -> h.set(\"Idempotency-Key\", KEY)).retrieve();",
                "target.request().header(\"Idempotency-Key\", KEY).post(1);",
                "Charge.create(null, RequestOptions.builder().setIdempotencyKey(KEY).build());",
                "RequestOptions options = RequestOptions.builder().setIdempotencyKey(KEY).build();"
                        + " Charge.create(null, options);",
                "emails.send(1, com.resend.core.net.RequestOptions.builder().setIdempotencyKey(KEY)"
                        + ".build());",
                // Nobody can tell whether it is there.
                "HttpRequest.Builder r = toBank(); Library.sign(r);"
                        + " http.send(r.build(), BodyHandlers.ofString());",
                "http.send(toBank().header(Library.next(1), KEY).build(), BodyHandlers.ofString());",
                "http.send(toBank().header(\"X-Request-Id\", ctx.id()).build(), BodyHandlers.ofString());",
                "http.send(Library.request(), BodyHandlers.ofString());",
                "http.send(HttpRequest.newBuilder(bank).POST(BodyPublishers.ofString("
                        + "\"{\\\"idempotency_key\\\": \\\"\" + KEY + \"\\\"}\")).build(),"
                        + " BodyHandlers.ofString());",
                "template.postForObject(\"u\", new Payment(1, KEY), String.class);",
                "template.postForObject(\"u\", Map.of(\"idempotency_key\", KEY), String.class);",
                "template.postForObject(\"u\", Library.headers(), String.class);",
                "Payment p = new Payment(1, null); p.requestId = KEY;"
                        + " template.postForObject(\"u\", p, String.class);",
                "Charge.create(null, optionsOf(ctx.payload()));",
                // A second time changes nothing.
                "http.send(HttpRequest.newBuilder(bank).build(), BodyHandlers.ofString());",
                "http.send(HttpRequest.newBuilder(bank).PUT(BodyPublishers.noBody()).build(),"
                        + " BodyHandlers.ofString());",
                "ok.newCall(new Request.Builder().url(\"u\").put(null).build()).execute();",
                "ok.newCall(new Request.Builder().url(\"u\").build()).execute();",
                "apache.execute(new HttpGet(\"u\"));",
                "template.getForObject(\"u\", String.class);",
                "template.exchange(\"u\", HttpMethod.PUT, new HttpEntity<>(1), String.class);",
                "template.exchange(RequestEntity.put(\"u\").body(1), String.class);",
                "rest.get().uri(\"/c\").retrieve();",
                "rest.put().uri(\"/c\").body(1).retrieve();",
                "target.request().get();",
                "Charge.retrieve(\"ch_1\");",
                "new com.twilio.rest.api.v2010.account.KeyCreator().create();",
                // Something else, or not known.
                "http.send(HttpRequest.newBuilder(bank).method(ctx.job().type(), null).build(),"
                        + " BodyHandlers.ofString());",
                "Library.post(\"https://bank\");",
                "new Payment(1, null).send();",
                "Callable<?> later = () -> { post(); return null; };"
            })
    void aCallThatIsLeftAlone(String body) {
        check(
                        body.replace("KEY", "ctx.id() + \":charge\""),
                        """
                        static final class Payment {
                            String requestId;
                            Payment(int total, String requestId) { this.requestId = requestId; }
                            void send() {}
                        }
                        static void with(HttpRequest.Builder request, String name, String value) {
                            request.header(name, value);
                        }
                        static HttpRequest withKey(WorkflowContext ctx) {
                            return toBank().header("Idempotency-Key", ctx.id() + ":charge").build();
                        }
                        static HttpHeaders headersFor(WorkflowContext ctx) {
                            HttpHeaders headers = new HttpHeaders();
                            headers.add("Idempotency-Key", ctx.id() + ":charge");
                            return headers;
                        }
                        static RequestOptions optionsOf(Object order) {
                            return Library.next(order) == null ? null : (RequestOptions) order;
                        }
                        """)
                .finds();
    }

    @Test
    void aClientOfSpringWithoutAKey() {
        // The usual way: the client comes from a builder that somebody else gives.
        Checked checked =
                Checked.files(
                        Map.of(
                                "Bank.java",
                                """
                                import org.springframework.web.client.RestClient;

                                class Bank {
                                    private final RestClient rest;

                                    Bank(RestClient.Builder builder) {
                                        rest = builder.baseUrl("https://bank").build();
                                    }

                                    void charge(Order order) {
                                        rest.post().uri("/charges").body(order).retrieve().toBodilessEntity();
                                    }
                                }

                                record Order(String id, int total) {}
                                """,
                                "Orders.java",
                                """
                                import com.ferricstore.*;

                                class Orders {
                                    private final Bank bank;

                                    Orders(Bank bank) { this.bank = bank; }

                                    void register(WorkflowClient flows) {
                                        flows.workflow("order", "charge").state("charge", this::charge);
                                    }

                                    Outcome charge(WorkflowContext ctx) {
                                        bank.charge((Order) ctx.payload());
                                        return Outcomes.complete(null);
                                    }
                                }
                                """));
        Diagnostic one = checked.only("FLOW101 recommendation charge");
        checked.isAt(one, "rest.post()");
        contains(one.said().message(), "rest.post().uri(\"/charges\").body(order).retrieve(...)");
        // The method has no WorkflowContext: the handler has to make the key.
        contains(one.said().fix(), "hand it to this method", "ctx.id() + \":charge\"");
    }

    @Test
    void aTypeThatIsNotFoundHidesAKey() {
        check(
                        "Missing h = new Missing(); h.key(1); template.postForObject(\"u\", h, String.class);")
                .finds();
    }

    @Test
    void codeThatNoHandlerCallsIsLeftAlone() {
        check("", "static void shop() throws Exception { post(); }").finds();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "() -> http.send(toBank().build(), BodyHandlers.ofString())",
                "App::pay",
                "() -> pay()",
                "() -> { return pay(); }",
                "payer(5)"
            })
    void whatAStepRunsCanRunTwice(String run) {
        Checked checked =
                code(
                        LIBRARIES
                                + agent(
                                        "ctx.step(\"pay\", "
                                                + run
                                                + ", \"ship\");\nreturn ship(ctx);",
                                        "agent.state(\"ship\", App::ship);")
                                + GIVEN
                                + """
                                static Object pay() throws Exception {
                                    return http.send(toBank().build(), BodyHandlers.ofString());
                                }
                                static Callable<Object> payer(int n) { return () -> pay(); }
                                static Outcome ship(WorkflowContext ctx) throws Exception {
                                    template.postForObject("https://post", 1, String.class);
                                    return Outcomes.complete(null);
                                }
                                """);
        // After the step the Flow is in the next state, and that one runs again.
        checked.goes("think", "ship").goes("ship", "completed");
        assertEquals(Set.of(CALL, "FLOW101 recommendation ship"), new TreeSet<>(checked.found()));
        assertEquals(2, checked.found().size());
    }

    @Test
    void callsAfterAReservationAreLeftAlone() {
        String body =
                """
                Map<String, Object> effect = client.effectReserve(ctx.id(), "pay", "payment",
                    EffectReserveOptions.builder(ctx.claim().leaseToken(), ctx.claim().fencingToken())
                        .idempotencyKey(ctx.id() + ":pay").build());
                if ("reserved".equals(new String((byte[]) effect.get("decision")))) { post(); }
                """;
        check(body).finds();
        // Nobody looks at what the server decided.
        check(body.replace("\"decision\"", "\"id\"")).finds(CALL);
    }

    // The key has to be right for the place

    @Test
    void aStateThatComesAgainNeedsTheRoundInTheKey() {
        String code =
                LIBRARIES
                        + agent(
                                "charges.create(null); return new TransitionOutcome(\"wait\", null, 5L, null);",
                                state(
                                        "wait",
                                        "if (ctx.payload() == null) return Outcomes.transition(\"NEXT\"); "
                                                + DONE))
                        + GIVEN;
        contains(code(code.replace("NEXT", "think")).only(CALL).said().fix(), "round");
        lacks(code(code.replace("NEXT", "wait")).only(CALL).said().fix(), "round");
    }

    @Test
    void aStepThatMayRunFromItsOwnStateIsNoRound() {
        Diagnostic one =
                code(LIBRARIES
                                + GIVEN
                                + """
                                        static Outcome pay(WorkflowContext ctx) throws Exception {
                                            ctx.step("pay", () -> { post(); return 1; }, "paid");
                                            return Outcomes.complete(null);
                                        }
                                        static void main() {
                                            flows.workflow("order", "new")
                                                .state("new", App::pay).state("paid", App::pay);
                                        }
                                        """)
                        .only("FLOW101 recommendation new");
        lacks(one.said().fix(), "round");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "for (int n = 0; n < 3; n++) { post(); }",
                "for (String each : List.of(\"a\", \"b\")) { post(); }",
                "while (ctx.payload() != null) { post(); }",
                "do { post(); } while (ctx.payload() != null);",
                "List.of(1, 2).forEach(each -> { try { post(); } catch (Exception e) {} });",
                "List.of(1, 2).stream().map(each -> template.postForObject(\"u\", each,"
                        + " String.class)).toList();"
            })
    void aCallInALoopNeedsTheItemInTheKey(String body) {
        contains(check(body).only(CALL).said().fix(), "loop");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "post();",
                "Optional.of(1).map(each -> template.postForObject(\"u\", each, String.class));",
                "for (int n = 0; n < 3; n++) { ctx.id(); } post();"
            })
    void aCallThatIsMadeOnceNeedsNoItem(String body) {
        lacks(check(body).only(CALL).said().fix(), "loop");
    }

    @Test
    void twoCallsOfAStateNeedTwoKeys() {
        Checked checked =
                check("template.postForObject(\"a\", 1, String.class);\ncharges.create(null);")
                        .finds(CALL, CALL);
        checked.report()
                .diagnostics()
                .forEach(each -> contains(each.said().fix(), "give each a key of its own"));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "client.startAndClaim(StartAndClaimOptions.builder(\"a\", \"agent\", \"think\", \"w\")"
                        + ".partitionKey(\"shop\").build());",
                "client.create(CreateOptions.builder(\"a\", \"agent\").state(\"think\")"
                        + ".partitionKey(\"shop\").build());"
            })
    void idsAreUniqueOnlyInTheirPartition(String start) {
        Diagnostic one = code(LIBRARIES + agent("post(); " + DONE, start) + GIVEN).only(CALL);
        contains(one.said().fix(), "ctx.partitionKey() + \":\" + ctx.id() + \":think\"");
    }

    @Test
    void theContextMayHaveAnotherName() {
        Diagnostic one =
                code(thinking("post();")
                                .replace("ctx ->", "flow ->")
                                .replace(
                                        "static void post() throws Exception {",
                                        "static void none() throws Exception {")
                                .replace(
                                        "    post();",
                                        "    http.send(toBank().build(), BodyHandlers.ofString());"))
                        .only(CALL);
        contains(one.said().fix(), "flow.id() + \":think\"");
    }

    @Test
    void oneLineThatSeveralStatesReachIsToldOnce() {
        Diagnostic one =
                code(LIBRARIES
                                + agent(
                                        "tell(ctx); return Outcomes.transition(\"ship\");",
                                        state("ship", "tell(ctx); " + DONE))
                                + GIVEN
                                + "static void tell(WorkflowContext ctx) {"
                                + " template.postForObject(\"u\", 1, String.class); }")
                        .only(CALL);
        contains(one.said().message(), "(also in \"ship\")");
        // Two states with one key would be one request for the service.
        contains(one.said().fix(), "each state");
    }

    // FLOW102: a key that is new each time

    static Stream<Arguments> keysThatAreNewEachTime() {
        List<String> made =
                List.of(
                        "UUID.randomUUID().toString()",
                        "String.valueOf(UUID.randomUUID())",
                        "ctx.id() + UUID.randomUUID()",
                        "String.format(\"%s:%d\", ctx.id(), System.currentTimeMillis())",
                        "ctx.id() + \":\" + Instant.now()",
                        "ctx.id() + new Date().getTime()",
                        "\"\" + Math.random()",
                        "\"\" + ThreadLocalRandom.current().nextInt()",
                        "Long.toString(new Random().nextLong())",
                        "newKey()",
                        "runId",
                        "ctx.id() + ctx.claim().fencingToken()",
                        "ctx.job().leaseToken()",
                        "UUID.randomUUID().toString().replace(\"-\", \"\")",
                        "new StringBuilder(ctx.id()).append(System.nanoTime()).toString()");
        List<String> calls =
                List.of(
                        "http.send(toBank().header(\"Idempotency-Key\", KEY).build(),"
                                + " BodyHandlers.ofString());",
                        "HttpHeaders h = new HttpHeaders(); h.set(\"Idempotency-Key\", KEY);"
                                + " template.postForObject(\"u\", new HttpEntity<>(1, h), String.class);",
                        "rest.post().headers(h -> h.set(\"Idempotency-Key\", KEY)).retrieve();",
                        "Charge.create(null, RequestOptions.builder().setIdempotencyKey(KEY).build());",
                        "template.postForObject(\"u\", Map.of(\"idempotency_key\", KEY), String.class);",
                        "own(100, KEY);",
                        "String name = KEY; own(100, name);",
                        "client.effectReserve(ctx.id(), \"pay\", \"payment\", EffectReserveOptions"
                                + ".builder(\"l\", 1).idempotencyKey(KEY).build());");
        return calls.stream().flatMap(call -> made.stream().map(each -> Arguments.of(each, call)));
    }

    @ParameterizedTest
    @MethodSource("keysThatAreNewEachTime")
    void aKeyThatIsNewEachTime(String made, String call) {
        Diagnostic one =
                check(
                                call.replace("KEY", made),
                                """
                                static final String runId = UUID.randomUUID().toString();
                                static String newKey() { return UUID.randomUUID().toString(); }
                                static void own(int total, String idempotencyKey) {}
                                """)
                        .only(KEY);
        contains(one.said().fix(), "ctx.id() + \":think\"");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "own(1, UUID.nameUUIDFromBytes(ctx.id().getBytes()).toString());",
                // The key is stored, and stays the same.
                "own(1, (String) ctx.step(\"key\", () -> UUID.randomUUID().toString(), \"think\"));",
                "own(1, (String) ctx.value(\"key\"));",
                "own(1, (String) ctx.payload());",
                "own(1, ctx.job().id());",
                "String key = (String) ctx.value(\"key\"); if (key == null) {"
                        + " key = UUID.randomUUID().toString(); } own(1, key);",
                "String key = (String) ctx.value(\"key\");"
                        + " own(1, key == null ? UUID.randomUUID().toString() : key);",
                // The time is no part of the key.
                "own((int) System.currentTimeMillis(), ctx.id());",
                "own(1, Library.next(1));",
                "own(1, ctx.id() + LocalDate.now());",
                // Something else is new.
                "other(1, UUID.randomUUID().toString());"
            })
    void aKeyThatStaysTheSame(String body) {
        check(
                        body,
                        "static void own(int total, String idempotencyKey) {}",
                        "static void other(int total, String name) {}")
                .finds();
    }

    @Test
    void bytesThatAreFilledWithSomethingElseEachTime() {
        check(
                        "byte[] token = new byte[16]; new Random().nextBytes(token);"
                                + " own(1, HexFormat.of().formatHex(token));",
                        "static void own(int total, String idempotencyKey) {}")
                .finds(KEY);
    }

    @Test
    void whatACallerMakesIsToldOnce() {
        Checked checked =
                check(
                        "pay(UUID.randomUUID().toString());",
                        "static void pay(String idempotencyKey) {"
                                + " Charge.create(null, options(idempotencyKey)); }",
                        "static RequestOptions options(String idempotencyKey) {"
                                + " return RequestOptions.builder().setIdempotencyKey(idempotencyKey)"
                                + ".build(); }");
        checked.isAt(checked.only(KEY), "pay(UUID.randomUUID().toString());");
    }

    // All of them

    @Test
    void aRecommendationCanBeKeptQuiet() {
        Checked checked =
                check(
                                """
                                post2(); // flow: ignore FLOW101 a second line in the log is fine
                                template.postForObject(
                                    "https://log", "", String.class); // flow: ignore FLOW101
                                java.sql.DriverManager.getConnection("db").createStatement()
                                    .execute("INSERT INTO log VALUES (1)"); // flow: ignore FLOW103
                                own(1, UUID.randomUUID().toString()); // flow: ignore FLOW102
                                """
                                        .replace(
                                                "post2();",
                                                "template.postForObject(\"a\", 1, String.class);"),
                                "static void own(int total, String idempotencyKey) {}")
                        .finds();
        assertEquals(4, checked.report().suppressed());
    }

    @Test
    void helpersThatCallEachOtherManyTimesAreReadOnce() {
        // Twelve helpers that call the next one four times make sixteen million ways to the call.
        String helpers =
                IntStream.range(0, 12)
                        .mapToObj(
                                n ->
                                        "static void step"
                                                + n
                                                + "() { "
                                                + ("step" + (n + 1) + "(); ").repeat(4)
                                                + "}\n")
                        .collect(Collectors.joining());
        check(
                        "step0();",
                        helpers,
                        "static void step12() { template.postForObject(\"u\", 1, String.class); }")
                .finds(CALL);
    }

    @Test
    void theNameOfALongChainIsShort() {
        Map<String, String> names = new HashMap<>();
        names.put("post();", "http.send(...)");
        names.put(
                "rest.post().uri(\"/charges\").header(\"Accept\", \"json\").body(\"1\").retrieve();",
                "rest...retrieve(...)");
        names.forEach(
                (body, name) ->
                        contains(
                                check(body).only(CALL).said().message(),
                                "\"think\" calls " + name + " without"));
    }
}
