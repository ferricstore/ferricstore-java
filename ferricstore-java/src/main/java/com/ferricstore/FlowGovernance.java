package com.ferricstore;

import static com.ferricstore.CommandArgs.append;
import static com.ferricstore.CommandArgs.appendBool;
import static com.ferricstore.CommandArgs.args;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Records that all your workers share: who allowed what, how much is spent, how many run at once,
 * which service is down. Get it with {@link FerricStoreClient#flowGovernance()}.
 *
 * <ul>
 *   <li>Ask a person first: {@link #approvalRequest(String, ApprovalRequestOptions)}
 *   <li>Spend no more than so much an hour: {@link #budgetReserve(String, long,
 *       BudgetReserveOptions)}
 *   <li>Let only so many run at once: {@link #limitLease(String, long, long, long, Long, Long)}
 *   <li>Leave a service alone while it is down: {@link #circuitOpen(String, CircuitOpenOptions)}
 *   <li>Do something outside only once: {@link FerricStoreClient#effectReserve(String, String,
 *       String, EffectReserveOptions)}
 * </ul>
 *
 * <strong>The server keeps the books, and your workers act on them.</strong> A granted approval
 * moves no Flow, and an open circuit stops no claim: the worker asks, and does what the answer
 * says.
 *
 * <p>A <em>scope</em> is your own name for what is counted, such as {@code refunds} or {@code
 * llm-tokens}. Text in the answers is undecoded {@code byte[]}, numbers are {@link Long}.
 *
 * <p>A "no", such as an empty budget, is a {@link NativeServerException}. <strong>FerricStore
 * (Elixir) 0.12.26 sends it in a form this client cannot read on a native connection</strong>: you
 * get a {@link NativeProtocolException} instead, and the connection is closed, so connect again.
 * ferricstore2 is not affected.
 *
 * <p>Set 600 of 1,000 tokens an hour aside before calling a model:
 *
 * <pre>{@code
 * try {
 *     client.flowGovernance().budgetReserve("llm-tokens", 600,
 *             FlowGovernance.BudgetReserveOptions.builder()
 *                     .limit(1_000)
 *                     .windowMs(3_600_000)
 *                     .reservationId("call-1")
 *                     .build());
 *     client.flowGovernance().budgetCommit("llm-tokens", "call-1", 250, null, null);
 * } catch (NativeServerException noBudget) {
 *     System.err.println("try again in " + noBudget.retryAfterMs() + " ms");
 * }
 * }</pre>
 */
public final class FlowGovernance {
    private static final int MAX_LIMIT_MUTATION_AMOUNT = 1_000;
    private static final Set<String> APPROVAL_STATUSES = Set.of("pending", "approved", "rejected");

    private final CommandExecutor executor;

    FlowGovernance(CommandExecutor executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    /**
     * Lists everything that was decided about the effects of one Flow, refusals included, for an
     * audit. Effects are made with {@link FerricStoreClient#effectReserve(String, String, String,
     * EffectReserveOptions)}.
     *
     * <pre>{@code
     * for (Map<String, Object> entry : client.flowGovernance().ledger("order-1001",
     *         FlowGovernance.LedgerOptions.builder().partitionKey("customer-7").build())) {
     *     String kind = new String((byte[]) entry.get("kind"), StandardCharsets.UTF_8);
     *     System.out.println(Instant.ofEpochMilli((Long) entry.get("at_ms")) + " " + kind);
     * }
     * }</pre>
     *
     * @param id the Flow
     * @param options which entries; {@code null} for the first 100 of a Flow without a partition
     * @return the entries, oldest first unless you turn the order round; {@code kind} is for
     *     example {@code effect_reserved}, {@code effect_confirmed} or {@code effect_denied}. Text
     *     in the answer is undecoded {@code byte[]}.
     */
    public List<Map<String, Object>> ledger(String id, LedgerOptions options) {
        FlowValidation.requireText(id, "flow id");
        LedgerOptions effective = options == null ? LedgerOptions.builder().build() : options;
        List<Object> command = args(FlowCommand.GOVERNANCE_LEDGER.wireName(), id);
        append(command, "PARTITION", effective.partitionKey());
        append(command, "LIMIT", effective.limit());
        append(command, "FROM_MS", effective.fromMs());
        append(command, "TO_MS", effective.toMs());
        appendBool(command, "REV", effective.reverse());
        return Resp.maps(executor.execute(command));
    }

    /**
     * Asks a person for a yes or no, on record. Move the Flow to a waiting state, show the pending
     * approvals on a page of yours, and {@link FerricStoreClient#signal(String, SignalOptions)
     * signal} the Flow when somebody has decided.
     *
     * <p>A refund over 100 EUR needs a person:
     *
     * <pre>{@code
     * client.flowGovernance().approvalRequest("refund-7",
     *         FlowGovernance.ApprovalRequestOptions.builder("order-1001", "refunds")
     *                 .reason("140 EUR, the parcel was lost")
     *                 .requestedBy("refund-worker")
     *                 .assignees(List.of("ann", "bob"))
     *                 .timeoutMs(Duration.ofDays(1).toMillis())
     *                 .build());
     * }</pre>
     *
     * @param id the approval's own id
     * @param options what is asked, and by whom
     * @return the approval; {@code status} is {@code pending}. Text in the answer is undecoded
     *     {@code byte[]}.
     * @throws IllegalArgumentException if the id is blank
     */
    public Map<String, Object> approvalRequest(String id, ApprovalRequestOptions options) {
        FlowValidation.requireText(id, "approval id");
        Objects.requireNonNull(options, "options");
        List<Object> command = args(FlowCommand.APPROVAL_REQUEST.wireName(), id);
        append(command, "FLOW_ID", options.flowId());
        append(command, "SCOPE", options.scope());
        append(command, "REASON", options.reason());
        append(command, "REQUESTED_BY", options.requestedBy());
        if (!options.assignees().isEmpty()) {
            append(command, "ASSIGNEES", options.assignees());
        }
        append(command, "POLICY_HASH", options.policyHash());
        append(command, "POLICY_VERSION", options.policyVersion());
        append(command, "TIMEOUT_MS", options.timeoutMs());
        append(command, "EXPIRES_AT_MS", options.expiresAtMs());
        append(command, "NOW", options.nowMs());
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Records a yes. The first decision counts and cannot be changed.
     *
     * <pre>{@code
     * client.flowGovernance().approvalApprove("refund-7", "ann", "the tracking shows it", null);
     * client.signal("order-1001", SignalOptions.builder("refund-approved")
     *         .partitionKey("customer-7")
     *         .ifState("waiting-for-approval")
     *         .transitionTo("refund")
     *         .build());
     * }</pre>
     *
     * @param id the approval
     * @param approver who decided. The server notes the name and does not check that this person
     *     may decide: that is your job
     * @param reason why; {@code null} for none
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return the approval; {@code status} is {@code approved}. Text in the answer is undecoded
     *     {@code byte[]}.
     * @throws NativeServerException if it was decided before, also when it was approved
     */
    public Map<String, Object> approvalApprove(
            String id, String approver, String reason, Long nowMs) {
        return approvalDecision(FlowCommand.APPROVAL_APPROVE, id, approver, reason, nowMs);
    }

    /**
     * Records a no. The first decision counts and cannot be changed.
     *
     * <pre>{@code
     * client.flowGovernance().approvalReject("refund-7", "bob", "the parcel arrived", null);
     * }</pre>
     *
     * @param id the approval
     * @param approver who decided
     * @param reason why; {@code null} for none
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return the approval; {@code status} is {@code rejected}. Text in the answer is undecoded
     *     {@code byte[]}.
     * @throws NativeServerException if it was decided before
     */
    public Map<String, Object> approvalReject(
            String id, String approver, String reason, Long nowMs) {
        return approvalDecision(FlowCommand.APPROVAL_REJECT, id, approver, reason, nowMs);
    }

    /**
     * Reads one approval. When its time is up it still reads {@code pending} until somebody tries
     * to decide; then it is {@code expired}. So compare {@code expires_at_ms} with the time when
     * you show it.
     *
     * <pre>{@code
     * Map<String, Object> refund = client.flowGovernance().approvalGet("refund-7");
     * if (refund != null) {
     *     String status = new String((byte[]) refund.get("status"), StandardCharsets.UTF_8);
     *     System.out.println("the refund is " + status);
     * }
     * }</pre>
     *
     * @param id the approval
     * @return the approval, or {@code null} when there is none; {@code status} is {@code pending},
     *     {@code approved}, {@code rejected} or {@code expired}. Text in the answer is undecoded
     *     {@code byte[]}.
     */
    public Map<String, Object> approvalGet(String id) {
        FlowValidation.requireText(id, "approval id");
        return Resp.optionalMap(executor.execute(args(FlowCommand.APPROVAL_GET.wireName(), id)));
    }

    /**
     * Lists approvals, the newest first: what a person has to look at.
     *
     * <pre>{@code
     * List<Map<String, Object>> open = client.flowGovernance().approvalList(
     *         FlowGovernance.ApprovalListOptions.builder().status("pending").scope("refunds").build());
     * System.out.println(open.size() + " refunds wait for a decision");
     * }</pre>
     *
     * @param options which approvals; {@code null} for the newest 100
     * @return the approvals; empty when there are none. Text in the answer is undecoded {@code
     *     byte[]}.
     */
    public List<Map<String, Object>> approvalList(ApprovalListOptions options) {
        ApprovalListOptions effective =
                options == null ? ApprovalListOptions.builder().build() : options;
        List<Object> command = args(FlowCommand.APPROVAL_LIST.wireName());
        appendApprovalFilters(command, effective);
        return Resp.maps(executor.execute(command));
    }

    /**
     * Reads approvals, budgets, limits and circuits together, for an operator's page.
     *
     * <pre>{@code
     * Map<?, ?> counts = (Map<?, ?>) client.flowGovernance().overview(null).get("counts");
     * System.out.println(counts.get("pending_approvals") + " approvals wait, "
     *         + counts.get("open_circuits") + " services are down");
     * }</pre>
     *
     * @param options which entries, and how many of each kind; {@code null} for all, 100 of each
     * @return {@code approvals}, {@code budgets}, {@code limits}, {@code circuits} and their {@code
     *     counts}. Text in the answer is undecoded {@code byte[]}.
     */
    public Map<String, Object> overview(ApprovalListOptions options) {
        ApprovalListOptions effective =
                options == null ? ApprovalListOptions.builder().build() : options;
        List<Object> command = args(FlowCommand.GOVERNANCE_OVERVIEW.wireName());
        appendApprovalFilters(command, effective);
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Tells all workers to leave a service alone for a while. Nothing opens a circuit by itself: a
     * worker that sees the service fail does it, and the others look with {@link
     * #circuitGet(String)} before they call.
     *
     * <pre>{@code
     * client.flowGovernance().circuitOpen("card-provider",
     *         FlowGovernance.CircuitOpenOptions.builder().openMs(60_000).build());
     * }</pre>
     *
     * @param scope the service
     * @param options for how long, and your rules for opening it; {@code null} for 30 seconds
     * @return the circuit; {@code status} is {@code open}. Text in the answer is undecoded {@code
     *     byte[]}.
     * @throws IllegalArgumentException if the scope is blank
     */
    public Map<String, Object> circuitOpen(String scope, CircuitOpenOptions options) {
        FlowValidation.requireText(scope, "scope");
        CircuitOpenOptions effective =
                options == null ? CircuitOpenOptions.builder().build() : options;
        List<Object> command = args(FlowCommand.CIRCUIT_OPEN.wireName(), scope);
        append(command, "OPEN_MS", effective.openMs());
        append(command, "FAILURE_THRESHOLD", effective.failureThreshold());
        append(command, "WINDOW_MS", effective.windowMs());
        append(command, "MIN_CALLS", effective.minCalls());
        append(command, "FAILURE_RATE_PCT", effective.failureRatePct());
        append(command, "LATENCY_THRESHOLD_MS", effective.latencyThresholdMs());
        if (!effective.errorClasses().isEmpty()) {
            append(command, "ERROR_CLASSES", effective.errorClasses());
        }
        append(command, "HALF_OPEN_MAX_PROBES", effective.halfOpenMaxProbes());
        append(command, "HALF_OPEN_SUCCESS_THRESHOLD", effective.halfOpenSuccessThreshold());
        append(command, "NOW", effective.nowMs());
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Tells all workers that the service is back.
     *
     * <pre>{@code
     * client.flowGovernance().circuitClose("card-provider", null);
     * }</pre>
     *
     * @param scope the service
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return the circuit; {@code status} is {@code closed}, also when it was never opened. Text in
     *     the answer is undecoded {@code byte[]}.
     */
    public Map<String, Object> circuitClose(String scope, Long nowMs) {
        FlowValidation.requireText(scope, "scope");
        FlowValidation.requireOptionalNonNegative(nowMs, "nowMs");
        List<Object> command = args(FlowCommand.CIRCUIT_CLOSE.wireName(), scope);
        append(command, "NOW", nowMs);
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Reads one circuit. Look at it before you call the service.
     *
     * <p>{@code status} stays {@code open} until somebody closes the circuit. Compare {@code
     * opened_at_ms} plus {@code open_ms} with the time to see whether it is worth trying again.
     *
     * <pre>{@code
     * Map<String, Object> cards = client.flowGovernance().circuitGet("card-provider");
     * boolean leaveAlone = cards != null
     *         && "open".equals(new String((byte[]) cards.get("status"), StandardCharsets.UTF_8))
     *         && (Long) cards.get("opened_at_ms") + (Long) cards.get("open_ms")
     *                 > System.currentTimeMillis();
     * }</pre>
     *
     * @param scope the service
     * @return the circuit, or {@code null} when it was never opened. Text in the answer is
     *     undecoded {@code byte[]}.
     */
    public Map<String, Object> circuitGet(String scope) {
        FlowValidation.requireText(scope, "scope");
        return Resp.optionalMap(executor.execute(args(FlowCommand.CIRCUIT_GET.wireName(), scope)));
    }

    /**
     * Sets part of a budget aside before you spend it, so ten workers together stay below it even
     * while their calls still run. Say afterwards what it really cost with {@link
     * #budgetCommit(String, String, long, Map, Long)}, or give it back with {@link
     * #budgetRelease(String, String, Long)}.
     *
     * <p>At most 50,00 EUR of text messages a day:
     *
     * <pre>{@code
     * Map<String, Object> budget = client.flowGovernance().budgetReserve("sms-cents", 8,
     *         FlowGovernance.BudgetReserveOptions.builder()
     *                 .limit(5_000)
     *                 .windowMs(Duration.ofDays(1).toMillis())
     *                 .reservationId("sms-771")
     *                 .build());
     * System.out.println(budget.get("remaining") + " cents left today");
     * }</pre>
     *
     * @param scope the budget
     * @param amount how much to set aside, 1 or more, in any whole unit: cents, tokens
     * @param options the size of the budget and the name of the reservation; {@code null} takes the
     *     budget as it is
     * @return the budget and the reservation: {@code used}, {@code remaining}, {@code
     *     reservation_id}, {@code status}. Text in the answer is undecoded {@code byte[]}.
     * @throws NativeServerException if there is not that much left; {@link
     *     NativeServerException#retryAfterMs()} says when the budget starts anew. Also when the
     *     budget is new and has no limit yet
     * @throws IllegalArgumentException if the scope is blank or the amount is not positive
     */
    public Map<String, Object> budgetReserve(
            String scope, long amount, BudgetReserveOptions options) {
        FlowValidation.requireText(scope, "scope");
        FlowValidation.requirePositive(amount, "amount");
        BudgetReserveOptions effective =
                options == null ? BudgetReserveOptions.builder().build() : options;
        List<Object> command = args(FlowCommand.BUDGET_RESERVE.wireName(), scope);
        append(command, "AMOUNT", amount);
        append(command, "LIMIT", effective.limit());
        append(command, "WINDOW_MS", effective.windowMs());
        append(command, "RESERVATION_ID", effective.reservationId());
        append(command, "NOW", effective.nowMs());
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Says what a reservation really cost. What was set aside and not used is free again.
     *
     * <pre>{@code
     * client.flowGovernance().budgetCommit(
     *         "llm-tokens", "call-1", 250, Map.of("model", "small"), null);
     * }</pre>
     *
     * @param scope the budget
     * @param reservationId the reservation
     * @param actualAmount what it cost; it may be more than was reserved
     * @param usage notes of your own, such as the model; {@code null} for none
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return the budget and the reservation, now {@code committed}. Text in the answer is
     *     undecoded {@code byte[]}.
     * @throws NativeServerException if there is no such reservation, or it was given back
     */
    public Map<String, Object> budgetCommit(
            String scope,
            String reservationId,
            long actualAmount,
            Map<String, ?> usage,
            Long nowMs) {
        validateBudgetSettlement(scope, reservationId, nowMs);
        FlowValidation.requireNonNegative(actualAmount, "actualAmount");
        List<Object> command = args(FlowCommand.BUDGET_COMMIT.wireName(), scope);
        append(command, "RESERVATION_ID", reservationId);
        append(command, "ACTUAL_AMOUNT", actualAmount);
        append(command, "USAGE", usage);
        append(command, "NOW", nowMs);
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Gives a reservation back, because the call was never made.
     *
     * <pre>{@code
     * client.flowGovernance().budgetRelease("llm-tokens", "call-2", null);
     * }</pre>
     *
     * @param scope the budget
     * @param reservationId the reservation
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return the budget and the reservation, now {@code released}. Text in the answer is undecoded
     *     {@code byte[]}.
     * @throws NativeServerException if there is no such reservation, or it was committed
     */
    public Map<String, Object> budgetRelease(String scope, String reservationId, Long nowMs) {
        validateBudgetSettlement(scope, reservationId, nowMs);
        List<Object> command = args(FlowCommand.BUDGET_RELEASE.wireName(), scope);
        append(command, "RESERVATION_ID", reservationId);
        append(command, "NOW", nowMs);
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Reads one budget.
     *
     * <pre>{@code
     * Map<String, Object> tokens = client.flowGovernance().budgetGet("llm-tokens");
     * if (tokens != null) {
     *     System.out.println(tokens.get("used") + " of " + tokens.get("limit") + " tokens used");
     * }
     * }</pre>
     *
     * @param scope the budget
     * @return {@code limit}, {@code window_ms}, {@code used}, {@code remaining} and more, or {@code
     *     null} when there is no such budget
     */
    public Map<String, Object> budgetGet(String scope) {
        FlowValidation.requireText(scope, "scope");
        return Resp.optionalMap(executor.execute(args(FlowCommand.BUDGET_GET.wireName(), scope)));
    }

    /**
     * Lists budgets.
     *
     * <pre>{@code
     * for (Map<String, Object> budget : client.flowGovernance().budgetList(null)) {
     *     String scope = new String((byte[]) budget.get("scope"), StandardCharsets.UTF_8);
     *     System.out.println(scope + ": " + budget.get("remaining") + " left");
     * }
     * }</pre>
     *
     * @param options which budgets; {@code null} for the first 100
     * @return the budgets; empty when there are none. Text in the answer is undecoded {@code
     *     byte[]}.
     */
    public List<Map<String, Object>> budgetList(FilterOptions options) {
        FilterOptions effective = options == null ? FilterOptions.builder().build() : options;
        List<Object> command = args(FlowCommand.BUDGET_LIST.wireName());
        appendFilter(command, effective, false);
        return Resp.maps(executor.execute(command));
    }

    /**
     * Takes credits of a limit for your process, for something of which only so many may run at
     * once, such as connections to an old database. Ask again before the time is up to keep them;
     * the credits of a process that dies come back by themselves.
     *
     * <p>Then {@link #limitSpend(String, long, long, Long) spend} one for each thing you start, and
     * {@link #limitRelease(String, long, List, Long) release} it when that has ended.
     *
     * <p>For Flows of a type you do not need this: the {@code running} limit of the type's policy
     * holds claims back by itself.
     *
     * <p>At most ten connections in all; this process takes two of them for a minute:
     *
     * <pre>{@code
     * FlowGovernance governance = client.flowGovernance();
     * governance.limitLease("old-database", 0, 2, 60_000, 10L, null);
     * Map<String, Object> spent = governance.limitSpend("old-database", 0, 1, null);
     * List<String> used = ((List<?>) spent.get("reservation_ids")).stream()
     *         .map(id -> new String((byte[]) id, StandardCharsets.UTF_8))
     *         .toList();
     * governance.limitRelease("old-database", 0, used, null);
     * }</pre>
     *
     * @param scope the limit
     * @param shardId which of your processes asks: a number from 0, below the server's number of
     *     shards. Give every process its own
     * @param amount how many credits, 1 to 1,000
     * @param ttlMs how long they are yours unless you ask again, in milliseconds
     * @param limit how many there are in all; needed the first time, then {@code null} keeps it
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return {@code lease} (what you have: {@code available}, {@code in_use}, {@code
     *     expires_at_ms}) and {@code owner} (the whole limit, with {@code free}). Text in the
     *     answer is undecoded {@code byte[]}.
     * @throws NativeServerException if there are not enough free credits, or the number of the
     *     process is too high
     * @throws IllegalArgumentException if a value is out of range
     */
    public Map<String, Object> limitLease(
            String scope, long shardId, long amount, long ttlMs, Long limit, Long nowMs) {
        validateLimitMutation(scope, shardId, amount, nowMs);
        FlowValidation.requirePositive(ttlMs, "ttlMs");
        if (ttlMs > FlowValidation.MAX_EXACT_INTEGER) {
            throw new IllegalArgumentException("ttlMs exceeds exact integer range");
        }
        FlowValidation.requireOptionalNonNegative(limit, "limit");
        if (nowMs != null && nowMs > FlowValidation.MAX_EXACT_INTEGER - ttlMs) {
            throw new IllegalArgumentException("nowMs plus ttlMs exceeds exact integer range");
        }
        List<Object> command = args(FlowCommand.LIMIT_LEASE.wireName(), scope);
        append(command, "SHARD_ID", shardId);
        append(command, "AMOUNT", amount);
        append(command, "LIMIT", limit);
        append(command, "TTL_MS", ttlMs);
        append(command, "NOW", nowMs);
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Uses credits that your process has leased, just before you start something.
     *
     * <pre>{@code
     * Map<String, Object> spent = client.flowGovernance().limitSpend("old-database", 0, 1, null);
     * System.out.println("keep these for the release: " + spent.get("reservation_ids"));
     * }</pre>
     *
     * @param scope the limit
     * @param shardId the number of your process, as in {@link #limitLease(String, long, long, long,
     *     Long, Long)}
     * @param amount how many credits, 1 to 1,000
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return {@code lease}, {@code owner} and {@code reservation_ids}, which you need to give the
     *     credits back. Text in the answer is undecoded {@code byte[]}.
     * @throws NativeServerException if your process has not that many credits left
     */
    public Map<String, Object> limitSpend(String scope, long shardId, long amount, Long nowMs) {
        validateLimitMutation(scope, shardId, amount, nowMs);
        List<Object> command = args(FlowCommand.LIMIT_SPEND.wireName(), scope);
        append(command, "SHARD_ID", shardId);
        append(command, "AMOUNT", amount);
        append(command, "NOW", nowMs);
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Gives used credits back, because the thing you started has ended.
     *
     * <pre>{@code
     * List<String> used = List.of("flr1:1:NJExonDsJVbyokvn:1"); // from limitSpend
     * client.flowGovernance().limitRelease("old-database", 0, used, null);
     * }</pre>
     *
     * @param scope the limit
     * @param shardId the number of your process
     * @param reservationIds the ids that {@link #limitSpend(String, long, long, Long)} gave you, up
     *     to 1,000
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return the whole limit, with {@code free} and the {@code leases}. Text in the answer is
     *     undecoded {@code byte[]}.
     * @throws IllegalArgumentException if an id is blank or listed twice, or there is none
     */
    public Map<String, Object> limitRelease(
            String scope, long shardId, List<String> reservationIds, Long nowMs) {
        FlowValidation.requireText(scope, "scope");
        FlowValidation.requireNonNegative(shardId, "shardId");
        FlowValidation.requireOptionalExactNonNegative(nowMs, "nowMs");
        FlowValidation.requireUniqueTextList(
                reservationIds, "reservationIds", MAX_LIMIT_MUTATION_AMOUNT, 256);
        List<Object> command = args(FlowCommand.LIMIT_RELEASE.wireName(), scope);
        append(command, "SHARD_ID", shardId);
        append(command, "RESERVATION_IDS", List.copyOf(reservationIds));
        append(command, "NOW", nowMs);
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Reads one limit.
     *
     * <pre>{@code
     * Map<String, Object> connections = client.flowGovernance().limitGet("old-database", null);
     * if (connections != null) {
     *     System.out.println(connections.get("free") + " connections are free");
     * }
     * }</pre>
     *
     * @param scope the limit
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return {@code limit}, {@code free} and the {@code leases}, or {@code null} when there is no
     *     such limit. Text in the answer is undecoded {@code byte[]}.
     */
    public Map<String, Object> limitGet(String scope, Long nowMs) {
        FlowValidation.requireText(scope, "scope");
        FlowValidation.requireOptionalExactNonNegative(nowMs, "nowMs");
        List<Object> command = args(FlowCommand.LIMIT_GET.wireName(), scope);
        append(command, "NOW", nowMs);
        return Resp.optionalMap(executor.execute(command));
    }

    /**
     * Lists limits, those of type policies too; their scope starts with {@code flow-running:}.
     *
     * <pre>{@code
     * System.out.println(client.flowGovernance().limitList(null).size() + " limits");
     * }</pre>
     *
     * @param options which limits; {@code null} for the first 100
     * @return the limits; empty when there are none. Text in the answer is undecoded {@code
     *     byte[]}.
     */
    public List<Map<String, Object>> limitList(FilterOptions options) {
        FilterOptions effective = options == null ? FilterOptions.builder().build() : options;
        List<Object> command = args(FlowCommand.LIMIT_LIST.wireName());
        appendFilter(command, effective, true);
        return Resp.maps(executor.execute(command));
    }

    private Map<String, Object> approvalDecision(
            FlowCommand flowCommand, String id, String approver, String reason, Long nowMs) {
        FlowValidation.requireText(id, "approval id");
        FlowValidation.requireText(approver, "approver");
        FlowValidation.requireOptionalNonNegative(nowMs, "nowMs");
        List<Object> command = args(flowCommand.wireName(), id);
        append(command, "APPROVER", approver);
        append(command, "REASON", reason);
        append(command, "NOW", nowMs);
        return Resp.parseKv(executor.execute(command));
    }

    private static void appendApprovalFilters(List<Object> command, ApprovalListOptions options) {
        append(command, "STATUS", options.status());
        append(command, "SCOPE", options.scope());
        append(command, "PARTITION", options.partitionKey());
        append(command, "FLOW_ID", options.flowId());
        append(command, "LIMIT", options.limit());
    }

    private static void appendFilter(
            List<Object> command, FilterOptions options, boolean includeNow) {
        append(command, "SCOPE", options.scope());
        append(command, "PARTITION", options.partitionKey());
        append(command, "LIMIT", options.limit());
        if (includeNow) {
            append(command, "NOW", options.nowMs());
        }
    }

    private static void validateBudgetSettlement(String scope, String reservationId, Long nowMs) {
        FlowValidation.requireText(scope, "scope");
        FlowValidation.requireText(reservationId, "reservationId");
        FlowValidation.requireOptionalNonNegative(nowMs, "nowMs");
    }

    private static void validateLimitMutation(String scope, long shardId, long amount, Long nowMs) {
        FlowValidation.requireText(scope, "scope");
        FlowValidation.requireNonNegative(shardId, "shardId");
        FlowValidation.requirePositive(amount, "amount");
        if (amount > MAX_LIMIT_MUTATION_AMOUNT) {
            throw new IllegalArgumentException("amount cannot exceed " + MAX_LIMIT_MUTATION_AMOUNT);
        }
        FlowValidation.requireOptionalExactNonNegative(nowMs, "nowMs");
    }

    /**
     * Which entries of a Flow's ledger to read.
     *
     * <pre>{@code
     * FlowGovernance.LedgerOptions.builder().partitionKey("customer-7").limit(20).build();
     * }</pre>
     *
     * @param partitionKey the Flow's partition; {@code null} for a Flow created without one
     * @param limit how many entries at most, up to 1,000; {@code null} means 100
     * @param fromMs not before this time, in milliseconds since 1970
     * @param toMs not after this time, in milliseconds since 1970
     * @param reverse {@code true} for the newest first
     */
    public record LedgerOptions(
            String partitionKey, Integer limit, Long fromMs, Long toMs, Boolean reverse) {
        /**
         * Checks the numbers.
         *
         * @throws IllegalArgumentException if a number is out of range
         */
        public LedgerOptions {
            if (limit != null) {
                FlowValidation.requirePositive(limit, "limit");
            }
            FlowValidation.requireOptionalNonNegative(fromMs, "fromMs");
            FlowValidation.requireOptionalNonNegative(toMs, "toMs");
            if (fromMs != null && toMs != null && fromMs > toMs) {
                throw new IllegalArgumentException("fromMs must not exceed toMs");
            }
        }

        /**
         * Starts the description.
         *
         * <pre>{@code
         * FlowGovernance.LedgerOptions.builder().reverse(true).build();
         * }</pre>
         *
         * @return a new builder for the first 100 entries
         */
        public static LedgerOptionsBuilder builder() {
            return new LedgerOptionsBuilder();
        }
    }

    /**
     * Collects the settings for {@link LedgerOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <pre>{@code
     * FlowGovernance.LedgerOptions.builder().reverse(true).limit(5).build();
     * }</pre>
     */
    public static final class LedgerOptionsBuilder {
        private String partitionKey;
        private Integer limit;
        private Long fromMs;
        private Long toMs;
        private Boolean reverse;

        private LedgerOptionsBuilder() {}

        /**
         * The partition the Flow was created with.
         *
         * @param value the partition key; {@code null} for a Flow created without one
         * @return this builder
         */
        public LedgerOptionsBuilder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * How many entries at most.
         *
         * @param value up to 1,000; the default is 100
         * @return this builder
         */
        public LedgerOptionsBuilder limit(int value) {
            limit = value;
            return this;
        }

        /**
         * Leaves out what happened before a time.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public LedgerOptionsBuilder fromMs(long value) {
            fromMs = value;
            return this;
        }

        /**
         * Leaves out what happened after a time.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public LedgerOptionsBuilder toMs(long value) {
            toMs = value;
            return this;
        }

        /**
         * Turns the order round: the newest entry first.
         *
         * @param value {@code true} for the newest first; the default is {@code false}
         * @return this builder
         */
        public LedgerOptionsBuilder reverse(boolean value) {
            reverse = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowGovernance#ledger(String, LedgerOptions)}
         * @throws IllegalArgumentException if a number is out of range
         */
        public LedgerOptions build() {
            return new LedgerOptions(partitionKey, limit, fromMs, toMs, reverse);
        }
    }

    /**
     * What a person is asked to allow. See {@link FlowGovernance#approvalRequest(String,
     * ApprovalRequestOptions)}.
     *
     * <pre>{@code
     * FlowGovernance.ApprovalRequestOptions.builder("order-1001", "refunds")
     *         .reason("140 EUR, the parcel was lost")
     *         .build();
     * }</pre>
     *
     * @param flowId the Flow that asks
     * @param scope what it is about, such as {@code refunds}
     * @param reason why it is asked
     * @param requestedBy who asks
     * @param assignees who may decide; for your page only, the server does not check it
     * @param policyHash your note on the rule that made you ask
     * @param policyVersion the version of that rule, a text or a number
     * @param timeoutMs how long there is to decide, in milliseconds; {@code null} for ever
     * @param expiresAtMs or until when, in milliseconds since 1970
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     */
    public record ApprovalRequestOptions(
            String flowId,
            String scope,
            String reason,
            String requestedBy,
            List<String> assignees,
            String policyHash,
            Object policyVersion,
            Long timeoutMs,
            Long expiresAtMs,
            Long nowMs) {
        /**
         * Checks the values and copies the list.
         *
         * @throws IllegalArgumentException if a text is blank, a number is out of range, or the
         *     version is neither text nor number
         */
        public ApprovalRequestOptions {
            FlowValidation.requireText(flowId, "flowId");
            FlowValidation.requireText(scope, "scope");
            assignees = ImmutableCopies.list(assignees);
            FlowValidation.requireTextList(assignees, "assignees", true);
            FlowValidation.requireOptionalPositive(timeoutMs, "timeoutMs");
            FlowValidation.requireOptionalNonNegative(expiresAtMs, "expiresAtMs");
            FlowValidation.requireOptionalNonNegative(nowMs, "nowMs");
            if (policyVersion != null
                    && !(policyVersion instanceof String || policyVersion instanceof Number)) {
                throw new IllegalArgumentException("policyVersion must be text or a number");
            }
        }

        /**
         * Starts the description of a question.
         *
         * <pre>{@code
         * FlowGovernance.ApprovalRequestOptions.builder("post-12", "publish").build();
         * }</pre>
         *
         * @param flowId the Flow that asks
         * @param scope what it is about, such as {@code refunds}
         * @return a new builder
         */
        public static ApprovalRequestOptionsBuilder builder(String flowId, String scope) {
            return new ApprovalRequestOptionsBuilder(flowId, scope);
        }
    }

    /**
     * Collects the settings for {@link ApprovalRequestOptions}. Every method returns the builder,
     * so calls can be chained.
     *
     * <pre>{@code
     * FlowGovernance.ApprovalRequestOptions.builder("post-12", "publish")
     *         .requestedBy("writer-agent")
     *         .assignees(List.of("ann"))
     *         .build();
     * }</pre>
     */
    public static final class ApprovalRequestOptionsBuilder {
        private final String flowId;
        private final String scope;
        private String reason;
        private String requestedBy;
        private List<String> assignees = List.of();
        private String policyHash;
        private Object policyVersion;
        private Long timeoutMs;
        private Long expiresAtMs;
        private Long nowMs;

        private ApprovalRequestOptionsBuilder(String flowId, String scope) {
            this.flowId = flowId;
            this.scope = scope;
        }

        /**
         * Why it is asked. The person who decides reads this.
         *
         * @param value the reason
         * @return this builder
         */
        public ApprovalRequestOptionsBuilder reason(String value) {
            reason = value;
            return this;
        }

        /**
         * Who asks, such as the name of the worker.
         *
         * @param value the name
         * @return this builder
         */
        public ApprovalRequestOptionsBuilder requestedBy(String value) {
            requestedBy = value;
            return this;
        }

        /**
         * Who may decide. Show the approval to these people; the server does not check it.
         *
         * @param value the names
         * @return this builder
         */
        public ApprovalRequestOptionsBuilder assignees(List<String> value) {
            assignees = List.copyOf(value);
            return this;
        }

        /**
         * Notes which rule made you ask, for a later audit.
         *
         * @param value a hash or name of the rule
         * @return this builder
         */
        public ApprovalRequestOptionsBuilder policyHash(String value) {
            policyHash = value;
            return this;
        }

        /**
         * Notes the version of the rule that made you ask.
         *
         * @param value a text or a number
         * @return this builder
         */
        public ApprovalRequestOptionsBuilder policyVersion(Object value) {
            policyVersion = value;
            return this;
        }

        /**
         * How long there is to decide. A decision after that is refused, and the approval is {@code
         * expired} from then on.
         *
         * @param value milliseconds; without this it waits for ever
         * @return this builder
         */
        public ApprovalRequestOptionsBuilder timeoutMs(long value) {
            timeoutMs = value;
            return this;
        }

        /**
         * Until when there is time to decide.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public ApprovalRequestOptionsBuilder expiresAtMs(long value) {
            expiresAtMs = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public ApprovalRequestOptionsBuilder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowGovernance#approvalRequest(String,
         *     ApprovalRequestOptions)}
         * @throws IllegalArgumentException if a text is blank, a number is out of range, or the
         *     version is neither text nor number
         */
        public ApprovalRequestOptions build() {
            return new ApprovalRequestOptions(
                    flowId,
                    scope,
                    reason,
                    requestedBy,
                    assignees,
                    policyHash,
                    policyVersion,
                    timeoutMs,
                    expiresAtMs,
                    nowMs);
        }
    }

    /**
     * Which approvals to list.
     *
     * <pre>{@code
     * FlowGovernance.ApprovalListOptions.builder().status("pending").build();
     * }</pre>
     *
     * @param status only {@code pending}, {@code approved} or {@code rejected} ones
     * @param scope only those about this
     * @param partitionKey a partition in place of {@code scope}; it is used only when that is
     *     {@code null}
     * @param flowId only those of this Flow
     * @param limit how many at most, up to 1,000; {@code null} means 100
     */
    public record ApprovalListOptions(
            String status, String scope, String partitionKey, String flowId, Integer limit) {
        /**
         * Checks the values.
         *
         * @throws IllegalArgumentException if the status is unknown, a text is blank or the limit
         *     is not positive
         */
        public ApprovalListOptions {
            if (status != null && !APPROVAL_STATUSES.contains(status)) {
                throw new IllegalArgumentException("status must be pending, approved, or rejected");
            }
            if (scope != null) {
                FlowValidation.requireText(scope, "scope");
            } else if (partitionKey != null) {
                FlowValidation.requireText(partitionKey, "partitionKey");
            }
            if (flowId != null) {
                FlowValidation.requireText(flowId, "flowId");
            }
            if (limit != null) {
                FlowValidation.requirePositive(limit, "limit");
            }
        }

        /**
         * Starts the description.
         *
         * <pre>{@code
         * FlowGovernance.ApprovalListOptions.builder().flowId("order-1001").build();
         * }</pre>
         *
         * @return a new builder for the newest 100 approvals
         */
        public static ApprovalListOptionsBuilder builder() {
            return new ApprovalListOptionsBuilder();
        }
    }

    /**
     * Collects the settings for {@link ApprovalListOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <pre>{@code
     * FlowGovernance.ApprovalListOptions.builder().status("pending").scope("refunds").limit(20).build();
     * }</pre>
     */
    public static final class ApprovalListOptionsBuilder {
        private String status;
        private String scope;
        private String partitionKey;
        private String flowId;
        private Integer limit;

        private ApprovalListOptionsBuilder() {}

        /**
         * Lists approvals in one state.
         *
         * @param value {@code pending}, {@code approved} or {@code rejected}
         * @return this builder
         */
        public ApprovalListOptionsBuilder status(String value) {
            status = value;
            return this;
        }

        /**
         * Lists approvals about one thing.
         *
         * @param value for example {@code refunds}
         * @return this builder
         */
        public ApprovalListOptionsBuilder scope(String value) {
            scope = value;
            return this;
        }

        /**
         * A partition can be used in place of {@link #scope(String)}, for things that are counted
         * per tenant.
         *
         * @param value the partition key; it is used only without a scope
         * @return this builder
         */
        public ApprovalListOptionsBuilder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * Lists the approvals one Flow has asked for.
         *
         * @param value the Flow
         * @return this builder
         */
        public ApprovalListOptionsBuilder flowId(String value) {
            flowId = value;
            return this;
        }

        /**
         * How many to list at most.
         *
         * @param value up to 1,000; the default is 100
         * @return this builder
         */
        public ApprovalListOptionsBuilder limit(int value) {
            limit = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowGovernance#approvalList(ApprovalListOptions)}
         *     and {@link FlowGovernance#overview(ApprovalListOptions)}
         * @throws IllegalArgumentException if the status is unknown, a text is blank or the limit
         *     is not positive
         */
        public ApprovalListOptions build() {
            return new ApprovalListOptions(status, scope, partitionKey, flowId, limit);
        }
    }

    /**
     * For how long a service is left alone, and the rules by which your workers decide it.
     *
     * <p>The server only keeps the rules, so every worker reads the same ones with {@link
     * FlowGovernance#circuitGet(String)}. It does not watch your calls.
     *
     * <pre>{@code
     * FlowGovernance.CircuitOpenOptions.builder().openMs(60_000).build();
     * }</pre>
     *
     * @param openMs how long until a worker may try the service again, in milliseconds; {@code
     *     null} means 30,000
     * @param failureThreshold open after this many failures; {@code null} means 5
     * @param windowMs count failures within this time, in milliseconds
     * @param minCalls look at the rate only after this many calls, up to 64
     * @param failureRatePct open when this share of the calls fails, 1 to 100 percent
     * @param latencyThresholdMs count a call as failed when it takes longer than this, in
     *     milliseconds
     * @param errorClasses which errors count; empty for all
     * @param halfOpenMaxProbes how many workers may try the service at once after the time is up;
     *     {@code null} means 1
     * @param halfOpenSuccessThreshold how many tries must work before it is closed; {@code null}
     *     means 1
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     */
    public record CircuitOpenOptions(
            Long openMs,
            Integer failureThreshold,
            Long windowMs,
            Integer minCalls,
            Integer failureRatePct,
            Long latencyThresholdMs,
            List<String> errorClasses,
            Integer halfOpenMaxProbes,
            Integer halfOpenSuccessThreshold,
            Long nowMs) {
        /**
         * Checks the values and copies the list.
         *
         * @throws IllegalArgumentException if a number is out of range, or {@code failureThreshold}
         *     is above 64 without {@code failureRatePct} and {@code minCalls}
         */
        public CircuitOpenOptions {
            FlowValidation.requireOptionalPositive(openMs, "openMs");
            if (failureThreshold != null) {
                FlowValidation.requirePositive(failureThreshold, "failureThreshold");
            }
            FlowValidation.requireOptionalPositive(windowMs, "windowMs");
            if (minCalls != null) {
                FlowValidation.requirePositive(minCalls, "minCalls");
                if (minCalls > 64) {
                    throw new IllegalArgumentException("minCalls cannot exceed 64");
                }
            }
            if (failureRatePct != null && (failureRatePct < 1 || failureRatePct > 100)) {
                throw new IllegalArgumentException("failureRatePct must be between 1 and 100");
            }
            FlowValidation.requireOptionalPositive(latencyThresholdMs, "latencyThresholdMs");
            if (halfOpenMaxProbes != null) {
                FlowValidation.requirePositive(halfOpenMaxProbes, "halfOpenMaxProbes");
            }
            if (halfOpenSuccessThreshold != null) {
                FlowValidation.requirePositive(
                        halfOpenSuccessThreshold, "halfOpenSuccessThreshold");
            }
            FlowValidation.requireOptionalNonNegative(nowMs, "nowMs");
            errorClasses = ImmutableCopies.list(errorClasses);
            FlowValidation.requireTextList(errorClasses, "errorClasses", true);
            int threshold = failureThreshold == null ? 5 : failureThreshold;
            if (threshold > 64 && (failureRatePct == null || minCalls == null)) {
                throw new IllegalArgumentException(
                        "failureThreshold above 64 requires failureRatePct and minCalls");
            }
        }

        /**
         * Starts the description.
         *
         * <pre>{@code
         * FlowGovernance.CircuitOpenOptions.builder().openMs(10_000).failureThreshold(3).build();
         * }</pre>
         *
         * @return a new builder for 30 seconds
         */
        public static CircuitOpenOptionsBuilder builder() {
            return new CircuitOpenOptionsBuilder();
        }
    }

    /**
     * Collects the settings for {@link CircuitOpenOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <pre>{@code
     * FlowGovernance.CircuitOpenOptions.builder()
     *         .openMs(60_000)
     *         .windowMs(30_000)
     *         .failureThreshold(5)
     *         .errorClasses(List.of("timeout", "503"))
     *         .build();
     * }</pre>
     */
    public static final class CircuitOpenOptionsBuilder {
        private Long openMs;
        private Integer failureThreshold;
        private Long windowMs;
        private Integer minCalls;
        private Integer failureRatePct;
        private Long latencyThresholdMs;
        private List<String> errorClasses = List.of();
        private Integer halfOpenMaxProbes;
        private Integer halfOpenSuccessThreshold;
        private Long nowMs;

        private CircuitOpenOptionsBuilder() {}

        /**
         * How long until a worker may try the service again.
         *
         * @param value milliseconds; the server's default is 30,000
         * @return this builder
         */
        public CircuitOpenOptionsBuilder openMs(long value) {
            openMs = value;
            return this;
        }

        /**
         * Your rule: open after this many failures.
         *
         * @param value 1 or more; the default is 5. Above 64 it needs {@link #failureRatePct(int)}
         *     and {@link #minCalls(int)}
         * @return this builder
         */
        public CircuitOpenOptionsBuilder failureThreshold(int value) {
            failureThreshold = value;
            return this;
        }

        /**
         * Your rule: count failures within this time.
         *
         * @param value milliseconds
         * @return this builder
         */
        public CircuitOpenOptionsBuilder windowMs(long value) {
            windowMs = value;
            return this;
        }

        /**
         * Your rule: look at the share of failures only after this many calls.
         *
         * @param value 1 to 64
         * @return this builder
         */
        public CircuitOpenOptionsBuilder minCalls(int value) {
            minCalls = value;
            return this;
        }

        /**
         * Your rule: open when this share of the calls fails.
         *
         * @param value 1 to 100 percent
         * @return this builder
         */
        public CircuitOpenOptionsBuilder failureRatePct(int value) {
            failureRatePct = value;
            return this;
        }

        /**
         * Your rule: a call that takes longer than this counts as failed.
         *
         * @param value milliseconds
         * @return this builder
         */
        public CircuitOpenOptionsBuilder latencyThresholdMs(long value) {
            latencyThresholdMs = value;
            return this;
        }

        /**
         * Your rule: which errors count.
         *
         * @param value your names for them; empty for all
         * @return this builder
         */
        public CircuitOpenOptionsBuilder errorClasses(List<String> value) {
            errorClasses = List.copyOf(value);
            return this;
        }

        /**
         * Your rule: how many workers may try the service at once after the time is up.
         *
         * @param value 1 or more; the default is 1
         * @return this builder
         */
        public CircuitOpenOptionsBuilder halfOpenMaxProbes(int value) {
            halfOpenMaxProbes = value;
            return this;
        }

        /**
         * Your rule: how many of those tries must work before the circuit is closed.
         *
         * @param value 1 or more; the default is 1
         * @return this builder
         */
        public CircuitOpenOptionsBuilder halfOpenSuccessThreshold(int value) {
            halfOpenSuccessThreshold = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public CircuitOpenOptionsBuilder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowGovernance#circuitOpen(String,
         *     CircuitOpenOptions)}
         * @throws IllegalArgumentException if a number is out of range, or the failure threshold is
         *     above 64 without the rate and the number of calls
         */
        public CircuitOpenOptions build() {
            return new CircuitOpenOptions(
                    openMs,
                    failureThreshold,
                    windowMs,
                    minCalls,
                    failureRatePct,
                    latencyThresholdMs,
                    errorClasses,
                    halfOpenMaxProbes,
                    halfOpenSuccessThreshold,
                    nowMs);
        }
    }

    /**
     * How large a budget is, and the name of the reservation.
     *
     * <pre>{@code
     * FlowGovernance.BudgetReserveOptions.builder()
     *         .limit(5_000)
     *         .windowMs(86_400_000)
     *         .reservationId("sms-771")
     *         .build();
     * }</pre>
     *
     * @param limit how much there is in one window; needed the first time
     * @param windowMs how long a window is, in milliseconds; needed the first time
     * @param reservationId your name for this reservation; {@code null} lets the server make one up
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     */
    public record BudgetReserveOptions(
            Long limit, Long windowMs, String reservationId, Long nowMs) {
        /**
         * Checks the values.
         *
         * @throws IllegalArgumentException if a number is out of range or the name is blank
         */
        public BudgetReserveOptions {
            FlowValidation.requireOptionalPositive(limit, "limit");
            FlowValidation.requireOptionalPositive(windowMs, "windowMs");
            if (reservationId != null) {
                FlowValidation.requireText(reservationId, "reservationId");
            }
            FlowValidation.requireOptionalNonNegative(nowMs, "nowMs");
        }

        /**
         * Starts the description.
         *
         * <pre>{@code
         * FlowGovernance.BudgetReserveOptions.builder().reservationId("call-2").build();
         * }</pre>
         *
         * @return a new builder
         */
        public static BudgetReserveOptionsBuilder builder() {
            return new BudgetReserveOptionsBuilder();
        }
    }

    /**
     * Collects the settings for {@link BudgetReserveOptions}. Every method returns the builder, so
     * calls can be chained.
     *
     * <pre>{@code
     * FlowGovernance.BudgetReserveOptions.builder().limit(1_000_000).windowMs(3_600_000).build();
     * }</pre>
     */
    public static final class BudgetReserveOptionsBuilder {
        private Long limit;
        private Long windowMs;
        private String reservationId;
        private Long nowMs;

        private BudgetReserveOptionsBuilder() {}

        /**
         * How much there is in one window. The server needs it the first time a budget is used.
         *
         * @param value 1 or more, in the same unit as the amounts
         * @return this builder
         */
        public BudgetReserveOptionsBuilder limit(long value) {
            limit = value;
            return this;
        }

        /**
         * How long a window is. The budget is full again when the next one starts.
         *
         * @param value milliseconds
         * @return this builder
         */
        public BudgetReserveOptionsBuilder windowMs(long value) {
            windowMs = value;
            return this;
        }

        /**
         * Your name for this reservation. Take one that is the same when you try again: the second
         * time reserves nothing more.
         *
         * @param value the name
         * @return this builder
         */
        public BudgetReserveOptionsBuilder reservationId(String value) {
            reservationId = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public BudgetReserveOptionsBuilder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowGovernance#budgetReserve(String, long,
         *     BudgetReserveOptions)}
         * @throws IllegalArgumentException if a number is out of range or the name is blank
         */
        public BudgetReserveOptions build() {
            return new BudgetReserveOptions(limit, windowMs, reservationId, nowMs);
        }
    }

    /**
     * Which budgets or limits to list.
     *
     * <pre>{@code
     * FlowGovernance.FilterOptions.builder().limit(500).build();
     * }</pre>
     *
     * @param scope only this one
     * @param partitionKey a partition in place of {@code scope}; it is used only when that is
     *     {@code null}
     * @param limit how many at most, up to 1,000; {@code null} means 100
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the
     *     server; budgets ignore it
     */
    public record FilterOptions(String scope, String partitionKey, Integer limit, Long nowMs) {
        /**
         * Checks the values.
         *
         * @throws IllegalArgumentException if a text is blank or a number is out of range
         */
        public FilterOptions {
            if (scope != null) {
                FlowValidation.requireText(scope, "scope");
            } else if (partitionKey != null) {
                FlowValidation.requireText(partitionKey, "partitionKey");
            }
            if (limit != null) {
                FlowValidation.requirePositive(limit, "limit");
            }
            FlowValidation.requireOptionalExactNonNegative(nowMs, "nowMs");
        }

        /**
         * Starts the description.
         *
         * <pre>{@code
         * FlowGovernance.FilterOptions.builder().scope("llm-tokens").build();
         * }</pre>
         *
         * @return a new builder for the first 100
         */
        public static FilterOptionsBuilder builder() {
            return new FilterOptionsBuilder();
        }
    }

    /**
     * Collects the settings for {@link FilterOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <pre>{@code
     * FlowGovernance.FilterOptions.builder().scope("llm-tokens").limit(1).build();
     * }</pre>
     */
    public static final class FilterOptionsBuilder {
        private String scope;
        private String partitionKey;
        private Integer limit;
        private Long nowMs;

        private FilterOptionsBuilder() {}

        /**
         * Lists one budget or limit.
         *
         * @param value its scope
         * @return this builder
         */
        public FilterOptionsBuilder scope(String value) {
            scope = value;
            return this;
        }

        /**
         * A partition can be used in place of {@link #scope(String)}, for things that are counted
         * per tenant.
         *
         * @param value the partition key; it is used only without a scope
         * @return this builder
         */
        public FilterOptionsBuilder partitionKey(String value) {
            partitionKey = value;
            return this;
        }

        /**
         * How many to list at most.
         *
         * @param value up to 1,000; the default is 100
         * @return this builder
         */
        public FilterOptionsBuilder limit(int value) {
            limit = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}. It is used by {@link
         * FlowGovernance#limitList(FilterOptions)} only.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public FilterOptionsBuilder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowGovernance#budgetList(FilterOptions)} and
         *     {@link FlowGovernance#limitList(FilterOptions)}
         * @throws IllegalArgumentException if a text is blank or a number is out of range
         */
        public FilterOptions build() {
            return new FilterOptions(scope, partitionKey, limit, nowMs);
        }
    }
}
