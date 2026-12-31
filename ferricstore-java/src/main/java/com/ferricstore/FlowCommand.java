package com.ferricstore;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * The names of all Flow commands, for {@link FerricStoreClient#command(FlowCommand, Object...)}.
 * You need them only for something that has no method of its own.
 *
 * <p>Read a Flow together with its payload, which {@link FerricStoreClient#get(String, String)}
 * leaves out:
 *
 * <pre>{@code
 * Map<?, ?> order = (Map<?, ?>) client.command(
 *         FlowCommand.GET, "order-1001", "PARTITION", "customer-7", "PAYLOAD");
 * }</pre>
 */
public enum FlowCommand {
    /** Makes a Flow; see {@link FerricStoreClient#create(CreateOptions)}. */
    CREATE("FLOW.CREATE", 0x0201),
    /** Reads a Flow; see {@link FerricStoreClient#get(String, String)}. */
    GET("FLOW.GET", 0x0202),
    /** Takes work that is due; see {@link FerricStoreClient#claimDue(ClaimDueOptions)}. */
    CLAIM_DUE("FLOW.CLAIM_DUE", 0x0203),
    /** Ends a claimed Flow well; see {@link FerricStoreClient#complete(CompleteOptions)}. */
    COMPLETE("FLOW.COMPLETE", 0x0204),
    /**
     * Moves a Flow to its next state; see {@link FerricStoreClient#transition(TransitionOptions)}.
     */
    TRANSITION("FLOW.TRANSITION", 0x0205),
    /** Reports a failed try; see {@link FerricStoreClient#retry(RetryOptions)}. */
    RETRY("FLOW.RETRY", 0x0206),
    /** Ends a claimed Flow as failed; see {@link FerricStoreClient#fail(FailOptions)}. */
    FAIL("FLOW.FAIL", 0x0207),
    /** Ends a Flow nobody wants any more; see {@link FerricStoreClient#cancel(CancelOptions)}. */
    CANCEL("FLOW.CANCEL", 0x0208),
    /** Holds a claimed Flow for longer; see {@link FerricStoreClient#extendLease}. */
    EXTEND_LEASE("FLOW.EXTEND_LEASE", 0x0209),
    /**
     * Reads what happened to a Flow; see {@link FerricStoreClient#history(String, HistoryOptions)}.
     */
    HISTORY("FLOW.HISTORY", 0x020A),
    /**
     * Stores a value beside a Flow or for many; see {@link FerricStoreClient#valuePut(Object,
     * String, String, String, Long)}.
     */
    VALUE_PUT("FLOW.VALUE.PUT", 0x020B),
    /** Reads stored values by their references; see {@link FerricStoreClient#valueMGet(List)}. */
    VALUE_MGET("FLOW.VALUE.MGET", 0x020C),
    /**
     * Tells a Flow that something happened; see {@link FerricStoreClient#signal(String,
     * SignalOptions)}.
     */
    SIGNAL("FLOW.SIGNAL", 0x020D),
    /** Makes many Flows at once; see {@link FerricStoreClient#createMany(CreateManyOptions)}. */
    CREATE_MANY("FLOW.CREATE_MANY", 0x020F),
    /**
     * Ends many claimed Flows well; see {@link
     * FerricStoreClient#completeMany(CompleteManyOptions)}.
     */
    COMPLETE_MANY("FLOW.COMPLETE_MANY", 0x0210),
    /** Moves many Flows; see {@link FerricStoreClient#transitionMany(TransitionManyOptions)}. */
    TRANSITION_MANY("FLOW.TRANSITION_MANY", 0x0211),
    /**
     * Reports a failed try for many Flows; see {@link
     * FerricStoreClient#retryMany(RetryManyOptions)}.
     */
    RETRY_MANY("FLOW.RETRY_MANY", 0x0212),
    /**
     * Ends many claimed Flows as failed; see {@link FerricStoreClient#failMany(FailManyOptions)}.
     */
    FAIL_MANY("FLOW.FAIL_MANY", 0x0213),
    /**
     * Ends many Flows nobody wants any more; see {@link
     * FerricStoreClient#cancelMany(CancelManyOptions)}.
     */
    CANCEL_MANY("FLOW.CANCEL_MANY", 0x0214),
    /**
     * Takes only work whose worker has gone away; see {@link
     * FerricStoreClient#reclaim(ClaimDueOptions)}.
     */
    RECLAIM("FLOW.RECLAIM", 0x0215),
    /** Puts an ended Flow back to an earlier event; see {@link FerricStoreClient#rewind}. */
    REWIND("FLOW.REWIND", 0x0216),
    /** Counts the Flows of a type; see {@link FerricStoreClient#flowInfo(String)}. */
    INFO("FLOW.INFO", 0x021C),
    /**
     * Sets the rules of a type; see {@link FerricStoreClient#installPolicy(String,
     * FlowPolicyOptions)}.
     */
    POLICY_SET("FLOW.POLICY.SET", 0x021E),
    /** Reads the rules of a type; see {@link FerricStoreClient#policyGet(String, String)}. */
    POLICY_GET("FLOW.POLICY.GET", 0x021F),
    /**
     * Starts children of a Flow; see {@link FerricStoreClient#spawnChildren(SpawnChildrenOptions)}.
     */
    SPAWN_CHILDREN("FLOW.SPAWN_CHILDREN", 0x0220),
    /**
     * Removes ended Flows whose time is up; see {@link FerricStoreClient#retentionCleanup(Integer,
     * Long)}.
     */
    RETENTION_CLEANUP("FLOW.RETENTION_CLEANUP", 0x0221),
    /**
     * Moves a claimed Flow on and keeps it claimed; see {@link
     * FlowSteps#continueStep(FlowSteps.ContinueOptions)}.
     */
    STEP_CONTINUE("FLOW.STEP_CONTINUE", 0x0222),
    /**
     * Makes a Flow that you hold from the start; see {@link
     * FerricStoreClient#startAndClaim(StartAndClaimOptions)}.
     */
    START_AND_CLAIM("FLOW.START_AND_CLAIM", 0x0223),
    /**
     * Makes many Flows that have already gone through their steps; see {@link
     * FlowSteps#runMany(FlowSteps.RunManyOptions)}.
     */
    RUN_STEPS_MANY("FLOW.RUN_STEPS_MANY", 0x0224),
    /** Makes a schedule; see {@link FlowSchedules#create(String, FlowSchedules.CreateOptions)}. */
    SCHEDULE_CREATE("FLOW.SCHEDULE.CREATE", 0x0225),
    /** Reads a schedule; see {@link FlowSchedules#get(String)}. */
    SCHEDULE_GET("FLOW.SCHEDULE.GET", 0x0226),
    /** Ends a schedule; see {@link FlowSchedules#delete(String, Long)}. */
    SCHEDULE_DELETE("FLOW.SCHEDULE.DELETE", 0x0227),
    /**
     * Runs every schedule that is due; see {@link
     * FlowSchedules#fireDue(FlowSchedules.FireDueOptions)}.
     */
    SCHEDULE_FIRE_DUE("FLOW.SCHEDULE.FIRE_DUE", 0x0228),
    /** Lists schedules; see {@link FlowSchedules#list(FlowSchedules.ListOptions)}. */
    SCHEDULE_LIST("FLOW.SCHEDULE.LIST", 0x0229),
    /** Runs one schedule now; see {@link FlowSchedules#fire(String, Long, Long)}. */
    SCHEDULE_FIRE("FLOW.SCHEDULE.FIRE", 0x022A),
    /** Stops a schedule for a while; see {@link FlowSchedules#pause(String, Long)}. */
    SCHEDULE_PAUSE("FLOW.SCHEDULE.PAUSE", 0x022B),
    /** Lets a paused schedule go on; see {@link FlowSchedules#resume(String, Long)}. */
    SCHEDULE_RESUME("FLOW.SCHEDULE.RESUME", 0x022C),
    /**
     * Counts Flows by state and attribute; see {@link FlowInsights#stats(String,
     * FlowInsights.StatsOptions)}.
     */
    STATS("FLOW.STATS", 0x022D),
    /**
     * Lists the indexed attributes of a type; see {@link FlowInsights#attributes(String,
     * FlowInsights.ReadOptions)}.
     */
    ATTRIBUTES("FLOW.ATTRIBUTES", 0x022E),
    /**
     * Lists the values of an attribute; see {@link FlowInsights#attributeValues(String, String,
     * FlowInsights.ReadOptions)}.
     */
    ATTRIBUTE_VALUES("FLOW.ATTRIBUTE_VALUES", 0x022F),
    /** Runs a query; see {@link FerricStoreClient#flowQuery(String, Map)}. */
    QUERY("FLOW.QUERY", 0x0231),
    /**
     * Writes down an effect before it is done; see {@link FerricStoreClient#effectReserve(String,
     * String, String, EffectReserveOptions)}.
     */
    EFFECT_RESERVE("FLOW.EFFECT.RESERVE", 0x0240),
    /**
     * Says that an effect was done; see {@link FerricStoreClient#effectConfirm(String, String,
     * EffectStatusOptions)}.
     */
    EFFECT_CONFIRM("FLOW.EFFECT.CONFIRM", 0x0241),
    /**
     * Says that an effect did not happen; see {@link FerricStoreClient#effectFail(String, String,
     * EffectStatusOptions)}.
     */
    EFFECT_FAIL("FLOW.EFFECT.FAIL", 0x0242),
    /**
     * Says that an effect was undone; see {@link FerricStoreClient#effectCompensate(String, String,
     * EffectStatusOptions)}.
     */
    EFFECT_COMPENSATE("FLOW.EFFECT.COMPENSATE", 0x0243),
    /** Reads one effect; see {@link FerricStoreClient#effectGet(String, String, String)}. */
    EFFECT_GET("FLOW.EFFECT.GET", 0x0244),
    /**
     * Lists what was decided about a Flow's effects; see {@link FlowGovernance#ledger(String,
     * FlowGovernance.LedgerOptions)}.
     */
    GOVERNANCE_LEDGER("FLOW.GOVERNANCE.LEDGER", 0x0245),
    /**
     * Asks a person for a yes or no; see {@link FlowGovernance#approvalRequest(String,
     * FlowGovernance.ApprovalRequestOptions)}.
     */
    APPROVAL_REQUEST("FLOW.APPROVAL.REQUEST", 0x0246),
    /** Records a yes; see {@link FlowGovernance#approvalApprove(String, String, String, Long)}. */
    APPROVAL_APPROVE("FLOW.APPROVAL.APPROVE", 0x0247),
    /** Records a no; see {@link FlowGovernance#approvalReject(String, String, String, Long)}. */
    APPROVAL_REJECT("FLOW.APPROVAL.REJECT", 0x0248),
    /** Reads one approval; see {@link FlowGovernance#approvalGet(String)}. */
    APPROVAL_GET("FLOW.APPROVAL.GET", 0x0249),
    /**
     * Tells all workers to leave a service alone; see {@link FlowGovernance#circuitOpen(String,
     * FlowGovernance.CircuitOpenOptions)}.
     */
    CIRCUIT_OPEN("FLOW.CIRCUIT.OPEN", 0x024A),
    /**
     * Tells all workers that a service is back; see {@link FlowGovernance#circuitClose(String,
     * Long)}.
     */
    CIRCUIT_CLOSE("FLOW.CIRCUIT.CLOSE", 0x024B),
    /** Reads one circuit; see {@link FlowGovernance#circuitGet(String)}. */
    CIRCUIT_GET("FLOW.CIRCUIT.GET", 0x024C),
    /**
     * Sets part of a budget aside; see {@link FlowGovernance#budgetReserve(String, long,
     * FlowGovernance.BudgetReserveOptions)}.
     */
    BUDGET_RESERVE("FLOW.BUDGET.RESERVE", 0x024D),
    /** Reads one budget; see {@link FlowGovernance#budgetGet(String)}. */
    BUDGET_GET("FLOW.BUDGET.GET", 0x024E),
    /**
     * Takes credits of a limit; see {@link FlowGovernance#limitLease(String, long, long, long,
     * Long, Long)}.
     */
    LIMIT_LEASE("FLOW.LIMIT.LEASE", 0x024F),
    /** Uses credits of a limit; see {@link FlowGovernance#limitSpend(String, long, long, Long)}. */
    LIMIT_SPEND("FLOW.LIMIT.SPEND", 0x0250),
    /**
     * Gives used credits back; see {@link FlowGovernance#limitRelease(String, long, List, Long)}.
     */
    LIMIT_RELEASE("FLOW.LIMIT.RELEASE", 0x0251),
    /** Reads one limit; see {@link FlowGovernance#limitGet(String, Long)}. */
    LIMIT_GET("FLOW.LIMIT.GET", 0x0252),
    /**
     * Lists approvals; see {@link FlowGovernance#approvalList(FlowGovernance.ApprovalListOptions)}.
     */
    APPROVAL_LIST("FLOW.APPROVAL.LIST", 0x0253),
    /**
     * Reads approvals, budgets, limits and circuits together; see {@link
     * FlowGovernance#overview(FlowGovernance.ApprovalListOptions)}.
     */
    GOVERNANCE_OVERVIEW("FLOW.GOVERNANCE.OVERVIEW", 0x0254),
    /** Lists budgets; see {@link FlowGovernance#budgetList(FlowGovernance.FilterOptions)}. */
    BUDGET_LIST("FLOW.BUDGET.LIST", 0x0255),
    /** Lists limits; see {@link FlowGovernance#limitList(FlowGovernance.FilterOptions)}. */
    LIMIT_LIST("FLOW.LIMIT.LIST", 0x0256),
    /**
     * Says what something really cost; see {@link FlowGovernance#budgetCommit(String, String, long,
     * Map, Long)}.
     */
    BUDGET_COMMIT("FLOW.BUDGET.COMMIT", 0x0257),
    /**
     * Gives a reservation of a budget back; see {@link FlowGovernance#budgetRelease(String, String,
     * Long)}.
     */
    BUDGET_RELEASE("FLOW.BUDGET.RELEASE", 0x0258),
    /**
     * Copies a Flow at an earlier event; see {@link FlowForks#fork(String, String, String, String,
     * FlowForks.ForkOptions)}.
     */
    FORK("FLOW.FORK", 0x0259),
    /** Reads how the copies of an experiment do; see {@link FlowForks#get(String)}. */
    FORK_GET("FLOW.FORK.GET", 0x025A),
    /** Ends the copies of an experiment; see {@link FlowForks#cancel(String, String)}. */
    FORK_CANCEL("FLOW.FORK.CANCEL", 0x025B),
    /** Hands a claimed Flow back; see {@link FerricStoreClient#release(ReleaseOptions)}. */
    RELEASE("FLOW.RELEASE", 0x0261),
    /**
     * Hands many claimed Flows back; see {@link FerricStoreClient#releaseMany(ReleaseManyOptions)}.
     */
    RELEASE_MANY("FLOW.RELEASE_MANY", 0x0262),
    /**
     * Reports that a worker is live and receives its preferred partitions; see {@link
     * FerricStoreClient#workerHeartbeat(WorkerHeartbeatOptions)}.
     */
    WORKER_HEARTBEAT("FLOW.WORKER_HEARTBEAT", 0x0263),
    /**
     * Removes a worker from a pool on clean stop; see {@link FerricStoreClient#workerLeave(String,
     * String)}.
     */
    WORKER_LEAVE("FLOW.WORKER_LEAVE", 0x0264),
    /**
     * Lists live workers in a pool; see {@link FerricStoreClient#listWorkers(ListWorkersOptions)}.
     */
    WORKERS("FLOW.WORKERS", 0x0265),
    /**
     * Reads archive pack and waiting counts; see {@link
     * FerricStoreClient#archiveStatus(ArchiveStatusOptions)}.
     */
    ARCHIVE_STATUS("FLOW.ARCHIVE.STATUS", 0x0266),
    /**
     * Reads one archived Flow from S3; see {@link FerricStoreClient#archiveGet(ArchiveGetOptions)}.
     */
    ARCHIVE_GET("FLOW.ARCHIVE.GET", 0x0267),
    /**
     * Lists archived Flows from pack indexes; see {@link
     * FerricStoreClient#archiveList(ArchiveListOptions)}.
     */
    ARCHIVE_LIST("FLOW.ARCHIVE.LIST", 0x0268),
    /**
     * Restores an archived Flow back to the node; see {@link
     * FerricStoreClient#archiveRestore(ArchiveRestoreOptions)}.
     */
    ARCHIVE_RESTORE("FLOW.ARCHIVE.RESTORE", 0x0269),
    /**
     * Permanently erases a Flow from archive packs; see {@link
     * FerricStoreClient#archiveErase(ArchiveEraseOptions)}.
     */
    ARCHIVE_ERASE("FLOW.ARCHIVE.ERASE", 0x026A),
    /** Lists what queries can search by; see {@link FlowInsights#queryIndexes()}. */
    QUERY_INDEXES("FLOW.QUERY.INDEXES");

    private static final Map<String, FlowCommand> BY_WIRE_NAME =
            Arrays.stream(values())
                    .collect(
                            Collectors.toUnmodifiableMap(
                                    FlowCommand::wireName, Function.identity()));

    private final String wireName;
    private final Integer nativeOpcode;

    FlowCommand(String wireName, int nativeOpcode) {
        this.wireName = wireName;
        this.nativeOpcode = nativeOpcode;
    }

    FlowCommand(String wireName) {
        this.wireName = wireName;
        this.nativeOpcode = null;
    }

    /**
     * The command as it is sent.
     *
     * @return the name, such as {@code FLOW.CLAIM_DUE}
     */
    public String wireName() {
        return wireName;
    }

    /**
     * The number of the command in the native protocol, for a log or a network trace.
     *
     * @return the number, or empty for a command that has none
     */
    public OptionalInt nativeOpcode() {
        return nativeOpcode == null ? OptionalInt.empty() : OptionalInt.of(nativeOpcode);
    }

    /**
     * Finds the command for a name, for example one you read in a log.
     *
     * <pre>{@code
     * boolean known = FlowCommand.fromWireName("flow.create").isPresent();
     * }</pre>
     *
     * @param value the name, in small or capital letters; {@code null} finds nothing
     * @return the command, or empty when there is none with that name
     */
    public static Optional<FlowCommand> fromWireName(String value) {
        if (value == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(BY_WIRE_NAME.get(value.toUpperCase(Locale.ROOT)));
    }

    /**
     * The command as it is sent.
     *
     * @return the same as {@link #wireName()}
     */
    @Override
    public String toString() {
        return wireName;
    }
}
