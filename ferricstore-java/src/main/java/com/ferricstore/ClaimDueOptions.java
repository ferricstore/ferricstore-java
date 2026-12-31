package com.ferricstore;

import java.util.ArrayList;
import java.util.List;

/**
 * Which work a worker takes, how much of it, and for how long it holds it.
 *
 * <p><strong>Two defaults to know.</strong> A claim takes Flows in the state {@code queued}: name
 * another state, or {@code null} for all. And it takes only Flows that were created without a
 * partition: name the partition, or {@code "ANY"} for all.
 *
 * <p>Take up to ten orders of any customer that are ready to pack, and wait five seconds if there
 * are none:
 *
 * <pre>{@code
 * ClaimDueOptions packing = ClaimDueOptions.builder("ship-order", "packer-1")
 *         .state("paid")
 *         .partitionKey("ANY")
 *         .limit(10)
 *         .blockMs(5_000)
 *         .build();
 * for (FlowRecord order : client.claimDue(packing)) {
 *     System.out.println("pack " + order.id());
 * }
 * }</pre>
 *
 * @param type the kind of work
 * @param state take only Flows that wait in this state; {@code null} for every state. Flows whose
 *     lease ran out come from any state all the same: look at {@code runState()} before you work on
 *     one, or set {@code reclaimExpired} to {@code false}
 * @param states take only Flows that wait in one of these states; not together with {@code state}
 * @param worker your name, shown as the owner of the lease
 * @param partitionKey take only from this partition; {@code ANY} for all; {@code null} for Flows
 *     created without one
 * @param partitionKeys take only from these partitions; not together with {@code partitionKey}
 * @param leaseMs how long you hold the Flows, in milliseconds
 * @param limit how many Flows at most
 * @param nowMs "now" in milliseconds since 1970, in place of the clock of the server; for tests,
 *     and ferricstore2 ignores it unless it was started with {@code --client-clock true}. 0 means
 *     the clock
 * @param blockMs how long to wait when nothing is due, in milliseconds; {@code null} means not at
 *     all
 * @param priority take only Flows with this priority; {@code null} for all
 * @param reclaimExpired whether to take Flows whose worker has gone away; {@code null} means yes
 * @param reclaimRatio how much of {@code limit} goes to those first, in percent; {@code null} means
 *     25
 * @param payload {@code false} leaves the payloads out
 * @param payloadMaxBytes leave out payloads larger than this
 * @param values names of the named values to bring along
 * @param valueMaxBytes not supported: claims refuse it before anything is sent
 * @param jobOnly {@code true} for the short form without payloads
 * @param includeState with {@code jobOnly}: say which state each Flow was claimed from
 * @param includeAttributes with {@code jobOnly}: bring the attributes
 * @param forkGroup claim copies made by this experiment; together with {@code forkArm}
 * @param forkArm the arm of the experiment
 * @param preferPartitions take Flows from these partitions first
 * @param preferWindowMs how long a Flow may be passed over for a preferred one, in milliseconds;
 *     {@code null} means 60,000
 * @param preferStates take Flows waiting in these states first, best first ({@code ferricstore2}
 *     0.2.18+)
 */
public record ClaimDueOptions(
        String type,
        String state,
        List<String> states,
        String worker,
        String partitionKey,
        List<String> partitionKeys,
        long leaseMs,
        int limit,
        long nowMs,
        Long blockMs,
        Long priority,
        Boolean reclaimExpired,
        Long reclaimRatio,
        Boolean payload,
        Long payloadMaxBytes,
        List<String> values,
        /**
         * Claim/reclaim helpers reject this option before sending because the Java helper has no
         * typed-map encoding for it.
         */
        Long valueMaxBytes,
        boolean jobOnly,
        boolean includeState,
        boolean includeAttributes,
        /** Fork group of the arm to claim (FerricStore 0.12.25+); set with forkArm. */
        String forkGroup,
        /** Fork arm to claim; set with forkGroup. */
        String forkArm,
        /** Partitions to take Flows from first, best first ({@code ferricstore2} 0.2.12+). */
        List<String> preferPartitions,
        /** Bounds the preference; null means the server's default of 60,000. */
        Long preferWindowMs,
        /** States to take Flows from first, best first ({@code ferricstore2} 0.2.18+). */
        List<String> preferStates) {
    /**
     * Copies the lists and validates claim preferences, so a later change to yours has no effect.
     */
    public ClaimDueOptions {
        preferPartitions = ClaimPreference.requirePartitions(preferPartitions);
        preferStates = ClaimPreference.requireStates(preferStates);
        FlowValidation.requireOptionalPositive(preferWindowMs, "preferWindowMs");
        states = ImmutableCopies.list(states);
        partitionKeys = ImmutableCopies.list(partitionKeys);
        values = ImmutableCopies.list(values);
        ClaimPreference.requireCompatible(preferPartitions, preferStates, state, states);
    }

    /**
     * Makes the options without an experiment and without preferred partitions. The {@link
     * #builder(String, String)} is easier to read.
     *
     * <pre>{@code
     * new ClaimDueOptions("ship-order", "queued", List.of(), "worker-1", null, List.of(),
     *         30_000, 1, 0, null, null, null, null, null, null, List.of(), null, false, false, false);
     * }</pre>
     *
     * @param type the kind of work
     * @param state take only Flows that wait in this state; {@code null} for every state
     * @param states take only Flows in one of these states
     * @param worker your name, shown as the owner of the lease
     * @param partitionKey take only from this partition; {@code ANY} for all
     * @param partitionKeys take only from these partitions
     * @param leaseMs how long you hold the Flows, in milliseconds
     * @param limit how many Flows at most
     * @param nowMs "now" in milliseconds since 1970, in place of the clock of the server; for
     *     tests, and ferricstore2 ignores it unless it was started with {@code --client-clock
     *     true}. 0 means the clock
     * @param blockMs how long to wait when nothing is due, in milliseconds
     * @param priority take only Flows with this priority
     * @param reclaimExpired whether to take Flows whose worker has gone away
     * @param reclaimRatio how much of {@code limit} goes to those first, in percent
     * @param payload {@code false} leaves the payloads out
     * @param payloadMaxBytes leave out payloads larger than this
     * @param values names of the named values to bring along
     * @param valueMaxBytes not supported: claims refuse it
     * @param jobOnly {@code true} for the short form without payloads
     * @param includeState with {@code jobOnly}: say which state each Flow was claimed from
     * @param includeAttributes with {@code jobOnly}: bring the attributes
     */
    public ClaimDueOptions(
            String type,
            String state,
            List<String> states,
            String worker,
            String partitionKey,
            List<String> partitionKeys,
            long leaseMs,
            int limit,
            long nowMs,
            Long blockMs,
            Long priority,
            Boolean reclaimExpired,
            Long reclaimRatio,
            Boolean payload,
            Long payloadMaxBytes,
            List<String> values,
            Long valueMaxBytes,
            boolean jobOnly,
            boolean includeState,
            boolean includeAttributes) {
        this(
                type,
                state,
                states,
                worker,
                partitionKey,
                partitionKeys,
                leaseMs,
                limit,
                nowMs,
                blockMs,
                priority,
                reclaimExpired,
                reclaimRatio,
                payload,
                payloadMaxBytes,
                values,
                valueMaxBytes,
                jobOnly,
                includeState,
                includeAttributes,
                null,
                null);
    }

    /**
     * Makes the options without preferred partitions. The {@link #builder(String, String)} is
     * easier to read.
     *
     * <pre>{@code
     * new ClaimDueOptions("agent", null, List.of(), "worker-1", null, List.of(), 30_000, 1, 0,
     *         null, null, null, null, null, null, List.of(), null, false, false, false,
     *         "tone", "friendly");
     * }</pre>
     *
     * @param type the kind of work
     * @param state take only Flows that wait in this state; {@code null} for every state
     * @param states take only Flows in one of these states
     * @param worker your name, shown as the owner of the lease
     * @param partitionKey take only from this partition; {@code ANY} for all
     * @param partitionKeys take only from these partitions
     * @param leaseMs how long you hold the Flows, in milliseconds
     * @param limit how many Flows at most
     * @param nowMs "now" in milliseconds since 1970, in place of the clock of the server; for
     *     tests, and ferricstore2 ignores it unless it was started with {@code --client-clock
     *     true}. 0 means the clock
     * @param blockMs how long to wait when nothing is due, in milliseconds
     * @param priority take only Flows with this priority
     * @param reclaimExpired whether to take Flows whose worker has gone away
     * @param reclaimRatio how much of {@code limit} goes to those first, in percent
     * @param payload {@code false} leaves the payloads out
     * @param payloadMaxBytes leave out payloads larger than this
     * @param values names of the named values to bring along
     * @param valueMaxBytes not supported: claims refuse it
     * @param jobOnly {@code true} for the short form without payloads
     * @param includeState with {@code jobOnly}: say which state each Flow was claimed from
     * @param includeAttributes with {@code jobOnly}: bring the attributes
     * @param forkGroup claim copies made by this experiment
     * @param forkArm the arm of the experiment
     */
    public ClaimDueOptions(
            String type,
            String state,
            List<String> states,
            String worker,
            String partitionKey,
            List<String> partitionKeys,
            long leaseMs,
            int limit,
            long nowMs,
            Long blockMs,
            Long priority,
            Boolean reclaimExpired,
            Long reclaimRatio,
            Boolean payload,
            Long payloadMaxBytes,
            List<String> values,
            Long valueMaxBytes,
            boolean jobOnly,
            boolean includeState,
            boolean includeAttributes,
            String forkGroup,
            String forkArm) {
        this(
                type,
                state,
                states,
                worker,
                partitionKey,
                partitionKeys,
                leaseMs,
                limit,
                nowMs,
                blockMs,
                priority,
                reclaimExpired,
                reclaimRatio,
                payload,
                payloadMaxBytes,
                values,
                valueMaxBytes,
                jobOnly,
                includeState,
                includeAttributes,
                forkGroup,
                forkArm,
                null,
                null,
                List.of());
    }

    /**
     * Makes the options without preferred states. The {@link #builder(String, String)} is easier to
     * read.
     *
     * <pre>{@code
     * new ClaimDueOptions("infer", "queued", List.of(), "gpu-1", "ANY", List.of(), 30_000, 1, 0,
     *         null, null, null, null, null, null, List.of(), null, false, false, false,
     *         null, null, List.of("model-b"), 60_000L);
     * }</pre>
     *
     * @param type the kind of work
     * @param state take only Flows that wait in this state; {@code null} for every state
     * @param states take only Flows in one of these states
     * @param worker your name, shown as the owner of the lease
     * @param partitionKey take only from this partition; {@code ANY} for all
     * @param partitionKeys take only from these partitions
     * @param leaseMs how long you hold the Flows, in milliseconds
     * @param limit how many Flows at most
     * @param nowMs "now" in milliseconds since 1970, in place of the clock of the server; 0 means
     *     the clock
     * @param blockMs how long to wait when nothing is due, in milliseconds
     * @param priority take only Flows with this priority
     * @param reclaimExpired whether to take Flows whose worker has gone away
     * @param reclaimRatio how much of {@code limit} goes to those first, in percent
     * @param payload {@code false} leaves the payloads out
     * @param payloadMaxBytes leave out payloads larger than this
     * @param values names of the named values to bring along
     * @param valueMaxBytes not supported: claims refuse it
     * @param jobOnly {@code true} for the short form without payloads
     * @param includeState with {@code jobOnly}: say which state each Flow was claimed from
     * @param includeAttributes with {@code jobOnly}: bring the attributes
     * @param forkGroup claim copies made by this experiment
     * @param forkArm the arm of the experiment
     * @param preferPartitions take Flows from these partitions first
     * @param preferWindowMs how long a Flow may be passed over for a preferred one, in milliseconds
     */
    public ClaimDueOptions(
            String type,
            String state,
            List<String> states,
            String worker,
            String partitionKey,
            List<String> partitionKeys,
            long leaseMs,
            int limit,
            long nowMs,
            Long blockMs,
            Long priority,
            Boolean reclaimExpired,
            Long reclaimRatio,
            Boolean payload,
            Long payloadMaxBytes,
            List<String> values,
            Long valueMaxBytes,
            boolean jobOnly,
            boolean includeState,
            boolean includeAttributes,
            String forkGroup,
            String forkArm,
            List<String> preferPartitions,
            Long preferWindowMs) {
        this(
                type,
                state,
                states,
                worker,
                partitionKey,
                partitionKeys,
                leaseMs,
                limit,
                nowMs,
                blockMs,
                priority,
                reclaimExpired,
                reclaimRatio,
                payload,
                payloadMaxBytes,
                values,
                valueMaxBytes,
                jobOnly,
                includeState,
                includeAttributes,
                forkGroup,
                forkArm,
                preferPartitions,
                preferWindowMs,
                List.of());
    }

    /**
     * Starts the description of a claim.
     *
     * <pre>{@code
     * ClaimDueOptions one = ClaimDueOptions.builder("send-email", "mailer-1").build();
     * List<FlowRecord> mails = client.claimDue(one);
     * }</pre>
     *
     * @param type the kind of work to take
     * @param worker your name, up to 256 bytes; it shows in the Flow as the owner of the lease, so
     *     make it one that helps you find the machine
     * @return a new builder that takes one {@code queued} Flow for 30 seconds
     */
    public static Builder builder(String type, String worker) {
        return new Builder(type, worker);
    }

    /**
     * Collects the settings for {@link ClaimDueOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <p>A worker for long videos takes one at a time and holds it for five minutes:
     *
     * <pre>{@code
     * ClaimDueOptions.builder("encode-video", "gpu-1")
     *         .leaseMs(300_000)
     *         .blockMs(10_000)
     *         .build();
     * }</pre>
     */
    public static final class Builder {
        private final String type;
        private final String worker;
        private String state = "queued";
        private final List<String> states = new ArrayList<>();
        private String partitionKey;
        private final List<String> partitionKeys = new ArrayList<>();
        private long leaseMs = 30_000;
        private int limit = 1;
        private long nowMs;
        private Long blockMs;
        private Long priority;
        private Boolean reclaimExpired;
        private Long reclaimRatio;
        private Boolean payload;
        private Long payloadMaxBytes;
        private final List<String> values = new ArrayList<>();
        private Long valueMaxBytes;
        private boolean jobOnly;
        private boolean includeState;
        private boolean includeAttributes;
        private String forkGroup;
        private String forkArm;
        private List<String> preferPartitions = List.of();
        private Long preferWindowMs;
        private List<String> preferStates = List.of();

        private Builder(String type, String worker) {
            this.type = type;
            this.worker = worker;
        }

        /**
         * Takes only Flows that wait in this state. The default is {@code queued}.
         *
         * <p>Flows whose lease ran out come from any state all the same: look at {@code runState()}
         * before you work on one, or call {@code reclaimExpired(false)}.
         *
         * @param value the state; {@code null} takes Flows in every state
         * @return this builder
         */
        public Builder state(String value) {
            this.state = value;
            this.states.clear();
            return this;
        }

        /**
         * Takes Flows in one of several states, for a worker that can do more than one step.
         *
         * @param values the states; this replaces {@link #state(String)}
         * @return this builder
         */
        public Builder states(List<String> values) {
            this.state = null;
            this.states.clear();
            this.states.addAll(values);
            return this;
        }

        /**
         * Takes only Flows of one partition. <strong>Without it a claim sees only Flows that were
         * created without a partition.</strong>
         *
         * @param value the partition key; {@code "ANY"} takes Flows of all partitions
         * @return this builder
         */
        public Builder partitionKey(String value) {
            this.partitionKey = value;
            this.partitionKeys.clear();
            return this;
        }

        /**
         * Takes only Flows of these partitions, for example the tenants this worker is responsible
         * for.
         *
         * @param values the partition keys; the number of states times the number of partitions may
         *     be up to 64. This replaces {@link #partitionKey(String)}
         * @return this builder
         */
        public Builder partitionKeys(List<String> values) {
            this.partitionKey = null;
            this.partitionKeys.clear();
            this.partitionKeys.addAll(values);
            return this;
        }

        /**
         * How long you hold the Flows. The default is 30,000 (30 seconds).
         *
         * <p>Choose it longer than the work usually takes. When it ends before you finish, another
         * worker gets the Flow and your result is refused; {@link FerricStoreClient#extendLease}
         * holds it for longer.
         *
         * @param value milliseconds; 0 means the default
         * @return this builder
         */
        public Builder leaseMs(long value) {
            this.leaseMs = value;
            return this;
        }

        /**
         * How many Flows to take at most. The default is 1.
         *
         * <p>Take only as many as you can finish within the lease, since it starts for all of them
         * at once.
         *
         * @param value up to 10,000; 0 means 1
         * @return this builder
         */
        public Builder limit(int value) {
            this.limit = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970; 0 means the clock of the server
         * @return this builder
         */
        public Builder nowMs(long value) {
            this.nowMs = value;
            return this;
        }

        /**
         * Waits at the server when nothing is due, and answers the moment something is. Use it in a
         * worker's loop instead of asking again and again.
         *
         * @param value milliseconds, such as 5,000; 0 waits without end. Leave this out to get an
         *     empty list at once
         * @return this builder
         */
        public Builder blockMs(long value) {
            this.blockMs = value;
            return this;
        }

        /**
         * Takes only Flows with this priority, for example to keep one worker free for urgent work.
         * Without it, all are taken, the highest first.
         *
         * @param value 0, 1 or 2
         * @return this builder
         */
        public Builder priority(long value) {
            this.priority = value;
            return this;
        }

        /**
         * Whether to take Flows whose lease has ended because their worker crashed or was too slow.
         * The default is yes, and switching it off everywhere means that nobody picks them up.
         *
         * @param value {@code false} to take only fresh work
         * @return this builder
         */
        public Builder reclaimExpired(boolean value) {
            this.reclaimExpired = value;
            return this;
        }

        /**
         * How much of {@link #limit(int)} is offered first to Flows whose worker has gone away.
         *
         * @param value 0 to 100 percent; the server's default is 25
         * @return this builder
         */
        public Builder reclaimRatio(long value) {
            this.reclaimRatio = value;
            return this;
        }

        /**
         * Whether the payloads come along. Leave them out when the id tells you enough.
         *
         * @param value {@code false} to leave them out; the default is {@code true}
         * @return this builder
         */
        public Builder payload(boolean value) {
            this.payload = value;
            return this;
        }

        /**
         * Leaves out payloads that are larger than this; {@link FlowRecord#payloadOmitted()} then
         * says so. Use it when a worker wants to stream large inputs itself. Without this, large
         * payloads are fetched for you.
         *
         * @param value a number of bytes
         * @return this builder
         */
        public Builder payloadMaxBytes(long value) {
            this.payloadMaxBytes = value;
            return this;
        }

        /**
         * Brings one named value along with each Flow, in {@link FlowRecord#values()}.
         *
         * <p>ferricstore2 leaves out a value that Flows share by reference. Read that one with
         * {@link FerricStoreClient#valueMGet(List)} and the {@code ref} in {@link
         * FlowRecord#valueRefs()}.
         *
         * @param name the name it was stored with
         * @return this builder
         */
        public Builder value(String name) {
            this.values.add(name);
            return this;
        }

        /**
         * Brings several named values along with each Flow, in {@link FlowRecord#values()}. See
         * {@link #value(String)}.
         *
         * @param names the names they were stored with
         * @return this builder
         */
        public Builder values(List<String> names) {
            this.values.clear();
            this.values.addAll(names);
            return this;
        }

        /**
         * Not supported: a claim with this setting is refused with an exception before anything is
         * sent. Read large named values with {@link FerricStoreClient#valueMGet(List, Long)}
         * instead.
         *
         * @param value a number of bytes
         * @return this builder
         */
        public Builder valueMaxBytes(long value) {
            this.valueMaxBytes = value;
            return this;
        }

        /**
         * Asks for the short form without payloads. {@link
         * FerricStoreClient#claimJobs(ClaimDueOptions)} sets it for you.
         *
         * @param value {@code true} for the short form
         * @return this builder
         */
        public Builder jobOnly(boolean value) {
            this.jobOnly = value;
            return this;
        }

        /**
         * Says with each {@link ClaimedItem} which state it was claimed from. You need it when one
         * claim takes Flows of several states.
         *
         * @param value {@code true} to fill {@link ClaimedItem#runState()}; needs the short form
         * @return this builder
         */
        public Builder includeState(boolean value) {
            this.includeState = value;
            return this;
        }

        /**
         * Brings the attributes along with each {@link ClaimedItem}.
         *
         * @param value {@code true} to fill {@link ClaimedItem#attributes()}; needs the short form
         * @return this builder
         */
        public Builder includeAttributes(boolean value) {
            this.includeAttributes = value;
            return this;
        }

        /**
         * Takes the copies that one arm of an experiment works on; ordinary claims never see them.
         * See {@link FlowForks}.
         *
         * <p>Name the type of the original Flow, and no partition: the experiment has its own.
         * Needs ferricstore2, or FerricStore 0.12.25 or newer.
         *
         * @param group the name of the experiment
         * @param arm the arm
         * @return this builder
         */
        public Builder fork(String group, String arm) {
            this.forkGroup = group;
            this.forkArm = arm;
            return this;
        }

        /**
         * Takes Flows from these partitions first and from the others when those have nothing due.
         * Use it when changing the partition costs time, such as a GPU that has one model loaded.
         *
         * <p>Needs ferricstore2 0.2.12 or newer. The claim must cover the partitions: claim with
         * {@code partitionKey("ANY")}, or list them in {@link #partitionKeys(List)} too.
         *
         * @param values up to 16 partitions, the best first; {@code null} or empty for no
         *     preference
         * @return this builder
         */
        public Builder preferPartitions(List<String> values) {
            this.preferPartitions = ClaimPreference.requirePartitions(values);
            return this;
        }

        /**
         * Takes Flows waiting in these states first and from the others when those have nothing
         * due. When combined with {@link #preferPartitions(List)}, the partition ranks first and
         * the state second, and the product of the two lists' lengths may be at most 64.
         *
         * <p>Requires {@code ferricstore2} 0.2.18 or newer. Every preferred state must be claimed
         * by this request: pass {@code state(null)} for all states or include each preferred state
         * in {@link #states(List)}. {@code running} and {@code any} are refused.
         *
         * @param values up to 16 unique non-empty states, the best first; {@code null} or empty for
         *     no state preference
         * @return this builder
         * @throws IllegalArgumentException if more than 16 states are given, a state is blank,
         *     duplicated, {@code running}, or {@code any}
         */
        public Builder preferStates(List<String> values) {
            this.preferStates = ClaimPreference.requireStates(values);
            return this;
        }

        /**
         * Limits the preference, so other Flows do not wait for ever: a Flow is not passed over for
         * a preferred one that became due this much later. Shared by {@link
         * #preferPartitions(List)} and {@link #preferStates(List)}.
         *
         * @param value milliseconds; the server's default is 60,000
         * @return this builder
         */
        public Builder preferWindowMs(long value) {
            FlowValidation.requirePositive(value, "preferWindowMs");
            this.preferWindowMs = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FerricStoreClient#claimDue(ClaimDueOptions)} or
         *     {@link FerricStoreClient#claimJobs(ClaimDueOptions)}
         */
        public ClaimDueOptions build() {
            return new ClaimDueOptions(
                    type,
                    state,
                    List.copyOf(states),
                    worker,
                    partitionKey,
                    List.copyOf(partitionKeys),
                    leaseMs,
                    limit,
                    nowMs,
                    blockMs,
                    priority,
                    reclaimExpired,
                    reclaimRatio,
                    payload,
                    payloadMaxBytes,
                    List.copyOf(values),
                    valueMaxBytes,
                    jobOnly,
                    includeState,
                    includeAttributes,
                    forkGroup,
                    forkArm,
                    preferPartitions,
                    preferWindowMs,
                    preferStates);
        }
    }
}
