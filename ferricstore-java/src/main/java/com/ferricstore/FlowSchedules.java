package com.ferricstore;

import static com.ferricstore.CommandArgs.append;
import static com.ferricstore.CommandArgs.appendBool;
import static com.ferricstore.CommandArgs.args;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Makes Flows at a time or again and again: every weekday at nine, every minute, once next Tuesday.
 * The server keeps the schedule, so it goes on after a restart and you need no cron on a machine.
 * Get it with {@link FerricStoreClient#flowSchedules()}.
 *
 * <p>For one piece of work at a later time you need no schedule: {@link
 * com.ferricstore.CreateOptions.Builder#runAtMs(long)} does it.
 *
 * <p>The payload and the values of the target go through the client's codec, as those of a new Flow
 * do. A {@code byte[]} is stored as it is.
 *
 * <p>A sales report on weekdays at nine, Rome time:
 *
 * <pre>{@code
 * Map<String, Object> report = Map.of(
 *         "type", "daily-report",
 *         "payload", Map.of("report", "sales"));
 * client.flowSchedules().create("sales-report", FlowSchedules.CreateOptions.builder(report)
 *         .cron("0 9 * * MON-FRI")
 *         .timezone("Europe/Rome")
 *         .overwrite(true)
 *         .build());
 * }</pre>
 */
public final class FlowSchedules {
    private static final Set<String> KINDS = Set.of("one_shot", "delay", "interval", "cron");
    private static final Set<String> LIST_STATES =
            Set.of("active", "paused", "running", "completed", "failed", "cancelled", "all");
    private static final Set<String> OVERLAP_POLICIES =
            Set.of("allow", "skip", "queue_after_previous", "fail_schedule");
    private static final Set<String> TARGET_FIELDS =
            Set.of(
                    "type",
                    "state",
                    "id",
                    "id_prefix",
                    "partition_key",
                    "correlation_id",
                    "parent_flow_id",
                    "root_flow_id",
                    "run_at_ms",
                    "priority",
                    "payload",
                    "payload_ref",
                    "values",
                    "value_refs");

    private final CommandExecutor executor;
    private final Codec codec;

    FlowSchedules(CommandExecutor executor, Codec codec) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    /**
     * Makes a schedule, or replaces one.
     *
     * <p>Look into a mailbox every minute, but never twice at once:
     *
     * <pre>{@code
     * client.flowSchedules().create("mailbox", FlowSchedules.CreateOptions.builder(
     *                 Map.of("type", "check-mail"))
     *         .everyMs(60_000)
     *         .overlapPolicy("skip")
     *         .overwrite(true)
     *         .build());
     * }</pre>
     *
     * @param id the schedule's name
     * @param options when, and which Flow to make
     * @return the schedule; {@code next_run_at_ms} says when it is next due. Text in the answer is
     *     undecoded {@code byte[]}.
     * @throws FlowAlreadyExistsException if there is a schedule with this name and {@link
     *     CreateOptionsBuilder#overwrite(boolean)} is not set
     * @throws NativeServerException if the server cannot read the times or does not know the time
     *     zone
     * @throws IllegalArgumentException if the name is blank
     */
    public Map<String, Object> create(String id, CreateOptions options) {
        FlowValidation.requireText(id, "schedule id");
        Objects.requireNonNull(options, "options");
        List<Object> command = args(FlowCommand.SCHEDULE_CREATE.wireName(), id);
        append(command, "KIND", options.kind());
        append(command, "AT_MS", options.atMs());
        append(command, "DELAY_MS", options.delayMs());
        append(command, "START_AT_MS", options.startAtMs());
        append(command, "EVERY_MS", options.everyMs());
        append(command, "CRON", options.cron());
        append(command, "TIMEZONE", options.timezone());
        append(command, "TARGET", storedTarget(options.target()));
        append(command, "CATCHUP_POLICY", options.catchupPolicy());
        append(command, "OVERLAP_POLICY", options.overlapPolicy());
        append(command, "OVERLAP_RETRY_MS", options.overlapRetryMs());
        append(command, "MAX_FIRES", options.maxFires());
        append(command, "END_AT_MS", options.endAtMs());
        appendBool(command, "OVERWRITE", options.overwrite());
        append(command, "NOW", options.nowMs());
        options.extraOptions()
                .forEach((name, value) -> append(command, name.toUpperCase(Locale.ROOT), value));
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Reads one schedule. One that has ended can still be read for a while.
     *
     * <pre>{@code
     * Map<String, Object> report = client.flowSchedules().get("sales-report");
     * if (report != null) {
     *     System.out.println("next: " + Instant.ofEpochMilli((Long) report.get("next_run_at_ms")));
     * }
     * }</pre>
     *
     * @param id the schedule's name
     * @return the schedule, with {@code state}, {@code next_run_at_ms}, {@code fire_count}, {@code
     *     last_target_id} and more, or {@code null} when there is none. Text in the answer is
     *     undecoded {@code byte[]}.
     */
    public Map<String, Object> get(String id) {
        FlowValidation.requireText(id, "schedule id");
        return Resp.optionalMap(executor.execute(args(FlowCommand.SCHEDULE_GET.wireName(), id)));
    }

    /**
     * Makes the schedule's Flow now, without waiting for its time: for trying a new schedule, or
     * for a "run now" button.
     *
     * <pre>{@code
     * Map<String, Object> run = client.flowSchedules().fire("sales-report", null, null);
     * System.out.println("made " + new String((byte[]) run.get("target_id"), StandardCharsets.UTF_8));
     * }</pre>
     *
     * @param id the schedule's name
     * @param fireAtMs make it as if it were this time, in milliseconds since 1970; {@code null}
     *     means now
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return {@code fired}, {@code target_id} (the Flow it made) and {@code schedule}. Text in the
     *     answer is undecoded {@code byte[]}.
     * @throws NativeServerException if there is no such schedule, or it is not active
     */
    public Map<String, Object> fire(String id, Long fireAtMs, Long nowMs) {
        List<Object> command = scheduleOperation(FlowCommand.SCHEDULE_FIRE, id, nowMs);
        FlowValidation.requireOptionalExactNonNegative(fireAtMs, "fireAtMs");
        append(command, "FIRE_AT_MS", fireAtMs);
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Stops a schedule until {@link #resume(String, Long)}, for example while the system it calls
     * is down. Times that pass meanwhile make no Flows.
     *
     * <pre>{@code
     * client.flowSchedules().pause("mailbox", null);
     * }</pre>
     *
     * @param id the schedule's name
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return the schedule, now {@code paused}. Text in the answer is undecoded {@code byte[]}.
     * @throws NativeServerException if there is no such schedule
     */
    public Map<String, Object> pause(String id, Long nowMs) {
        return Resp.parseKv(
                executor.execute(scheduleOperation(FlowCommand.SCHEDULE_PAUSE, id, nowMs)));
    }

    /**
     * Lets a paused schedule go on, from the next time it is due.
     *
     * <pre>{@code
     * client.flowSchedules().resume("mailbox", null);
     * }</pre>
     *
     * @param id the schedule's name
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @return the schedule, now {@code active}. Text in the answer is undecoded {@code byte[]}.
     * @throws NativeServerException if there is no such schedule
     */
    public Map<String, Object> resume(String id, Long nowMs) {
        return Resp.parseKv(
                executor.execute(scheduleOperation(FlowCommand.SCHEDULE_RESUME, id, nowMs)));
    }

    /**
     * Ends a schedule. The Flows it has made stay.
     *
     * <pre>{@code
     * client.flowSchedules().delete("sales-report", null);
     * }</pre>
     *
     * @param id the schedule's name
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @throws NativeServerException if there is no such schedule
     */
    public void delete(String id, Long nowMs) {
        Object response =
                executor.execute(scheduleOperation(FlowCommand.SCHEDULE_DELETE, id, nowMs));
        if (!CommandArgs.ok(response)) {
            throw new FerricStoreException("FLOW.SCHEDULE.DELETE response must be OK");
        }
    }

    /**
     * Makes the Flows of every schedule that is due. The server does this by itself all the time,
     * so you need it only in tests that set the clock.
     *
     * <pre>{@code
     * Map<String, Object> done = client.flowSchedules().fireDue(null);
     * System.out.println(done.get("fired") + " Flows made");
     * }</pre>
     *
     * @param options how many schedules and as which worker; {@code null} for up to 100
     * @return {@code claimed}, {@code fired}, {@code skipped}, {@code coalesced} and {@code errors}
     */
    public Map<String, Object> fireDue(FireDueOptions options) {
        FireDueOptions effective = options == null ? FireDueOptions.builder().build() : options;
        List<Object> command = args(FlowCommand.SCHEDULE_FIRE_DUE.wireName());
        append(command, "NOW", effective.nowMs());
        append(command, "WORKER", effective.worker());
        append(command, "LEASE_MS", effective.leaseMs());
        append(command, "BLOCK", effective.blockMs());
        append(command, "LIMIT", effective.limit());
        return Resp.parseKv(executor.execute(command));
    }

    /**
     * Lists schedules, the one that is due next first.
     *
     * <p>Which schedules make reports?
     *
     * <pre>{@code
     * for (Map<String, Object> schedule : client.flowSchedules().list(
     *         FlowSchedules.ListOptions.builder().targetType("daily-report").build())) {
     *     System.out.println(new String((byte[]) schedule.get("id"), StandardCharsets.UTF_8));
     * }
     * }</pre>
     *
     * @param options which schedules; {@code null} for the first 100 active ones
     * @return the schedules; empty when there are none. Text in the answer is undecoded {@code
     *     byte[]}.
     */
    public List<Map<String, Object>> list(ListOptions options) {
        ListOptions effective = options == null ? ListOptions.builder().build() : options;
        List<Object> command = args(FlowCommand.SCHEDULE_LIST.wireName());
        append(command, "KIND", effective.kind());
        append(command, "STATE", effective.state());
        append(command, "TIMEZONE", effective.timezone());
        append(command, "TARGET_TYPE", effective.targetType());
        append(command, "FROM_MS", effective.fromMs());
        append(command, "TO_MS", effective.toMs());
        append(command, "COUNT", effective.count());
        appendBool(command, "REV", effective.reverse());
        return Resp.maps(executor.execute(command));
    }

    private static List<Object> scheduleOperation(FlowCommand command, String id, Long nowMs) {
        FlowValidation.requireText(id, "schedule id");
        FlowValidation.requireOptionalExactNonNegative(nowMs, "nowMs");
        List<Object> args = args(command.wireName(), id);
        append(args, "NOW", nowMs);
        return args;
    }

    /**
     * When a schedule runs, and which Flow it makes. Build one with {@link #builder(Map)}.
     *
     * <p>A welcome mail one hour after sign-up:
     *
     * <pre>{@code
     * FlowSchedules.CreateOptions.builder(Map.of("type", "welcome-mail", "id", "welcome-ann"))
     *         .delayMs(3_600_000)
     *         .build();
     * }</pre>
     *
     * @param target the Flow to make: {@code type} (required), {@code state}, {@code id} or {@code
     *     id_prefix}, {@code partition_key}, {@code priority}, {@code payload} and other settings
     *     of a new Flow
     * @param kind {@code cron}, {@code interval}, {@code delay} or {@code one_shot}; {@code null}
     *     takes the kind from the other settings
     * @param atMs once, at this time, in milliseconds since 1970
     * @param delayMs once, this many milliseconds from now
     * @param startAtMs with {@code everyMs}: the first time, in milliseconds since 1970
     * @param everyMs again and again, with this many milliseconds between
     * @param cron five fields: minute, hour, day of month, month, day of week
     * @param timezone the time zone of the cron fields; {@code null} means UTC
     * @param catchupPolicy with {@code everyMs}: {@code fire_once} is the only one, and the default
     * @param overlapPolicy what to do when the last Flow has not ended: {@code allow}, {@code
     *     skip}, {@code queue_after_previous} or {@code fail_schedule}
     * @param overlapRetryMs with {@code queue_after_previous}: how long to wait before looking
     *     again, in milliseconds
     * @param maxFires end the schedule after this many Flows
     * @param endAtMs end the schedule at this time, in milliseconds since 1970
     * @param overwrite {@code true} replaces a schedule of the same name
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @param extraOptions other options of the server's command, by name
     */
    public record CreateOptions(
            Map<String, ?> target,
            String kind,
            Long atMs,
            Long delayMs,
            Long startAtMs,
            Long everyMs,
            String cron,
            String timezone,
            String catchupPolicy,
            String overlapPolicy,
            Long overlapRetryMs,
            Long maxFires,
            Long endAtMs,
            Boolean overwrite,
            Long nowMs,
            Map<String, ?> extraOptions) {
        /**
         * Checks that the settings fit together.
         *
         * @throws IllegalArgumentException if the target has no {@code type} or an unknown field,
         *     or the times contradict each other
         */
        public CreateOptions {
            target = ImmutableCopies.map(target);
            extraOptions = ImmutableCopies.map(extraOptions);
            validateTarget(target);
            kind =
                    validateTiming(
                            kind,
                            atMs,
                            delayMs,
                            startAtMs,
                            everyMs,
                            cron,
                            timezone,
                            catchupPolicy,
                            overlapPolicy,
                            overlapRetryMs,
                            maxFires,
                            endAtMs,
                            nowMs,
                            target);
        }

        /**
         * Starts the description of a schedule. Then say when: {@link
         * CreateOptionsBuilder#cron(String)}, {@link CreateOptionsBuilder#everyMs(long)}, {@link
         * CreateOptionsBuilder#delayMs(long)} or {@link CreateOptionsBuilder#atMs(long)}.
         *
         * <pre>{@code
         * FlowSchedules.CreateOptions.builder(Map.of("type", "clean-uploads", "priority", 0))
         *         .cron("30 3 * * *")
         *         .build();
         * }</pre>
         *
         * @param target the Flow to make each time. {@code type} is required. The ids of its Flows
         *     are {@code <id_prefix>:<time>:<count>}, and the prefix is the schedule's name unless
         *     you give {@code id_prefix}; an {@code id} is only for a schedule that runs once.
         *     {@code payload} and {@code values} go through the client's codec
         * @return a new builder
         */
        public static CreateOptionsBuilder builder(Map<String, ?> target) {
            return new CreateOptionsBuilder(target);
        }
    }

    /**
     * Collects the settings for {@link CreateOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <p>Every full hour, ten times at most:
     *
     * <pre>{@code
     * FlowSchedules.CreateOptions.builder(Map.of("type", "check-delivery"))
     *         .cron("0 * * * *")
     *         .maxFires(10)
     *         .build();
     * }</pre>
     */
    public static final class CreateOptionsBuilder {
        private final Map<String, ?> target;
        private String kind;
        private Long atMs;
        private Long delayMs;
        private Long startAtMs;
        private Long everyMs;
        private String cron;
        private String timezone;
        private String catchupPolicy;
        private String overlapPolicy;
        private Long overlapRetryMs;
        private Long maxFires;
        private Long endAtMs;
        private Boolean overwrite;
        private Long nowMs;
        private final Map<String, Object> extraOptions = new LinkedHashMap<>();

        private CreateOptionsBuilder(Map<String, ?> target) {
            this.target = target;
        }

        /**
         * Says which kind of schedule it is. You need it only when the other settings leave it
         * open.
         *
         * @param value {@code cron}, {@code interval}, {@code delay} or {@code one_shot}
         * @return this builder
         */
        public CreateOptionsBuilder kind(String value) {
            kind = value;
            return this;
        }

        /**
         * Runs once, at a time.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public CreateOptionsBuilder atMs(long value) {
            atMs = value;
            return this;
        }

        /**
         * Runs once, this long from now, such as a reminder in an hour. Without a schedule you get
         * the same with {@code runAtMs} of a new Flow; a schedule can be paused and deleted by
         * name.
         *
         * @param value milliseconds
         * @return this builder
         */
        public CreateOptionsBuilder delayMs(long value) {
            delayMs = value;
            return this;
        }

        /**
         * With {@link #everyMs(long)}: the first time. Without it the schedule starts at once.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public CreateOptionsBuilder startAtMs(long value) {
            startAtMs = value;
            return this;
        }

        /**
         * Runs again and again, with the same time between. When the server was down, one Flow
         * makes up for all the times that were missed.
         *
         * @param value milliseconds, 1 or more
         * @return this builder
         */
        public CreateOptionsBuilder everyMs(long value) {
            everyMs = value;
            return this;
        }

        /**
         * Runs at times of the calendar.
         *
         * @param value five fields: minute, hour, day of month, month, day of week. {@code 0 9 * *
         *     MON-FRI} is nine o'clock on weekdays
         * @return this builder
         */
        public CreateOptionsBuilder cron(String value) {
            cron = value;
            return this;
        }

        /**
         * The time zone of the {@link #cron(String)} fields. It follows summer time.
         *
         * @param value for example {@code Europe/Rome}; the default is UTC
         * @return this builder
         */
        public CreateOptionsBuilder timezone(String value) {
            timezone = value;
            return this;
        }

        /**
         * With {@link #everyMs(long)}: what happens with times that passed while the server was
         * down. There is only one choice, so you can leave it out.
         *
         * @param value {@code fire_once}: one Flow for all of them
         * @return this builder
         */
        public CreateOptionsBuilder catchupPolicy(String value) {
            catchupPolicy = value;
            return this;
        }

        /**
         * What to do when it is time again and the last Flow has not ended yet.
         *
         * @param value {@code allow} (the default): make the next one all the same; {@code skip}:
         *     leave this time out; {@code queue_after_previous}: make it when the last one has
         *     ended; {@code fail_schedule}: stop the schedule for a person to look at
         * @return this builder
         */
        public CreateOptionsBuilder overlapPolicy(String value) {
            overlapPolicy = value;
            return this;
        }

        /**
         * With {@code queue_after_previous}: how long to wait before looking whether the last Flow
         * has ended.
         *
         * @param value milliseconds; the server's default is 1,000, and it doubles up to 30 seconds
         * @return this builder
         */
        public CreateOptionsBuilder overlapRetryMs(long value) {
            overlapRetryMs = value;
            return this;
        }

        /**
         * Ends the schedule after a number of Flows. Only for schedules that repeat.
         *
         * @param value 1 or more; without this there is no limit
         * @return this builder
         */
        public CreateOptionsBuilder maxFires(long value) {
            maxFires = value;
            return this;
        }

        /**
         * Ends the schedule at a time. Only for schedules that repeat.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public CreateOptionsBuilder endAtMs(long value) {
            endAtMs = value;
            return this;
        }

        /**
         * Replaces a schedule of the same name. Set it when your program makes its schedules at
         * every start.
         *
         * @param value {@code true} to replace; the default {@code false} refuses a name that is
         *     taken
         * @return this builder
         */
        public CreateOptionsBuilder overwrite(boolean value) {
            overwrite = value;
            return this;
        }

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public CreateOptionsBuilder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Sends an option of the server's command that this builder has no method for.
         *
         * @param name the option, such as {@code expected_version}, which replaces a schedule only
         *     if nobody else has changed it
         * @param value its value
         * @return this builder
         */
        public CreateOptionsBuilder extra(String name, Object value) {
            FlowValidation.requireText(name, "schedule option name");
            extraOptions.put(name, value);
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowSchedules#create(String, CreateOptions)}
         * @throws IllegalArgumentException if the target has no {@code type} or an unknown field,
         *     or the times contradict each other
         */
        public CreateOptions build() {
            return new CreateOptions(
                    target,
                    kind,
                    atMs,
                    delayMs,
                    startAtMs,
                    everyMs,
                    cron,
                    timezone,
                    catchupPolicy,
                    overlapPolicy,
                    overlapRetryMs,
                    maxFires,
                    endAtMs,
                    overwrite,
                    nowMs,
                    extraOptions);
        }
    }

    /**
     * How {@link FlowSchedules#fireDue(FireDueOptions)} goes through the due schedules.
     *
     * <pre>{@code
     * FlowSchedules.FireDueOptions.builder().limit(10).build();
     * }</pre>
     *
     * @param nowMs "now" in milliseconds since 1970, for tests (ferricstore2 ignores it unless it
     *     was started with {@code --client-clock true}); {@code null} means the clock of the server
     * @param worker your name; {@code null} means the server's
     * @param leaseMs how long one schedule may take to make its Flow, in milliseconds; {@code null}
     *     means 30,000
     * @param blockMs how long to wait when nothing is due, in milliseconds; {@code null} means not
     *     at all
     * @param limit how many schedules at most; {@code null} means 100
     */
    public record FireDueOptions(
            Long nowMs, String worker, Long leaseMs, Long blockMs, Integer limit) {
        /**
         * Checks the values.
         *
         * @throws IllegalArgumentException if a number is out of range or the name is blank
         */
        public FireDueOptions {
            FlowValidation.requireOptionalExactNonNegative(nowMs, "nowMs");
            if (worker != null) {
                FlowValidation.requireText(worker, "worker");
            }
            FlowValidation.requireOptionalExactPositive(leaseMs, "leaseMs");
            FlowValidation.requireOptionalNonNegative(blockMs, "blockMs");
            if (limit != null) {
                FlowValidation.requirePositive(limit, "limit");
            }
            long effectiveLeaseMs = leaseMs == null ? 30_000 : leaseMs;
            if (nowMs != null && nowMs > FlowValidation.MAX_EXACT_INTEGER - effectiveLeaseMs) {
                throw new IllegalArgumentException(
                        "nowMs plus leaseMs exceeds exact integer range");
            }
        }

        /**
         * Starts the description.
         *
         * <pre>{@code
         * FlowSchedules.FireDueOptions.builder().worker("test").build();
         * }</pre>
         *
         * @return a new builder
         */
        public static FireDueOptionsBuilder builder() {
            return new FireDueOptionsBuilder();
        }
    }

    /**
     * Collects the settings for {@link FireDueOptions}. Every method returns the builder, so calls
     * can be chained.
     *
     * <p>A test that looks at tomorrow:
     *
     * <pre>{@code
     * FlowSchedules.FireDueOptions.builder()
     *         .nowMs(System.currentTimeMillis() + Duration.ofDays(1).toMillis())
     *         .build();
     * }</pre>
     */
    public static final class FireDueOptionsBuilder {
        private Long nowMs;
        private String worker;
        private Long leaseMs;
        private Long blockMs;
        private Integer limit;

        private FireDueOptionsBuilder() {}

        /**
         * Sets the time the server takes as "now". Only for tests, and ferricstore2 ignores it
         * unless it was started with {@code --client-clock true}.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public FireDueOptionsBuilder nowMs(long value) {
            nowMs = value;
            return this;
        }

        /**
         * Your name, for the log of the server.
         *
         * @param value the name
         * @return this builder
         */
        public FireDueOptionsBuilder worker(String value) {
            worker = value;
            return this;
        }

        /**
         * How long one schedule may take to make its Flow.
         *
         * @param value milliseconds; the default is 30,000
         * @return this builder
         */
        public FireDueOptionsBuilder leaseMs(long value) {
            leaseMs = value;
            return this;
        }

        /**
         * Waits when nothing is due.
         *
         * @param value milliseconds
         * @return this builder
         */
        public FireDueOptionsBuilder blockMs(long value) {
            blockMs = value;
            return this;
        }

        /**
         * How many schedules to run at most.
         *
         * @param value 1 or more; the default is 100
         * @return this builder
         */
        public FireDueOptionsBuilder limit(int value) {
            limit = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowSchedules#fireDue(FireDueOptions)}
         * @throws IllegalArgumentException if a number is out of range or the name is blank
         */
        public FireDueOptions build() {
            return new FireDueOptions(nowMs, worker, leaseMs, blockMs, limit);
        }
    }

    /**
     * Which schedules to list.
     *
     * <pre>{@code
     * FlowSchedules.ListOptions.builder().state("failed").build();
     * }</pre>
     *
     * @param kind only this kind: {@code cron}, {@code interval}, {@code delay} or {@code one_shot}
     * @param state {@code active} (the default), {@code paused}, {@code running}, {@code
     *     completed}, {@code failed}, {@code cancelled} or {@code all}
     * @param timezone only schedules of this time zone
     * @param targetType only schedules that make Flows of this type
     * @param fromMs due not before this time, in milliseconds since 1970
     * @param toMs due not after this time, in milliseconds since 1970
     * @param count how many at most, up to 1,000; {@code null} means 100
     * @param reverse {@code true} for the latest first
     */
    public record ListOptions(
            String kind,
            String state,
            String timezone,
            String targetType,
            Long fromMs,
            Long toMs,
            Integer count,
            Boolean reverse) {
        /**
         * Checks the values.
         *
         * @throws IllegalArgumentException if the kind or state is unknown, or a number is out of
         *     range
         */
        public ListOptions {
            if (kind != null && !KINDS.contains(kind)) {
                throw new IllegalArgumentException(
                        "kind must be one_shot, delay, interval, or cron");
            }
            if (state != null && !LIST_STATES.contains(state)) {
                throw new IllegalArgumentException("invalid schedule state");
            }
            FlowValidation.requireOptionalExactNonNegative(fromMs, "fromMs");
            FlowValidation.requireOptionalExactNonNegative(toMs, "toMs");
            if (fromMs != null && toMs != null && fromMs > toMs) {
                throw new IllegalArgumentException("fromMs must not exceed toMs");
            }
            if (count != null) {
                FlowValidation.requirePositive(count, "count");
            }
        }

        /**
         * Starts the description.
         *
         * <pre>{@code
         * FlowSchedules.ListOptions.builder().state("all").count(500).build();
         * }</pre>
         *
         * @return a new builder for the first 100 active schedules
         */
        public static ListOptionsBuilder builder() {
            return new ListOptionsBuilder();
        }
    }

    /**
     * Collects the settings for {@link ListOptions}. Every method returns the builder, so calls can
     * be chained.
     *
     * <p>What runs in the next hour?
     *
     * <pre>{@code
     * long now = System.currentTimeMillis();
     * FlowSchedules.ListOptions.builder().fromMs(now).toMs(now + 3_600_000).build();
     * }</pre>
     */
    public static final class ListOptionsBuilder {
        private String kind;
        private String state;
        private String timezone;
        private String targetType;
        private Long fromMs;
        private Long toMs;
        private Integer count;
        private Boolean reverse;

        private ListOptionsBuilder() {}

        /**
         * Lists one kind of schedule.
         *
         * @param value {@code cron}, {@code interval}, {@code delay} or {@code one_shot}
         * @return this builder
         */
        public ListOptionsBuilder kind(String value) {
            kind = value;
            return this;
        }

        /**
         * Lists schedules in one state.
         *
         * @param value {@code active} (the default), {@code paused}, {@code running}, {@code
         *     completed}, {@code failed}, {@code cancelled} or {@code all}
         * @return this builder
         */
        public ListOptionsBuilder state(String value) {
            state = value;
            return this;
        }

        /**
         * Lists schedules of one time zone.
         *
         * @param value for example {@code Europe/Rome}
         * @return this builder
         */
        public ListOptionsBuilder timezone(String value) {
            timezone = value;
            return this;
        }

        /**
         * Lists schedules that make one kind of Flow.
         *
         * @param value the type
         * @return this builder
         */
        public ListOptionsBuilder targetType(String value) {
            targetType = value;
            return this;
        }

        /**
         * Lists schedules that are due at this time or later.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public ListOptionsBuilder fromMs(long value) {
            fromMs = value;
            return this;
        }

        /**
         * Lists schedules that are due at this time or earlier.
         *
         * @param value milliseconds since 1970
         * @return this builder
         */
        public ListOptionsBuilder toMs(long value) {
            toMs = value;
            return this;
        }

        /**
         * How many to list at most.
         *
         * @param value up to 1,000; the default is 100
         * @return this builder
         */
        public ListOptionsBuilder count(int value) {
            count = value;
            return this;
        }

        /**
         * Lists the latest first.
         *
         * @param value {@code true} to turn the order round
         * @return this builder
         */
        public ListOptionsBuilder reverse(boolean value) {
            reverse = value;
            return this;
        }

        /**
         * Makes the options.
         *
         * @return the options, ready for {@link FlowSchedules#list(ListOptions)}
         * @throws IllegalArgumentException if the kind or state is unknown, or a number is out of
         *     range
         */
        public ListOptions build() {
            return new ListOptions(kind, state, timezone, targetType, fromMs, toMs, count, reverse);
        }
    }

    private Map<String, Object> storedTarget(Map<String, ?> target) {
        Map<String, Object> encoded = new LinkedHashMap<>(target);
        encoded.computeIfPresent("payload", (field, payload) -> encoded(payload));
        if (target.get("values") instanceof Map<?, ?> values) {
            Map<String, Object> stored = new LinkedHashMap<>();
            values.forEach((name, value) -> stored.put(String.valueOf(name), encoded(value)));
            encoded.put("values", stored);
        }
        return encoded;
    }

    private Object encoded(Object value) {
        return value instanceof byte[] ? value : Encoded.of(codec, value);
    }

    private static void validateTarget(Map<String, ?> target) {
        if (target.isEmpty()) {
            throw new IllegalArgumentException("target must contain a non-empty type");
        }
        if (!TARGET_FIELDS.containsAll(target.keySet())) {
            throw new IllegalArgumentException("target contains an unknown field");
        }
        Object type = target.get("type");
        if (!(type instanceof String text) || text.isBlank()) {
            throw new IllegalArgumentException("target type must not be blank");
        }
        if ("__ferricstore_schedule".equals(type)) {
            throw new IllegalArgumentException("target type is reserved for internal use");
        }
        if (target.get("id") != null && target.get("id_prefix") != null) {
            throw new IllegalArgumentException("target cannot set both id and id_prefix");
        }
    }

    private static String validateTiming(
            String requestedKind,
            Long atMs,
            Long delayMs,
            Long startAtMs,
            Long everyMs,
            String cron,
            String timezone,
            String catchupPolicy,
            String overlapPolicy,
            Long overlapRetryMs,
            Long maxFires,
            Long endAtMs,
            Long nowMs,
            Map<String, ?> target) {
        String kind =
                requestedKind != null
                        ? requestedKind
                        : cron != null
                                ? "cron"
                                : everyMs != null
                                        ? "interval"
                                        : delayMs != null ? "delay" : "one_shot";
        if (!KINDS.contains(kind)) {
            throw new IllegalArgumentException("kind must be one_shot, delay, interval, or cron");
        }
        if (atMs != null && startAtMs != null) {
            throw new IllegalArgumentException("cannot set both atMs and startAtMs");
        }
        FlowValidation.requireOptionalExactNonNegative(atMs, "atMs");
        FlowValidation.requireOptionalExactNonNegative(delayMs, "delayMs");
        FlowValidation.requireOptionalExactNonNegative(startAtMs, "startAtMs");
        FlowValidation.requireOptionalExactPositive(everyMs, "everyMs");
        FlowValidation.requireOptionalExactPositive(overlapRetryMs, "overlapRetryMs");
        FlowValidation.requireOptionalExactPositive(maxFires, "maxFires");
        FlowValidation.requireOptionalExactNonNegative(endAtMs, "endAtMs");
        FlowValidation.requireOptionalExactNonNegative(nowMs, "nowMs");
        if ("delay".equals(kind) && delayMs == null) {
            throw new IllegalArgumentException("delayMs is required for delay schedules");
        }
        if ("interval".equals(kind) && everyMs == null) {
            throw new IllegalArgumentException("everyMs is required for interval schedules");
        }
        if ("cron".equals(kind)) {
            FlowValidation.requireText(cron, "cron");
        } else if (timezone != null || cron != null) {
            throw new IllegalArgumentException(
                    "cron and timezone are only supported for cron schedules");
        }
        boolean recurring = "interval".equals(kind) || "cron".equals(kind);
        if (recurring && target.get("id") != null) {
            throw new IllegalArgumentException("recurring schedule target must use id_prefix");
        }
        if (!recurring && (overlapPolicy != null || maxFires != null || endAtMs != null)) {
            throw new IllegalArgumentException("recurring options require interval or cron kind");
        }
        if (overlapPolicy != null && !OVERLAP_POLICIES.contains(overlapPolicy)) {
            throw new IllegalArgumentException("invalid overlap policy");
        }
        if (overlapRetryMs != null && !"queue_after_previous".equals(overlapPolicy)) {
            throw new IllegalArgumentException("overlapRetryMs requires queue_after_previous");
        }
        if (catchupPolicy != null
                && !("interval".equals(kind) && "fire_once".equals(catchupPolicy))) {
            throw new IllegalArgumentException("catchupPolicy fire_once requires interval kind");
        }
        return kind;
    }
}
