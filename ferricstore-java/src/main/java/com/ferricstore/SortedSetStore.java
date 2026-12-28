package com.ferricstore;

import java.util.List;

/**
 * Reads and writes sorted sets: different values, each with a number that decides its place, such
 * as a leaderboard.
 *
 * <p><strong>Legacy, kept for compatibility: ferricstore2 does not support these commands.</strong>
 *
 * <p>Values go through the client's {@link Codec}. Positions count from 0, and the lowest score
 * comes first unless the method says otherwise. Values with the same score are ordered by their
 * bytes.
 *
 * <p>With the option {@code "WITHSCORES"} a method returns value, score, value, score in one flat
 * list. The scores go through the codec too: {@link JsonCodec} gives numbers, {@link RawCodec}
 * gives {@code byte[]}.
 *
 * <p>The best players of a game:
 *
 * <pre>{@code
 * SortedSetStore board = client.zset();
 * board.zadd("highscores", List.of(new ZAddMember(320, "ada"), new ZAddMember(150, "bo")));
 * board.zincrBy("highscores", 200, "bo");
 * List<Object> topTen = board.zrevrange("highscores", 0, 9); // [bo, ada]
 * }</pre>
 */
public final class SortedSetStore {
    private final FerricStoreClient client;

    SortedSetStore(FerricStoreClient client) {
        this.client = client;
    }

    /**
     * Adds values with their scores; a value that is already there gets the new score.
     *
     * <pre>{@code
     * client.zset().zadd("highscores", List.of(new ZAddMember(320, "ada")));
     * }</pre>
     *
     * @param key the sorted set; created when it does not exist
     * @param members the values with their scores, at least one
     * @return how many values are new; a changed score does not count
     * @throws IllegalArgumentException if {@code members} is empty
     * @throws FerricStoreException if the key holds another kind of data
     */
    public long zadd(String key, List<ZAddMember> members) {
        return Resp.number(zadd(key, members, ZAddOptions.builder().build()));
    }

    /**
     * Adds values with their scores under a condition.
     *
     * <p>Keep only a player's best result:
     *
     * <pre>{@code
     * client.zset().zadd("highscores", List.of(new ZAddMember(280, "ada")),
     *         ZAddOptions.builder().gt(true).build());
     * }</pre>
     *
     * @param key the sorted set; created when it does not exist
     * @param members the values with their scores, at least one; exactly one with {@code incr}
     * @param options the conditions; see {@link ZAddOptions}
     * @return a {@code Long}: how many values are new, or new and changed with {@code ch}. With
     *     {@code incr}: the new score as {@code byte[]} text, or {@code null} when a condition
     *     prevented the change
     * @throws IllegalArgumentException if {@code members} is empty, or has more than one entry with
     *     {@code incr}
     */
    public Object zadd(String key, List<ZAddMember> members, ZAddOptions options) {
        if (members == null || members.isEmpty()) {
            throw new IllegalArgumentException("ZADD requires at least one score/member pair");
        }
        java.util.Objects.requireNonNull(options, "ZADD options");
        if (options.incr() && members.size() != 1) {
            throw new IllegalArgumentException("ZADD INCR requires exactly one score/member pair");
        }
        List<Object> args = CommandArgs.args("ZADD", key);
        appendFlag(args, "NX", options.nx());
        appendFlag(args, "XX", options.xx());
        appendFlag(args, "GT", options.gt());
        appendFlag(args, "LT", options.lt());
        appendFlag(args, "CH", options.ch());
        appendFlag(args, "INCR", options.incr());
        for (ZAddMember member : members) {
            args.add(member.score());
            args.add(client.codec().encode(member.member()));
        }
        return client.command(args);
    }

    /**
     * Reads the score of a value.
     *
     * <pre>{@code
     * String text = client.zset().zscore("highscores", "ada");
     * double score = text == null ? 0 : Double.parseDouble(text);
     * }</pre>
     *
     * @param key the sorted set
     * @param member the value, encoded by the client's codec
     * @return the score as text, such as {@code "320"} or {@code "20.5"}, or {@code null} when the
     *     value is not in the set
     */
    public String zscore(String key, Object member) {
        Object response = client.command("ZSCORE", key, client.codec().encode(member));
        return response == null ? null : Resp.string(response);
    }

    /**
     * Reads values by position, lowest score first.
     *
     * <p>The three jobs with the lowest cost:
     *
     * <pre>{@code
     * List<Object> cheapest = client.zset().zrange("jobs-by-cost", 0, 2);
     * }</pre>
     *
     * @param key the sorted set
     * @param start the first position, counted from 0; negative counts from the end
     * @param stop the last position, included; -1 for the end
     * @return the decoded values; empty when there are none
     */
    public List<Object> zrange(String key, long start, long stop) {
        return decodedList(client.command("ZRANGE", key, start, stop));
    }

    /**
     * Reads values by position, with their scores or in reverse.
     *
     * <pre>{@code
     * List<Object> valuesAndScores = client.zset().zrange("highscores", 0, -1, "WITHSCORES");
     * }</pre>
     *
     * @param key the sorted set
     * @param start the first position, counted from 0; negative counts from the end
     * @param stop the last position, included; -1 for the end
     * @param options {@code "WITHSCORES"} to get each score after its value
     * @return the decoded values, or value, score, value, score with {@code WITHSCORES}; empty when
     *     there are none
     */
    public List<Object> zrange(String key, long start, long stop, Object... options) {
        return range("ZRANGE", key, start, stop, options);
    }

    /**
     * Reads values by position, highest score first.
     *
     * <pre>{@code
     * List<Object> topTen = client.zset().zrevrange("highscores", 0, 9);
     * }</pre>
     *
     * @param key the sorted set
     * @param start the first position counted from the highest score, starting at 0
     * @param stop the last position, included; -1 for the end
     * @param options {@code "WITHSCORES"} to get each score after its value
     * @return the decoded values, or value, score, value, score with {@code WITHSCORES}; empty when
     *     there are none
     */
    public List<Object> zrevrange(String key, long start, long stop, Object... options) {
        return range("ZREVRANGE", key, start, stop, options);
    }

    /**
     * Removes values. The key disappears with its last value.
     *
     * <pre>{@code
     * client.zset().zrem("highscores", "bo");
     * }</pre>
     *
     * @param key the sorted set
     * @param members the values, encoded by the client's codec
     * @return how many of them were in the set
     */
    public long zrem(String key, Object... members) {
        List<Object> args = CommandArgs.args("ZREM", key);
        for (Object member : members) {
            args.add(client.codec().encode(member));
        }
        return Resp.number(client.command(args));
    }

    /**
     * Counts the values in a sorted set.
     *
     * <pre>{@code
     * long players = client.zset().zcard("highscores");
     * }</pre>
     *
     * @param key the sorted set
     * @return the number of values, or 0 when the set does not exist
     */
    public long zcard(String key) {
        return Resp.number(client.command("ZCARD", key));
    }

    /**
     * Adds to the score of a value, safely with many programs counting at once.
     *
     * <pre>{@code
     * double points = client.zset().zincrBy("highscores", 10, "ada");
     * }</pre>
     *
     * @param key the sorted set
     * @param amount how much to add; may be negative
     * @param member the value; added with this score when it is new
     * @return the new score
     */
    public double zincrBy(String key, double amount, Object member) {
        return Resp.decimal(client.command("ZINCRBY", key, amount, client.codec().encode(member)));
    }

    /**
     * Counts the values whose score is in a range.
     *
     * <pre>{@code
     * long experts = client.zset().zcount("highscores", 1000, "+inf");
     * }</pre>
     *
     * @param key the sorted set
     * @param min the lowest score: a number, {@code "-inf"}, or {@code "(100"} for more than 100
     * @param max the highest score: a number, {@code "+inf"}, or {@code "(200"} for less than 200
     * @return how many values are in the range
     */
    public long zcount(String key, Object min, Object max) {
        return Resp.number(client.command("ZCOUNT", key, min, max));
    }

    /**
     * Returns the position of a value, counted from the lowest score.
     *
     * <p>How many customers are served before this one:
     *
     * <pre>{@code
     * Long ahead = client.zset().zrank("support-queue", "customer-7");
     * }</pre>
     *
     * @param key the sorted set
     * @param member the value, encoded by the client's codec
     * @return the position starting at 0, or {@code null} when the value is not in the set
     */
    public Long zrank(String key, Object member) {
        return optionalNumber(client.command("ZRANK", key, client.codec().encode(member)));
    }

    /**
     * Returns the position of a value, counted from the highest score.
     *
     * <pre>{@code
     * Long position = client.zset().zrevrank("highscores", "ada");
     * String place = position == null ? "not ranked" : "place " + (position + 1);
     * }</pre>
     *
     * @param key the sorted set
     * @param member the value, encoded by the client's codec
     * @return the position starting at 0, or {@code null} when the value is not in the set
     */
    public Long zrevrank(String key, Object member) {
        return optionalNumber(client.command("ZREVRANK", key, client.codec().encode(member)));
    }

    /**
     * Reads the scores of several values in one round trip.
     *
     * <pre>{@code
     * List<String> scores = client.zset().zmscore("highscores", "ada", "bo");
     * }</pre>
     *
     * @param key the sorted set
     * @param members the values, encoded by the client's codec
     * @return one score as text per value, in the same order; {@code null} for a value that is not
     *     in the set
     */
    public List<String> zmscore(String key, Object... members) {
        List<Object> args = CommandArgs.args("ZMSCORE", key);
        for (Object member : members) {
            args.add(client.codec().encode(member));
        }
        return Resp.list(client.command(args)).stream()
                .map(value -> value == null ? null : Resp.string(value))
                .toList();
    }

    /**
     * Takes the values with the lowest scores out of the set.
     *
     * <p>Take the job with the smallest number first:
     *
     * <pre>{@code
     * List<Object> next = client.zset().zpopmin("jobs-by-priority", 1);
     * if (!next.isEmpty()) {
     *     startJob(next.get(0));
     * }
     * }</pre>
     *
     * @param key the sorted set
     * @param count the most values to take; {@code null} for one
     * @return value, score, value, score, both decoded by the codec; empty when the set is empty
     */
    public List<Object> zpopmin(String key, Integer count) {
        return pop("ZPOPMIN", key, count);
    }

    /**
     * Takes the values with the highest scores out of the set.
     *
     * <pre>{@code
     * List<Object> best = client.zset().zpopmax("bids:lot-9", 1); // [customer-7, 250]
     * }</pre>
     *
     * @param key the sorted set
     * @param count the most values to take; {@code null} for one
     * @return value, score, value, score, both decoded by the codec; empty when the set is empty
     */
    public List<Object> zpopmax(String key, Integer count) {
        return pop("ZPOPMAX", key, count);
    }

    /**
     * Picks values at random and leaves them in the set.
     *
     * <pre>{@code
     * Object player = client.zset().zrandmember("highscores");
     * }</pre>
     *
     * @param key the sorted set
     * @param options nothing for one value; {@code count} for several, where a negative count may
     *     repeat values; {@code count, "WITHSCORES"} for their scores too
     * @return one decoded value or {@code null} without options; otherwise a {@code List<Object>}
     */
    public Object zrandmember(String key, Object... options) {
        List<Object> args = CommandArgs.args("ZRANDMEMBER", key);
        args.addAll(List.of(options));
        Object value = client.command(args);
        return options.length == 0 ? decode(value) : decodedList(value);
    }

    /**
     * Goes through a large sorted set in small steps, in no useful order.
     *
     * <p>Call it with 0 first and then with the cursor from each answer, until that cursor is 0
     * again.
     *
     * <pre>{@code
     * List<?> page = (List<?>) client.zset().zscan("highscores", 0, "COUNT", 500);
     * List<?> valuesAndScores = (List<?>) page.get(1);
     * }</pre>
     *
     * @param key the sorted set
     * @param cursor 0 to start, then the cursor from the last answer
     * @param options {@code "MATCH", pattern} to filter values, {@code "COUNT", number} for the
     *     size of a step
     * @return a list of two: the next cursor as {@code byte[]}, and a list with
     *     <strong>undecoded</strong> values and scores in turn
     */
    public Object zscan(String key, long cursor, Object... options) {
        List<Object> args = CommandArgs.args("ZSCAN", key, cursor);
        args.addAll(List.of(options));
        return client.command(args);
    }

    /**
     * Reads the values whose score is in a range, lowest score first.
     *
     * <p>Reminders that are due, when the score is the time:
     *
     * <pre>{@code
     * List<Object> due = client.zset()
     *         .zrangeByScore("reminders", "-inf", System.currentTimeMillis(), "LIMIT", 0, 100);
     * }</pre>
     *
     * @param key the sorted set
     * @param min the lowest score: a number, {@code "-inf"}, or {@code "(100"} for more than 100
     * @param max the highest score: a number, {@code "+inf"}, or {@code "(200"} for less than 200
     * @param options {@code "WITHSCORES"} to get each score after its value, and {@code "LIMIT",
     *     skip, count} to read a part
     * @return the decoded values, or value, score, value, score with {@code WITHSCORES}; empty when
     *     there are none
     */
    public List<Object> zrangeByScore(String key, Object min, Object max, Object... options) {
        return range("ZRANGEBYSCORE", key, min, max, options);
    }

    /**
     * Reads the values whose score is in a range, highest score first.
     *
     * <p>Note the order of the arguments: the highest score comes first.
     *
     * <pre>{@code
     * List<Object> bestOfTheMiddle = client.zset()
     *         .zrevrangeByScore("highscores", 500, 100, "LIMIT", 0, 10);
     * }</pre>
     *
     * @param key the sorted set
     * @param max the highest score: a number, {@code "+inf"}, or {@code "(200"} for less than 200
     * @param min the lowest score: a number, {@code "-inf"}, or {@code "(100"} for more than 100
     * @param options {@code "WITHSCORES"} to get each score after its value, and {@code "LIMIT",
     *     skip, count} to read a part
     * @return the decoded values, or value, score, value, score with {@code WITHSCORES}; empty when
     *     there are none
     */
    public List<Object> zrevrangeByScore(String key, Object max, Object min, Object... options) {
        return range("ZREVRANGEBYSCORE", key, max, min, options);
    }

    private List<Object> range(
            String command, String key, Object start, Object stop, Object... options) {
        List<Object> args = CommandArgs.args(command, key, start, stop);
        args.addAll(List.of(options));
        return decodedList(client.command(args));
    }

    private List<Object> pop(String command, String key, Integer count) {
        Object value =
                count == null ? client.command(command, key) : client.command(command, key, count);
        return decodedList(value);
    }

    private List<Object> decodedList(Object value) {
        return Resp.list(value).stream().map(this::decode).toList();
    }

    private Object decode(Object value) {
        return value instanceof byte[] bytes ? client.codec().decode(bytes) : value;
    }

    private static Long optionalNumber(Object value) {
        return value == null ? null : Resp.number(value);
    }

    private static void appendFlag(List<Object> args, String flag, boolean enabled) {
        if (enabled) {
            args.add(flag);
        }
    }
}
