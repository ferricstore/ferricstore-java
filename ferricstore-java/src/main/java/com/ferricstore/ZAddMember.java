package com.ferricstore;

/**
 * One value and its score, for {@link SortedSetStore#zadd(String, java.util.List)}.
 *
 * <pre>{@code
 * ZAddMember reminder = new ZAddMember(System.currentTimeMillis() + 60_000, "call-ada");
 * client.zset().zadd("reminders", List.of(reminder));
 * }</pre>
 *
 * @param score the number that decides the place in the set; lower comes first
 * @param member the value, encoded by the client's codec
 */
public record ZAddMember(double score, Object member) {}
