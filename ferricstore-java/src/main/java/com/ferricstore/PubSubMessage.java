package com.ferricstore;

import java.util.Map;

/**
 * One message that arrived on a channel.
 *
 * <pre>{@code
 * try (FerricStorePubSub session = client.pubsubSession()) {
 *     session.psubscribe("orders:*");
 *     PubSubMessage news = session.getMessage(Duration.ofSeconds(1));
 *     if (news != null && news.channel().equals("orders:paid")) {
 *         System.out.println("paid: " + news.message());
 *     }
 * }
 * }</pre>
 *
 * @param kind how it reached you: {@code message} from a channel, {@code pmessage} from a pattern,
 *     {@code smessage} from a shard channel
 * @param channel the channel it was published on
 * @param message the content, decoded by the client's codec
 * @param pattern the pattern that matched, or {@code null} when you subscribed to the channel
 *     itself
 * @param raw everything the server sent, undecoded
 */
public record PubSubMessage(
        String kind, String channel, Object message, String pattern, Map<String, Object> raw) {
    /** Copies {@code raw}, so the message cannot change afterwards. */
    public PubSubMessage {
        raw = ImmutableCopies.map(raw);
    }
}
