package com.ferricstore;

import java.util.Comparator;
import java.util.PriorityQueue;

/**
 * The lanes of one connection for commands that wait at the server. The server does the commands of
 * a lane one after the other, so each waiting command gets a lane of its own and holds up nobody.
 *
 * <p>A lane is used again, since a server keeps each one until the connection ends.
 */
final class WaitingLanes {
    /** Servers allow 1,024 lanes for a connection. */
    static final int MAX = 512;

    private final long first;
    // The lane that is free the longest comes first. Times wrap, so their difference decides.
    private final PriorityQueue<Lane> free =
            new PriorityQueue<>(
                    Comparator.comparing(Lane::freeAt, (left, right) -> Long.signum(left - right)));
    private int made;

    WaitingLanes(long first) {
        this.first = first;
    }

    /** Takes a lane that no command waits on; {@code otherwise} when there is none. */
    long take(long now, long otherwise) {
        synchronized (free) {
            Lane next = free.peek();
            if (next != null && next.freeAt() - now <= 0) {
                free.remove();
                return next.id();
            }
            return made < MAX ? first + made++ : otherwise;
        }
    }

    /**
     * Gives a lane back.
     *
     * @param freeAt when the server is done with it, which is later than now for a command whose
     *     caller gave up
     */
    void giveBack(long lane, long freeAt) {
        if (lane >= first) {
            synchronized (free) {
                free.add(new Lane(lane, freeAt));
            }
        }
    }

    private record Lane(long id, long freeAt) {}
}
