package io.hermes.core.replication;

import io.hermes.core.model.Message;
import io.hermes.core.storage.PartitionLog;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Keeps one follower's copy of one partition a prefix of the leader's log.
 *
 * <p>Producers do not send their own records. They ask for the follower to reach an offset; one
 * of them at a time reads the leader's log from where the follower ends and sends it, and
 * everyone that send covers is released together (the replication counterpart of group commit).
 * Reading from the log is what gives records a single order on the wire however producers are
 * scheduled, and it also resends whatever the follower missed while it was unreachable.
 *
 * <p>Callers must only ask for offsets that are already durable on the leader. Otherwise a
 * leader crash could leave the follower holding records the leader never had.
 */
final class FollowerSync {

    /** Sends records (possibly none) to the follower. */
    @FunctionalInterface
    interface Sender {
        /** Returns the follower's end offset after applying them, or {@link #FAILED}. */
        long send(List<Message> records);
    }

    static final long FAILED = -1;

    private static final System.Logger LOG = System.getLogger(FollowerSync.class.getName());
    private static final long UNKNOWN = -1;
    /** Ceilings for one frame, so catching up a follower never builds one huge message. */
    private static final int MAX_FRAME_RECORDS = 10_000;
    private static final long MAX_FRAME_BYTES = 4L * 1024 * 1024;

    private final String name;
    private final PartitionLog log;
    private final Sender sender;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition roundFinished = lock.newCondition();
    private long requested;                 // highest end offset any producer needs; guarded by lock
    private long followerEnd = UNKNOWN;     // what the follower last reported; guarded by lock
    private boolean sending;                // a producer is currently talking to the follower; guarded by lock
    private long failedRounds;              // guarded by lock

    FollowerSync(String name, PartitionLog log, Sender sender) {
        this.name = name;
        this.log = log;
        this.sender = sender;
    }

    /**
     * Blocks until the follower stores everything below {@code endOffset}. Returns false if a
     * send fails meanwhile or no further send may start within {@code timeoutMs}. A failure
     * releases every waiter, so an unresponsive follower costs one timeout, not one per producer.
     */
    boolean replicateThrough(long endOffset, long timeoutMs) throws IOException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        lock.lock();
        try {
            requested = Math.max(requested, endOffset);
            long failuresAtStart = failedRounds;
            while (followerEnd < endOffset) {
                long remaining = deadline - System.nanoTime();
                if (failedRounds != failuresAtStart || remaining <= 0) {
                    return false;
                }
                if (sending) {
                    roundFinished.awaitNanos(remaining);
                } else {
                    sendOnce();
                }
            }
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            lock.unlock();
        }
    }

    /** One round trip, with the lock released while it is in flight. */
    private void sendOnce() throws IOException {
        long from = followerEnd;
        long to = requested;
        sending = true;
        lock.unlock();
        long reported = FAILED;
        try {
            // An empty send asks a follower we know nothing about where its log ends.
            List<Message> records = from == UNKNOWN ? List.of()
                    : log.read(from, (int) Math.min(to - from, MAX_FRAME_RECORDS), MAX_FRAME_BYTES);
            reported = checked(from, sender.send(records));
        } finally {
            lock.lock();
            sending = false;
            followerEnd = reported == FAILED ? UNKNOWN : reported;
            if (reported == FAILED) {
                failedRounds++;
            }
            roundFinished.signalAll();
        }
    }

    /** A lower end than expected is fine (the follower restarted; resend). These are not: */
    private long checked(long from, long reported) {
        if (reported > log.endOffset()) {
            LOG.log(System.Logger.Level.ERROR, name + " ends at " + reported + ", past the leader's "
                    + log.endOffset() + ": the leader lost data, refusing to replicate over it");
            return FAILED;
        }
        return reported == from ? FAILED : reported;    // accepted nothing of what it was sent
    }
}
