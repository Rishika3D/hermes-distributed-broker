package io.hermes.core.replication;

import io.hermes.core.model.Message;
import io.hermes.core.model.ProduceRecord;
import io.hermes.core.storage.PartitionLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The leader's side of replication against a follower that misbehaves in every way it can. */
@Timeout(30)
class FollowerSyncTest {

    private static final long TIMEOUT_MS = 5_000;

    @TempDir
    Path dir;

    private PartitionLog leader;
    private PartitionLog follower;

    @BeforeEach
    void openLogs() throws IOException {
        leader = PartitionLog.open(dir.resolve("leader"), 1 << 20);
        follower = PartitionLog.open(dir.resolve("follower"), 1 << 20);
    }

    @AfterEach
    void closeLogs() throws IOException {
        leader.close();
        follower.close();
    }

    private void appendToLeader(int count) throws IOException {
        List<ProduceRecord> records = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            records.add(new ProduceRecord("k", "v" + (leader.endOffset() + i)));
        }
        leader.appendBatch(records, 1L);
    }

    private long applyToFollower(List<Message> records) {
        try {
            return follower.appendBatchAssigned(records);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private FollowerSync sync(FollowerSync.Sender sender) {
        return new FollowerSync("test follower", leader, sender);
    }

    @Test
    void sendsEverythingAnUnknownFollowerIsMissing() throws IOException {
        appendToLeader(5);
        applyToFollower(leader.read(0, 2));
        assertTrue(sync(this::applyToFollower).replicateThrough(5, TIMEOUT_MS));
        assertEquals(leader.read(0, 100), follower.read(0, 100));
    }

    @Test
    void catchesUpInSeveralFramesWhenTheGapIsLarge() throws IOException {
        appendToLeader(25_000);
        AtomicInteger largestFrame = new AtomicInteger();
        FollowerSync sync = sync(records -> {
            largestFrame.accumulateAndGet(records.size(), Math::max);
            return applyToFollower(records);
        });
        assertTrue(sync.replicateThrough(25_000, TIMEOUT_MS));
        assertEquals(25_000, follower.endOffset());
        assertTrue(largestFrame.get() <= 10_000, "frame of " + largestFrame.get() + " records");
    }

    @Test
    void neverSendsRecordsNobodyAskedFor() throws IOException {
        appendToLeader(5);      // offsets 3 and 4 may not be durable on the leader yet
        assertTrue(sync(this::applyToFollower).replicateThrough(3, TIMEOUT_MS));
        assertEquals(3, follower.endOffset());
    }

    @Test
    void resendsToAFollowerThatCameBackWithAShorterLog() throws IOException {
        FollowerSync sync = sync(this::applyToFollower);
        appendToLeader(4);
        assertTrue(sync.replicateThrough(4, TIMEOUT_MS));

        follower.close();
        follower = PartitionLog.open(dir.resolve("follower-restarted-empty"), 1 << 20);
        appendToLeader(1);
        assertTrue(sync.replicateThrough(5, TIMEOUT_MS));
        assertEquals(leader.read(0, 100), follower.read(0, 100));
    }

    @Test
    void refusesToReplicateOverAFollowerThatHoldsMoreThanTheLeader() throws IOException {
        appendToLeader(1);
        // the leader lost its disk; the follower still has the records it acknowledged
        assertFalse(sync(records -> 10).replicateThrough(1, TIMEOUT_MS));
    }

    @Test
    void givesUpOnAFollowerThatStoresNothing() throws IOException {
        appendToLeader(1);
        assertFalse(sync(records -> 0).replicateThrough(1, TIMEOUT_MS));
    }

    @Test
    void oneFailedSendReleasesEveryWaiterInsteadOfMakingEachWaitItsTurn() throws Exception {
        appendToLeader(1);
        int producers = 8;
        AtomicInteger sends = new AtomicInteger();
        CountDownLatch firstSendStarted = new CountDownLatch(1);
        CountDownLatch failFirstSend = new CountDownLatch(1);
        FollowerSync sync = sync(records -> {
            sends.incrementAndGet();
            firstSendStarted.countDown();
            try {
                failFirstSend.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return FollowerSync.FAILED;
        });
        List<Thread> waiting = new ArrayList<>();
        List<Boolean> results = java.util.Collections.synchronizedList(new ArrayList<>());
        for (int i = 0; i < producers; i++) {
            waiting.add(Thread.ofPlatform().start(() -> {
                try {
                    results.add(sync.replicateThrough(1, TIMEOUT_MS));
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            }));
        }
        firstSendStarted.await();
        // the sender parks in the latch (WAITING); everyone else in a timed wait for its result
        while (waiting.stream().filter(t -> t.getState() == Thread.State.TIMED_WAITING).count() < producers - 1) {
            Thread.sleep(5);
        }
        failFirstSend.countDown();
        for (Thread thread : waiting) {
            thread.join();
        }
        assertEquals(java.util.Collections.nCopies(producers, false), results);
        assertEquals(1, sends.get());
    }

    @Test
    void everyProducerIsAcknowledgedOnlyOnceTheFollowerHasItsRecord() throws Exception {
        int producers = 16;
        int perProducer = 50;
        AtomicInteger sends = new AtomicInteger();
        FollowerSync sync = sync(records -> {
            sends.incrementAndGet();
            return applyToFollower(records);
        });
        List<Future<Boolean>> results = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(producers)) {
            for (int i = 0; i < producers * perProducer; i++) {
                results.add(pool.submit(() ->
                        sync.replicateThrough(leader.append("k", "v", 1L).offset() + 1, TIMEOUT_MS)));
            }
        }
        for (Future<Boolean> result : results) {
            assertTrue(result.get());
        }
        assertEquals(leader.read(0, 10_000), follower.read(0, 10_000));
        assertTrue(sends.get() <= producers * perProducer + 1, "at most one send per produce plus the probe");
    }
}
