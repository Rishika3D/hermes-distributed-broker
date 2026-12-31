package io.hermes.core.broker;

import io.hermes.core.model.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * An acks=all acknowledgement must mean the follower really stores the record: every replica's
 * log has to equal the leader's, whatever order concurrent producers replicate in and whatever
 * the follower missed while it was down.
 */
@Timeout(120)
class ReplicaConsistencyTest {

    private static final String TOPIC = "orders";

    @TempDir
    Path dir;

    @ParameterizedTest(name = "groupCommit={0}")
    @ValueSource(booleans = {true, false})
    void followerLogEqualsLeaderLogUnderConcurrentProducers(boolean groupCommit) throws Exception {
        int producers = 16;
        int perProducer = 50;
        try (TestCluster cluster = new TestCluster(dir, groupCommit)) {
            List<Integer> replicas = cluster.createTopic(TOPIC, 1);
            Broker leader = cluster.broker(replicas.get(0));

            CountDownLatch go = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            try (ExecutorService pool = Executors.newFixedThreadPool(producers)) {
                for (int t = 0; t < producers; t++) {
                    int producer = t;
                    futures.add(pool.submit(() -> {
                        go.await();
                        for (int i = 0; i < perProducer; i++) {
                            leader.produce(TOPIC, "k", "p" + producer + "-" + i);
                        }
                        return null;
                    }));
                }
                go.countDown();
                for (Future<?> future : futures) {
                    future.get();   // every produce must have been acknowledged
                }
            }

            List<Message> onLeader = leader.fetch(TOPIC, 0, 0, 10_000);
            assertEquals(producers * perProducer, onLeader.size());
            assertReplicaMatches(onLeader, cluster.broker(replicas.get(1)));
        }
    }

    @Test
    void followerThatWasDownIsCaughtUpBeforeTheNextWriteIsAcknowledged() throws Exception {
        try (TestCluster cluster = new TestCluster(dir, true)) {
            List<Integer> replicas = cluster.createTopic(TOPIC, 1);
            Broker leader = cluster.broker(replicas.get(0));
            int followerId = replicas.get(1);
            leader.produce(TOPIC, "k", "before");

            cluster.stop(followerId);
            // stored on the leader, but refused to the client: no quorum
            assertThrows(IOException.class, () -> leader.produce(TOPIC, "k", "missed-1"));
            assertThrows(IOException.class, () -> leader.produce(TOPIC, "k", "missed-2"));

            cluster.start(followerId);
            cluster.awaitController();
            TestCluster.await("a write to be acknowledged again", () -> {
                try {
                    leader.produce(TOPIC, "k", "after");
                    return true;
                } catch (IOException notYet) {
                    return false;
                }
            });

            List<Message> onLeader = leader.fetch(TOPIC, 0, 0, 10_000);
            assertEquals(List.of("before", "missed-1", "missed-2"),
                    onLeader.stream().map(Message::value).limit(3).toList());
            assertReplicaMatches(onLeader, cluster.broker(followerId));
        }
    }

    private static void assertReplicaMatches(List<Message> expected, Broker follower) throws IOException {
        List<Message> actual = follower.fetch(TOPIC, 0, 0, 10_000);
        assertEquals(expected.size(), actual.size(), "follower must store every acknowledged record");
        assertEquals(expected, actual);
    }
}
