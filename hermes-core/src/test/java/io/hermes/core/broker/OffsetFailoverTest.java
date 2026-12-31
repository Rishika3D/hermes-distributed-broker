package io.hermes.core.broker;

import io.hermes.core.replication.QuorumNotReachedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.Callable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** A committed consumer offset must survive losing the controller that accepted it. */
@Timeout(120)
class OffsetFailoverTest {

    @TempDir
    Path dir;

    @Test
    void committedOffsetsSurviveRepeatedControllerChanges() throws Exception {
        try (TestCluster cluster = new TestCluster(dir, false)) {
            cluster.createTopic("orders", 3);
            int first = cluster.awaitController();
            cluster.broker(first).commitOffset("g", "orders", 0, 41);
            cluster.broker(first).commitOffset("g", "orders", 0, 42);

            cluster.stop(first);
            int second = cluster.awaitController();
            assertEquals(42, retrying(() -> cluster.any().committedOffsets("g", "orders")).get(0));

            // a commit accepted by the second controller must outlive it too, and win over the first's
            retrying(() -> {
                cluster.any().commitOffset("g", "orders", 0, 50);
                return null;
            });
            cluster.start(first);
            cluster.awaitController();
            cluster.stop(second);
            cluster.awaitController();
            assertEquals(50, retrying(() -> cluster.any().committedOffsets("g", "orders")).get(0));
        }
    }

    /**
     * Retries errors, as a client would: after a broker restart the first request on a pooled
     * connection to it fails. A wrong value is never retried.
     */
    private static <T> T retrying(Callable<T> call) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (true) {
            try {
                return call.call();
            } catch (IOException | IllegalStateException transientFailure) {
                if (System.currentTimeMillis() > deadline) {
                    throw transientFailure;
                }
                Thread.sleep(100);
            }
        }
    }

    @Test
    void commitThatCannotReachAMajorityIsNotAcknowledged() throws Exception {
        try (TestCluster cluster = new TestCluster(dir, false)) {
            cluster.createTopic("orders", 1);
            int controller = cluster.awaitController();
            cluster.broker(controller).commitOffset("g", "orders", 0, 41);
            for (int id = 1; id <= 3; id++) {
                if (id != controller) {
                    cluster.stop(id);
                }
            }
            assertThrows(QuorumNotReachedException.class,
                    () -> cluster.broker(controller).commitOffset("g", "orders", 0, 42));
            assertEquals(41, cluster.broker(controller).committedOffsets("g", "orders").get(0),
                    "a rejected commit must not be served");
        }
    }
}
