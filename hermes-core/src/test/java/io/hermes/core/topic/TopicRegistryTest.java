package io.hermes.core.topic;

import io.hermes.core.cluster.ConsistentHashRing;
import io.hermes.core.cluster.PartitionAssigner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** A topic must not be visible before its partitions can take writes. */
@Timeout(60)
class TopicRegistryTest {

    @TempDir
    Path dir;

    @Test
    void aVisibleTopicAlreadyHasItsPartitions() throws Exception {
        int partitions = 64;
        PartitionAssigner assigner = new PartitionAssigner(new ConsistentHashRing(List.of(1)), 1);
        try (TopicRegistry registry = new TopicRegistry(dir, 1 << 20, assigner, 1)) {
            Thread creator = Thread.ofPlatform().start(() -> registry.ensureTopic("orders", partitions));
            while (registry.topic("orders") == null) {
                Thread.onSpinWait();
            }
            int visible = registry.topic("orders").localPartitions().size();
            creator.join();
            assertEquals(partitions, visible);
        }
    }
}
