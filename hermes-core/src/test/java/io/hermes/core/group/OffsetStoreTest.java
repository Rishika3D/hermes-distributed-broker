package io.hermes.core.group;

import io.hermes.core.model.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OffsetStoreTest {

    @TempDir
    Path dir;

    @Test
    void commitsAreReadBackAndLatestWins() throws IOException {
        TopicPartition tp = new TopicPartition("orders", 1);
        try (OffsetStore store = new OffsetStore(dir.resolve("offsets.log"))) {
            assertEquals(-1, store.committed("g", tp));
            store.commit("g", tp, 10);
            store.commit("g", tp, 25);
            assertEquals(25, store.committed("g", tp));
        }
    }

    @Test
    void replaysFromDiskAfterReopen() throws IOException {
        TopicPartition tp = new TopicPartition("orders", 0);
        try (OffsetStore store = new OffsetStore(dir.resolve("offsets.log"))) {
            store.commit("g1", tp, 100);
            store.commit("g2", tp, 7);
        }
        try (OffsetStore reopened = new OffsetStore(dir.resolve("offsets.log"))) {
            assertEquals(100, reopened.committed("g1", tp));
            assertEquals(7, reopened.committed("g2", tp));
        }
    }

    @Test
    void tornTrailingLineIsIgnoredOnReplay() throws IOException {
        Path file = dir.resolve("offsets.log");
        TopicPartition tp = new TopicPartition("orders", 2);
        try (OffsetStore store = new OffsetStore(file)) {
            store.commit("g", tp, 42);
        }
        Files.writeString(file, "g orders 2", StandardOpenOption.APPEND); // torn write, no offset
        try (OffsetStore reopened = new OffsetStore(file)) {
            assertEquals(42, reopened.committed("g", tp));
        }
    }

    @Test
    void commitAfterATornLineSurvivesTheNextRestart() throws IOException {
        Path file = dir.resolve("offsets.log");
        TopicPartition tp = new TopicPartition("orders", 2);
        try (OffsetStore store = new OffsetStore(file)) {
            store.commit("g", tp, 42);
        }
        Files.writeString(file, "g orders 2", StandardOpenOption.APPEND);
        try (OffsetStore store = new OffsetStore(file)) {
            store.commit("g", tp, 43);
        }
        try (OffsetStore reopened = new OffsetStore(file)) {
            assertEquals(43, reopened.committed("g", tp));
        }
    }

    @Test
    void newestVersionWinsWhateverOrderCopiesArriveIn() throws IOException {
        Path file = dir.resolve("offsets.log");
        TopicPartition tp = new TopicPartition("orders", 0);
        try (OffsetStore store = new OffsetStore(file)) {
            store.apply(3, List.of(new CommittedOffset("g", tp, 70, 3, 1)));
            store.apply(3, List.of(new CommittedOffset("g", tp, 99, 2, 500)));   // older term, higher sequence
            assertEquals(70, store.committed("g", tp));
            store.apply(3, List.of(new CommittedOffset("g", tp, 10, 3, 2)));     // a deliberate rewind
            assertEquals(10, store.committed("g", tp));
        }
        try (OffsetStore reopened = new OffsetStore(file)) {
            assertEquals(10, reopened.committed("g", tp));
        }
    }

    @Test
    void writesFromAnEarlierControllerAreRefusedAfterASnapshot() throws IOException {
        TopicPartition tp = new TopicPartition("orders", 0);
        try (OffsetStore store = new OffsetStore(dir.resolve("offsets.log"))) {
            store.snapshotFor(8);
            assertThrows(IllegalStateException.class,
                    () -> store.apply(7, List.of(new CommittedOffset("g", tp, 1, 7, 1))));
            assertEquals(-1, store.committed("g", tp));
        }
    }

    @Test
    void readsOffsetsWrittenByEarlierReleasesAndSkipsDamagedLines() throws IOException {
        Path file = dir.resolve("offsets.log");
        Files.writeString(file, "g orders 0 12\ng orders 1g orders 1 5\ng orders 2 8\n");
        try (OffsetStore store = new OffsetStore(file)) {
            assertEquals(12, store.committed("g", new TopicPartition("orders", 0)));
            assertEquals(8, store.committed("g", new TopicPartition("orders", 2)));
        }
    }
}
