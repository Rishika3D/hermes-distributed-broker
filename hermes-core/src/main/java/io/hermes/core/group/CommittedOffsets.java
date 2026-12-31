package io.hermes.core.group;

import io.hermes.core.model.TopicPartition;

import java.io.Closeable;
import java.io.IOException;

/** Where consumer groups keep their committed offsets. */
public interface CommittedOffsets extends Closeable {

    /** Returns once the offset is durable. */
    void commit(String group, TopicPartition tp, long offset) throws IOException;

    /** The committed offset (next offset to consume), or -1 if never committed. */
    long committed(String group, TopicPartition tp) throws IOException;
}
