package io.hermes.core.group;

import io.hermes.core.model.TopicPartition;

/**
 * One committed consumer offset. {@code (term, sequence)} versions it: the Raft term of the
 * controller that accepted the commit, then that controller's own counter. A term has at most
 * one controller, so versions are unique and the highest one is the latest commit.
 */
public record CommittedOffset(String group, TopicPartition partition, long offset, int term, long sequence) {

    boolean isNewerThan(CommittedOffset other) {
        return other == null || term > other.term || (term == other.term && sequence > other.sequence);
    }

    /** Space-separated fields; names cannot contain spaces (see {@code Names}). */
    public String encode() {
        return group + " " + partition.topic() + " " + partition.partition() + " " + offset
                + " " + term + " " + sequence;
    }

    /** Also accepts the unversioned four-field form written by earlier releases. */
    public static CommittedOffset decode(String line) {
        String[] parts = line.trim().split(" ");
        if (parts.length != 4 && parts.length != 6) {
            throw new IllegalArgumentException("malformed committed offset: " + line);
        }
        return new CommittedOffset(parts[0], new TopicPartition(parts[1], Integer.parseInt(parts[2])),
                Long.parseLong(parts[3]),
                parts.length == 6 ? Integer.parseInt(parts[4]) : 0,
                parts.length == 6 ? Long.parseLong(parts[5]) : 0);
    }
}
