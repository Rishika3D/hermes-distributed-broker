package io.hermes.core.raft;

import io.hermes.core.storage.LineLog;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/**
 * The term and vote a broker must remember across restarts. Forgetting them would let it vote
 * twice in one term, and so let one term have two leaders. The last line wins.
 */
final class RaftStateLog implements Closeable {

    private static final int NO_VOTE = -1;

    private final LineLog log;
    private int term;
    private Integer votedFor;

    RaftStateLog(Path file) throws IOException {
        this.log = LineLog.open(file, line -> {
            String[] parts = line.split(" ");
            term = Integer.parseInt(parts[0]);
            int vote = Integer.parseInt(parts[1]);
            votedFor = vote == NO_VOTE ? null : vote;
        });
    }

    /** Term as last recorded; 0 if never. */
    int term() {
        return term;
    }

    /** Vote as last recorded, or null. */
    Integer votedFor() {
        return votedFor;
    }

    void record(int newTerm, Integer newVote) throws IOException {
        log.append(List.of(newTerm + " " + (newVote == null ? NO_VOTE : newVote)));
        term = newTerm;
        votedFor = newVote;
    }

    @Override
    public void close() throws IOException {
        log.close();
    }
}
