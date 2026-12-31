package io.hermes.core.group;

import io.hermes.core.model.TopicPartition;
import io.hermes.core.storage.LineLog;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * This broker's own copy of the committed consumer offsets: an append-only log replayed into
 * memory on open, where the entry with the highest version wins. Each write is fsynced, so an
 * acknowledged offset survives a power loss, not merely a process crash.
 *
 * <p>In a cluster every broker holds a copy and {@link ReplicatedOffsets} keeps them in step.
 */
public final class OffsetStore implements CommittedOffsets {

    private static final System.Logger LOG = System.getLogger(OffsetStore.class.getName());

    private final Map<String, CommittedOffset> latest = new ConcurrentHashMap<>();
    private final LineLog log;
    private int fencedTerm;     // guarded by this

    public OffsetStore(Path file) throws IOException {
        this.log = LineLog.open(file, line -> {
            try {
                keepIfNewer(CommittedOffset.decode(line));
            } catch (IllegalArgumentException malformed) {
                LOG.log(System.Logger.Level.WARNING, "skipping a line of " + file + ": " + malformed.getMessage());
            }
        });
    }

    /** Commits to this copy only, on top of whatever it holds. */
    @Override
    public synchronized void commit(String group, TopicPartition tp, long offset) throws IOException {
        CommittedOffset current = latest.get(key(group, tp));
        apply(fencedTerm, List.of(current == null
                ? new CommittedOffset(group, tp, offset, 0, 1)
                : new CommittedOffset(group, tp, offset, current.term(), current.sequence() + 1)));
    }

    @Override
    public long committed(String group, TopicPartition tp) {
        CommittedOffset entry = latest.get(key(group, tp));
        return entry == null ? -1 : entry.offset();
    }

    /**
     * Durably stores the entries that are newer than what this copy holds, on behalf of the
     * controller of {@code term}. Refused once a later controller has taken a snapshot.
     */
    public synchronized void apply(int term, List<CommittedOffset> entries) throws IOException {
        if (term < fencedTerm) {
            throw new IllegalStateException("offsets are now owned by the controller of term " + fencedTerm
                    + "; refusing a write from term " + term);
        }
        List<CommittedOffset> newer = entries.stream()
                .filter(e -> e.isNewerThan(latest.get(key(e.group(), e.partition())))).toList();
        if (newer.isEmpty()) {
            return;
        }
        log.append(newer.stream().map(CommittedOffset::encode).toList());
        newer.forEach(this::keepIfNewer);
    }

    /**
     * Everything stored here, for the new controller of {@code term}. From now on writes from
     * earlier controllers are refused, so none can be acknowledged that the new one did not see.
     */
    public synchronized List<CommittedOffset> snapshotFor(int term) {
        fencedTerm = Math.max(fencedTerm, term);
        return new ArrayList<>(latest.values());
    }

    private void keepIfNewer(CommittedOffset entry) {
        latest.merge(key(entry.group(), entry.partition()), entry,
                (old, candidate) -> candidate.isNewerThan(old) ? candidate : old);
    }

    private static String key(String group, TopicPartition tp) {
        return group + "|" + tp.topic() + "|" + tp.partition();
    }

    @Override
    public void close() throws IOException {
        log.close();
    }
}
