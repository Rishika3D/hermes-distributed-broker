package io.hermes.core.group;

import io.hermes.core.cluster.BrokerNode;
import io.hermes.core.cluster.ClusterState;
import io.hermes.core.model.Message;
import io.hermes.core.model.TopicPartition;
import io.hermes.core.net.FrameType;
import io.hermes.core.net.PeerChannels;
import io.hermes.core.net.WireMessage;
import io.hermes.core.raft.RaftNode;
import io.hermes.core.replication.QuorumNotReachedException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Committed offsets that outlive the controller. A commit is acknowledged once a majority of the
 * brokers has stored it, and a newly elected controller reads a majority before serving anything.
 * Two majorities always share a broker, so it finds every acknowledged commit.
 *
 * <p>Only the controller calls {@link #commit} and {@link #committed}; the other brokers answer
 * its frames through {@link #handleSnapshot} and {@link #handleReplicate}.
 */
public final class ReplicatedOffsets implements CommittedOffsets {

    private final ClusterState cluster;
    private final PeerChannels peers;
    private final RaftNode raft;
    private final OffsetStore local;
    private final AtomicLong sequence = new AtomicLong();
    private final Object recovery = new Object();
    private volatile int recoveredTerm = -1;

    public ReplicatedOffsets(ClusterState cluster, PeerChannels peers, RaftNode raft, OffsetStore local) {
        this.cluster = cluster;
        this.peers = peers;
        this.raft = raft;
        this.local = local;
    }

    @Override
    public void commit(String group, TopicPartition tp, long offset) throws IOException {
        int term = recoveredLeaderTerm();
        storeOnMajority(term, List.of(
                new CommittedOffset(group, tp, offset, term, sequence.incrementAndGet())));
    }

    @Override
    public long committed(String group, TopicPartition tp) throws IOException {
        recoveredLeaderTerm();
        return local.committed(group, tp);
    }

    /** The current term, after making sure this controller knows every earlier commit. */
    private int recoveredLeaderTerm() throws IOException {
        int term = raft.leaderTerm();
        if (term < 0) {
            throw new IllegalStateException("broker " + cluster.localId() + " is not the controller, retry shortly");
        }
        if (recoveredTerm != term) {
            synchronized (recovery) {
                if (recoveredTerm != term) {
                    recover(term);
                    recoveredTerm = term;
                }
            }
        }
        return term;
    }

    private void recover(int term) throws IOException {
        List<CommittedOffset> found = new ArrayList<>(local.snapshotFor(term));
        int copies = 1;
        for (BrokerNode peer : cluster.peers()) {
            Optional<WireMessage> snapshot = peers.tryRequest(peer.id(),
                    WireMessage.of(FrameType.OFFSET_SNAPSHOT).header("term", term));
            if (snapshot.isPresent()) {
                found.addAll(decode(snapshot.get()));
                copies++;
            }
        }
        requireMajority(copies, "recovering committed offsets");
        // An entry found on only some brokers may never have been acknowledged. Storing it on a
        // majority before showing it to anyone means the next controller cannot un-see it.
        storeOnMajority(term, newestPerKey(found));
    }

    private static List<CommittedOffset> newestPerKey(List<CommittedOffset> entries) {
        Map<String, CommittedOffset> newest = new LinkedHashMap<>();
        for (CommittedOffset entry : entries) {
            newest.merge(entry.group() + " " + entry.partition(), entry,
                    (old, candidate) -> candidate.isNewerThan(old) ? candidate : old);
        }
        return new ArrayList<>(newest.values());
    }

    private void storeOnMajority(int term, List<CommittedOffset> entries) throws IOException {
        if (entries.isEmpty()) {
            return;
        }
        int copies = 1;     // this broker's, written last: it serves reads, so never ahead of a majority
        for (BrokerNode peer : cluster.peers()) {
            if (!cluster.isAlive(peer.id())) {
                continue;
            }
            WireMessage request = encode(WireMessage.of(FrameType.OFFSET_REPLICATE).header("term", term), entries);
            if (peers.tryRequest(peer.id(), request).isPresent()) {
                copies++;
            }
        }
        requireMajority(copies, "storing committed offsets");
        local.apply(term, entries);
    }

    private void requireMajority(int copies, String action) throws QuorumNotReachedException {
        if (copies < cluster.majority()) {
            throw new QuorumNotReachedException(action + " reached " + copies + " of the "
                    + cluster.majority() + " brokers needed; retry");
        }
    }

    // ------------------------------------------------------- on the other brokers

    public WireMessage handleSnapshot(WireMessage request) {
        int term = request.getInt("term");
        raft.followLeaderOfTerm(term);
        return encode(WireMessage.of(FrameType.OFFSET_SNAPSHOT_ACK), local.snapshotFor(term));
    }

    public WireMessage handleReplicate(WireMessage request) throws IOException {
        int term = request.getInt("term");
        raft.followLeaderOfTerm(term);
        local.apply(term, decode(request));
        return WireMessage.of(FrameType.OFFSET_REPLICATE_ACK);
    }

    private static WireMessage encode(WireMessage frame, List<CommittedOffset> entries) {
        for (CommittedOffset entry : entries) {
            frame.record(new Message(entry.offset(), 0, null, entry.encode()));
        }
        return frame;
    }

    private static List<CommittedOffset> decode(WireMessage frame) {
        return frame.records().stream().map(m -> CommittedOffset.decode(m.value())).toList();
    }

    @Override
    public void close() throws IOException {
        local.close();
    }
}
