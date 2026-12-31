package io.hermes.core.replication;

import io.hermes.core.cluster.ClusterState;
import io.hermes.core.metrics.BrokerMetrics;
import io.hermes.core.model.Message;
import io.hermes.core.model.TopicPartition;
import io.hermes.core.net.FrameType;
import io.hermes.core.net.PeerChannels;
import io.hermes.core.net.WireMessage;
import io.hermes.core.topic.Partition;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Leader-side replication: once a write is durable in the local log, every alive follower in
 * the partition's replica set is brought up to it, synchronously and in log order (see
 * {@link FollowerSync}). The write counts as durable once a majority of the replica set, leader
 * included, has reported storing it.
 */
public final class Replicator {

    private record Follower(TopicPartition partition, int brokerId) {
    }

    private final ClusterState cluster;
    private final PeerChannels peers;
    private final BrokerMetrics metrics;
    private final long timeoutMs;
    private final Map<Follower, FollowerSync> followers = new ConcurrentHashMap<>();

    public Replicator(ClusterState cluster, PeerChannels peers, BrokerMetrics metrics, long timeoutMs) {
        this.cluster = cluster;
        this.peers = peers;
        this.metrics = metrics;
        this.timeoutMs = timeoutMs;
    }

    /**
     * Returns true once a majority of the replica set stores everything below {@code endOffset},
     * which must already be durable in the local log.
     */
    public boolean replicate(Partition partition, int partitionCount, long endOffset) throws IOException {
        List<Integer> replicas = partition.replicaIds();
        int acks = 1; // the leader's own append
        for (int replicaId : replicas) {
            if (replicaId == cluster.localId() || !cluster.isAlive(replicaId)) {
                continue;
            }
            FollowerSync follower = followers.computeIfAbsent(new Follower(partition.id(), replicaId),
                    f -> followerSync(f, partition, partitionCount));
            if (follower.replicateThrough(endOffset, timeoutMs)) {
                acks++;
            }
        }
        boolean replicated = acks >= replicas.size() / 2 + 1;
        if (!replicated) {
            metrics.recordUnderReplicated();
        }
        return replicated;
    }

    private FollowerSync followerSync(Follower follower, Partition partition, int partitionCount) {
        return new FollowerSync("broker " + follower.brokerId() + "'s copy of " + follower.partition(),
                partition.log(), records -> send(follower, partitionCount, records));
    }

    private long send(Follower follower, int partitionCount, List<Message> records) {
        WireMessage request = WireMessage.of(FrameType.REPLICATE)
                .header("topic", follower.partition().topic())
                .header("partitionCount", partitionCount)
                .header("partition", follower.partition().partition())
                .records(records);
        return peers.tryRequest(follower.brokerId(), request)
                .map(ack -> ack.getLong("endOffset"))
                .orElse(FollowerSync.FAILED);
    }
}
