package io.hermes.core.raft;

import io.hermes.core.cluster.BrokerNode;
import io.hermes.core.cluster.ClusterState;
import io.hermes.core.net.FrameType;
import io.hermes.core.net.PeerChannels;
import io.hermes.core.net.WireMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** One term must never get two leaders, even if a voter restarts between two candidates' requests. */
class RaftNodeStateTest {

    @TempDir
    Path dir;

    /** A node that is never started, so only the requests below drive it. */
    private RaftNode node() throws IOException {
        ClusterState cluster = new ClusterState(1, List.of(new BrokerNode(1, "localhost", 1),
                new BrokerNode(2, "localhost", 2), new BrokerNode(3, "localhost", 3)));
        return new RaftNode(cluster, new PeerChannels(cluster, null), new RaftNode.MetadataChannel() {
            @Override
            public String metadataToShare() {
                return "";
            }

            @Override
            public void onLeaderMetadata(String metadata) {
            }
        }, dir.resolve("raft.state"));
    }

    private static boolean vote(RaftNode node, int term, int candidate) {
        return node.handleRequestVote(WireMessage.of(FrameType.REQUEST_VOTE)
                .header("term", term).header("candidateId", candidate)).getBoolean("granted");
    }

    @Test
    void voteIsRememberedAcrossARestart() throws IOException {
        RaftNode before = node();
        assertTrue(vote(before, 5, 2));
        before.close();

        RaftNode restarted = node();
        assertEquals(5, restarted.term());
        assertFalse(vote(restarted, 5, 3), "already voted for broker 2 in term 5");
        assertTrue(vote(restarted, 5, 2), "repeating the same vote is harmless");
        assertTrue(vote(restarted, 6, 3));
        restarted.close();
    }

    @Test
    void refusesAControllerWhoseTermIsOver() throws IOException {
        RaftNode node = node();
        node.followLeaderOfTerm(4);
        assertEquals(4, node.term());
        assertThrows(IllegalStateException.class, () -> node.followLeaderOfTerm(3));
        assertEquals(-1, node.leaderTerm());
        node.close();
    }
}
