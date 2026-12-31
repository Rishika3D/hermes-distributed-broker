package io.hermes.core.broker;

import io.hermes.core.cluster.BrokerNode;
import io.hermes.core.model.TopicPartition;

import java.io.Closeable;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.fail;

/** Three real brokers in one JVM (RF=2, acks=all) whose members can be stopped and restarted. */
final class TestCluster implements Closeable {

    private final Path root;
    private final boolean groupCommit;
    private final List<BrokerNode> members = new ArrayList<>();
    private final Map<Integer, Broker> running = new TreeMap<>();

    TestCluster(Path root, boolean groupCommit) throws IOException {
        this.root = root;
        this.groupCommit = groupCommit;
        List<ServerSocket> reserved = new ArrayList<>();
        for (int id = 1; id <= 3; id++) {
            ServerSocket socket = new ServerSocket(0);
            reserved.add(socket);
            members.add(new BrokerNode(id, "localhost", socket.getLocalPort()));
        }
        for (ServerSocket socket : reserved) {
            socket.close();
        }
        for (int id = 1; id <= 3; id++) {
            start(id);
        }
        awaitController();
    }

    void start(int id) throws IOException {
        Broker broker = new Broker(new BrokerConfig(id, dataDir(id), members, 2, 1, 64 * 1024, "s3cret",
                BrokerConfig.ACKS_ALL, 10_000, groupCommit ? 1 : 0, groupCommit));
        broker.start();
        running.put(id, broker);
    }

    void stop(int id) throws IOException {
        running.remove(id).close();
    }

    Path dataDir(int id) {
        return root.resolve("broker-" + id);
    }

    Broker broker(int id) {
        return running.get(id);
    }

    Broker any() {
        return running.values().iterator().next();
    }

    /** Waits until exactly one running broker leads and every running broker follows it. */
    int awaitController() {
        await("one controller known to every running broker", () -> {
            List<Integer> leaders = running.values().stream()
                    .filter(b -> b.raft().isLeader()).map(Broker::brokerId).toList();
            return leaders.size() == 1
                    && running.values().stream().allMatch(b -> b.raft().leaderId() == leaders.get(0));
        });
        return any().raft().leaderId();
    }

    /** Creates a topic and waits until every running broker knows it. Partition 0's replicas, leader first. */
    @SuppressWarnings("unchecked")
    List<Integer> createTopic(String topic, int partitions) throws IOException {
        any().createTopic(topic, partitions);
        await("topic on every broker", () -> running.values().stream()
                .allMatch(b -> b.topics().stream().anyMatch(t -> t.name().equals(topic))));
        for (Map<String, Object> t : (List<Map<String, Object>>) any().clusterInfo().get("topics")) {
            if (topic.equals(t.get("name"))) {
                return (List<Integer>) ((List<Map<String, Object>>) t.get("partitions")).get(0).get("replicas");
            }
        }
        throw new IllegalStateException("topic missing: " + topic);
    }

    static void await(String what, BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + 30_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                fail("timed out waiting for: " + what);
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted waiting for: " + what);
            }
        }
    }

    static TopicPartition partitionZero(String topic) {
        return new TopicPartition(topic, 0);
    }

    @Override
    public void close() throws IOException {
        for (Broker broker : running.values()) {
            broker.close();
        }
        running.clear();
    }
}
