import dev.avh.threadstats.agent.internal.core.grouping.ThreadGroupClassification;
import dev.avh.threadstats.agent.internal.core.grouping.ThreadNameClassifier;
import dev.avh.threadstats.agent.internal.core.model.ThreadOrigin;
import java.nio.file.Path;
import org.yaml.snakeyaml.Yaml;

class KafkaThreadStatsRulesTest {
    public static void main(String[] args) throws Exception {
        // Use the shaded agent's own YAML loader and classifier from the staged jar.
        var loader = Class.forName("dev.avh.threadstats.agent.YamlGroupingRules");
        var read = loader.getDeclaredMethod("read", Path.class, Class.class);
        read.setAccessible(true);
        var classifier = (ThreadNameClassifier) read.invoke(null, Path.of(args[0]), Yaml.class);
        if (classifier.categoryCount() != 9) {
            throw new AssertionError("Expected 9 categories, got " + classifier.categoryCount());
        }

        check(classifier, ThreadOrigin.JAVA, "network", 1, "kafka-network",
            "data-plane-kafka-network-thread-1-CONTROLLER-PLAINTEXT-2");
        check(classifier, ThreadOrigin.JAVA, "network", 1, "kafka-acceptor",
            "data-plane-kafka-socket-acceptor-CONTROLLER-PLAINTEXT-29093");
        check(classifier, ThreadOrigin.JAVA, "requests", 2, "kafka-request",
            "data-plane-kafka-request-handler-1");
        check(classifier, ThreadOrigin.JAVA, "fetch", 3, "kafka-fetch",
            "ReplicaFetcherThread-0-3", "executor-Fetch");
        check(classifier, ThreadOrigin.JAVA, "background", 4, "kafka-reaper",
            "ExpirationReaper-1-Fetch", "broker-1-ThrottledChannelReaper-Fetch", "network-partition-metadata-client-reaper");
        check(classifier, ThreadOrigin.JAVA, "background", 4, "kafka-scheduler", "kafka-scheduler-0");
        check(classifier, ThreadOrigin.JAVA, "background", 4, "kafka-log", "transaction-log-manager-0");
        check(classifier, ThreadOrigin.JAVA, "controller", 5, "kafka-raft",
            "raft-expiration-reaper", "kafka-1-raft-scheduler0");
        check(classifier, ThreadOrigin.JAVA, "controller", 5, "kafka-controller",
            "controller-1-ThrottledChannelReaper-Fetch", "broker-1-to-controller-alter-partition-channel-manager");
        check(classifier, ThreadOrigin.JAVA, "controller", 5, "kafka-metadata", "kafka-1-metadata-loader-event-handler");
        check(classifier, ThreadOrigin.JAVA, "controller", 5, "kafka-lifecycle", "broker-1-lifecycle-manager-event-handler");
        check(classifier, ThreadOrigin.JAVA, "coordinator", 6, "kafka-coordinator", "group-coordinator-reaper");
        check(classifier, ThreadOrigin.JAVA, "coordinator", 6, "kafka-transaction", "TxnMarkerSenderThread-1");
        check(classifier, ThreadOrigin.JAVA, "coordinator", 6, "kafka-persister", "PersisterStateManager");
        check(classifier, ThreadOrigin.JAVA, "other", 9, "kafka-metrics", "metrics-meter-tick-thread-1");
        check(classifier, ThreadOrigin.JAVA, "other", 9, "thread-stats-agent", "thread-stats-monitor");
        check(classifier, ThreadOrigin.JAVA, "other", 9, "jvm-system", "main", "Signal Dispatcher");
        check(classifier, ThreadOrigin.JAVA, "other", 9, "jdk-http-server", "HTTP-Dispatcher");
        check(classifier, ThreadOrigin.JAVA, "other", 9, "other",
            "GC Thread#0", "C1 CompilerThre", "C2 CompilerThre", "JVMCI", "unknown");

        check(classifier, ThreadOrigin.JVM_NATIVE, "jit", 7, "c1", "c1 compilerthre", "C1 CompilerThread0");
        check(classifier, ThreadOrigin.JVM_NATIVE, "jit", 7, "c2", "C2 CompilerThre", "C2 CompilerThread0");
        check(classifier, ThreadOrigin.JVM_NATIVE, "jit", 7, "other-compiler", "CompilerThre", "JVMCI Compiler");
        check(classifier, ThreadOrigin.JVM_NATIVE, "gc", 8, "native-gc",
            "GC Thread#0", "G1 Conc#0", "ZWorker", "C1 Compiler GC Thread", "C2 Compiler GC Thread", "G1 JVMCI");
        check(classifier, ThreadOrigin.JVM_NATIVE, "other", 9, "native-vm", "VM Thread");
        check(classifier, ThreadOrigin.JVM_NATIVE, "other", 9, "native-service", "Service Thread", "Signal Dispatch");
        check(classifier, ThreadOrigin.JVM_NATIVE, "other", 9, "native-other", "unknown", "main", "executor-Fetch");
        System.out.println("Kafka Thread Stats grouping passed.");
    }

    private static void check(ThreadNameClassifier classifier, ThreadOrigin origin,
            String category, int order, String group, String... names) {
        var expected = new ThreadGroupClassification(category, order, group);
        for (String name : names) {
            var actual = classifier.classify(name, origin);
            if (!expected.equals(actual)) {
                throw new AssertionError(origin + " " + name + ": expected " + expected + ", got " + actual);
            }
        }
    }
}
