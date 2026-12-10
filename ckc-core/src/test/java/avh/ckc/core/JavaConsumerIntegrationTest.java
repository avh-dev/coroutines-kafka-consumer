package avh.ckc.core;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberToRemove;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RemoveMembersFromConsumerGroupOptions;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("integration")
@Testcontainers
class JavaConsumerIntegrationTest {
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

    @Test
    void processesRecordsWithSyncHandlerAndStops() throws Exception {
        String topic = createTopic();
        String group = "java-sync-" + UUID.randomUUID();
        var received = new CompletableFuture<String>();
        var builder = consumerBuilder(topic);
        builder.handleSync(record -> received.complete(record.value()));
        var consumer = builder.build(consumerProperties(group));

        try {
            consumer.start();
            await(consumer.awaitReadyAsync());
            produce(topic, "hello");
            assertEquals("hello", await(received));
        } finally {
            await(consumer.stopAsync());
        }

        await(consumer.awaitTerminationAsync());
        assertTrue(consumer.isStopComplete());
        assertEquals(1L, committedOffset(group, topic));
    }

    @Test
    void appliesTheSkipPolicyWhenASyncHandlerJoinsACancelledFuture() throws Exception {
        String topic = createTopic();
        String group = "java-sync-cancel-" + UUID.randomUUID();
        var cancelled = new CompletableFuture<Void>();
        assertTrue(cancelled.cancel(false));
        var secondInvocation = new CompletableFuture<String>();
        var metrics = new RecordingMetrics<String, String>();
        var builder = consumerBuilder(topic);
        builder.setProcessingMode(ProcessingMode.AT_LEAST_ONCE_PARTITION_ORDERING);
        builder.setProcessingFailureHandler(ProcessingFailureHandler.Companion.skip());
        builder.setMetrics(metrics);
        builder.handleSync(record -> {
            if (record.offset() == 0L) {
                cancelled.join();
                return;
            }
            secondInvocation.complete(record.value());
        });
        var consumer = builder.build(consumerProperties(group));
        var termination = consumer.awaitTerminationAsync();

        try {
            consumer.start();
            await(consumer.awaitReadyAsync());
            produce(topic, "cancelled", "processed");
            await(CompletableFuture.anyOf(secondInvocation, termination));
            assertEquals("processed", await(secondInvocation));
            assertFalse(termination.isDone());
        } finally {
            await(consumer.stopAsync());
        }

        assertEquals(1, metrics.getFailed().size());
        assertEquals(0L, metrics.getFailed().get(0).getRecord().offset());
        assertInstanceOf(CancellationException.class, metrics.getFailed().get(0).getError().getCause());
        assertEquals(2L, committedOffset(group, topic));
    }

    @Test
    void waitsForTheReturnedStageBeforeProcessingTheNextRecordAndCommitting() throws Exception {
        String topic = createTopic();
        String group = "java-async-" + UUID.randomUUID();
        var firstInvocation = new CompletableFuture<Void>();
        var firstResult = new CompletableFuture<Void>();
        var secondInvocation = new CompletableFuture<Void>();
        var builder = consumerBuilder(topic);
        builder.setProcessingMode(ProcessingMode.AT_LEAST_ONCE_PARTITION_ORDERING);
        builder.setWorkerConcurrency(2);
        builder.setCommitRecordsThreshold(1);
        builder.setCommitInterval(Duration.ofMillis(100));
        builder.handleAsync(record -> {
            if (record.offset() == 0L) {
                firstInvocation.complete(null);
                return firstResult.minimalCompletionStage();
            }
            secondInvocation.complete(null);
            return CompletableFuture.completedStage(null);
        });
        var consumer = builder.build(consumerProperties(group));

        CompletableFuture<Void> termination = consumer.awaitTerminationAsync();
        try {
            consumer.start();
            await(consumer.awaitReadyAsync());
            produce(topic, "first", "second");
            await(firstInvocation);

            assertThrows(TimeoutException.class, () -> secondInvocation.get(500, TimeUnit.MILLISECONDS));
            assertEquals(0L, committedOffset(group, topic));
            assertFalse(termination.isDone());

            firstResult.complete(null);
            await(secondInvocation);
        } finally {
            firstResult.complete(null);
            await(consumer.stopAsync());
        }

        await(termination);
        assertTrue(consumer.isStopComplete());
        assertEquals(2L, committedOffset(group, topic));
    }

    @Test
    void appliesTheSkipPolicyWhenAHandlerStageIsCancelled() throws Exception {
        String topic = createTopic();
        String group = "java-async-cancel-" + UUID.randomUUID();
        var firstInvocation = new CompletableFuture<Void>();
        var firstResult = new CompletableFuture<Void>();
        var secondInvocation = new CompletableFuture<String>();
        var metrics = new RecordingMetrics<String, String>();
        var builder = consumerBuilder(topic);
        builder.setProcessingMode(ProcessingMode.AT_LEAST_ONCE_PARTITION_ORDERING);
        builder.setProcessingFailureHandler(ProcessingFailureHandler.Companion.skip());
        builder.setMetrics(metrics);
        builder.handleAsync(record -> {
            if (record.offset() == 0L) {
                firstInvocation.complete(null);
                return firstResult;
            }
            secondInvocation.complete(record.value());
            return CompletableFuture.completedStage(null);
        });
        var consumer = builder.build(consumerProperties(group));

        try {
            consumer.start();
            await(consumer.awaitReadyAsync());
            produce(topic, "cancelled", "processed");
            await(firstInvocation);
            assertTrue(firstResult.cancel(false));

            var termination = consumer.awaitTerminationAsync();
            await(CompletableFuture.anyOf(secondInvocation, termination));
            assertEquals("processed", await(secondInvocation));
            assertFalse(termination.isDone());
        } finally {
            firstResult.complete(null);
            await(consumer.stopAsync());
        }

        assertEquals(1, metrics.getFailed().size());
        assertEquals(0L, metrics.getFailed().get(0).getRecord().offset());
        assertInstanceOf(CancellationException.class, metrics.getFailed().get(0).getError().getCause());
        assertEquals(2L, committedOffset(group, topic));
    }

    @Test
    void timesOutPartitionLossWhileTheOriginalStageIsStillRunning() throws Exception {
        String topic = createTopic();
        String group = "java-async-loss-" + UUID.randomUUID();
        String instanceId = "java-async-instance";
        var invoked = new CompletableFuture<Void>();
        var result = new CompletableFuture<Void>();
        var lossDetected = new CompletableFuture<Void>();
        var metrics = new RecordingMetrics<String, String>() {
            @Override
            public void onRecoveryStateChanged(boolean active) {
                if (active) {
                    lossDetected.complete(null);
                }
            }
        };
        var builder = consumerBuilder(topic);
        builder.setProcessingCancellationTimeout(Duration.ofMillis(750));
        builder.setMetrics(metrics);
        builder.handleAsync(record -> {
            invoked.complete(null);
            return result.minimalCompletionStage();
        });
        var properties = new HashMap<>(consumerProperties(group));
        properties.put("group.instance.id", instanceId);
        properties.put("heartbeat.interval.ms", 200);
        var consumer = builder.build(properties);
        var termination = consumer.awaitTerminationAsync();

        try {
            consumer.start();
            await(consumer.awaitReadyAsync());
            produce(topic, "pending");
            await(invoked);

            try (var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
                var options = new RemoveMembersFromConsumerGroupOptions(List.of(new MemberToRemove(instanceId)));
                admin.removeMembersFromConsumerGroup(group, options).all().get(15, TimeUnit.SECONDS);
            }
            await(lossDetected);
            var failure = assertThrows(ExecutionException.class, () -> termination.get(5, TimeUnit.SECONDS));
            var rebalanceFailure = assertInstanceOf(KafkaException.class, failure.getCause());
            assertTrue(rebalanceFailure.getCause().getMessage().startsWith("Timed out waiting for lost partitions"),
                    rebalanceFailure.getCause()::toString);
            assertFalse(result.isDone());
            assertFalse(consumer.isStopComplete());
        } finally {
            result.completeExceptionally(new IllegalStateException("Stage ended after assignment loss"));
            var stop = consumer.stopAsync();
            try {
                await(stop);
            } catch (ExecutionException error) {
                assertTrue(consumer.isStopComplete(), error::toString);
            }
        }

        assertTrue(metrics.getFailed().isEmpty());
        assertEquals(0L, committedOffset(group, topic));
    }

    private static CoroutinesKafkaConsumerBuilder<String, String> consumerBuilder(String topic) {
        var builder = new CoroutinesKafkaConsumerBuilder<String, String>();
        builder.topics(topic);
        builder.setPartitionHandoffTimeout(Duration.ofSeconds(10));
        builder.setShutdownDrainTimeout(Duration.ofSeconds(10));
        builder.setProcessingCancellationTimeout(Duration.ofSeconds(5));
        builder.setRecoveryTimeout(Duration.ofSeconds(30));
        builder.setRecoveryRetryBackoff(Duration.ofMillis(100));
        builder.setFreshnessMaxRecordAge(null);
        return builder;
    }

    private static Map<String, Object> consumerProperties(String group) {
        return Map.of(
                "bootstrap.servers", KAFKA.getBootstrapServers(),
                "group.id", group,
                "auto.offset.reset", "earliest",
                "key.deserializer", StringDeserializer.class,
                "value.deserializer", StringDeserializer.class
        );
    }

    private static String createTopic() throws Exception {
        String topic = "java-" + UUID.randomUUID();
        try (var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
        }
        return topic;
    }

    private static void produce(String topic, String... values) throws Exception {
        try (var producer = new KafkaProducer<String, String>(Map.of(
                "bootstrap.servers", KAFKA.getBootstrapServers(),
                "key.serializer", StringSerializer.class,
                "value.serializer", StringSerializer.class
        ))) {
            for (String value : values) {
                producer.send(new ProducerRecord<>(topic, "key", value)).get(15, TimeUnit.SECONDS);
            }
        }
    }

    private static long committedOffset(String group, String topic) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            OffsetAndMetadata offset = admin.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata()
                    .get(15, TimeUnit.SECONDS)
                    .get(new TopicPartition(topic, 0));
            return offset == null ? 0L : offset.offset();
        }
    }

    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(20, TimeUnit.SECONDS);
    }
}
