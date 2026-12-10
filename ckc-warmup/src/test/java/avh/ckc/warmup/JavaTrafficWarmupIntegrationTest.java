package avh.ckc.warmup;

import avh.ckc.core.CoroutinesKafkaConsumer;
import avh.ckc.core.CoroutinesKafkaConsumerBuilder;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("integration")
@Testcontainers
class JavaTrafficWarmupIntegrationTest {
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

    @Test
    void coldStartsTheFirstConsumerAndWarmsTheSecondBeforeMainReadiness() throws Exception {
        var topics = new Topics();
        var donorResult = new CompletableFuture<TrafficWarmupAttemptResult>();
        var recipientResult = new CompletableFuture<TrafficWarmupAttemptResult>();
        var contextBuilder = contextBuilder(topics);
        contextBuilder.onAttemptResult(donorResult::complete);
        var donorContext = contextBuilder.build();
        contextBuilder.onAttemptResult(recipientResult::complete);
        var recipientContext = contextBuilder.build();
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var donorBuilder = new CoroutinesKafkaConsumerBuilder<String, String>();
        donorBuilder.handleSync(record -> {});
        var recipientBuilder = new CoroutinesKafkaConsumerBuilder<String, String>();
        recipientBuilder.handleAsync(record -> {
            if (topics.destination.equals(record.topic())) {
                entered.complete(null);
                return release.minimalCompletionStage();
            }
            return CompletableFuture.completedStage(null);
        });
        var donor = build(topics, donorContext, donorBuilder);
        var recipient = build(topics, recipientContext, recipientBuilder);

        try {
            assertFalse(recipientContext.participantSnapshot("orders").getMainReady());
            donor.start();
            await(donor.awaitReadyAsync());
            assertTrue(donorContext.participantSnapshot("orders").getMainReady());
            var cold = await(donorResult);
            assertEquals(TrafficWarmupAttemptOutcome.SKIPPED, cold.getOutcome());
            assertEquals("incomplete_donor_coverage", cold.getReasonCode());

            recipient.start();
            var ready = recipient.awaitReadyAsync();
            publishUntilRecipientProcesses(topics, entered);
            assertFalse(ready.isDone());
            assertFalse(recipientContext.participantSnapshot("orders").getMainReady());
            release.complete(null);
            await(ready);
            var warmed = await(recipientResult);
            assertEquals(TrafficWarmupAttemptOutcome.SUCCESS, warmed.getOutcome());
            assertNotNull(warmed.getSessionId());
            assertTrue(warmed.getProcessedRecords() > 0);
            assertTrue(recipientContext.participantSnapshot("orders").getMainReady());
        } finally {
            release.complete(null);
            try {
                await(recipient.stopAsync());
                await(recipient.awaitTerminationAsync());
            } finally {
                await(donor.stopAsync());
                await(donor.awaitTerminationAsync());
            }
        }
        assertStopped(recipient, recipientContext);
        assertStopped(donor, donorContext);
    }

    @Test
    void snapshotsKafkaBootstrapListsWhenBuildingAndAttaching() throws Exception {
        var topics = new Topics();
        var addresses = new ArrayList<>(List.of(KAFKA.getBootstrapServers()));
        var forwardingAddresses = new ArrayList<>(addresses);
        var connection = Map.<String, Object>of("bootstrap.servers", addresses);
        var result = new CompletableFuture<TrafficWarmupAttemptResult>();
        var contextBuilder = contextBuilder(topics);
        contextBuilder.setControlProducerProperties(connection);
        contextBuilder.setControlConsumerProperties(connection);
        contextBuilder.onAttemptResult(result::complete);
        var context = contextBuilder.build();

        var consumerBuilder = new CoroutinesKafkaConsumerBuilder<String, String>();
        consumerBuilder.handleSync(record -> {});
        consumerBuilder.topics(topics.source);
        var participant = participant(topics, connection, forwardingAddresses);
        participant.attachTo(consumerBuilder, context, "orders");
        addresses.clear();
        forwardingAddresses.set(0, "127.0.0.1:1");
        var consumer = consumerBuilder.build(mainProperties(topics));
        try {
            consumer.start();
            await(consumer.awaitReadyAsync());
            var attempt = await(result);
            assertEquals(TrafficWarmupAttemptOutcome.SKIPPED, attempt.getOutcome());
            assertEquals("incomplete_donor_coverage", attempt.getReasonCode());
            assertTrue(context.participantSnapshot("orders").getMainReady());
        } finally {
            await(consumer.stopAsync());
        }
        assertStopped(consumer, context);
    }

    @Test
    void incompleteRecipientCleanupPreventsMainStartupAndStopCanRetry() throws Exception {
        var topics = new Topics();
        var donorContext = context(topics, "donor", new CompletableFuture<>());
        var recipientResult = new CompletableFuture<TrafficWarmupAttemptResult>();
        var recipientContext = context(topics, "recipient", recipientResult);
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var donorBuilder = new CoroutinesKafkaConsumerBuilder<String, String>();
        donorBuilder.handleSync(record -> {});
        var recipientBuilder = new CoroutinesKafkaConsumerBuilder<String, String>();
        recipientBuilder.handleAsync(record -> {
            entered.complete(null);
            return release.minimalCompletionStage();
        });
        var donor = build(topics, donorContext, donorBuilder);
        var recipient = build(topics, recipientContext, recipientBuilder);

        try {
            donor.start();
            await(donor.awaitReadyAsync());
            assertTrue(hasServiceThreads(topics.instance("donor")));
            recipient.start();
            publishUntilRecipientProcesses(topics, entered);

            var failure = assertThrows(ExecutionException.class, () -> await(recipient.awaitReadyAsync()));
            assertTrue(failure.getCause().getMessage().contains("Warm-up cleanup incomplete"), failure::toString);
            assertEquals(TrafficWarmupAttemptOutcome.ERROR, await(recipientResult).getOutcome());
            assertFalse(recipient.stateSnapshot().getStarted());
            assertFalse(recipientContext.participantSnapshot("orders").getMainReady());

            assertThrows(ExecutionException.class, () -> await(recipient.stopAsync()));
            assertFalse(recipient.isStopComplete());
            assertFalse(release.isDone());
        } finally {
            release.complete(null);
            try {
                await(recipient.stopAsync());
            } finally {
                await(donor.stopAsync());
            }
        }
        assertStopped(recipient, recipientContext);
        assertStopped(donor, donorContext);
        assertFalse(hasServiceThreads(topics.instance("recipient")));
        assertFalse(hasServiceThreads(topics.instance("donor")));
    }

    private static TrafficWarmupContext context(
            Topics topics, String peer, CompletableFuture<TrafficWarmupAttemptResult> result
    ) {
        var builder = contextBuilder(topics);
        builder.setInstanceId(topics.instance(peer));
        builder.onAttemptResult(result::complete);
        return builder.build();
    }

    private static TrafficWarmupContextBuilder contextBuilder(Topics topics) {
        var builder = new TrafficWarmupContextBuilder();
        builder.setNamespace(topics.namespace);
        builder.setControlTopic(topics.control);
        builder.setControlConsumerProperties(connection());
        builder.setControlProducerProperties(connection());
        builder.setOfferWindow(Duration.ofSeconds(1));
        builder.setWarmupDuration(Duration.ofSeconds(7));
        builder.setCompletionTimeout(Duration.ofSeconds(3));
        builder.setDelegationTimeout(Duration.ofSeconds(30));
        return builder;
    }

    private static CoroutinesKafkaConsumer<String, String> build(
            Topics topics, TrafficWarmupContext context, CoroutinesKafkaConsumerBuilder<String, String> consumer
    ) {
        consumer.topics(topics.source);
        participant(topics, connection(), KAFKA.getBootstrapServers()).attachTo(consumer, context, "orders");
        return consumer.build(mainProperties(topics));
    }

    private static TrafficWarmupParticipantBuilder<String, String> participant(
            Topics topics, Map<String, Object> connection, Object forwardingBootstrap
    ) {
        var participant = new TrafficWarmupParticipantBuilder<String, String>();
        participant.setWarmupConsumerProperties(connection);
        participant.setForwardingProducerProperties(Map.of(
                "bootstrap.servers", forwardingBootstrap,
                "key.serializer", StringSerializer.class,
                "value.serializer", StringSerializer.class
        ));
        participant.mapTopic(topics.source, topics.destination, "10", Duration.ofSeconds(1));
        return participant;
    }

    private static Map<String, Object> mainProperties(Topics topics) {
        return Map.of(
                "bootstrap.servers", KAFKA.getBootstrapServers(),
                "group.id", topics.namespace,
                "auto.offset.reset", "earliest",
                "key.deserializer", StringDeserializer.class,
                "value.deserializer", StringDeserializer.class
        );
    }

    private static void publishUntilRecipientProcesses(Topics topics, CompletableFuture<Void> entered) throws Exception {
        try (var producer = new KafkaProducer<>(connection(), new StringSerializer(), new StringSerializer())) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
            while (!entered.isDone() && System.nanoTime() < deadline) {
                producer.send(new ProducerRecord<>(topics.source, "order", "payload")).get(5, TimeUnit.SECONDS);
                Thread.sleep(100);
            }
            assertTrue(entered.isDone(), "No forwarded record reached the warm-up handler");
        }
    }

    private static void assertStopped(
            CoroutinesKafkaConsumer<String, String> consumer, TrafficWarmupContext context
    ) {
        assertTrue(consumer.isStopComplete());
        assertFalse(context.participantSnapshot("orders").getMainReady());
    }

    private static boolean hasServiceThreads(String instanceId) {
        return Thread.getAllStackTraces().keySet().stream()
                .anyMatch(thread -> thread.getName().startsWith("ckc-warmup-" + instanceId + "-"));
    }

    private static Map<String, Object> connection() {
        return Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
    }

    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(25, TimeUnit.SECONDS);
    }

    private static final class Topics {
        final String namespace = "java-" + UUID.randomUUID().toString().substring(0, 8);
        final String source = namespace + "-source";
        final String destination = namespace + "-destination";
        final String control = namespace + "-control";

        Topics() throws Exception {
            try (var admin = Admin.create(connection())) {
                admin.createTopics(List.of(
                        new NewTopic(source, 1, (short) 1),
                        new NewTopic(destination, 1, (short) 1),
                        new NewTopic(control, 1, (short) 1)
                )).all().get(15, TimeUnit.SECONDS);
            }
        }

        String instance(String peer) {
            return namespace + "-" + peer;
        }
    }
}
