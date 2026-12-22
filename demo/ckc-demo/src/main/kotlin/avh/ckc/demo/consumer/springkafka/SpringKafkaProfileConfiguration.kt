package avh.ckc.demo.consumer.springkafka

import avh.ckc.demo.config.DemoApplicationProperties
import avh.ckc.demo.config.kafkaConsumerProperties
import avh.ckc.demo.consumer.kafkaConsumerFactoryWithClientMetrics
import avh.ckc.demo.consumer.kafkaClientMetricsEnabled
import avh.ckc.demo.consumer.springKafkaListenerMetricsEnabled
import avh.ckc.demo.consumer.requireSupportedBySpringKafka
import avh.ckc.demo.logFailed
import avh.ckc.demo.logRetryAttempt
import avh.ckc.demo.proto.BatchLifecycleEvent
import avh.ckc.demo.proto.CauldronTelemetryEvent
import avh.ckc.demo.proto.OrderLifecycleEvent
import avh.ckc.demo.serialization.BatchLifecycleEventDeserializer
import avh.ckc.demo.serialization.CauldronTelemetryEventDeserializer
import avh.ckc.demo.serialization.OrderLifecycleEventDeserializer
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.serialization.StringDeserializer
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Profile
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.listener.ContainerProperties
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.kafka.listener.RetryListener
import org.springframework.util.backoff.FixedBackOff

@Configuration(proxyBeanMethods = false)
@Profile("spring-kafka")
@ConditionalOnProperty(prefix = "demo.kafka", name = ["enabled"], havingValue = "true")
class SpringKafkaProfileConfiguration {
    @Bean
    fun orderOrderConsumerFactory(
        properties: DemoApplicationProperties,
        meterRegistry: MeterRegistry
    ): ConsumerFactory<String, OrderLifecycleEvent> =
        kafkaConsumerFactoryWithClientMetrics(
            consumerProperties = commonConsumerProperties(properties, properties.consumers.order) + mapOf(
                ConsumerConfig.GROUP_ID_CONFIG to properties.consumers.order.groupIdOr(properties.kafka.groupId),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to OrderLifecycleEventDeserializer::class.java
            ),
            meterRegistry = meterRegistry,
            consumerId = "order_events",
            enabled = properties.kafkaClientMetricsEnabled
        )

    @Bean
    fun orderLifecycleListenerContainerFactory(
        consumerFactory: ConsumerFactory<String, OrderLifecycleEvent>,
        properties: DemoApplicationProperties
    ): ConcurrentKafkaListenerContainerFactory<String, OrderLifecycleEvent> =
        ConcurrentKafkaListenerContainerFactory<String, OrderLifecycleEvent>().apply {
            this.consumerFactory = consumerFactory
            setConcurrency(properties.consumers.order.pollLoopConcurrency)
            setCommonErrorHandler(demoProcessingErrorHandler(properties))
            containerProperties.setMicrometerEnabled(properties.springKafkaListenerMetricsEnabled)
            configureLifecycleCommits(properties)
        }

    @Bean
    fun batchOrderConsumerFactory(
        properties: DemoApplicationProperties,
        meterRegistry: MeterRegistry
    ): ConsumerFactory<String, BatchLifecycleEvent> =
        kafkaConsumerFactoryWithClientMetrics(
            consumerProperties = commonConsumerProperties(properties, properties.consumers.batch) + mapOf(
                ConsumerConfig.GROUP_ID_CONFIG to properties.consumers.batch.groupIdOr(properties.kafka.groupId),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to BatchLifecycleEventDeserializer::class.java
            ),
            meterRegistry = meterRegistry,
            consumerId = "batch_events",
            enabled = properties.kafkaClientMetricsEnabled
        )

    @Bean
    fun batchLifecycleListenerContainerFactory(
        consumerFactory: ConsumerFactory<String, BatchLifecycleEvent>,
        properties: DemoApplicationProperties
    ): ConcurrentKafkaListenerContainerFactory<String, BatchLifecycleEvent> =
        ConcurrentKafkaListenerContainerFactory<String, BatchLifecycleEvent>().apply {
            this.consumerFactory = consumerFactory
            setConcurrency(properties.consumers.batch.pollLoopConcurrency)
            setCommonErrorHandler(demoProcessingErrorHandler(properties))
            containerProperties.setMicrometerEnabled(properties.springKafkaListenerMetricsEnabled)
            configureLifecycleCommits(properties)
        }

    @Bean
    fun cauldronTelemetryConsumerFactory(
        properties: DemoApplicationProperties,
        meterRegistry: MeterRegistry
    ): ConsumerFactory<String, CauldronTelemetryEvent> =
        kafkaConsumerFactoryWithClientMetrics(
            consumerProperties = commonConsumerProperties(properties, properties.consumers.telemetry) + mapOf(
                ConsumerConfig.GROUP_ID_CONFIG to properties.consumers.telemetry.groupIdOr(properties.kafka.groupId),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to true,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to CauldronTelemetryEventDeserializer::class.java
            ),
            meterRegistry = meterRegistry,
            consumerId = "cauldron_events",
            enabled = properties.kafkaClientMetricsEnabled
        )

    @Bean
    fun cauldronTelemetryListenerContainerFactory(
        consumerFactory: ConsumerFactory<String, CauldronTelemetryEvent>,
        properties: DemoApplicationProperties
    ): ConcurrentKafkaListenerContainerFactory<String, CauldronTelemetryEvent> =
        ConcurrentKafkaListenerContainerFactory<String, CauldronTelemetryEvent>().apply {
            this.consumerFactory = consumerFactory
            setConcurrency(properties.consumers.telemetry.pollLoopConcurrency)
            setCommonErrorHandler(demoProcessingErrorHandler(properties))
            containerProperties.setMicrometerEnabled(properties.springKafkaListenerMetricsEnabled)
        }

    private fun demoProcessingErrorHandler(properties: DemoApplicationProperties): DefaultErrorHandler {
        val retry = properties.consumers.retry
        return DefaultErrorHandler(
            { record: ConsumerRecord<*, *>, _ -> logFailed(record, properties.audit) },
            FixedBackOff(
                retry.backoffMs,
                retry.maxRetries.toLong()
            )
        ).apply {
            setRetryListeners(
                RetryListener { record, _, deliveryAttempt ->
                    if (deliveryAttempt < retry.maxAttempts) {
                        logRetryAttempt(record, properties.audit)
                    }
                }
            )
        }
    }

    private fun commonConsumerProperties(
        properties: DemoApplicationProperties,
        runtime: DemoApplicationProperties.ConsumerRuntime
    ): Map<String, Any> {
        runtime.processingMode.requireSupportedBySpringKafka()
        return mapOf(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to properties.kafka.bootstrapServers,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java
        ) + properties.kafkaConsumerProperties(runtime) + mapOf(
            ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG to properties.kafka.consumer.commitIntervalMs
        )
    }

    private fun ConcurrentKafkaListenerContainerFactory<*, *>.configureLifecycleCommits(
        properties: DemoApplicationProperties
    ) {
        val consumer = properties.kafka.consumer
        when (consumer.springLifecycleAckMode) {
            DemoApplicationProperties.SpringLifecycleAckMode.BATCH ->
                containerProperties.ackMode = ContainerProperties.AckMode.BATCH
            DemoApplicationProperties.SpringLifecycleAckMode.TIME -> {
                containerProperties.ackMode = ContainerProperties.AckMode.TIME
                containerProperties.ackTime = consumer.commitIntervalMs.toLong()
            }
        }
    }
}
