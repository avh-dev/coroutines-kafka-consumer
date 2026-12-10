package avh.ckc.warmup

import avh.ckc.core.CoroutinesKafkaConsumer
import avh.ckc.core.extension.ManagedConsumerLifecycle
import avh.ckc.core.isFatalJvmError
import avh.ckc.warmup.broker.WarmupBrokerDrain
import avh.ckc.warmup.broker.WarmupBrokerLifecycle
import avh.ckc.warmup.donor.LogicalWarmupDonorSession
import avh.ckc.warmup.donor.LogicalWarmupDonorSessionStore
import avh.ckc.warmup.donor.MainConsumerWarmupDonorEligibility
import avh.ckc.warmup.donor.StatelessWarmupDonorDiscovery
import avh.ckc.warmup.donor.WarmupDonorQuotaPhases
import avh.ckc.warmup.donor.WarmupDonorSessionLifecycle
import avh.ckc.warmup.donor.WarmupDonorSessionManager
import avh.ckc.warmup.donor.WarmupDonorSessionPreparation
import avh.ckc.warmup.kafka.WarmupControlChannel
import avh.ckc.warmup.kafka.WarmupControlTransport
import avh.ckc.warmup.kafka.WarmupControlTransportConfiguration
import avh.ckc.warmup.kafka.WarmupSubscriptionValidation
import avh.ckc.warmup.protocol.MainConsumerGroup
import avh.ckc.warmup.protocol.MainGroupOverload
import avh.ckc.warmup.protocol.SessionAccepted
import avh.ckc.warmup.protocol.WarmupControlMessageHandler
import avh.ckc.warmup.protocol.WarmupControlNamespace
import avh.ckc.warmup.protocol.WarmupControlRouter
import avh.ckc.warmup.protocol.WarmupInstanceId
import avh.ckc.warmup.protocol.WarmupParticipantId
import avh.ckc.warmup.recipient.WarmupRecipientAttempt
import avh.ckc.warmup.runtime.RegisteredTrafficWarmupParticipant
import avh.ckc.warmup.runtime.BackpressureOverloadDetector
import avh.ckc.warmup.runtime.TrafficWarmupParticipant
import avh.ckc.warmup.runtime.WarmupDiscoveryRuntime
import avh.ckc.warmup.runtime.WarmupExecutionDispatchers
import avh.ckc.warmup.runtime.OVERLOAD_SIGNAL_TTL
import avh.ckc.warmup.runtime.WarmupGroupOverloadPublisher
import avh.ckc.warmup.runtime.WarmupGroupOverloadReports
import avh.ckc.warmup.runtime.bootstrapIdentity
import avh.ckc.warmup.runtime.resolveMainConsumerGroups
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.slf4j.LoggerFactory

/**
 * Coordinates a recipient attempt per main consumer group for consumers registered through [trafficWarmup] and
 * keeps the shared transport available to serve donor sessions afterward.
 *
 * Build all participants before the first start. Use individual consumer operations or
 * [avh.ckc.core.ConsumerContainer] for heterogeneous participants. Startup waits for every
 * registered participant, and readiness means that the participant's main runtime has its
 * Kafka assignment and positions. A cold fallback starts the main runtime after recipient cleanup.
 *
 * Stopping one participant during the attempt interrupts warm-up and allows other requested
 * participants to start cold after cleanup, or preserves an outcome already selected. Individual
 * stop waits for its own runtime startup handoff and cleanup. Shared resources close after all
 * participants stop. Stop before start permanently stops that participant. If a stop is cancelled
 * or reports incomplete cleanup, call stop again. Container stop keeps cleanup running if the
 * waiting caller is cancelled.
 */
class TrafficWarmupContext internal constructor(
    private val configuration: TrafficWarmupContextBuilder,
    private val subscriptionAdminFactory: (Map<String, Any?>) -> Admin = Admin::create,
    private val controlTransportFactory: (
        WarmupControlTransportConfiguration, WarmupControlMessageHandler, CoroutineScope,
        CoroutineDispatcher
    ) -> WarmupControlChannel = { config, handler, scope, dispatcher ->
        WarmupControlTransport(config, handler, parentContext = scope.coroutineContext, dispatcher = dispatcher)
    }
) {
    /**
     * All mutable fields are protected by the context lock. Runtime ownership begins when
     * startMainRuntime returns, before readiness, so stop can never lose an in-progress startup.
     */
    private class ParticipantState(val participant: RegisteredTrafficWarmupParticipant) {
        val ready = CompletableDeferred<Unit>()
        val groupId = participant.mainProperties[ConsumerConfig.GROUP_ID_CONFIG]?.toString()?.takeIf(String::isNotBlank)
        val mainGroup = CompletableDeferred<MainConsumerGroup>()
        var groupLookup: Job? = null
        var startRequested = false
        var stopRequested = false
        var mainLaunchClaimed = false
        var mainRuntimeOwned = false
        var mainReady = false
        var mainLaunchFinished: CompletableDeferred<Unit>? = null
        var terminationMonitorStarted = false
        var overloadMonitor: Job? = null
        var recipientAttempt: WarmupRecipientAttempt? = null
        var stopAttempt: CompletableDeferred<Unit>? = null
        // A terminal consumer error may be reported after both protocol and runtime resources are released.
        var stopCompleted = false
    }

    private class ParticipantStoppedBeforeMainReady :
        CancellationException("Consumer stopped before main readiness")

    private val log = LoggerFactory.getLogger(javaClass)
    private val lifecycleLog = LoggerFactory.getLogger("avh.ckc.warmup.lifecycle")
    private val lock = Any()
    private val instanceId = configuration.instanceId?.let(::WarmupInstanceId) ?: WarmupInstanceId.random()
    private val namespace = WarmupControlNamespace(configuration.namespace)
    private val donorQuotaPhases = WarmupDonorQuotaPhases()
    private val delegationAdmissionOpen = AtomicBoolean(configuration.brokerLifecycleConfiguration == null)
    internal val inflightDelegations = Semaphore(configuration.maxInflightDelegations.also {
        require(it > 0) { "maxInflightDelegations must be positive" }
    })

    init {
        require(configuration.controlTopic.isNotBlank()) { "Warm-up control topic must not be blank" }
        require(configuration.overloadStartupGrace.isFinite() && !configuration.overloadStartupGrace.isNegative()) {
            "overloadStartupGrace must be finite and non-negative"
        }
        require(configuration.overloadPauseHold.isFinite() && configuration.overloadPauseHold.isPositive()) {
            "overloadPauseHold must be finite and positive"
        }
        listOf(
            "warmupDuration" to configuration.warmupDuration,
            "offerWindow" to configuration.offerWindow,
            "participantStartTimeout" to configuration.participantStartTimeout,
            "preparationTimeout" to configuration.preparationTimeout,
            "completionTimeout" to configuration.completionTimeout,
            "delegationTimeout" to configuration.delegationTimeout
        ).forEach { (name, value) -> require(value.isPositive()) { "$name must be positive" } }
        require(configuration.donorLivenessTimeout.isFinite() &&
            configuration.donorLivenessTimeout.inWholeMilliseconds >= 3
        ) { "donorLivenessTimeout must be finite and at least 3 milliseconds" }
        require(configuration.maxDonorSessions > 0) { "Maximum donor sessions must be positive" }
        require(configuration.maxAggregateQuotaPerSecond > 0) {
            "Maximum aggregate quota per second must be positive"
        }
        configuration.brokerLifecycleConfiguration?.let { broker ->
            require(broker.topic.isNotBlank() && broker.topic != configuration.controlTopic) {
                "Broker lifecycle requires a dedicated topic"
            }
            require(broker.operationTimeout.isFinite() && broker.operationTimeout.inWholeMilliseconds in 1..Int.MAX_VALUE) {
                "Broker lifecycle operation timeout must be finite and positive"
            }
        }
    }

    private val execution = WarmupExecutionDispatchers(
        instanceId.value,
        configuration.serviceThreadLimit,
        configuration.serviceThreadIdleTimeout
    )
    private val lifecycleJob = SupervisorJob(configuration.parentContext[Job])
    private val scope = CoroutineScope(
        configuration.parentContext.minusKey(Job) + execution.coordination + lifecycleJob +
            CoroutineName("TrafficWarmupContext")
    )
    private val allStartsRequested = CompletableDeferred<Unit>()
    private val participants = linkedMapOf<WarmupParticipantId, ParticipantState>()
    private var registrationFrozen = false
    private var sharedClosed = false
    private val recipientAttempts = linkedMapOf<WarmupRecipientAttempt, List<ParticipantState>>()
    private var brokerCleanup: Deferred<Set<String>>? = null
    private var brokerLifecycle: WarmupBrokerLifecycle? = null
    private var protocolStartup: Deferred<String?>? = null
    private var mainGroups = emptyMap<WarmupParticipantId, MainConsumerGroup>()
    private val overloadReports = WarmupGroupOverloadReports()
    private var overloadPublisher: WarmupGroupOverloadPublisher? = null

    private lateinit var transport: WarmupControlChannel
    private lateinit var donorStore: LogicalWarmupDonorSessionStore
    private lateinit var donorSessionManager: WarmupDonorSessionManager<LogicalWarmupDonorSession>
    private lateinit var runtime: WarmupDiscoveryRuntime<LogicalWarmupDonorSession>
    private val additionalRecipientRuntimes = mutableListOf<WarmupDiscoveryRuntime<LogicalWarmupDonorSession>>()
    private var recipientRuntimeFactory: (() -> WarmupDiscoveryRuntime<LogicalWarmupDonorSession>)? = null

    /** Returns the current state of a registered participant, or null for an unknown ID. */
    fun participantSnapshot(participantId: String): TrafficWarmupParticipantSnapshot? = synchronized(lock) {
        participants[WarmupParticipantId(participantId)]?.let { state ->
            TrafficWarmupParticipantSnapshot(participantId, state.mainReady && !state.stopRequested)
        }
    }

    internal fun delegationTimeoutMillis(): Long = configuration.delegationTimeout.inWholeMilliseconds
    internal fun canDelegate(): Boolean = delegationAdmissionOpen.get()
    internal fun recipientShutdownTimeoutMillis(): Long =
        (configuration.completionTimeout.inWholeMilliseconds / 2).coerceAtLeast(1)
    internal fun serviceDispatcher() = execution.blocking

    internal fun register(participant: RegisteredTrafficWarmupParticipant): ManagedConsumerLifecycle = synchronized(lock) {
        checkRegistration(participant.participantId)
        registerParticipant(participant)
    }

    internal fun <K, V> register(
        participantId: WarmupParticipantId,
        createParticipant: () -> TrafficWarmupParticipant<K, V>
    ): CoroutinesKafkaConsumer<K, V> = synchronized(lock) {
        checkRegistration(participantId)
        val participant = createParticipant()
        participant.mainConsumer.also { it.manageLifecycle(registerParticipant(participant)) }
    }

    private fun checkRegistration(participantId: WarmupParticipantId) {
        check(!registrationFrozen && !sharedClosed) { "Warm-up participants must be registered before the first start" }
        check(participantId !in participants) {
            "Warm-up participant ${participantId.value} is already registered"
        }
    }

    private fun registerParticipant(participant: RegisteredTrafficWarmupParticipant): ManagedConsumerLifecycle {
        val state = ParticipantState(participant)
        participants[participant.participantId] = state
        return object : ManagedConsumerLifecycle {
            override fun start() = requestStart(state)
            override suspend fun awaitReady() = state.ready.await()
            override suspend fun stop() = requestStop(state)
            override suspend fun awaitTermination() {
                try {
                    state.ready.await()
                } catch (_: ParticipantStoppedBeforeMainReady) {
                    // Stop cancels readiness and still terminates the prepared main runtime.
                }
                participant.awaitMainTermination()
            }
            override fun isStopComplete(): Boolean = synchronized(lock) { state.stopCompleted }
        }
    }

    private fun requestStart(state: ParticipantState) {
        var startupToStart: Job? = null
        var workflowsToStart = emptyList<Job>()
        var launchCold = false
        var terminalFailure: Throwable? = null
        synchronized(lock) {
            check(!state.startRequested) { "Consumer already started" }
            check(!state.stopRequested) { "Stopped consumer cannot be started" }
            state.startRequested = true
            if (!registrationFrozen) {
                registrationFrozen = true
                try {
                    initializeProtocolLocked()
                } catch (error: Throwable) {
                    if (error.isFatalJvmError()) throw error
                    log.warn("Traffic warm-up protocol initialization failed; using cold start", error)
                }
                startupToStart = protocolStartup
                workflowsToStart = createRecipientWorkflows()
            } else {
                state.recipientAttempt?.outcome()?.let { outcome ->
                    terminalFailure = outcome.cleanupFailure
                    launchCold = terminalFailure == null
                }
            }
        }
        observe(TrafficWarmupLifecyclePhase.WAITING_FOR_PARTICIPANTS, state.participant.participantId)
        if (allParticipantsStarted()) allStartsRequested.complete(Unit)
        startupToStart?.start()
        workflowsToStart.forEach(Job::start)
        terminalFailure?.let { state.ready.completeExceptionally(it) }
        if (launchCold) scope.launch { startMain(state) }
    }

    private suspend fun requestStop(state: ParticipantState) {
        val attempt: CompletableDeferred<Unit>
        val ownsAttempt: Boolean
        val recipients: List<WarmupRecipientAttempt>
        val launchFinished: CompletableDeferred<Unit>?
        synchronized(lock) {
            state.stopAttempt?.let {
                attempt = it
                ownsAttempt = false
                recipients = emptyList()
                launchFinished = null
                return@synchronized
            }
            attempt = CompletableDeferred()
            state.stopAttempt = attempt
            ownsAttempt = true
            state.stopRequested = true
            recipients = recipientAttempts.keys.toList()
            launchFinished = state.mainLaunchFinished
            if (!state.ready.isCompleted) {
                state.ready.completeExceptionally(ParticipantStoppedBeforeMainReady())
            }
        }
        if (!ownsAttempt) {
            attempt.await()
            return
        }
        var failure: Throwable? = null
        var cleanupIncomplete = false
        fun recordFailure(error: Throwable, incomplete: Boolean = true) {
            cleanupIncomplete = cleanupIncomplete || incomplete
            val current = failure
            if (current == null) failure = error else current.addSuppressed(error)
        }
        try {
            synchronized(lock) { state.groupLookup }?.cancelAndJoin()
            recipients.forEach { it.stopForParticipant() }
            launchFinished?.await()
            synchronized(lock) { state.overloadMonitor }?.cancelAndJoin()
        } catch (error: Throwable) {
            recordFailure(error)
        }
        try {
            if (::donorSessionManager.isInitialized) {
                donorSessionManager.onParticipantUnavailable(state.participant.participantId)
            }
        } catch (error: Throwable) {
            recordFailure(error)
        }
        try {
            recipients.forEach { it.retryIncompleteCleanup() }
        } catch (error: Throwable) {
            recordFailure(error)
        }
        if (!state.participant.mainConsumer.runtimeControl.isShutdownComplete()) {
            try {
                state.participant.stopMain()
                synchronized(lock) {
                    state.mainRuntimeOwned = false
                    state.mainReady = false
                }
            } catch (error: Throwable) {
                val runtimeReleased = state.participant.mainConsumer.runtimeControl.isShutdownComplete()
                if (runtimeReleased) {
                    synchronized(lock) {
                        state.mainRuntimeOwned = false
                        state.mainReady = false
                    }
                }
                recordFailure(error, incomplete = !runtimeReleased)
            }
        } else {
            synchronized(lock) {
                state.mainRuntimeOwned = false
                state.mainReady = false
            }
        }
        try {
            closeSharedResourcesIfAllStopped()
        } catch (error: Throwable) {
            recordFailure(error)
        }

        val complete = !cleanupIncomplete && state.participant.mainConsumer.runtimeControl.isShutdownComplete()
        synchronized(lock) {
            state.stopCompleted = complete
            if (!complete && state.stopAttempt === attempt) state.stopAttempt = null
        }
        if (complete) {
            observe(TrafficWarmupLifecyclePhase.PARTICIPANT_STOPPED, state.participant.participantId)
        }
        failure?.let { error ->
            attempt.completeExceptionally(error)
            throw error
        }
        if (complete) {
            attempt.complete(Unit)
        } else {
            val error = IllegalStateException(
                "Warm-up participant ${state.participant.participantId.value} cleanup is incomplete"
            )
            attempt.completeExceptionally(error)
            throw error
        }
    }

    private fun initializeProtocolLocked() {
        check(participants.isNotEmpty()) { "Warm-up context has no registered participants" }
        val states = participants.values.toList()
        val registered = states.map(ParticipantState::participant)
        val groupIds = states.mapNotNullTo(mutableSetOf(), ParticipantState::groupId)
        val mappings = registered.flatMap(RegisteredTrafficWarmupParticipant::mappings)
        require(mappings.map { it.warmupTopic }.distinct().size == mappings.size) {
            "Warm-up destination topics must be unique within the context namespace"
        }
        val newRouter = WarmupControlRouter(instanceId, namespace)
        val newTransport = controlTransportFactory(
            WarmupControlTransportConfiguration(
                instanceId = instanceId,
                namespace = namespace,
                topic = configuration.controlTopic,
                producerProperties = configuration.controlProducerProperties,
                consumerProperties = configuration.controlConsumerProperties,
                sendTimeout = configuration.preparationTimeout,
                metadataTimeout = configuration.preparationTimeout,
                preserveSendOrder = configuration.brokerLifecycleConfiguration != null,
                overloadLookback = OVERLOAD_SIGNAL_TTL * 2
            ),
            newRouter,
            scope,
            execution.blocking
        )
        newRouter.register { record ->
            val report = record.message as? MainGroupOverload ?: return@register
            // Retain matching IDs during lookup, but require cluster identity before taking action.
            if (report.group.groupId !in groupIds) return@register
            overloadReports.update(report)
            notifyOverloadedAttempts()
        }
        val newDonorStore = LogicalWarmupDonorSessionStore(
            configuration.maxDonorSessions,
            configuration.maxAggregateQuotaPerSecond
        )
        val eligibility = MainConsumerWarmupDonorEligibility(
            registered.associate { it.participantId to it.mainConsumer }
        )
        val newDonorSessionManager = WarmupDonorSessionManager(
            localInstanceId = instanceId,
            namespace = namespace,
            supportedMappings = mappings,
            dataPlane = newDonorStore,
            eligibility = eligibility,
            preparation = WarmupDonorSessionPreparation(::prepareLogicalDonorSession),
            scope = scope,
            cleanupDispatcher = execution.blocking,
            onPreparationFailed = { newTransport.send(it) },
            onDonorClosed = { newTransport.send(it) },
            drainTimeout = configuration.completionTimeout,
            admissionInitiallyOpen = configuration.brokerLifecycleConfiguration == null
        )
        val donorDiscovery = StatelessWarmupDonorDiscovery(instanceId, namespace, mappings, eligibility)
        fun createRuntime(recipientOnly: Boolean) = WarmupDiscoveryRuntime(
            instanceId,
            namespace,
            newRouter,
            newTransport,
            donorDiscovery,
            newDonorSessionManager,
            configuration.offerWindow,
            configuration.preparationTimeout,
            configuration.completionTimeout,
            configuration.donorLivenessTimeout,
            scope,
            recipientOnly
        )
        val newRuntime = createRuntime(recipientOnly = false)
        recipientRuntimeFactory = { createRuntime(recipientOnly = true).also(additionalRecipientRuntimes::add) }
        transport = newTransport
        donorStore = newDonorStore
        donorSessionManager = newDonorSessionManager
        runtime = newRuntime
        configuration.brokerLifecycleConfiguration?.let { broker ->
            brokerLifecycle = WarmupBrokerLifecycle(
                broker, scope, execution.blocking, ::fenceBrokerAdmission, ::reopenBrokerAdmission
            )
        }
        protocolStartup = scope.async(start = CoroutineStart.LAZY) {
            val validation = WarmupSubscriptionValidation(
                configuration.preparationTimeout, execution.blocking, subscriptionAdminFactory
            )
            validation.failureReason(registered)?.let { return@async it }
            mainGroups = resolveMainConsumerGroups(
                registered, configuration.preparationTimeout, execution.blocking, subscriptionAdminFactory
            )

            // Participant stop may cancel the recipient attempt while this context still serves donors.
            ensureActive()
            brokerLifecycle?.start()
            if (!newRuntime.startControl()) return@async "control_unavailable"
            overloadPublisher = WarmupGroupOverloadPublisher(newTransport, namespace, instanceId)
            states.forEach(::startMainGroupLookup)
            null
        }
    }

    private fun createRecipientWorkflows(): List<Job> {
        val byGroup = participants.values.groupBy { state ->
            val properties = state.participant.mainProperties
            val bootstrap = bootstrapIdentity(properties[CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG])
            properties[ConsumerConfig.GROUP_ID_CONFIG]?.toString() to bootstrap
        }
        return byGroup.values.mapIndexed { index, states ->
            val participantIds = states.mapTo(linkedSetOf()) { it.participant.participantId.value }
            val recipientRuntime = if (index == 0) {
                if (::runtime.isInitialized) runtime else null
            } else recipientRuntimeFactory?.invoke()
            val attempt = WarmupRecipientAttempt(
                configuration = configuration,
                instanceId = instanceId,
                namespace = namespace,
                participants = states.map(ParticipantState::participant),
                scope = scope,
                blockingDispatcher = execution.blocking,
                lock = lock,
                runtime = recipientRuntime,
                transport = if (::transport.isInitialized) transport else null,
                awaitBrokerAdmission = brokerLifecycle?.let { lifecycle ->
                    { lifecycle.awaitInitialAdmission(configuration.preparationTimeout) }
                },
                protocolStartup = protocolStartup,
                awaitParticipants = ::awaitAllParticipantsStarted,
                observe = { event -> observe(event.copy(participantIds = participantIds)) },
                onCompleted = { launchRequestedMainRuntimes(states) },
                onCleanupIncomplete = { failParticipantReadiness(states, it) },
                activeOverload = { overloadReports.active(groupsFor(states)) },
                onOverloadDecision = { report, decision ->
                    states.forEach { it.participant.recordOverloadDecision(report, decision) }
                },
                onAttemptResult = ::observeAttemptResult
            )
            recipientAttempts[attempt] = states
            states.forEach { it.recipientAttempt = attempt }
            attempt.prepareWorkflow()
        }
    }

    private fun groupsFor(states: List<ParticipantState>): Set<MainConsumerGroup> =
        states.mapNotNullTo(mutableSetOf()) { mainGroups[it.participant.participantId] }

    private fun notifyOverloadedAttempts() {
        val attempts = synchronized(lock) { recipientAttempts.toMap() }
        attempts.forEach { (attempt, states) ->
            overloadReports.active(groupsFor(states))?.let(attempt::onOverload)
        }
    }

    private fun startMainGroupLookup(state: ParticipantState) {
        val participant = state.participant
        val id = participant.participantId
        mainGroups[id]?.let {
            state.mainGroup.complete(it)
            return
        }
        synchronized(lock) {
            if (state.groupId == null || state.stopRequested) return
            state.groupLookup = scope.launch {
                var group: MainConsumerGroup?
                do {
                    delay(2.seconds)
                    group = resolveMainConsumerGroups(
                        listOf(participant), configuration.preparationTimeout, execution.blocking, subscriptionAdminFactory
                    )[id]
                } while (group == null)
                mainGroups = mainGroups + (id to group)
                notifyOverloadedAttempts()
                state.mainGroup.complete(group)
            }
        }
    }

    private fun fenceBrokerAdmission(reason: String, deadlineMillis: Long?): Deferred<Set<String>> = synchronized(lock) {
        brokerCleanup?.let { return@synchronized it }
        delegationAdmissionOpen.set(false)
        val drain = deadlineMillis?.let {
            WarmupBrokerDrain(
                it,
                configuration.completionTimeout,
                checkNotNull(configuration.brokerLifecycleConfiguration).operationTimeout
            )
        }
        val sessions = donorSessionManager.closeBrokerAdmission(drain).toMutableSet()
        val fences = recipientAttempts.keys.associateWith { recipient ->
            recipient.recordBrokerInterruption(reason)
            recipient.fenceBrokerAdmission(reason, drain).also { it.sessionId?.let(sessions::add) }
        }
        scope.async {
            fences.forEach { (recipient, fence) -> recipient.awaitBrokerCleanup(fence) }
            while (donorStore.admittedSessionCount() != 0) delay(10)
            // Detachment releases admission before the close job can finish or retain a failed resource.
            donorSessionManager.awaitBrokerCloseSends()
            while (!donorSessionManager.awaitCleanupBarrier(configuration.completionTimeout)) delay(100)
            donorSessionManager.awaitBrokerCloseSends()
            sessions.toSet()
        }.also { brokerCleanup = it }
    }

    private fun reopenBrokerAdmission(): Boolean = synchronized(lock) {
        val cleanup = brokerCleanup
        if (sharedClosed || participants.values.none { it.startRequested && !it.stopRequested } ||
            (cleanup != null && (!cleanup.isCompleted || cleanup.isCancelled))
        ) return@synchronized false
        brokerCleanup = null
        recipientAttempts.keys.forEach { it.recordBrokerInterruption(null) }
        donorSessionManager.openBrokerAdmission()
        delegationAdmissionOpen.set(true)
        true
    }

    private suspend fun prepareLogicalDonorSession(acceptance: SessionAccepted): LogicalWarmupDonorSession {
        val quotaPhases = donorQuotaPhases.Session(
            acceptance.mappings.map { it.mapping.quota.quotaIntervalMillis.milliseconds }.toSet()
        )
        val prepared = mutableListOf<WarmupDonorSessionLifecycle>()
        try {
            acceptance.mappings.groupBy { it.mapping.participantId }.forEach { (participantId, _) ->
                val participant = synchronized(lock) { participants[participantId]?.participant }
                    ?: error("Unknown warm-up participant ${participantId.value}")
                prepared += participant.prepareDonorLane(acceptance, quotaPhases)
            }
            return LogicalWarmupDonorSession(
                acceptance.sessionId,
                acceptance.admissionBudgetPerSecond,
                prepared,
                quotaPhases
            )
        } catch (error: Throwable) {
            withContext(execution.blocking) {
                prepared.asReversed().forEach { lane ->
                    lane.stopDelegating()
                    if (lane.trySealForRemoval()) runCatching(lane::close)
                }
            }
            throw error
        }
    }

    /**
     * Only schedules the main runtimes. Their readiness is participant-local and must not extend
     * the recipient attempt or another participant's stop.
     */
    private fun launchRequestedMainRuntimes(states: List<ParticipantState>) {
        val requested = synchronized(lock) {
            states.filter { it.startRequested && !it.stopRequested }
        }
        requested.forEach { state -> scope.launch { startMain(state) } }
    }

    private fun failParticipantReadiness(states: List<ParticipantState>, failure: Throwable) = synchronized(lock) {
        states.filter { it.startRequested && !it.ready.isCompleted }
            .forEach { it.ready.completeExceptionally(failure) }
    }

    private suspend fun startMain(state: ParticipantState) {
        val launchFinished = synchronized(lock) {
            if (state.stopRequested || state.mainLaunchClaimed) null
            else {
                state.mainLaunchClaimed = true
                CompletableDeferred<Unit>().also { state.mainLaunchFinished = it }
            }
        } ?: return
        try {
            val detector = if (state.groupId != null && overloadPublisher != null) {
                BackpressureOverloadDetector(configuration.overloadStartupGrace, configuration.overloadPauseHold).also {
                    state.participant.mainConsumer.runtimeControl.observeBackpressure(it)
                }
            } else null
            state.participant.startMainRuntime()
            synchronized(lock) { state.mainRuntimeOwned = true }
            if (detector != null) startOverloadMonitor(state, detector)
            launchFinished.complete(Unit)
            val attempt = synchronized(lock) { checkNotNull(state.recipientAttempt) }
            if (attempt.madeOverloadDecision()) scope.launch {
                val timestamp = try {
                    state.participant.mainConsumer.runtimeControl.awaitFirstPartitionAssignment()
                } catch (_: Exception) {
                    return@launch // The main runtime reports startup failures independently.
                }
                attempt.recordFirstMainAssignment(state.participant, timestamp)
            }
            state.participant.awaitMainReady()
            val publishReady = synchronized(lock) {
                if (state.stopRequested) false
                else {
                    state.mainReady = true
                    state.ready.complete(Unit)
                }
            }
            if (publishReady) {
                monitorMainTermination(state)
                observe(attempt.mainReadyEvent(state.participant.participantId))
            }
        } catch (error: Throwable) {
            launchFinished.complete(Unit)
            synchronized(lock) { state.overloadMonitor }?.cancel()
            val stopped = synchronized(lock) { state.stopRequested }
            if (!stopped && synchronized(lock) { state.mainRuntimeOwned }) {
                try {
                    state.participant.stopMain()
                    synchronized(lock) { state.mainRuntimeOwned = false }
                } catch (stopError: Throwable) {
                    error.addSuppressed(stopError)
                }
            }
            state.ready.completeExceptionally(error)
        }
    }

    private fun startOverloadMonitor(state: ParticipantState, detector: BackpressureOverloadDetector) {
        val publisher = overloadPublisher ?: return
        val participant = state.participant
        synchronized(lock) {
            if (state.stopRequested) return
            state.overloadMonitor = scope.launch {
                val group = state.mainGroup.await()
                publisher.monitor(participant, group, detector) { synchronized(lock) { !state.stopRequested } }
            }
        }
    }

    private fun monitorMainTermination(state: ParticipantState) {
        val launch = synchronized(lock) {
            if (state.terminationMonitorStarted) false
            else {
                state.terminationMonitorStarted = true
                true
            }
        }
        if (!launch) return
        scope.launch {
            try {
                state.participant.awaitMainTermination()
            } catch (error: CancellationException) {
                throw error
            } catch (error: Exception) {
                log.warn(
                    "Warm-up participant {} main runtime terminated with failure",
                    state.participant.participantId.value,
                    error
                )
            } finally {
                val unexpectedlyUnavailable = synchronized(lock) {
                    state.mainReady = false
                    !state.stopRequested
                }
                if (unexpectedlyUnavailable && ::donorSessionManager.isInitialized) {
                    synchronized(lock) {
                        state.groupLookup?.cancel()
                        state.overloadMonitor?.cancel()
                    }
                    donorSessionManager.onParticipantUnavailable(state.participant.participantId)
                }
            }
        }
    }

    private suspend fun awaitAllParticipantsStarted(): Boolean =
        withTimeoutOrNull(configuration.participantStartTimeout) {
            allStartsRequested.await()
            allParticipantsStarted()
        } == true

    private fun allParticipantsStarted(): Boolean = synchronized(lock) {
        participants.values.all { it.startRequested && !it.stopRequested }
    }

    private suspend fun closeSharedResourcesIfAllStopped() {
        val close = synchronized(lock) {
            if (sharedClosed || participants.values.any { !it.stopRequested }) false
            else {
                sharedClosed = true
                true
            }
        }
        if (!close) return
        try {
            protocolStartup?.cancelAndJoin()
            val donorsDrained = !::donorStore.isInitialized || withTimeoutOrNull(configuration.completionTimeout) {
                while (donorStore.admittedSessionCount() != 0) delay(10)
                true
            } == true
            check(donorsDrained) { "Warm-up donor sessions did not drain before context shutdown" }
            val donorCleanupComplete = !::donorSessionManager.isInitialized ||
                donorSessionManager.awaitCleanupBarrier(configuration.completionTimeout)
            check(donorCleanupComplete) { "Warm-up donor resource cleanup did not complete before context shutdown" }
            if (::runtime.isInitialized) {
                runtime.stop()
                runtime.close()
            }
            additionalRecipientRuntimes.forEach { it.close() }
            brokerLifecycle?.leave(configuration.completionTimeout)
            lifecycleJob.cancelAndJoin()
            check(execution.close(configuration.completionTimeout)) {
                "Warm-up service executors did not terminate before the context shutdown deadline"
            }
        } catch (error: Throwable) {
            synchronized(lock) { sharedClosed = false }
            throw error
        }
    }

    private fun observe(phase: TrafficWarmupLifecyclePhase, participantId: WarmupParticipantId) =
        observe(TrafficWarmupLifecycleEvent(phase, participantId.value))

    private fun observe(event: TrafficWarmupLifecycleEvent) {
        lifecycleLog.debug(
            "Warm-up lifecycle: phase={}, participantId={}, sessionId={}, reasonCode={}, " +
                "recoveryDurationMillis={}, durationMillis={}, processedRecords={}, instanceId={}, participantIds={}",
            event.phase, event.participantId, event.sessionId, event.reasonCode,
            event.recoveryDurationMillis, event.durationMillis, event.processedRecords, instanceId.value,
            event.participantIds
        )
        try {
            configuration.lifecycleObserver(event)
        } catch (error: Exception) {
            log.warn("Traffic warm-up lifecycle observer failed", error)
        }
    }

    private fun observeAttemptResult(result: TrafficWarmupAttemptResult) {
        try {
            configuration.attemptResultObserver(result)
        } catch (error: Exception) {
            log.warn("Traffic warm-up attempt result observer failed", error)
        }
    }
}
