package avh.ckc.warmup.recipient

import avh.ckc.warmup.TrafficWarmupAttemptOutcome
import avh.ckc.warmup.TrafficWarmupAttemptResult
import avh.ckc.warmup.TrafficWarmupContextConfiguration
import avh.ckc.warmup.TrafficWarmupLifecycleEvent
import avh.ckc.warmup.TrafficWarmupLifecyclePhase
import avh.ckc.warmup.TrafficWarmupOverloadDecision
import avh.ckc.warmup.protocol.MainConsumerGroup
import avh.ckc.warmup.protocol.MainGroupOverload
import avh.ckc.warmup.protocol.SessionEnded
import avh.ckc.warmup.protocol.WarmupControlNamespace
import avh.ckc.warmup.protocol.WarmupInstanceId
import avh.ckc.warmup.protocol.WarmupParticipantId
import avh.ckc.warmup.protocol.WarmupSessionEndState
import avh.ckc.warmup.protocol.WarmupSessionId
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class WarmupRecipientAttemptOverloadTest {
    @Test
    fun `overload skips warmup while awaiting participants`() = verifyOverloadDuringStartup(brokerGate = false)

    @Test
    fun `overload skips warmup while awaiting broker admission`() = verifyOverloadDuringStartup(brokerGate = true)

    @OptIn(ExperimentalCoroutinesApi::class)
    private fun verifyOverloadDuringStartup(brokerGate: Boolean) = runTest {
        val waiting = CompletableDeferred<Unit>()
        val waitCancelled = CompletableDeferred<Unit>()
        val mainStarted = CompletableDeferred<Unit>()
        val events = mutableListOf<TrafficWarmupLifecycleEvent>()
        val results = mutableListOf<TrafficWarmupAttemptResult>()
        val namespace = WarmupControlNamespace("namespace")
        val awaitStage: suspend () -> Boolean = {
            waiting.complete(Unit)
            try {
                awaitCancellation()
            } finally {
                waitCancelled.complete(Unit)
            }
        }
        val attempt = WarmupRecipientAttempt(
            configuration = TrafficWarmupContextConfiguration(),
            instanceId = WarmupInstanceId("recipient"),
            namespace = namespace,
            participants = emptyList(),
            scope = this,
            blockingDispatcher = StandardTestDispatcher(testScheduler),
            lock = Any(),
            runtime = null,
            transport = null,
            awaitBrokerAdmission = awaitStage.takeIf { brokerGate },
            protocolStartup = CompletableDeferred<String?>().apply { complete(null) },
            awaitParticipants = {
                check(!brokerGate) { "Overload at the broker gate must skip waiting for participants" }
                awaitStage()
            },
            observe = events::add,
            onCompleted = { mainStarted.complete(Unit) },
            onCleanupIncomplete = { throw it },
            onAttemptResult = { results += it }
        )
        attempt.prepareWorkflow().start()
        withTimeout(1_000) { waiting.await() }
        assertFalse(mainStarted.isCompleted)
        val now = System.currentTimeMillis()
        attempt.onOverload(MainGroupOverload(
            SessionEnded(namespace, WarmupSessionId("overload"), WarmupInstanceId("source"),
                WarmupSessionEndState.COMPLETED, null, "overload", now + 10_000),
            MainConsumerGroup("cluster", "group"), WarmupParticipantId("orders"), now, 0.9
        ))
        withTimeout(1_000) { mainStarted.await() }
        assertTrue(waitCancelled.isCompleted)
        assertEquals(0L, testScheduler.currentTime)
        assertEquals("main_group_overload", attempt.outcome()?.reasonCode)
        assertEquals(TrafficWarmupAttemptOutcome.SKIPPED, results.single().outcome)
        assertEquals("main_group_overload", results.single().reasonCode)
        assertEquals(TrafficWarmupOverloadDecision.SKIP,
            events.single { it.phase == TrafficWarmupLifecyclePhase.OVERLOAD_DECISION }.overload?.decision)
    }
}
