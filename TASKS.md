# Tasks

| Task   | Description                                                                                                                                                                                           | Status |
|--------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------|
| [CORE-1](#core-1) | Implement `OffsetTracker`, tests, and JMH benchmarks.                                                                                                                                                 | DONE |
| [CORE-2](#core-2) | Move experiment candidates and benchmarks into a separate `ckc-experiments` module.                                                                                             | DONE |
| [CORE-3](#core-3) | Increase `OffsetTracker` test coverage to 100%.                                                                                                                                                       | DONE |
| [CORE-3](#core-3) | Refactor experiments and update experiments README.                                                                                                                                                   | DONE |
| [CORE-4](#core-4) | Make `OffsetTracker` internal and clean up related experiments.                                                                                                                                       | DONE |
| [CORE-5](#core-5) | Implement `ConsumerPollLoop` and supporting pieces: `CoroutineKafkaConsumerConfig`, `OverflowStrategy`, `PartitionState`, lock-free `PartitionRegistry`, and unit tests for lossy/backpressure flows. | DONE |
| [CORE-6](#core-6) | Implement CoroutinesKafkaConsumer, Polish the public coroutine consumer DSL for OSS usage: document the builder API, add usage examples, and review the public surface before publication.            | DONE |
| [CORE-7](#core-7) | Refactor the consumer internals after introducing `DeliveryStrategy`: align naming, simplify mode-specific flows, and prepare the codebase for telemetry integration.                                 | DONE |
| [CORE-8](#core-8) | Introduce a library-level telemetry API, wire it through consumer processing/polling paths, and prepare the ground for a Micrometer adapter.                                                          | DONE |
| [CORE-9](#core-9) | Add integration tests with a real Kafka broker and strengthen failure-path coverage for commit/retry/rebalance scenarios.                                                                             | DONE |
| [CORE-10](#core-10) | Harden Micrometer telemetry tag customization by introducing a shared record-tag schema, per-consumer value binding, and Prometheus-safe fallback labels.                                            | DONE |
| [CORE-11](#core-11) | Refactor consumer telemetry naming toward metrics-oriented abstractions as the first step for passing consumer metrics.                                                                                | DONE |
| [CORE-12](#core-12) | Expand consumer metrics coverage.                                                                                                                                                                      | DONE |
| [CORE-13](#core-13) | Add per-partition OffsetTracker capacity gauge.                                                                                                                                                        | DONE |
| [CORE-14](#core-14) | Expand offset metrics with committed offset advancement measurements.                                                                                                                                   | DONE |
| [CORE-15](#core-15) | Align the default CKC manual commit interval with Kafka's default auto-commit interval.                                                                                                                  | DONE |
| [CORE-16](#core-16) | Prototype OffsetTracker metadata payload compression candidates in experiments and benchmark them before moving a winner into core.                                                                      | DONE |
| [CORE-17](#core-17) | Add OffsetTracker snapshots and zstd-backed metadata encoding for restoring processed-but-not-committed offsets.                                                                                         | DONE |
| [CORE-18](#core-18) | Use OffsetTracker snapshot metadata during commits and assignment restore, and skip records already restored as processed.                                                                                | DONE |
| [CORE-19](#core-19) | Refactor core package layout around public API, metrics, partition, processing, Kafka, and poll-loop responsibilities.                                                                                   | DONE |
| [CORE-20](#core-20) | Rename processing mode semantics and split the current unordered record processing runtime wiring so existing modes can diverge cleanly later.                                                           | DONE |
| [CORE-21](#core-21) | Add drop metrics for freshness-first processing so intentionally discarded records are observable.                                                                                                      | DONE |
| [CORE-22](#core-22) | Move deserialization under the processing package so package layout reflects the raw-polling and typed-processing boundary.                                                                              | DONE |
| [CORE-23](#core-23) | Reorganize polling state packages and rename the Kafka consumer config adapter for clearer package boundaries.                                                                                         | DONE |
| [CORE-24](#core-24) | Add bounded at-least-once ordered processing modes for key and partition ordering.                                                                                                                       | DONE |
| [CORE-25](#core-25) | Delegate deserialization to Kafka poll loops and remove the custom worker-side deserialization pipeline.                                                                                                 | DONE |
| [CORE-26](#core-26) | Add ordering-queue gauges so key and partition contention are observable independently from the shared admission queue.                                                                                   | DONE |
| [CORE-27](#core-27) | Advance tracked offsets after terminal processing failures are handled successfully so skipped or DLT records do not block later commits.                                                               | DONE |
| [CORE-28](#core-28) | Add a freshness-first-by-key processing mode that keeps only the latest queued record per key and drops new keys when bounded admission is full.                                                        | DONE |
| [CORE-29](#core-29) | Refactor the Micrometer adapter module into clearer public API, implementation, naming, and documentation pieces.                                                                                       | DONE |
| [CORE-30](#core-30) | Add a Spring Boot starter that wires annotated CKC consumer beans from application configuration.                                                                                                        | DONE |
| [CORE-31](#core-31) | Rename the Micrometer metrics factory API to schema-oriented naming and simplify record-driven tag configuration.                                                                                        | DONE |
| [CORE-32](#core-32) | Add Spring Boot metrics configuration for Micrometer schemas, custom metrics, and annotated record-driven tag extractors.                                                                                | DONE |
| [CORE-33](#core-33) | Add Spring Boot retry schemas so consumers can share explicit ordered retry rules from application configuration.                                                                                         | DONE |
| [CORE-34](#core-34) | Add Spring Boot lifecycle phase, bounded shutdown, and lifecycle diagnostics for starter-managed CKC consumers.                                                                                            | DONE |
| [CORE-35](#core-35) | Add a minimal CKC startup banner with starter version diagnostics.                                                                                                                                       | DONE |
| [CORE-36](#core-36) | Add startup validation and diagnostics for Spring Boot starter consumer configuration.                                                                                                                    | DONE |
| [CORE-37](#core-37) | Add Spring Boot configuration metadata and document the full CKC starter property structure.                                                                                                               | DONE |
| [CORE-38](#core-38) | Add Spring Boot dispatcher definitions so starter-managed consumers can choose configured processing dispatchers.                                                                                          | DONE |
| [CORE-39](#core-39) | Add Spring Boot Actuator health indicators for starter-managed CKC consumers.                                                                                                                             | DONE |
| [CORE-40](#core-40) | Add runtime state snapshots for CKC consumers and surface them through Spring Boot health details.                                                                                                         | DONE |
| [CORE-41](#core-41) | Rename `ProcessingMode` values so config strings describe ordering and freshness behavior directly.                                                                                                       | DONE |
| [CORE-42](#core-42) | Add an optional freshness max record age so freshness-first runtimes can drop stale records before handling.                                                                                              | DONE |
| [CORE-43](#core-43) | Rename internal processing runtime classes to match the current processing mode terminology.                                                                                                              | DONE |
| [CORE-44](#core-44) | Add optional coroutine-safe MDC context for starter-managed record processing.                                                                                                                            | DONE |
| [CORE-45](#core-45) | Harden Spring Boot starter startup diagnostics, validation gaps, and lifecycle shutdown tests before the first release.                                                                                   | DONE |
| [CORE-46](#core-46) | Split the Spring Boot starter auto-configuration implementation into focused internal files without changing behavior.                                                                                    | DONE |
| [CORE-47](#core-47) | Add concise KDoc for the Spring Boot starter public API surface.                                                                                                                                          | DONE |
| [CORE-48](#core-48) | Polish Spring Boot starter metadata, documentation, demo configuration, and defaults before release.                                                                                                      | DONE |
| [CORE-49](#core-49) | Add record-count-triggered commits alongside the existing time-based commit interval for at-least-once processing modes.                                                                                  | DONE |
| [CORE-50](#core-50) | Compact oversized `OffsetTracker` ring buffers after transient out-of-order processing spikes.                                                                                                            | DONE |
| [CORE-51](#core-51) | Replace record-age telemetry with successful end-to-end record processing latency.                                                                                                                       | DONE |
| [CORE-52](#core-52) | Serialize in-flight and queued successors per key in freshness-first processing.                                                                                                                         | DONE |
| [CORE-53](#core-53) | Track non-contiguous Kafka offsets without blocking commits on records Kafka did not deliver.                                                                                                                   | DONE |
| [CORE-54](#core-54) | Complete terminal-failure shutdown without waiting forever for graceful poll-loop drain signals.                                                                                                              | DONE |
| [CORE-55](#core-55) | Preserve at-least-once delivery when partitions are rebalanced during active and queued record processing.                                                                                                      | DONE |
| [CORE-56](#core-56) | Reprocess records from the authoritative group offset after an explicit backward administrative reset.                                                                                                           | DONE |
| [CORE-57](#core-57) | Bind versioned CKC offset metadata to its consumer group, topic partition, and committed offset.                                                                                                                    | DONE |
| [CORE-58](#core-58) | Use content equality for byte-array keys in key ordering and freshness replacement.                                                                                                                                 | DONE |
| [CORE-59](#core-59) | Recover polling and offset commits after a single Kafka broker is paused and resumed.                                                                                                                              | DONE |
| [CORE-60](#core-60) | Recover the same consumer after a graceful stop and restart of a single Kafka broker.                                                                                                                              | DONE |
| [CORE-61](#core-61) | Recover the same consumer after a single Kafka broker is killed and restarted.                                                                                                                                      | DONE |
| [CORE-62](#core-62) | Expose CKC offset commit metadata size, limit utilization, and compression metrics.                                                                                                                                | DONE |
| [CORE-63](#core-63) | Optionally bind native Kafka consumer client metrics through the Micrometer adapter.                                                                                                                              | DONE |
| [CORE-64](#core-64) | Make partition handoff generation-safe, drain graceful shutdown correctly, recover consumers after lost assignments, and surface terminal failures through the Spring starter. | DONE |
| [CORE-65](#core-65) | Report ownership handoff separately from terminal record drops in core metrics and audit evidence. | DONE |
| [CORE-66](#core-66) | Unify explicit time- and record-triggered offset commits across all processing modes. | DONE |
| [CORE-67](#core-67) | Align the active-offset-hole rebalance integration test with graceful revoke semantics. | DONE |
| [CORE-68](#core-68) | Make Spring-managed multi-consumer shutdown concurrent, bounded, and failure-aware. | DONE |
| [CORE-69](#core-69) | Release consumer-owned core executors and lifecycle jobs on normal shutdown, startup failure, and terminal failure. | DONE |
| [CORE-70](#core-70) | Make partition gauge registration and removal atomic across concurrent poll-loop ownership changes. | DONE |
| [CORE-71](#core-71) | Bound per-partition offset tracking and apply partition-aware backpressure when its window is full. | DONE |
| [CORE-72](#core-72) | Safely validate and restore bounded offset metadata before decompression and allocation. | DONE |
| [CORE-73](#core-73) | Route fatal JVM errors directly to terminal consumer failure without retrying or acknowledging records. | DONE |
| [CORE-74](#core-74) | Implement the shared-partition warm-up data plane with isolated donor sessions, fair selection, quota ramp, result routing, and ownership-safe fallback. | DONE |
| [CORE-75](#core-75) | Filter foreign warm-up sessions before recipient records enter processing queues while preserving ownership and offset ordering. | DONE |
| [CORE-76](#core-76) | Implement coordinator-free warm-up discovery, mapping preparation, donor acceptance, and recipient-readiness activation. | DONE |
| [CORE-77](#core-77) | Complete and fail warm-up sessions safely with recipient-driven drain, terminal fencing, bounded cleanup, and parallel-session isolation. | DONE |
| [CORE-78](#core-78) | Configure independent warm-up Kafka connections and expose remote-processing and protocol-specific observability. | DONE |
| [CORE-79](#core-79) | Cover shared-partition warm-up lifecycle, isolation, fallback, restart, and metrics with real Kafka and the real consumer runtime. | DONE |
| [CORE-80](#core-80) | Expose a public protocol-v6 warm-up context and consumer DSL that owns discovery, activation, fallback, completion, and shutdown. | DONE |
| [CORE-81](#core-81) | Add a public container for reliable joint lifecycle management of heterogeneous consumers. | DONE |
| [CORE-82](#core-82) | Reuse the core consumer container for joint shutdown coordination in the Spring Boot starter. | DONE |
| [CORE-83](#core-83) | Recover protocol-v6 warm-up transport after complete broker and topic data loss without reviving affected sessions. | DONE |
| [CORE-84](#core-84) | Bound control-consumer assignment waits without treating normal Kafka group joins or rebalances as transport failures. | DONE |
| [CORE-85](#core-85) | Await warm-up producer acknowledgements without blocking one elastic IO worker per delegated record. | DONE |
| [CORE-86](#core-86) | Configure each warm-up mapping quota with a normalized generator-style string profile. | DONE |
| [CORE-87](#core-87) | Bound warm-up outstanding work and deliver recipient results with parallel Kafka acknowledgements. | DONE |
| [CORE-88](#core-88) | Isolate warm-up protocol work on bounded named dispatchers whose idle threads expire. | DONE |
| [CORE-89](#core-89) | Keep healthy control consumers polling through transient recovery-check failures and classify real transport failures. | DONE |
| [CORE-96](#core-96) | Detect warm-up donor or control-path loss and start main consumers after bounded local cleanup. | DONE |
| [CORE-97](#core-97) | Extract the traffic warm-up runtime and protocol into an optional library module. | DONE |
| [CORE-98](#core-98) | Bound concurrent donor delegations across a warm-up context. | DONE |
| [CORE-99](#core-99) | Coordinate warm-up context drain and prove completion before temporary Kafka shutdown. | DONE |
| [CORE-100](#core-100) | Deliver in-flight warm-up delegation results during planned Kafka drain. | DONE |
| [CORE-101](#core-101) | Stagger quota windows for concurrent warm-up sessions on one donor. | DONE |
| [CORE-102](#core-102) | Use the production logical donor store and typed lanes in warm-up data plane tests. | DONE |
| [CORE-103](#core-103) | Extract the lifecycle of a single warm-up recipient attempt. | DONE |
| [CORE-104](#core-104) | Simplify the warm-up control transport and broker lifecycle. | DONE |
| [CORE-105](#core-105) | Define and document the warm-up public API. | DONE |
| [CORE-106](#core-106) | Split warm-up test suites by lifecycle responsibility. | DONE |
| [CORE-107](#core-107) | Deregister late donor lanes and retain retryable resource cleanup. | DONE |
| [CORE-108](#core-108) | Restore experimental offset tracker tests and Kafka test discovery. | DONE |
| [CORE-109](#core-109) | Group warm-up implementation files and component tests by responsibility. | DONE |
| [CORE-110](#core-110) | Move the optional Micrometer adapter into `ckc-core`. | DONE |
| [CORE-111](#core-111) | Configure traffic warm-up through the Spring Boot starter. | DONE |
| [CORE-112](#core-112) | Honor the donor processing policy for remote warm-up discards. | DONE |
| [CORE-113](#core-113) | Reject warm-up routes into main subscriptions on the same Kafka cluster. | DONE |
| [CORE-114](#core-114) | Expose completed and unmarked offsets ahead of the commit frontier. | DONE |
| [CORE-115](#core-115) | Audit intentional freshness-first discards when partition ownership or the consumer runtime ends. | DONE |
| [CORE-116](#core-116) | Persist at-least-once processing progress behind an open offset gap. | DONE |
| [CORE-117](#core-117) | Skip or complete traffic warm-up when a main consumer group is overloaded. | DONE |
| [CORE-118](#core-118) | Drive warm-up admission and completion from main-consumer backpressure pauses. | DONE |
| [CORE-119](#core-119) | Expose consumer construction, record handlers, and lifecycle to Java. | DONE |
| [CORE-120](#core-120) | Add warm-up readiness, attempt results, and DEBUG diagnostics. | DONE |
| [CORE-121](#core-121) | Keep detailed warm-up transitions internal and decouple overload metrics from lifecycle events. | DONE |
| [CORE-122](#core-122) | Expose warm-up builders for Java and Kotlin. | DONE |
| [CORE-123](#core-123) | Rename the JMH module to ckc-benchmarks and separate it from lab experiments. | DONE |
| [DEMO-1](#demo-1) | Add a Spring Boot demo application with shared protobuf contracts, local docker-compose environment, Prometheus endpoint, and order query API for comparing CKC and Spring Kafka consumers.           | DONE |
| [DEMO-2](#demo-2) | README added to `ckc-demo` and `ckc-demo-contracts`                                                                                                       | DONE |
| [DEMO-3](#demo-3) | Extend the local demo environment with Grafana/Prometheus provisioning, a prebuilt CKC dashboard, local LT-oriented stub support, and improve CKC demo failure visibility in logs.                    | DONE |
| [DEMO-4](#demo-4) | Add the initial load-test traffic generator module, wire it into the Gradle build, and make demo Kafka enablement configurable via environment variables.                                             | DONE |
| [DEMO-6](#demo-6) | Replace WireMock in the local demo environment with a dedicated lightweight `demo-stubs` service that exposes `/eta` and supports configurable latency profiles for local resiliency testing.         | DONE |
| [DEMO-5](#demo-5) | Rename the load-test module to `ckc-demo-load-test` to make demo-related modules explicit and consistent with upcoming demo-side support services.                              | DONE |
| [DEMO-7](#demo-7) | Demo logic updated                                                                                                                                                                                    | DONE |
| [DEMO-8](#demo-8) | Add publish-side diagnostics to the demo load-test so AWS smoke runs expose producer acknowledgements, failures, and generator heartbeats without relying on SLF4J.                                  | DONE |
| [DEMO-9](#demo-9) | Add stdout audit records for load-test publishes and processed demo consumer records.                                                                                                                  | DONE |
| [DEMO-10](#demo-10) | Parameterize demo consumer runtime worker and queue settings for load-test tuning.                                                                                                                    | DONE |
| [DEMO-11](#demo-11) | Rewrite the demo load-test generator around a shared load profile with separate lifecycle and telemetry message rates, and stop when the schedule ends.                                               | DONE |
| [DEMO-12](#demo-12) | Add demo consumer experiment controls for processing enablement and deserialization dispatcher selection.                                                                                              | DONE |
| [DEMO-13](#demo-13) | Split demo business services into explicit blocking and suspend paths, and keep consumer handlers as thin service adapters.                                                                            | DONE |
| [DEMO-14](#demo-14) | Add comparable Spring Kafka record metrics with a consumer implementation tag shared with CKC metrics.                                                                                                  | DONE |
| [DEMO-15](#demo-15) | Move demo consumer implementation identity from every record metric into a dedicated static profile info metric.                                                                                        | DONE |
| [DEMO-16](#demo-16) | Add a blocking Confluent Parallel Consumer demo implementation with native Parallel Consumer metrics.                                                                                                    | DONE |
| [DEMO-17](#demo-17) | Keep the Confluent Parallel Consumer profile metric visible without registering CKC-style record metric beans.                                                                                            | DONE |
| [DEMO-18](#demo-18) | Enable percentile histogram buckets for Confluent Parallel Consumer processing-time metrics in the demo app.                                 | DONE |
| [DEMO-19](#demo-19) | Make the CKC order lifecycle processing mode configurable while preserving the unordered default.                                                                           | DONE |
| [DEMO-20](#demo-20) | Reorganize the demo domain around orders, batches, cauldrons, brewing steps, model clients, and latency-only consumer handling.             | DONE |
| [DEMO-21](#demo-21) | Remove the redundant demo handler layer and place order, batch, and cauldron business services into aggregate-specific packages.            | DONE |
| [DEMO-22](#demo-22) | Move demo sample event builders out of main sources and keep only test fixtures that are actually used.                                      | DONE |
| [DEMO-23](#demo-23) | Unify demo domain model classes for API and Redis state, and rename external ML clients to the `ml` package.                               | DONE |
| [DEMO-24](#demo-24) | Split demo domain model into top-level aggregate files and use direct domain class names instead of state aliases.                          | DONE |
| [DEMO-25](#demo-25) | Rename the order event consumer configuration and beans from lifecycle to order to avoid ambiguity with batch lifecycle events.              | DONE |
| [DEMO-26](#demo-26) | Rework the demo load-test generator around stable event-type traffic, state queues, fake fallback events, and time-based rate control.       | DONE |
| [DEMO-27](#demo-27) | Move suspend model clients to a shared coroutine-native HTTP transport and only create sync or suspend clients for the active demo profile.   | DONE |
| [DEMO-28](#demo-28) | Add an Armeria-backed suspend model-client transport option for comparing coroutine and Netty-based HTTP behavior in the CKC demo profile.   | DONE |
| [DEMO-29](#demo-29) | Replace the demo stubs Ktor Netty server with an Armeria server to reduce thread overhead during model-client load tests.                   | DONE |
| [DEMO-30](#demo-30) | Add in-process load-test workers with isolated shard state and a shared publisher so one JVM can use multiple CPU cores.                   | DONE |
| [DEMO-31](#demo-31) | Add demo model-call metrics for throughput and latency percentile analysis.                                                                 | DONE |
| [DEMO-32](#demo-32) | Add fixed-fleet cauldron telemetry load generation and retain demo Redis state through TTL instead of immediate deletes.                   | DONE |
| [DEMO-33](#demo-33) | Replace file-backed demo audit collection with synchronous Redis list writes for internal lab loss, duplicate, and resiliency analysis.      | DONE |
| [DEMO-34](#demo-34) | Add a CKC sync Spring profile that keeps CKC consumption while running blocking demo business services on the IO dispatcher.               | DONE |
| [DEMO-35](#demo-35) | Add demo application settings for Kafka consumer fetch batching and per-poll record limits.                                                | DONE |
| [DEMO-36](#demo-36) | Add CKC pause and resume metrics for observing demo consumer backpressure.                                                                 | DONE |
| [DEMO-37](#demo-37) | Remove the remaining Ktor demo model-client path and keep Armeria as the only suspend HTTP transport.                                      | DONE |
| [DEMO-38](#demo-38) | Add a configurable shared fixed worker dispatcher for suspend CKC demo consumers.                                                           | DONE |
| [DEMO-39](#demo-39) | Replace the demo application's embedded Tomcat server with Armeria while preserving query and Actuator endpoints.                           | DONE |
| [DEMO-40](#demo-40) | Add Redis audit analyzer read progress and per-topic result summaries.                                                                      | DONE |
| [DEMO-41](#demo-41) | Replace Spring Data Redis with direct Lettuce coroutine and synchronous commands for demo Redis access.                                      | DONE |
| [DEMO-42](#demo-42) | Add a Reactor-backed Confluent Parallel Consumer profile that runs the suspend demo business path without blocking worker threads.           | DONE |
| [DEMO-43](#demo-43) | Remove demo Redis state TTL so long-running load tests retain batch and cauldron state until the test runner resets Redis.                     | DONE |
| [DEMO-44](#demo-44) | Align external demo consumer processing modes with CKC settings and discard stale freshness-first records before business processing.          | DONE |
| [DEMO-45](#demo-45) | Persist demo-stubs runtime settings in Redis so configured latency profiles survive pod restarts during resiliency tests.                       | DONE |
| [DEMO-46](#demo-46) | Replace Redis-backed demo audit writes with compact TCP audit logging that carries run and writer identity for Fluent Bit ingestion.            | DONE |
| [DEMO-47](#demo-47) | Replace the demo app and load-test custom TCP audit senders with Logback TCP appenders, add failure audit records, and shrink the Fluent Bit JSON audit payload. | DONE |
| [DEMO-48](#demo-48) | Add an internal demo crash endpoint that flushes the TCP audit logger before forcing a hard JVM halt. | DONE |
| [DEMO-49](#demo-49) | Align Spring Kafka demo offset commit cadence with the Kafka auto-commit interval instead of committing after every poll. | DONE |
| [DEMO-50](#demo-50) | Rework the demo load-test generator to resolve missing state through delegated prerequisite event generation instead of fake fallback entities. | DONE |
| [DEMO-51](#demo-51) | Add configurable same-key brewing-step bursts to the demo load-test generator so ordered-by-key contention is observable. | DONE |
| [DEMO-52](#demo-52) | Add a legacy brewing-step registry HTTP acknowledgement path and persist registry receipts before completing step records. | DONE |
| [DEMO-53](#demo-53) | Add a naive Spring Kafka batch-listener profile that hands records to coroutine workers through bounded channels. | DONE |
| [DEMO-54](#demo-54) | Flush the Logback TCP audit appender in the final graceful-shutdown lifecycle phase, audit freshness-first drops, and surface closed-channel admission failures. | DONE |
| [DEMO-55](#demo-55) | Align demo consumer audit retry semantics and configure bounded retry rules for transient Redis and Armeria failures. | DONE |
| [DEMO-56](#demo-56) | Add comparable record age metrics and Grafana percentiles for alternative demo consumer implementations. | DONE |
| [DEMO-57](#demo-57) | Add Redis-backed cauldron telemetry event gap metrics and Grafana visibility. | DONE |
| [DEMO-58](#demo-58) | Unify external demo consumer record metrics and expose freshness-first dropped records. | DONE |
| [DEMO-59](#demo-59) | Stabilize demo Spring context tests that start Armeria on shared ports. | DONE |
| [DEMO-60](#demo-60) | Add a CKC sync Loom profile that runs blocking demo handlers on virtual threads instead of `Dispatchers.IO`. | DONE |
| [DEMO-61](#demo-61) | Add a `ckc-spring-boot` demo profile that uses the CKC Spring Boot starter for configuration-driven consumer wiring. | DONE |
| [DEMO-62](#demo-62) | Wire custom metrics for the `ckc-spring-boot` demo profile so retry and drop audit records are emitted by the starter-backed consumers. | DONE |
| [DEMO-63](#demo-63) | Add configurable demo processing dispatchers and replace the `ckc-sync-loom` Spring profile with a runtime dispatcher setting. | DONE |
| [DEMO-64](#demo-64) | Enable optional native Lettuce command metrics in the demo app and surface Redis client latency in Grafana. | DONE |
| [DEMO-65](#demo-65) | Prevent the load-test audit TCP appender from connecting when audit logging is disabled. | DONE |
| [DEMO-66](#demo-66) | Add demo profile timeline labels that include meaningful dispatcher variants. | DONE |
| [DEMO-67](#demo-67) | Add Thread Stats metrics to the demo application with bounded JVM thread groups. | DONE |
| [DEMO-68](#demo-68) | Split Armeria Thread Stats groups into client and server pools. | DONE |
| [DEMO-69](#demo-69) | Expose a demo Actuator endpoint that returns a current Thread Stats snapshot. | DONE |
| [DEMO-70](#demo-70) | Keep Armeria Actuator endpoints on the demo server port used by Kubernetes probes. | DONE |
| [DEMO-71](#demo-71) | Classify Spring Kafka and support threads in the demo Thread Stats groups. | DONE |
| [DEMO-72](#demo-72) | Classify JVM virtual-thread runtime support threads in the demo Thread Stats groups. | DONE |
| [DEMO-73](#demo-73) | Classify JVM common ForkJoinPool support threads in the demo Thread Stats groups. | DONE |
| [DEMO-74](#demo-74) | Add an experimental virtual executor option for the demo sync JDK HTTP clients. | DONE |
| [DEMO-75](#demo-75) | Add a Spring Kafka thread-pool demo profile for sync processing with bounded platform-worker pools. | DONE |
| [DEMO-76](#demo-76) | Use one demo Kafka consumer group and shared Spring Kafka listener-id prefixes across demo profiles. | DONE |
| [DEMO-77](#demo-77) | Adapt the demo Thread Stats actuator integration to the cached latest-interval starter behavior. | DONE |
| [DEMO-78](#demo-78) | Keep Spring Kafka listener ids from overriding the shared demo Kafka consumer group. | DONE |
| [DEMO-79](#demo-79) | Add a Spring Kafka virtual-thread worker profile for Thread Stats comparison screenshots. | DONE |
| [DEMO-80](#demo-80) | Add load-test Kafka producer batching controls for partition fanout experiments. | DONE |
| [DEMO-81](#demo-81) | Add selectable Armeria and JDK transports for suspend and synchronous demo HTTP clients. | DONE |
| [DEMO-82](#demo-82) | Align the demo Thread Stats actuator integration test with the current endpoint contract. | DONE |
| [DEMO-83](#demo-83) | Model instantaneous and duration-based demo chaos scenarios with automatic recovery and cleanup. | DONE |
| [DEMO-84](#demo-84) | Scale per-topic load-test Kafka producer pools from target throughput and expose producer diagnostics. | DONE |
| [DEMO-85](#demo-85) | Classify Confluent Parallel Consumer and Kafka metrics support threads as Kafka work. | DONE |
| [DEMO-86](#demo-86) | Install packet-capture tooling in the demo application and load-test container images. | DONE |
| [DEMO-87](#demo-87) | Generate incompressible random telemetry diagnostics payloads for realistic Kafka compression tests. | DONE |
| [DEMO-88](#demo-88) | Pass experiment target names into demo profile metrics and support topic-specific Kafka producer and consumer settings. | DONE |
| [DEMO-89](#demo-89) | Reconfigure load-test Kafka producer pools during a run and emit timestamped experiment events for each change. | DONE |
| [DEMO-90](#demo-90) | Remove runtime Kafka producer reconfiguration and return load-test producers to fixed per-run configuration. | DONE |
| [DEMO-91](#demo-91) | Adopt the two-level Thread Stats category and group configuration in the demo application. | DONE |
| [DEMO-92](#demo-92) | Account for delegated lifecycle publications in the configured load rate. | DONE |
| [DEMO-93](#demo-93) | Generate telemetry from a pre-seeded fleet at a fixed per-key interval while scaling load through active key count. | DONE |
| [DEMO-94](#demo-94) | Compare Spring Kafka and CKC under ETA-model saturation during the steady measurement window. | DONE |
| [DEMO-95](#demo-95) | Increase producer and consumer audit appender capacity for broker-failover acknowledgement bursts. | DONE |
| [DEMO-96](#demo-96) | Use the Thread Stats sampling interval defaults in demo and lab deployments. | DONE |
| [DEMO-97](#demo-97) | Make the demo-stub server request timeout configurable so configured long-tail delays are not truncated. | DONE |
| [DEMO-98](#demo-98) | Support arbitrary percentile latency distributions in demo-stub settings. | DONE |
| [DEMO-99](#demo-99) | Make the Kafka consumer maximum poll interval configurable across demo implementations. | DONE |
| [DEMO-100](#demo-100) | Keep brewing-step bursts from accumulating duplicate simulated batches in the load generator. | DONE |
| [DEMO-101](#demo-101) | Bound demo Redis state with a ten-minute TTL during sustained load tests. | DONE |
| [DEMO-102](#demo-102) | Disable high-cardinality Kafka client and Spring listener metrics by default without removing shared processing or E2E metrics. | DONE |
| [DEMO-103](#demo-103) | Allow each Spring Kafka topic consumer to run independently with its own consumer group. | DONE |
| [DEMO-104](#demo-104) | Delay load-generator publication until a scheduled start timestamp without catch-up bursts. | DONE |
| [DEMO-105](#demo-105) | Prevent cumulative drift in fixed-interval fleet telemetry generation. | DONE |
| [DEMO-106](#demo-106) | Connect the demo CKC consumers to the public protocol-v6 shared-partition warm-up DSL. | DONE |
| [DEMO-107](#demo-107) | Make each demo warm-up mapping's quota profile configurable. | DONE |
| [DEMO-108](#demo-108) | Make the demo warm-up forwarding producer batch size configurable. | DONE |
| [DEMO-109](#demo-109) | Make demo Redis business-state retention configurable while retaining the ten-minute default. | DONE |
| [DEMO-113](#demo-113) | Distribute Armeria stub requests across discovered pod endpoints. | DONE |
| [DEMO-114](#demo-114) | Accept root-path stub URLs in pod-aware Armeria routing. | DONE |
| [DEMO-115](#demo-115) | Pass the demo warm-up in-flight delegation limit to the shared context. | DONE |
| [DEMO-116](#demo-116) | Enable traffic warm-up in the Spring Boot demo profile. | DONE |
| [DEMO-117](#demo-117) | Simplify application Thread Stats categories. | DONE |
| [DEMO-118](#demo-118) | Use warm-up attempt results for demo metrics and library logs for audit evidence. | DONE |
| [DEMO-119](#demo-119) | Use Thread Stats 0.5.0 starter configuration in CKC Demo. | DONE |
| [DEMO-120](#demo-120) | Make Spring Kafka lifecycle commits configurable and default to BATCH. | DONE |
| [DEMO-121](#demo-121) | Integrate Thread Stats 0.6.0 and adaptive readiness in CKC Demo. | DONE |
| [DEMO-122](#demo-122) | Upgrade Thread Stats to 0.7.0 and split JIT compiler groups. | DONE |
| [INFRA-1](#infra-1) | Add AWS runner and load-lab scaffolding for reproducible cloud load and resiliency testing.                                                                                                          | DONE |
| [INFRA-2](#infra-2) | Restructure AWS and shared observability assets, update local environment wiring, and align packaging scripts for demo services.                                                                    | DONE |
| [INFRA-3](#infra-3) | Split lab lifecycle from test-run orchestration, move app/stubs deployment to Helm profiles, add MSK-backed minimal lab profile, and switch the AWS runner to a public-subnet SSM-only setup without NAT. | DONE |
| [INFRA-4](#infra-4) | Revise Grafana dashboards to reflect the updated consumer metrics and add missing runtime observability panels.                                                                                      | DONE |
| [INFRA-5](#infra-5) | Share Kubernetes test assets across AWS and local environments, add local k8s smoke orchestration, and expose topic metrics in Prometheus/Grafana.                                                   | DONE |
| [INFRA-6](#infra-6) | Add AWS lab remote-write observability so pod-aware metrics are stored on the runner after lab destroy.                                                                                              | DONE |
| [INFRA-7](#infra-7) | Add local Kubernetes Fluent Bit log collection that archives audit records into a temporary local folder.                                                                                              | DONE |
| [INFRA-8](#infra-8) | Tune the local Kubernetes baseline.                                                                                                      | DONE |
| [INFRA-9](#infra-9) | Extract local Kubernetes manifests from setup scripts.                                                                                   | DONE |
| [INFRA-10](#infra-10) | Add Kafka lag metrics to local Kubernetes and AWS smoke observability.                                                                   | DONE |
| [INFRA-11](#infra-11) | Clean Redis and recreate Kafka topics during lab setup from test definition deployment settings.                                          | DONE |
| [INFRA-12](#infra-12) | Separate local-dev, local-k8s, and AWS observability ports, then validate the local Kubernetes baseline run.                              | DONE |
| [INFRA-13](#infra-13) | Aggregate Grafana dashboard metric rates over 30s windows for clearer local-dev observability.                                            | DONE |
| [INFRA-14](#infra-14) | Replace snapshot-based worker utilization dashboard panels with busy-time utilization queries.                                             | DONE |
| [INFRA-15](#infra-15) | Add a lightweight k3s internal lab for running the demo app on a dedicated Linux host with host-managed Kafka, Redis, Grafana, and stubs.   | DONE |
| [INFRA-16](#infra-16) | Move local-dev Kafka topic creation from compose into explicit helper scripts.                                                             | DONE |
| [INFRA-17](#infra-17) | Reorganize the Grafana consumer dashboard around lifecycle and telemetry record metrics that work for CKC and Spring Kafka.                | DONE |
| [INFRA-18](#infra-18) | Rework the Grafana dashboard around the dedicated demo consumer profile info metric and record metrics without implementation tags.        | DONE |
| [INFRA-19](#infra-19) | Centralize temporary files created by demo infrastructure scripts under the root `.demo-infra` directory.                                  | DONE |
| [INFRA-20](#infra-20) | Remove the unsupported local Kubernetes lab and keep local development focused on the local-dev environment.                                | DONE |
| [INFRA-21](#infra-21) | Add a standalone Wake-on-LAN helper for the internal lab host.                                                                              | DONE |
| [INFRA-22](#infra-22) | Update Grafana dashboards to compare consumers by Spring profile and add Confluent Parallel Consumer metric panels.                         | DONE |
| [INFRA-23](#infra-23) | Add Confluent Parallel Consumer offset encoder metrics and clearer shard/partition panels to the Grafana dashboard.                          | DONE |
| [INFRA-24](#infra-24) | Clean up the Grafana dashboard for load-test result analysis with consistent time-series panels.                                             | DONE |
| [INFRA-25](#infra-25) | Wire lifecycle processing mode through demo Helm values and add ordered-runtime-oriented CKC dashboard panels.                                | DONE |
| [INFRA-26](#infra-26) | Update demo infrastructure topics, Helm wiring, scripts, and dashboards for order, batch, and cauldron aggregate event streams.              | DONE |
| [INFRA-27](#infra-27) | Switch the local-dev Kafka broker to Redpanda while preserving the existing local Kafka endpoint and topic helper workflow.                   | DONE |
| [INFRA-28](#infra-28) | Add local-dev scripts and env profiles for running and stopping load-test and demo-stubs processes from `.demo-infra`.                       | DONE |
| [INFRA-29](#infra-29) | Switch the internal lab broker to Redpanda and run lab load tests through an interactive local process script.                                | DONE |
| [INFRA-30](#infra-30) | Add internal-lab host service CPU observability and restore Redpanda-backed Kafka lag metrics.                                                | DONE |
| [INFRA-31](#infra-31) | Increase internal-lab Redpanda and Redis resource limits for high-partition consumer load tests.                                                | DONE |
| [INFRA-32](#infra-32) | Refresh the Grafana dashboard with clearer host service CPU, Kafka offset lag, batch stream, pod CPU, and recently added metric coverage.         | DONE |
| [INFRA-33](#infra-33) | Move internal-lab image building and load-test execution onto the lab host while keeping local Gradle builds for uncommitted changes.              | DONE |
| [INFRA-34](#infra-34) | Add Helm and load-test definition support for the `ckc-sync` demo profile.                                                                         | DONE |
| [INFRA-35](#infra-35) | Add Grafana visibility for CKC backpressure pause and resume events.                                                                               | DONE |
| [INFRA-36](#infra-36) | Mount internal-lab Grafana dashboards from the synced workspace copy.                                                                              | DONE |
| [INFRA-37](#infra-37) | Wire Kafka consumer fetch settings through Helm and tune lab profiles to 8 KiB fetch minimum with 250 ms max wait.                                 | DONE |
| [INFRA-38](#infra-38) | Split internal-lab deployment profiles from load-test definitions and configure reusable stubs before each run.                                  | DONE |
| [INFRA-39](#infra-39) | Add interactive internal-lab audit logging and consumer metrics implementation settings for performance comparisons.                              | DONE |
| [INFRA-40](#infra-40) | Add an interactive internal-lab CKC worker dispatcher thread setting for suspend-consumer experiments.                                            | DONE |
| [INFRA-41](#infra-41) | Group demo Helm deployment profiles by environment and keep AWS and internal-lab runners scoped to their own profile directories.                   | DONE |
| [INFRA-42](#infra-42) | Show native Parallel Consumer metrics for both blocking and Reactor-backed Confluent demo profiles in Grafana.                                      | DONE |
| [INFRA-43](#infra-43) | Update internal-lab images incrementally and restart demo stubs only when their image changes.                                                       | DONE |
| [INFRA-44](#infra-44) | Add dedicated Fluent Bit audit ingestion, archive wiring, and fail-fast test orchestration for internal-lab and future EKS runs.                   | DONE |
| [INFRA-45](#infra-45) | Update the internal-lab audit archive and analyzer flow for compact `P/C/F` records, including fresh live-log cleanup before each run.             | DONE |
| [INFRA-46](#infra-46) | Fix internal-lab Redpanda observability and drain-wait scripts so Kafka lag checks work cleanly after the broker migration.                        | DONE |
| [INFRA-47](#infra-47) | Split internal-lab audit archives into completed chunks and analyze audit data incrementally while local lab tests are running.                    | DONE |
| [INFRA-48](#infra-48) | Restore the internal-lab Redpanda CPU dashboard panel using native Redpanda public metrics.                                                       | DONE |
| [INFRA-49](#infra-49) | Clamp the Redpanda CPU dashboard query so public-metrics counter spikes cannot display physically impossible millicore values.                    | DONE |
| [INFRA-50](#infra-50) | Add audit analyzer checks for terminal processing order by partition and by message key.                                                          | DONE |
| [INFRA-51](#infra-51) | Optimize internal-lab audit analyzer memory use and set short rolling retention for load-test Kafka topics.                                      | DONE |
| [INFRA-52](#infra-52) | Use process-exporter CPU metrics for the internal-lab Redpanda dashboard panel to avoid native busy-counter stop spikes.                         | DONE |
| [INFRA-53](#infra-53) | Reduce internal-lab audit analyzer CPU cost and benchmark the changes on real optilab audit chunks.                                             | DONE |
| [INFRA-54](#infra-54) | Restore full per-topic YAML audit summaries while keeping audit analysis off the load-test critical path.                                        | DONE |
| [INFRA-55](#infra-55) | Refactor lab infrastructure entrypoints, AWS runner workflow, Helm ownership, and shared audit analysis assets.                                  | DONE |
| [INFRA-56](#infra-56) | Add audit fairness metrics and telemetry-focused lab profiles for comparing freshness-first processing modes.                                   | DONE |
| [INFRA-57](#infra-57) | Add test-definition chaos steps and simplify internal-lab audit collection around Fluent Bit file output.                                      | DONE |
| [INFRA-58](#infra-58) | Reorganize the internal-lab server runtime layout by responsibility instead of source asset ownership.                                        | DONE |
| [INFRA-59](#infra-59) | Add internal-lab test bundles for running sequential comparison scenarios across deployment profiles.                                        | DONE |
| [INFRA-60](#infra-60) | Add audit freshness gap distributions so lossy processing modes show how many dropped records precede each processed record.                 | DONE |
| [INFRA-61](#infra-61) | Extend internal-lab Prometheus retention so Grafana keeps recent lab metrics for multi-day comparisons.                                      | DONE |
| [INFRA-62](#infra-62) | Remove native Parallel Consumer record metrics from the shared Grafana dashboard.                                                           | DONE |
| [INFRA-63](#infra-63) | Add internal-lab deployment and comparison-bundle support for the `ckc-sync-loom` demo profile.                                           | DONE |
| [INFRA-64](#infra-64) | Show selected application pod CPU and memory series alongside sum and average aggregates in Grafana.                                      | DONE |
| [INFRA-65](#infra-65) | Add internal-lab network and host-service chaos steps for Redis and Kafka resiliency scenarios.                                          | DONE |
| [INFRA-66](#infra-66) | Add a Grafana dashboard variable for toggling event-type metric aggregation.                                                             | DONE |
| [INFRA-67](#infra-67) | Add internal-lab Helm and test-definition support for the `ckc-spring-boot` demo profile.                                               | DONE |
| [INFRA-68](#infra-68) | Add selectable internal-lab Kafka broker implementation and broker CPU observability.                                                   | DONE |
| [INFRA-69](#infra-69) | Add a dynamic internal-lab run planner that computes topics, concurrency, and processing modes from profile and load settings.          | DONE |
| [INFRA-70](#infra-70) | Simplify internal-lab Helm profiles around generated run plans and remove static topic partition settings from legacy overlays.        | DONE |
| [INFRA-71](#infra-71) | Make internal-lab run replica count selectable before dynamic plan generation.                                                          | DONE |
| [INFRA-72](#infra-72) | Make internal-lab demo-stubs replica count selectable per test run.                                                                    | DONE |
| [INFRA-73](#infra-73) | Refine the shared Grafana overview with a common throughput panel and clearer event/command aggregation toggle.                       | DONE |
| [INFRA-74](#infra-74) | Add an internal-lab test definition that steps load upward in ten-percent increments.                                                  | DONE |
| [INFRA-75](#infra-75) | Fix the Grafana event breakdown variable so it exposes only split and aggregated choices.                                             | DONE |
| [INFRA-76](#infra-76) | Add persistent internal-lab pod log collection with Loki and Grafana Explore support.                                                | DONE |
| [INFRA-77](#infra-77) | Move internal-lab single-run and bundle artifacts into a results directory layout.                                                   | DONE |
| [INFRA-78](#infra-78) | Use the selected internal-lab test definition's base TPS instead of reusing stale deployment state.                                  | DONE |
| [INFRA-79](#infra-79) | Add an internal-lab result exporter that packages run and bundle artifacts with Loki logs.                                          | DONE |
| [INFRA-80](#infra-80) | Add a local restore workflow for browsing exported internal-lab Loki logs in Grafana.                                               | DONE |
| [INFRA-81](#infra-81) | Export internal-lab Prometheus metrics and add a one-command restore viewer for metrics and Loki logs.                             | DONE |
| [INFRA-82](#infra-82) | Continue internal-lab bundles after failed tests so negative results stay in bundle summaries and exports.                         | DONE |
| [INFRA-83](#infra-83) | Export result directories with bundle-scoped metrics, restore archives, summaries, and separate audit files.                       | DONE |
| [INFRA-84](#infra-84) | Print a direct Grafana dashboard URL with the exported experiment time range from restore runs.                                    | DONE |
| [INFRA-85](#infra-85) | Replace internal-lab bundles with experiment definitions built from explicit targets and planning latencies.                         | DONE |
| [INFRA-86](#infra-86) | Prebuild Loki restore data during internal-lab result export so local restore starts without log import.                            | DONE |
| [INFRA-87](#infra-87) | Replace the dispatcher experiment with a consumer capacity comparison that includes Confluent Parallel Consumer Reactor and Spring Kafka. | DONE |
| [INFRA-88](#infra-88) | Add experiment target Helm overrides for demo pod JVM and resource tuning.                                                         | DONE |
| [INFRA-89](#infra-89) | Add an internal-lab queue capacity experiment for CKC backpressure and Spring Kafka coroutine-naive comparison.                    | DONE |
| [INFRA-90](#infra-90) | Add Grafana panels for Thread Stats group CPU, allocation, and thread-count metrics. | DONE |
| [INFRA-91](#infra-91) | Apply the Grafana pod filter to Thread Stats dashboard panels. | DONE |
| [INFRA-92](#infra-92) | Restart the internal-lab demo deployment when `update-lab.sh` reloads the demo image. | DONE |
| [INFRA-93](#infra-93) | Improve interactive internal-lab `run-test.sh` defaults for dispatcher and planning-latency selection. | DONE |
| [INFRA-94](#infra-94) | Expose the demo sync JDK HTTP client executor mode in internal-lab run-test and experiments. | DONE |
| [INFRA-95](#infra-95) | Add internal-lab planner and experiment support for the Spring Kafka thread-pool demo profile. | DONE |
| [INFRA-96](#infra-96) | Use one demo Kafka consumer group across internal-lab and AWS observability wiring. | DONE |
| [INFRA-97](#infra-97) | Collect per-pod Thread Stats text snapshots during internal-lab runs. | DONE |
| [INFRA-98](#infra-98) | Make Apache Kafka the default internal-lab broker implementation while keeping Redpanda selectable. | DONE |
| [INFRA-99](#infra-99) | Attach the local Thread Stats Java agent to internal-lab Apache Kafka and add broker thread panels. | DONE |
| [INFRA-100](#infra-100) | Deploy Armeria HTTP-client defaults to optilab and prepare focused one-off comparison experiments. | DONE |
| [INFRA-101](#infra-101) | Add compact detailed and category-stacked Thread Stats dashboard panels. | DONE |
| [INFRA-102](#infra-102) | Replace successful record-age Grafana panels with end-to-end processing latency panels. | DONE |
| [INFRA-103](#infra-103) | Collect demo process context-switch metrics and expose them in the shared Grafana dashboard. | DONE |
| [INFRA-104](#infra-104) | Align application Thread Stats Grafana panels with the unified metric schema. | DONE |
| [INFRA-105](#infra-105) | Isolate application Thread Stats Grafana queries from the Kafka broker agent job. | DONE |
| [INFRA-106](#infra-106) | Generate local human-readable Markdown and SVG reports for completed internal-lab experiments. | DONE |
| [INFRA-107](#infra-107) | Render semantic chaos events and intervals on experiment load-profile timelines. | DONE |
| [INFRA-108](#infra-108) | Wire scaled load-test producer settings and Kafka producer metrics into the internal lab. | DONE |
| [INFRA-109](#infra-109) | Add a focused CKC experiment comparing coroutine worker reserves across fixed and single-carrier virtual-thread dispatchers under large Kafka poll batches. | DONE |
| [INFRA-112](#infra-112) | Store full Thread Stats snapshots as timestamped per-pod diagnostic artifacts during internal-lab runs. | DONE |
| [INFRA-113](#infra-113) | Add scheduled packet captures for application and load-test traffic in local and cloud lab runs. | DONE |
| [INFRA-114](#infra-114) | Analyze Kafka packet captures and compare producer and consumer protocol traffic in experiment reports. | DONE |
| [INFRA-115](#infra-115) | Compare uncompressed and LZ4 Kafka traffic for partition-parallel Spring Kafka and worker-parallel CKC consumers. | DONE |
| [INFRA-116](#infra-116) | Repeat the Kafka compression comparison with random and zero-length telemetry diagnostics payloads. | DONE |
| [INFRA-117](#infra-117) | Allow experiments to inherit, override, or fully define their test configuration and persist the resolved test artifact. | DONE |
| [INFRA-118](#infra-118) | Record actual experiment events and expose them in reports, live Grafana annotations, and restored result bundles. | DONE |
| [INFRA-119](#infra-119) | Add a Spring Kafka experiment sweeping producer linger from 0 to 1000 ms with LZ4 and no compression. | DONE |
| [INFRA-120](#infra-120) | Make Grafana experiment annotations opt-in and replace runtime linger sweeps with fixed five-minute targets. | DONE |
| [INFRA-121](#infra-121) | Publish one informative Grafana annotation at the start of every test run while keeping detailed event annotations optional. | DONE |
| [INFRA-122](#infra-122) | Reduce run-start Grafana annotations to the target values that distinguish experiment runs. | DONE |
| [INFRA-123](#infra-123) | Use explicit run annotation labels and emit only the annotation type as a Grafana tag. | DONE |
| [INFRA-124](#infra-124) | Interleave uncompressed and LZ4 linger targets for adjacent like-for-like comparison. | DONE |
| [INFRA-125](#infra-125) | Add a checkout-local, ephemeral AWS experiment smoke workflow with portable artifacts and verified cleanup. | DONE |
| [INFRA-126](#infra-126) | Share the mature result-bundle pipeline across internal-lab and AWS with environment-aware dashboards and complete cloud telemetry. | DONE |
| [INFRA-127](#infra-127) | Run a 20-minute, 10k/s CKC AWS capacity test on MSK and ElastiCache with a single-thread processing dispatcher. | DONE |
| [INFRA-128](#infra-128) | Unify experiment definitions and orchestration across internal-lab and AWS behind shared environment adapters. | DONE |
| [INFRA-129](#infra-129) | Preserve application startup logs in AWS result bundles and verify expected Loki workload streams. | DONE |
| [INFRA-130](#infra-130) | Sync shared test definitions and SLA profiles into the installed internal lab. | DONE |
| [INFRA-131](#infra-131) | Add a 20-minute AWS 10k/s comparison of single-pod Spring Kafka with JDK HTTP and CKC, using 30% parallelism headroom. | DONE |
| [INFRA-132](#infra-132) | Use explicit Thread Stats categories in the Kafka agent, Grafana dashboards, and experiment reporting. | DONE |
| [INFRA-133](#infra-133) | Define one self-contained experiment contract with canonical resolution and environment capability validation. | DONE |
| [INFRA-134](#infra-134) | Generate environment deployment plans and inspectable infrastructure inputs from canonical experiments. | DONE |
| [INFRA-135](#infra-135) | Run canonical experiments through one shared CLI and explicit internal-lab and AWS lifecycle adapters. | DONE |
| [INFRA-136](#infra-136) | Finalize every experiment into one report, one canonical evidence bundle, and one independent audit archive. | DONE |
| [INFRA-137](#infra-137) | Migrate maintained experiments and remove external workload, acceptance, implementation, and Terraform profile catalogs. | DONE |
| [INFRA-138](#infra-138) | Generate and apply project-owned Kubernetes resources without repository Helm charts. | DONE |
| [INFRA-139](#infra-139) | Share evidence collection and offline restore preparation across internal-lab and AWS. | DONE |
| [INFRA-140](#infra-140) | Remove legacy experiment indirection and direct low-level runner documentation. | DONE |
| [INFRA-141](#infra-141) | Build human-readable, named experiment results and whitelist-based evidence archives. | DONE |
| [INFRA-142](#infra-142) | Reorganize Grafana dashboard groups and split Thread Stats CPU categories into total, user, and system views. | DONE |
| [INFRA-143](#infra-143) | Add a simple 10-minute 5k/s Spring Kafka JDK HTTP versus single-worker fixed CKC comparison. | DONE |
| [INFRA-144](#infra-144) | Clarify Grafana application and Kafka thread panel titles by leading with Total, User, or System. | DONE |
| [INFRA-145](#infra-145) | Simplify canonical experiment YAML into explicit workload topics and target settings. | DONE |
| [INFRA-146](#infra-146) | Replace acceptance evaluation with topic-level evidence metrics. | DONE |
| [INFRA-147](#infra-147) | Redesign the evidence report around one planned timeline and comparison table. | DONE |
| [INFRA-148](#infra-148) | Add topic-level Kafka network evidence from packet captures. | DONE |
| [INFRA-149](#infra-149) | Make fixed CKC comparison use worker parallelism with explicit two-partition topics. | DONE |
| [INFRA-150](#infra-150) | Allow fixed Kafka partitions with worker-only target parallelism. | DONE |
| [INFRA-151](#infra-151) | Use the installed TShark Kafka topic field for packet-capture analysis. | DONE |
| [INFRA-152](#infra-152) | Preserve topic network evidence when TShark returns fragmented topic names. | DONE |
| [INFRA-153](#infra-153) | Persist Kafka topic UUID metadata, recover exact capture topics, and preserve raw diagnostics in evidence bundles. | DONE |
| [INFRA-154](#infra-154) | Consolidate experiment reports into one sectioned HTML comparison table with topic and complete wire-traffic metrics. | DONE |
| [INFRA-155](#infra-155) | Capture resolved environment facts and render the experiment topology in the evidence report. | DONE |
| [INFRA-156](#infra-156) | Show planned stub latency in the experiment report and distinguish it from application handling time. | DONE |
| [INFRA-157](#infra-157) | Add a declared steady-state measurement window and report full-run and windowed evidence. | DONE |
| [INFRA-158](#infra-158) | Present the steady-state measurement window as a planned timeline card. | DONE |
| [INFRA-159](#infra-159) | Render diagnostic steps as planned timeline stages. | DONE |
| [INFRA-160](#infra-160) | Harden windowed evidence semantics and report completeness before rerunning the comparison. | DONE |
| [INFRA-161](#infra-161) | Refine environment topology and baseline-oriented comparison presentation. | DONE |
| [INFRA-162](#infra-162) | Enrich the internal-lab topology with runtime boundaries, observability, icons, and the effective CPU frequency cap. | DONE |
| [INFRA-163](#infra-163) | Add spacing and alignment to the internal-lab environment topology. | DONE |
| [INFRA-164](#infra-164) | Polish environment service identity, icons, and Java runtime evidence. | DONE |
| [INFRA-165](#infra-165) | Refine icon-label alignment and the Redis connector in the environment topology. | DONE |
| [INFRA-166](#infra-166) | Unify header and detail alignment across environment topology cards. | DONE |
| [INFRA-167](#infra-167) | Add topic contracts, ordering evidence, and restrained champion highlighting to experiment reports. | DONE |
| [INFRA-168](#infra-168) | Add Kafka broker CPU to report highlights and soften champion styling. | DONE |
| [INFRA-169](#infra-169) | Split consumer contract headings and audit integrity checks in experiment reports. | DONE |
| [INFRA-170](#infra-170) | Use application-scoped Thread Stats context-switch metrics in dashboards and reports. | DONE |
| [INFRA-171](#infra-171) | Package the latest completed experiment report for lightweight remote download. | DONE |
| [INFRA-172](#infra-172) | Label report metric sources and present effective target and Kafka client configuration before results. | DONE |
| [INFRA-173](#infra-173) | Add a tuned Spring Kafka comparison target while keeping producer batching consistent across targets. | DONE |
| [INFRA-174](#infra-174) | Prepare per-target Kafka batching and concurrency tuning without chaos within topic E2E budgets. | DONE |
| [INFRA-175](#infra-175) | Notify when a report is ready and allow iterative runs to skip evidence and audit archives. | DONE |
| [INFRA-176](#infra-176) | Make steady-state report highlights topic-specific and use direct delivery-result labels. | DONE |
| [INFRA-177](#infra-177) | Refine comparison report structure and prepare lower-latency CKC tuning. | DONE |
| [INFRA-178](#infra-178) | Align steady/full report sections and add per-topic Kafka record compression evidence. | DONE |
| [INFRA-179](#infra-179) | Make Telegram experiment progress notifications concise and visually scannable. | DONE |
| [INFRA-180](#infra-180) | Prepare a two-target 5k/s comparison with all downstream tail latency degraded to 500-2000 ms. | DONE |
| [INFRA-181](#infra-181) | Add a selectable three-node KRaft Kafka cluster and broker-aware failure scenarios to the internal lab. | DONE |
| [INFRA-182](#infra-182) | Configure the internal-lab Kafka cluster shape and resources from the experiment definition. | DONE |
| [INFRA-183](#infra-183) | Separate Kafka Thread Stats endpoints from the load-test metrics port in the internal lab. | DONE |
| [INFRA-184](#infra-184) | Compare CKC and Spring Kafka under identical 2k/s three-broker failover conditions with broker-balanced partition counts. | DONE |
| [INFRA-185](#infra-185) | Compare CKC poll-loop concurrency and partition counts at 2k/s on a three-broker Kafka cluster. | DONE |
| [INFRA-186](#infra-186) | Add Kafka Fetch and Produce request-efficiency evidence to experiment reports. | DONE |
| [INFRA-187](#infra-187) | Add Kafka packet capture to the repeatable internal-lab smoke experiment. | DONE |
| [INFRA-188](#infra-188) | Group Kafka network analysis by named packet capture and topic. | DONE |
| [INFRA-189](#infra-189) | Refine Fetch topic attribution and extend the smoke measurement window. | DONE |
| [INFRA-190](#infra-190) | Unify per-topic Kafka request and wire metrics into one importance-ordered network table. | DONE |
| [INFRA-191](#infra-191) | Show average messages per Kafka record batch before topic compression results. | DONE |
| [INFRA-192](#infra-192) | Refine downstream planning, delivery percentages, and freshness presentation in experiment reports. | DONE |
| [INFRA-193](#infra-193) | Reduce smoke-repeat to one one-minute target with minimal measurement and capture windows. | DONE |
| [INFRA-194](#infra-194) | Strengthen the one-minute smoke with 1k TPS and useful measurement and capture windows. | DONE |
| [INFRA-195](#infra-195) | Reorder Kafka network analysis around batching, protocol behavior, and wire cost. | DONE |
| [INFRA-196](#infra-196) | Add a 20-minute repeated CKC target experiment for measuring internal-lab run-to-run variability. | DONE |
| [INFRA-197](#infra-197) | Refine the experiment report header, goal, and planned HTTP stub presentation. | DONE |
| [INFRA-199](#infra-199) | Carry arbitrary stub latency percentiles through experiment configuration and render them as report cards. | DONE |
| [INFRA-200](#infra-200) | Rename the local smoke experiment, exercise a timed stub degradation, and label its measurement window. | DONE |
| [INFRA-201](#infra-201) | Refine stub cards and resolve inherited percentile values in degradation comparisons. | DONE |
| [INFRA-202](#infra-202) | Finish stalled experiment drains promptly and extend Kafka retention and consumer processing windows. | DONE |
| [INFRA-203](#infra-203) | Add a 2k/s comparison with a five-minute 0.5% minute-long downstream tail window. | DONE |
| [INFRA-204](#infra-204) | Support multiple named measurement windows throughout experiment orchestration and reports. | DONE |
| [INFRA-205](#infra-205) | Add separate baseline and degraded evidence windows to the 2k/s tail-latency comparison. | DONE |
| [INFRA-206](#infra-206) | Add a Prometheus-sized post-degradation measurement window to the internal-lab smoke experiment. | DONE |
| [INFRA-207](#infra-207) | Draw explicit start-to-end range brackets for every duration event on workload timelines. | DONE |
| [INFRA-208](#infra-208) | Restore native CPC metrics and expose shared Kafka consumer client observability. | DONE |
| [INFRA-209](#infra-209) | Refine runtime observability and make the shared Grafana dashboard easier to interpret across environments. | DONE |
| [INFRA-210](#infra-210) | Introduce configurable bootstrap and a non-root runtime for the internal lab. | DONE |
| [INFRA-211](#infra-211) | Add a managed asynchronous experiment lifecycle and scoped CPU performance policy. | DONE |
| [INFRA-212](#infra-212) | Support a configurable two-host internal lab with the application isolated on a worker node. | DONE |
| [INFRA-213](#infra-213) | Fix smoke packet capture and Prometheus export under the non-root runtime. | DONE |
| [INFRA-214](#infra-214) | Unify lifecycle notifications across internal-lab and AWS experiments. | DONE |
| [INFRA-215](#infra-215) | Quiesce internal-lab application workloads after every experiment. | DONE |
| [INFRA-216](#infra-216) | Warm Kafka after broker redeployment without contaminating experiment evidence. | DONE |
| [INFRA-217](#infra-217) | Expose live experiment phases and target progress through the managed status command. | DONE |
| [INFRA-218](#infra-218) | Restore a fast incremental lab update and resolve Thread Stats as a dependency. | DONE |
| [INFRA-219](#infra-219) | Render the resolved two-host internal-lab placement in experiment reports. | DONE |
| [INFRA-220](#infra-220) | Raise the Spring, CKC, and CPC tail-latency comparison workload from 2k/s to 5k/s. | DONE |
| [INFRA-221](#infra-221) | Make managed internal-lab experiment stop an immediate cancellation with guaranteed workload cleanup. | DONE |
| [INFRA-222](#infra-222) | Isolate Kafka warm-up clients, remove its dashboard annotation, and abort experiments when target preparation fails. | DONE |
| [INFRA-223](#infra-223) | Notify Telegram when each experiment target's load generator actually starts. | DONE |
| [INFRA-224](#infra-224) | Retune Spring Kafka partition planning from measured pre-degradation processing latency. | DONE |
| [INFRA-225](#infra-225) | Preserve and validate two-host hardware and link evidence in managed experiment reports. | DONE |
| [INFRA-226](#infra-226) | Quiesce applications before bounded parallel, single-pass audit analysis and reporting. | DONE |
| [INFRA-227](#infra-227) | Release measurement CPU policy early and optimize audit concurrency and bundle creation. | DONE |
| [INFRA-228](#infra-228) | Support per-target application placement and compare single- versus two-host execution. | DONE |
| [INFRA-229](#infra-229) | Make the experiment own Kafka runtime preparation and remove the standalone internal-lab test runner. | DONE |
| [INFRA-230](#infra-230) | Fix Apache Kafka topic readiness parsing on Ubuntu `mawk`. | DONE |
| [INFRA-231](#infra-231) | Retune 10k Spring partitions and CKC telemetry workers from the completed split-host measurements. | DONE |
| [INFRA-232](#infra-232) | Compare one- and two-replica CKC capacity at 10k on same- and split-host placements. | DONE |
| [INFRA-233](#infra-233) | Select free ports automatically when opening portable result bundles. | DONE |
| [INFRA-234](#infra-234) | Preserve valid Loki JSONL while redacting portable result bundles. | DONE |
| [INFRA-235](#infra-235) | Add a two-hour split-host CKC resilience experiment with ten measured chaos episodes. | DONE |
| [INFRA-236](#infra-236) | Bound exact audit-analysis memory and recover the two-hour resilience report. | DONE |
| [INFRA-237](#infra-237) | Make workload-diagram chaos labels describe the affected component, action, and parameters. | DONE |
| [INFRA-238](#infra-238) | Reduce Telegram experiment notification noise and identify the actual environment topology. | DONE |
| [INFRA-239](#infra-239) | Retune the three-broker Kafka failover comparison for 5k on the split-host lab. | DONE |
| [INFRA-240](#infra-240) | Persist and retry internal-lab Telegram notifications across temporary network failures. | DONE |
| [INFRA-241](#infra-241) | Add time-bounded repeating composite chaos sequences with compact report presentation. | DONE |
| [INFRA-242](#infra-242) | Harden observability and drain handling for long replica-churn experiments. | DONE |
| [INFRA-243](#infra-243) | Render repeating chaos sequences as detailed multi-step report cards. | DONE |
| [INFRA-244](#infra-244) | Compare SLA compliance by the relative rate of messages outside the limit. | DONE |
| [INFRA-245](#infra-245) | Add AWS dependency observability for sizing MSK, Redis, load generation, stubs, and application capacity. | DONE |
| [INFRA-246](#infra-246) | Add a fixed-replica AWS CKC sizing experiment at 50,000 messages per second. | DONE |
| [INFRA-247](#infra-247) | Harden AWS runner bootstrap and preserve provisioning failures in session logs. | DONE |
| [INFRA-248](#infra-248) | Stabilize AWS sizing execution, notifications, and cleanup reporting. | DONE |
| [INFRA-249](#infra-249) | Fit the AWS CKC sizing run into the currently proven EC2 capacity. | DONE |
| [INFRA-250](#infra-250) | Correct Amazon MSK CPU collection and idle-ratio utilization reporting. | DONE |
| [INFRA-251](#infra-251) | Make large evidence-bundle Loki imports tolerate restore-time ingestion bursts. | DONE |
| [INFRA-252](#infra-252) | Stream AWS audit chunks to S3 during targets and prefetch them for post-cleanup analysis. | DONE |
| [INFRA-253](#infra-253) | Tune the AWS 50k sizing workload for production-like Kafka batching and fleet cardinality. | DONE |
| [INFRA-254](#infra-254) | Report AWS experiment lifecycle progress through actionable Telegram notifications. | DONE |
| [INFRA-255](#infra-255) | Compare CKC and Spring Kafka at 50k on one fixed production-like AWS lab. | DONE |
| [INFRA-256](#infra-256) | Report long AWS target drain and audit phases and include concrete lab resource types in Telegram. | DONE |
| [INFRA-257](#infra-257) | Harden AWS Spring observability readiness, telemetry capacity, live target progress, and drain completion handling. | DONE |
| [INFRA-258](#infra-258) | Derive the AWS target watchdog from the complete target lifecycle instead of a fixed thirty-minute timeout. | DONE |
| [INFRA-259](#infra-259) | Distribute aggregate load-test TPS and telemetry fleet capacity across physical generator shards. | DONE |
| [INFRA-260](#infra-260) | Split CKC and Spring 50k sizing into independent AWS experiments with implementation-specific MSK capacity. | DONE |
| [INFRA-261](#infra-261) | Remove redundant AWS business-topic provisioning and harden asynchronous MSK topic resets. | DONE |
| [INFRA-262](#infra-262) | Run the internal-lab load generator in Kubernetes with experiment-controlled workload placement and bounded execution threads. | DONE |
| [INFRA-263](#infra-263) | Prepare a Spring Kafka 50k AWS qualification run using the locally proven high-partition generator configuration. | DONE |
| [INFRA-264](#infra-264) | Improve AWS Telegram readability and report runner bootstrap and lab creation progress. | DONE |
| [INFRA-265](#infra-265) | Correct and guard Spring Kafka qualification parallelism with explicit capacity headroom. | DONE |
| [INFRA-266](#infra-266) | Unify experiment measurement-window configuration on the canonical list form. | DONE |
| [INFRA-267](#infra-267) | Harden the Spring 50k qualification with conservative downstream latency and scalable stubs. | DONE |
| [INFRA-268](#infra-268) | Use literal application environment names and make runtime env the final deployment override. | DONE |
| [INFRA-269](#infra-269) | Align the CKC 50k qualification workload with Spring while retaining CKC-sized Kafka topology. | DONE |
| [INFRA-270](#infra-270) | Package the latest completed report across internal-lab and AWS results. | DONE |
| [INFRA-271](#infra-271) | Render a complete and legible AWS environment topology in experiment reports. | DONE |
| [INFRA-272](#infra-272) | Select and download a completed report by its offset from the newest result. | DONE |
| [INFRA-273](#infra-273) | Place the internal-lab load generator inside its actual Kubernetes runtime boundary. | DONE |
| [INFRA-274](#infra-274) | Filter environment-specific report metrics and repair Kubernetes load-generator packet capture. | DONE |
| [INFRA-275](#infra-275) | Compare Spring Kafka latency while scaling consumer parallelism at a fixed 8k workload. | DONE |
| [INFRA-276](#infra-276) | Isolate and autoscale AWS application capacity for a production-like CKC 50k ramp. | DONE |
| [INFRA-277](#infra-277) | Remove the redundant runner-local AWS audit-file fallback. | DONE |
| [INFRA-278](#infra-278) | Remove remaining capacity and autoscaler blockers from the AWS CKC 50k ramp. | DONE |
| [INFRA-279](#infra-279) | Keep the AWS Cluster Autoscaler IAM role prefix within the provider limit. | DONE |
| [INFRA-280](#infra-280) | Use a regular temporary file for the AWS audit-stream write probe. | DONE |
| [INFRA-281](#infra-281) | Stream AWS logs and metrics incrementally and pack two application pods per node. | DONE |
| [INFRA-282](#infra-282) | Clarify experiment report windows, autoscaling ranges, runtime metrics, and resource grouping. | DONE |
| [INFRA-283](#infra-283) | Run Spring topic consumers as independently autoscaled Kubernetes workloads. | DONE |
| [INFRA-284](#infra-284) | Use native KEDA Kafka lag scaling for the Spring production baseline. | DONE |
| [INFRA-285](#infra-285) | Refine the local Spring autoscaling qualification around feasible capacity and recoverable order saturation. | DONE |
| [INFRA-286](#infra-286) | Split evidence-bundle Grafana restore into observable detached start and explicit stop commands. | DONE |
| [INFRA-287](#infra-287) | Permit anonymous Grafana Explore and ad-hoc query editing in restored evidence bundles. | DONE |
| [INFRA-288](#infra-288) | Qualify CKC CPU autoscaling and burstable MSK capacity before the long AWS comparison. | DONE |
| [INFRA-289](#infra-289) | Compact the report load timeline and clarify chaos and measurement annotations. | DONE |
| [INFRA-290](#infra-290) | Prepare a production-like Spring Kafka autoscaling qualification at 50k TPS. | DONE |
| [INFRA-291](#infra-291) | Compare CKC range and round-robin partition assignment across ten fixed replicas on the internal lab. | DONE |
| [INFRA-292](#infra-292) | Run sequential AWS CKC and Spring targets with target-specific MSK sizing, scheduled starts, TLS transport, and cost evidence. | DONE |
| [INFRA-293](#infra-293) | Measure Kafka client network bytes per successfully processed message without TLS packet decryption. | DONE |
| [INFRA-294](#infra-294) | Make Kafka client transport target-specific on dual-transport labs and add a CKC 5k TLS A/B experiment. | DONE |
| [INFRA-295](#infra-295) | Publish continuous Kafka client network counters through Prometheus-native exporter sidecars. | DONE |
| [INFRA-296](#infra-296) | Collect attributable AWS cost evidence for each experiment session. | DONE |
| [INFRA-297](#infra-297) | Prepare a local TLS 5k comparison of Spring, CKC, and single-carrier CKC-sync virtual threads. | DONE |
| [INFRA-298](#infra-298) | Upgrade provisioned MSK experiment definitions to Kafka 4.1 for Standard-broker compatibility and Queue preview support. | DONE |
| [INFRA-299](#infra-299) | Use Serial GC for every experiment JVM. | DONE |
| [INFRA-300](#infra-300) | Forward dash-prefixed application JVM options safely. | DONE |
| [INFRA-301](#infra-301) | Accept equals-form JVM options in the target runner. | DONE |
| [INFRA-302](#infra-302) | Remove fixed-dispatcher settings from the virtual-thread target. | DONE |
| [INFRA-304](#infra-304) | Prepare an hourly TLS AWS 50k qualification and make target MSK downscales recreate the broker. | DONE |
| [INFRA-306](#infra-306) | Enable TLS for KEDA Kafka lag scaling and prepare an unaligned Spring-only AWS requalification. | DONE |
| [INFRA-307](#infra-307) | Refine experiment report topology and target configuration for readable AWS and local comparisons. | DONE |
| [INFRA-308](#infra-308) | Prepare short and long AWS qualifications with refreshable SSO credentials. | DONE |
| [INFRA-309](#infra-309) | Qualify the single-pod 50k fleet-telemetry generator on the local TLS lab. | DONE |
| [INFRA-310](#infra-310) | Keep the complete internal-lab image set available during partial rebuilds. | DONE |
| [INFRA-311](#infra-311) | Upgrade AWS experiments from EKS 1.33 extended support to EKS 1.35. | DONE |
| [INFRA-312](#infra-312) | Refine the single-node internal-lab report topology. | DONE |
| [INFRA-313](#infra-313) | Preserve metrics across AWS targets and evaluate CKC total-CPU autoscaling. | DONE |
| [INFRA-314](#infra-314) | Add a short fixed-resource internal-lab load-step experiment. | DONE |
| [INFRA-315](#infra-315) | Synchronize internal-lab node clocks and guard cross-node E2E evidence. | DONE |
| [INFRA-316](#infra-316) | Add a triangular 10k autoscaling experiment for the internal lab. | DONE |
| [INFRA-317](#infra-317) | Classify lifecycle handoff reprocessing separately from conflicting audit outcomes. | DONE |
| [INFRA-318](#infra-318) | Focus the triangular autoscaling experiment on one target with a five-minute plateau. | DONE |
| [INFRA-319](#infra-319) | Preserve stable pod identities in Grafana legends during replica-count changes. | DONE |
| [INFRA-320](#infra-320) | Add internal-lab node and per-core CPU/network observability. | DONE |
| [INFRA-321](#infra-321) | Capture Redis resource evidence from the running container without changing its configured capacity. | DONE |
| [INFRA-322](#infra-322) | Raise fixed internal-lab Redis capacity with explicit runtime headroom. | DONE |
| [INFRA-323](#infra-323) | Add an autonomous warm-up Kafka image with topic reconciliation and recovery. | DONE |
| [INFRA-324](#infra-324) | Port and tune the GLOBAL-4 sequential scale-up warm-up experiment for protocol v6. | DONE |
| [INFRA-325](#infra-325) | Replace continuous warm-up topic reconciliation with one-shot container bootstrap. | DONE |
| [INFRA-326](#infra-326) | Compare a three-minute quadratic shared-partition warm-up with an otherwise identical cold scale-up. | DONE |
| [INFRA-327](#infra-327) | Compare staged-step and direct-linear two-minute warm-up profiles to 300/s. | DONE |
| [INFRA-328](#infra-328) | Add the previously successful linear 1-to-100 warm-up as a control target. | DONE |
| [INFRA-329](#infra-329) | Rerun the linear 1-to-100 warm-up reference after parallel result delivery. | DONE |
| [INFRA-330](#infra-330) | Compare cold, staged, and linear warm-up profiles with controller-hosted stubs and delayed scale-up. | DONE |
| [INFRA-331](#infra-331) | Compare a cold start with linear warm-up profiles during a 20k scale-up. | DONE |
| [INFRA-332](#infra-332) | Keep internal-lab stubs running and prewarmed across experiment targets and runs. | DONE |
| [INFRA-333](#infra-333) | Prewarm the optional warm-up Kafka broker before exposing transport readiness. | DONE |
| [INFRA-334](#infra-334) | Expose warm-up service threads separately in thread stats and experiment dashboards. | DONE |
| [INFRA-335](#infra-335) | Compare cold and two-stage warm-up during sequential one-to-four pod scaling at 22k TPS. | DONE |
| [INFRA-336](#infra-336) | Repeat the sequential cold-versus-warm comparison at a stable 20k TPS peak. | DONE |
| [INFRA-350](#infra-350) | Expose headless logical stub services and configure lab URLs for pod-aware request distribution. | DONE |
| [INFRA-351](#infra-351) | Keep ClusterIP stub routing for JDK HTTP clients in lab experiments. | DONE |
| [INFRA-352](#infra-352) | Observe application warm-up and include dedicated Kafka in experiment resource budgets. | DONE |
| [INFRA-353](#infra-353) | Deploy dedicated Warmup Kafka only for eligible targets and lower its 20k A/B CPU request. | DONE |
| [INFRA-354](#infra-354) | Align internal-lab tests with ownership handoff and scheduled load notifications. | DONE |
| [INFRA-355](#infra-355) | Simplify internal-lab topology and show dedicated Warmup Kafka placement. | DONE |
| [INFRA-356](#infra-356) | Show configured application warm-up settings for each report target. | DONE |
| [INFRA-357](#infra-357) | Summarize target warm-up and list load profiles under their Kafka topics. | DONE |
| [INFRA-358](#infra-358) | Show shared warm-up profiles once and place differing profiles at the end of each topic. | DONE |
| [INFRA-359](#infra-359) | Highlight configuration rows that differ across report targets. | DONE |
| [INFRA-360](#infra-360) | Bold only the target values in differing configuration rows. | DONE |
| [INFRA-361](#infra-361) | Compare five warm-up quota profiles during sequential scale-up at 20k TPS. | DONE |
| [INFRA-362](#infra-362) | Queue internal-lab experiments for sequential managed execution. | DONE |
| [INFRA-363](#infra-363) | Configure a separate internal-lab Redis endpoint address. | DONE |
| [INFRA-364](#infra-364) | Select pods by creation order in chaos actions. | DONE |
| [INFRA-365](#infra-365) | Define four independent warm-up chaos experiments. | DONE |
| [INFRA-366](#infra-366) | Package coordinated shutdown for temporary warm-up Kafka and verify it on optilab. | DONE |
| [INFRA-367](#infra-367) | Set a limit of 200 in-flight warm-up delegations in the optilab recipient-loss experiment. | DONE |
| [INFRA-368](#infra-368) | Limit in-flight warm-up delegations in all enabled experiment profiles. | DONE |
| [INFRA-369](#infra-369) | Qualify Spring Boot starter warm-up and compare cold and warm scaling at 20k TPS. | DONE |
| [INFRA-370](#infra-370) | Show completed offsets and holes together in CKC Runtime. | DONE |
| [INFRA-371](#infra-371) | Add audit-derived throughput, rolling E2E latency, and latency episodes to experiment reports. | DONE |
| [INFRA-372](#infra-372) | Render a per-target SVG timeline for experiment results. | DONE |
| [INFRA-373](#infra-373) | Restructure experiment reports around comparable highlights and portable evidence. | DONE |
| [INFRA-374](#infra-374) | Compact the planned load diagram and align its typography with the topology. | DONE |
| [INFRA-375](#infra-375) | Group the results timeline into panels and identify each metric source. | DONE |
| [INFRA-376](#infra-376) | Indent the per-topic E2E breakdown in report Highlights. | DONE |
| [INFRA-377](#infra-377) | Align the pod scale with peak throughput before load decreases. | DONE |
| [INFRA-378](#infra-378) | Show adaptive p99 on low-traffic sections of results timelines. | DONE |
| [INFRA-379](#infra-379) | Restore the controller CPU policy before audit analysis. | DONE |
| [INFRA-380](#infra-380) | Run the single-host internal lab from a repository checkout. | DONE |
| [INFRA-381](#infra-381) | Build and publish changed internal-lab images to the local registry. | DONE |
| [INFRA-382](#infra-382) | Record experiment and image provenance in internal-lab results. | DONE |
| [INFRA-383](#infra-383) | Add a worker to an existing checkout lab through setup. | DONE |
| [INFRA-384](#infra-384) | Capture hardware snapshots independently of experiment runs. | DONE |
| [INFRA-385](#infra-385) | Fix lab CLI startup on a clean Ubuntu checkout. | DONE |
| [INFRA-386](#infra-386) | Fix Kafka Thread Stats startup with the Maven Central agent. | DONE |
| [INFRA-387](#infra-387) | Configure kubectl for the checkout lab operator. | DONE |
| [INFRA-388](#infra-388) | Wait for Linux CPU policy changes during lab setup and runs. | DONE |
| [INFRA-389](#infra-389) | Use registry image bindings during checkout target preparation. | DONE |
| [INFRA-390](#infra-390) | Compare Spring on M7g and CKC with traffic warm-up on T3 in one hourly AWS 50k experiment. | DONE |
| [INFRA-391](#infra-391) | Split the AWS Spring baseline load generator across two pods. | DONE |
| [INFRA-392](#infra-392) | Scale AWS CKC by Thread Stats CPU excluding native JIT. | DONE |
| [INFRA-393](#infra-393) | Include shared stub logs in AWS telemetry evidence. | DONE |
| [INFRA-394](#infra-394) | Prepare a 30-minute CKC-only AWS 50k test with native CPU HPA. | DONE |
| [INFRA-395](#infra-395) | Preserve historical metrics when restoring evidence. | DONE |
| [INFRA-396](#infra-396) | Support a dedicated ARM warm-up Kafka broker in AWS. | DONE |
| [INFRA-397](#infra-397) | Compare MSK and dedicated EKS warm-up placement in an AWS CKC 50k test. | DONE |
| [INFRA-398](#infra-398) | Prepare an AWS Spring and CKC autoscaling shakedown at 50k. | DONE |
| [INFRA-399](#infra-399) | Compare CKC autoscaling at 55% and 75% Thread Stats CPU on AWS. | DONE |
| [INFRA-400](#infra-400) | Document and pin the public Evidence Bundle restore images. | DONE |
| [INFRA-401](#infra-401) | Build a native Loki snapshot for faster Evidence Bundle restore. | DONE |
| [INFRA-402](#infra-402) | Fix AWS report topology and warm-up Kafka attribution. | DONE |
| [INFRA-403](#infra-403) | Fix ordering checks for audit windows and flag violations in reports. | DONE |
| [INFRA-404](#infra-404) | Show Spring stale-record drops in experiment reports. | DONE |
| [INFRA-405](#infra-405) | Compare four Spring Kafka listener processing models. | DONE |
| [INFRA-406](#infra-406) | Resolve checkout image bases with Dockerfile platform flags. | DONE |
| [INFRA-407](#infra-407) | Correct false dips in cAdvisor CPU and network rates on Grafana dashboards. | DONE |
| [INFRA-408](#infra-408) | Simplify the Grafana experiment overview and expose application autoscaling signals and targets. | DONE |
| [INFRA-409](#infra-409) | Prevent false gaps in AWS Grafana cAdvisor metrics and evidence bundles. | DONE |
| [INFRA-410](#infra-410) | Consolidate identical workload image provenance in experiment reports. | DONE |
| [INFRA-411](#infra-411) | Tune local CKC autoscaling and audit the Spring Kafka listener comparison. | DONE |
| [INFRA-412](#infra-412) | Refine the local 10k autoscaling comparison and use HPA as its baseline. | DONE |
| [INFRA-413](#infra-413) | Simplify experiment report charts and add Git tags to provenance. | DONE |
| [INFRA-414](#infra-414) | Restore partition listeners with a worker pool and tune the Spring Kafka comparison for 10k TPS. | DONE |
| [INFRA-415](#infra-415) | Compact the experiment navigation panel in Grafana result bundles. | DONE |
| [INFRA-416](#infra-416) | Match Grafana annotation tags, markers, and target badge colors. | DONE |
| [INFRA-417](#infra-417) | Show compact autoscaling summaries and expandable settings in experiment reports. | DONE |
| [INFRA-418](#infra-418) | Enable library warm-up DEBUG logs for experiment diagnostics. | DONE |
| [INFRA-419](#infra-419) | Upgrade Thread Stats and collect warm-up Kafka broker thread metrics. | DONE |
| [INFRA-420](#infra-420) | Pin Kafka brokers to G1 and configure Thread Stats 0.5.0. | DONE |
| [INFRA-421](#infra-421) | Unify Grafana Thread Stats panels for application and Kafka JVMs. | DONE |
| [INFRA-422](#infra-422) | Set the local HPA versus KEDA no-JIT comparison to 8,000 base TPS. | DONE |
| [INFRA-423](#infra-423) | Set Spring Kafka comparison to 8,000 TPS and size the load-generator heap. | DONE |
| [INFRA-424](#infra-424) | Include checkout lab results in the latest report download. | DONE |
| [INFRA-425](#infra-425) | Redesign experiment result charts and SLA analysis. | DONE |
| [INFRA-426](#infra-426) | Add a full-CPU KEDA control and measure the end of the load plateau. | DONE |
| [INFRA-427](#infra-427) | Remove warm-up suffixes from results timeline target headings. | DONE |
| [INFRA-428](#infra-428) | Rename the local Thread Stats autoscaling experiment to reflect its 8,000 TPS peak. | DONE |
| [INFRA-429](#infra-429) | Upgrade Grafana and scope dashboard filters to sections. | DONE |
| [INFRA-430](#infra-430) | Make experiment report charts and delivery measurements comparable. | DONE |
| [INFRA-431](#infra-431) | Add a local KEDA control experiment with a 60-second CPU rate window. | DONE |
| [INFRA-432](#infra-432) | Raise the local KEDA control experiment to 9,000 TPS and rename it. | DONE |
| [INFRA-433](#infra-433) | Add a local 9,000 TPS KEDA experiment with a linear ramp. | DONE |
| [INFRA-434](#infra-434) | Set the linear autoscaling comparison to 8,000 TPS and restore the HPA baseline. | DONE |
| [INFRA-435](#infra-435) | Show delay beyond the topic E2E target in histograms and measurement tables. | DONE |
| [INFRA-436](#infra-436) | Clarify HPA and KEDA roles in experiment reports. | DONE |
| [INFRA-437](#infra-437) | Align HPA scaling behavior across Thread Stats autoscaling targets. | DONE |
| [INFRA-438](#infra-438) | Add full experiment names and redesign the experiment report header. | DONE |
| [INFRA-439](#infra-439) | Compare Spring Kafka and CKC autoscaling under an HTTP downstream slowdown at 3,000 TPS. | DONE |
| [INFRA-440](#infra-440) | Separate delivery losses from remaining messages after drain timeout. | DONE |
| [INFRA-441](#infra-441) | Show actual chaos intervals with compact cards in experiment timelines. | DONE |
| [INFRA-442](#infra-442) | Combine independent KEDA CPU signals and handle missing metrics. | DONE |
| [INFRA-443](#infra-443) | Compare four autoscaling strategies under HTTP slowdown at 3,000 TPS after Spring Kafka calibration. | IN_PROGRESS |
| [INFRA-444](#infra-444) | Combine per-topic Thread Stats CPU signals with Kafka lag in KEDA and reports. | DONE |
| [INFRA-445](#infra-445) | Exclude pod startup from KEDA Thread Stats CPU signals. | DONE |
| [INFRA-446](#infra-446) | Use adaptive readiness probes in experiment deployments. | DONE |
| [INFRA-449](#infra-449) | Support Thread Stats JIT categories in Kafka, autoscaling, and experiment reports. | DONE |
| [INFRA-450](#infra-450) | Visualize Kafka ingress and consumer lag by partition in Grafana. | DONE |
| [INFRA-451](#infra-451) | Prepare the four-target CKC autoscaling comparison with Thread Stats 0.7.0 at 8,000 TPS. | DONE |
| [GLOBAL-1](#global-1) | Shorten repository module names to `ckc-*` while preserving full published artifact names.                                              | DONE |
| [GLOBAL-2](#global-2) | Separate production modules from demo, demo infrastructure, and experiment code in the repository layout.                                | DONE |
| [GLOBAL-5](#global-5) | Implement real-traffic warm-up through shared single-partition Kafka topics with isolated recipient sessions and multi-session donors. | IN_PROGRESS |
| [DOC-1](#doc-1) | Add a documentation task scope for repository documentation, task history, working rules, and project notes. | DONE |
| [DOC-2](#doc-2) | Expand `TASKS.md` with linked task entries and retrospective implementation notes restored from git history and code changes. | DONE |
| [DOC-3](#doc-3) | Add the initial OSS README with positioning, related projects, and alternative comparison boundaries. | DONE |
| [DOC-4](#doc-4) | Refine the `ckc-micrometer` README wording around ConsumerMetrics, tag customization, filtering, and histograms. | DONE |
| [DOC-5](#doc-5) | Remove the alternatives and related-projects section from the main README while OSS positioning is still being refined. | DONE |
| [DOC-6](#doc-6) | Update the main README module list so it matches the current repository modules. | DONE |
| [DOC-7](#doc-7) | Document the fixed-frequency CPU equivalence of the two internal-lab nodes. | DONE |
| [DOC-8](#doc-8) | Document replay after failures and the scope of ordered at-least-once processing guarantees. | DONE |
| [DOC-9](#doc-9) | Close the remaining stale in-progress entries in the repository task tracker. | DONE |
| [DOC-11](#doc-11) | Define the GLOBAL-5 shared-partition warm-up protocol, participant state machines, transfer map, and child-task plan. | DONE |
| [DOC-12](#doc-12) | Create the public experiment registry. | DONE |
| [DOC-13](#doc-13) | Set up local development and production builds for the Zensical website. | DONE |
| [DOC-14](#doc-14) | Define the CKC website visual design and local component gallery. | DONE |
| [DOC-15](#doc-15) | Build the project homepage, navigation and site search. | DONE |
| [DOC-16](#doc-16) | Define the experiment publication model, schemas and examples. | DONE |
| [DOC-17](#doc-17) | Generate and validate the experiment registry from publication directories. | DONE |
| [DOC-18](#doc-18) | Build a searchable, filterable catalog of published experiments. | DONE |
| [DOC-19](#doc-19) | Build the experiment analysis page. | DONE |
| [DOC-20](#doc-20) | Integrate generated experiment reports into the website. | DONE |
| [DOC-21](#doc-21) | Prepare the Thread Stats autoscaling experiment for publication. | DONE |
| [DOC-22](#doc-22) | Add an interactive inline illustration viewer for analyses and reports. | DONE |
| [DOC-23](#doc-23) | Support adaptive publication illustrations by available width and color scheme. | DONE |
| [DOC-24](#doc-24) | Keep illustration framing outside the scrollable image and use clean Grafana panels. | DONE |
| [DOC-25](#doc-25) | Adapt the Thread Stats publication for mobile and dark themes. | DONE |
| [DOC-26](#doc-26) | Support light and dark palettes in generated and published report SVGs. | DONE |
| [DOC-27](#doc-27) | Remove the migrated CKC website from the library repository. | DONE |

## Task Details

<a id="core-1"></a>
### CORE-1 - Implement `OffsetTracker`, tests, and JMH benchmarks

_Date: 2025-12-28_

Implemented the first offset tracking abstraction in the core module.
The task added the production `OffsetTracker` plus reference and candidate implementations used to compare behavior and performance.
Coverage was built around shared test fixtures, and JMH benchmarks were added for single-threaded and concurrent offset tracking scenarios.

<a id="core-2"></a>
### CORE-2 - Move experiment candidates and benchmarks into `ckc-experiments`

_Date: 2025-12-29_

Moved non-production offset tracker variants, their tests, and JMH benchmarks out of the core module.
The core module kept the production tracker and its focused tests, while experimental candidates moved into a dedicated experiments module.
Gradle settings and module build files were updated so benchmark and experiment code no longer shaped the library runtime surface.

<a id="core-3"></a>
### CORE-3 - Increase `OffsetTracker` coverage and refactor experiments

_Date: 2026-01-01_

Expanded `OffsetTracker` testing to cover the production behavior more completely through shared fixtures.
The experiments package layout was cleaned up so benchmark and candidate tracker code lived under explicit experiment namespaces.
The experiments README was updated to document the purpose of the module and the offset tracker variants it contains.

<a id="core-4"></a>
### CORE-4 - Make `OffsetTracker` internal and clean up experiments

_Date: 2026-01-11_

Changed `OffsetTracker` from public API candidate to an internal implementation detail of the library.
Experiment code and tests were adjusted around that boundary so alternate trackers remained available for comparison without leaking into the public contract.
This matched the pre-release API stance: keep implementation pieces movable until the consumer API stabilized.

<a id="core-5"></a>
### CORE-5 - Implement `ConsumerPollLoop` and partition runtime pieces

_Date: 2026-03-17_

Introduced the initial task tracker and then built the lower-level consumer runtime pieces over several commits.
The work added consumer configuration types, overflow strategy support, partition state management, and a lock-free partition registry.
`ConsumerPollLoop` was implemented with tests for backpressure and lossy delivery flows, giving the later public consumer a tested runtime core.

<a id="core-6"></a>
### CORE-6 - Implement `CoroutinesKafkaConsumer` and builder API

_Date: 2026-03-22_

Added the public coroutine consumer facade and builder-oriented configuration surface.
The implementation connected deserializer factories, record processors, retry policy, config adaptation, and the poll loop into one usable API.
Unit tests were added around the builder, consumer facade, deserialization path, record processing, and supporting fixtures.

<a id="core-7"></a>
### CORE-7 - Refactor internals around `DeliveryStrategy`

_Date: 2026-03-23_

Renamed the earlier overflow terminology to delivery-oriented naming and replaced throttling/lossy concepts with clearer strategy names.
The refactor touched config adaptation, poll loop behavior, builder options, record processing, and tests.
This reduced mode-specific naming noise before telemetry and metrics were layered into the runtime.

<a id="core-8"></a>
### CORE-8 - Add consumer telemetry API

_Date: 2026-03-23_

Introduced a library-level telemetry hook that could observe polling and processing without binding core to a metrics backend.
The telemetry interface was wired through `ConsumerPollLoop`, `RecordProcessor`, `CoroutinesKafkaConsumer`, and the builder.
Tests and telemetry fixtures were added so later Micrometer integration could be implemented against a stable internal event model.

<a id="core-9"></a>
### CORE-9 - Add Kafka integration tests and Micrometer adapter

_Date: 2026-03-24_

Added integration testing against a real Kafka broker to exercise consumer behavior beyond unit-level poll loop simulations.
The tests strengthened coverage around end-to-end consumption, commit behavior, retry behavior, and rebalance-sensitive paths.
The task also introduced the first Micrometer adapter module and tests, proving the telemetry API could be exported as backend metrics.

<a id="demo-1"></a>
### DEMO-1 - Add Spring Boot demo application and local environment

_Date: 2026-03-26_

Created the demo application and shared protobuf contracts for order lifecycle and cauldron telemetry events.
The demo added CKC and Spring Kafka consumer profiles, Redis-backed state, an ETA model client, Prometheus metrics, and an order query API.
The local docker-compose environment supplied Kafka, Redis, and the model stub needed to compare consumer implementations locally.

<a id="demo-2"></a>
### DEMO-2 - Add demo and contracts README files

_Date: 2026-03-26_

Documented the demo application module and the shared contracts module.
The README updates explained how the demo pieces fit together and how generated protobuf contracts are shared by producers and consumers.
This made the demo usable without reading the full Spring Boot and Gradle configuration first.

<a id="demo-3"></a>
### DEMO-3 - Add local observability and load-test stub profile

_Date: 2026-03-27_

Extended the local environment with Prometheus and Grafana provisioning.
A CKC overview dashboard was added alongside Prometheus scrape configuration and a load-test-oriented WireMock mapping.
The demo configuration and README were updated so local failure visibility and observability setup were part of the normal demo workflow.

<a id="demo-4"></a>
### DEMO-4 - Add initial load-test generator module

_Date: 2026-03-27_

Added the first load-test generator module with its own Gradle build and README.
The module generated lifecycle and telemetry traffic using a scenario parser, state machine, traffic generator, shard context, and Kafka producers.
Tests covered scenario parsing, lifecycle state transitions, and shard behavior, while the demo app gained environment-driven Kafka enablement.

<a id="demo-5"></a>
### DEMO-5 - Rename load-test module to `ckc-demo-load-test`

_Date: 2026-03-27_

Renamed the load-test module so demo-related modules followed the same explicit naming pattern.
Gradle settings, module paths, source layout, tests, and README references were moved under the demo load-test name.
The change prepared the repository for additional demo-side support services without ambiguous module ownership.

<a id="demo-6"></a>
### DEMO-6 - Replace WireMock with `demo-stubs` service

_Date: 2026-03-27_

Added a dedicated lightweight `demo-stubs` Spring Boot service to replace the local WireMock ETA stub.
The service exposed configurable `/eta` behavior with delay sampling, latency profiles, Docker packaging, and tests.
Local environment wiring and demo documentation were updated so resiliency testing used the same service shape locally and in future lab setups.

<a id="demo-7"></a>
### DEMO-7 - Update demo logic

_Date: 2026-04-23_

Reworked demo business logic after the first local and lab-oriented usage.
The changes focused on the demo domain flow around order state, ETA recalculation, model normalization, and consumer behavior.
The task made the sample application more representative for later load and resiliency tests, even though the commit messages were intentionally broad.

<a id="infra-1"></a>
### INFRA-1 - Add AWS runner and load-lab scaffolding

_Date: 2026-04-23_

Added the first AWS-oriented load lab and runner infrastructure.
The task introduced Terraform, runner scripts, ECR support, observability bootstrap pieces, and command wrappers for Linux and Windows.
It gave the project a reproducible cloud path for building images, creating a runner, deploying a lab, running tests, and tearing the setup down.

<a id="core-10"></a>
### CORE-10 - Harden Micrometer telemetry tag customization

_Date: 2026-04-27_

Hardened Micrometer tag handling by introducing a shared record tag schema.
The adapter bound tag values per consumer and added fallback labels that are safe for Prometheus-style metric storage.
Tests were updated to cover customized tags and missing-label behavior, reducing the risk of metric cardinality or label-shape surprises.

<a id="demo-8"></a>
### DEMO-8 - Add load-test publish diagnostics

_Date: 2026-04-27_

Added publish-side diagnostics to the demo load-test producer path.
The generator began exposing producer acknowledgements, failures, and heartbeat-style progress through stdout-friendly diagnostics.
This made AWS smoke runs debuggable even when relying on collected process output instead of normal application logs.

<a id="infra-2"></a>
### INFRA-2 - Restructure AWS and shared observability assets

_Date: 2026-04-29_

Reorganized early AWS lab assets into a clearer infrastructure layout.
The diff moved shared Grafana, Prometheus, Helm, Terraform, runner, and test-definition files toward the structure used by later local and AWS labs.
Packaging scripts and Docker build files for demo services were aligned so the same service images could be reused across environments.

<a id="infra-3"></a>
### INFRA-3 - Split lab lifecycle from test-run orchestration

_Date: 2026-04-29_

Separated environment lifecycle operations from test execution orchestration.
The infrastructure moved app and stub deployment into Helm profiles, added an MSK-backed minimal lab profile, and revised runner wiring.
The AWS setup shifted toward a public-subnet, SSM-only runner design without NAT, lowering lab complexity while keeping remote control available.

<a id="core-11"></a>
### CORE-11 - Refactor telemetry naming toward metrics abstractions

_Date: 2026-04-29_

Renamed and reshaped consumer telemetry abstractions into metrics-oriented contracts.
Core code, tests, and the Micrometer module were updated around `ConsumerMetrics` naming and responsibilities.
This provided a cleaner base for runtime counters, gauges, and timing measurements added in the following task.

<a id="core-12"></a>
### CORE-12 - Expand consumer metrics coverage

_Date: 2026-04-29_

Added broader runtime metric coverage for consumer behavior.
The changes introduced runtime stats and additional measurements while reducing metric cardinality where raw record-level labels were too expensive.
Core tests and Micrometer tests were updated to validate the new metric surface before dashboards were revised against it.

<a id="core-13"></a>
### CORE-13 - Add OffsetTracker capacity metric

_Date: 2026-05-12_

Expose OffsetTracker ring bit capacity as a per-partition gauge.
Wire the value through the existing consumer metrics surface so Micrometer can export it with topic and partition labels.
Add focused tests around the reported capacity and gauge lifecycle.

<a id="core-14"></a>
### CORE-14 - Expand offset metrics

_Date: 2026-05-13_

Track how many offset positions each explicit commit attempt advances across committed partitions.
Expose that advancement through the existing consumer metrics event and Micrometer summary surface.
Keep the metric tied to commit success labels so failed and successful attempts can be inspected separately.

<a id="core-15"></a>
### CORE-15 - Align default commit interval

_Date: 2026-05-14_

Reduce the default CKC backpressure commit interval from 60 seconds to 5 seconds.
Keep the default aligned with Kafka's `auto.commit.interval.ms` default while preserving explicit CKC manual commit configuration.
Update test helpers so core tests inherit the same default interval as the public builder.

<a id="core-16"></a>
### CORE-16 - Prototype OffsetTracker metadata compression

_Date: 2026-05-18_

Prototype compact encodings for processed-but-not-committed offset bitsets in the experiments module.
Compare raw bitset storage with custom RLE variants before selecting a metadata payload format for core.
Document the experiment intent and JMH workflow so compression candidates can be evaluated reproducibly.

<a id="core-17"></a>
### CORE-17 - Add OffsetTracker snapshot metadata encoding

_Date: 2026-05-18_

Add an internal OffsetTracker snapshot representation for the tracker ring state.
Introduce a focused offset tracker snapshot serializer using raw storage for small payloads and zstd for larger snapshots.
Restore OffsetTracker state from decoded snapshots while keeping compression outside the tracker lock.
Move direct offset tracking, snapshot serialization, and offset contract tests into `avh.ckc.core.offset`.

<a id="core-18"></a>
### CORE-18 - Use OffsetTracker commit metadata

_Date: 2026-05-19_

Commit OffsetTracker snapshots in Kafka offset metadata for backpressure consumers.
Restore partition trackers from committed metadata during assignment when metadata is available.
Skip records that were already processed according to restored tracker state.
Cover the behavior with unit and Kafka integration tests.

<a id="core-19"></a>
### CORE-19 - Refactor core package layout

_Date: 2026-05-20_

Split the core module package layout by responsibility while keeping the root package focused on the primary consumer API.
Move metrics, partition state, processing, Kafka plumbing, and poll-loop internals in small reviewable steps.
Keep each migration step isolated so imports, tests, and public package choices can be reviewed before committing.

<a id="core-20"></a>
### CORE-20 - Split current processing runtimes

_Date: 2026-05-21_

Renamed the public processing enum from delivery-oriented terminology to `ProcessingMode`.
The existing backpressure and lossy modes became `AT_LEAST_ONCE_NO_ORDERING` and `FRESHNESS_FIRST_DROP_OLDEST`.
The current channel-backed implementation was renamed to `UnorderedRecordProcessingRuntime`, with mode-specific overflow behavior selected at runtime creation.
Future ordered and keyed freshness modes will be added with their dedicated runtime implementations in follow-up tasks.

<a id="core-21"></a>
### CORE-21 - Add freshness-first drop metrics

_Date: 2026-05-22_

Add observability for records intentionally discarded by freshness-first processing.
Pinned down channel overflow behavior with a focused test before wiring production metrics.
Added `ConsumerMetrics.onRecordDropped` and a Micrometer `ckc.record.dropped` counter tagged by topic.
Split unordered runtime implementations so freshness-first owns drop accounting while shutdown and cancellation cleanup stay separate from intentional drops.

<a id="core-22"></a>
### CORE-22 - Move deserialization under processing

_Date: 2026-05-22_

Moved deserialization support into the processing package hierarchy.
The package layout now reflects the runtime model: poll loops fetch raw Kafka records, while processing workers deserialize keys and values before invoking handlers.
Updated imports across core runtime, processor, fixtures, and tests.
Also documented the pre-release API stance in `AGENTS.md` so package and class names can be reshaped while the library has no published release.

<a id="core-23"></a>
### CORE-23 - Reorganize polling state packages

_Date: 2026-05-22_

Moved partition and offset-tracking internals under the polling package hierarchy.
Renamed the raw Kafka consumer config adapter to `KafkaConsumerConfigAdapter` and moved it to the Kafka package so it is not confused with CKC library configuration.
Updated core runtime, polling, processing, test fixtures, and focused tests without changing behavior.

<a id="core-24"></a>
### CORE-24 - Add bounded ordered processing modes

_Date: 2026-05-22_

Implement at-least-once ordered processing modes backed by a shared bounded runtime.
Support ordering by raw Kafka key and by Kafka topic partition while preserving parallelism across independent ordering keys.
Keep all accepted records under one bounded admission budget so backpressure reaches the poll loop without hidden per-key unbounded queues.
Covered same-key ordering, partition ordering, cross-key parallelism, factory wiring, and admission backpressure with focused core tests.

<a id="core-25"></a>
### CORE-25 - Use Kafka poll-loop deserialization

_Date: 2026-05-30_

Delegate key and value deserialization to the standard Kafka consumer poll path.
Remove the custom worker-side deserialization pipeline and its per-record dispatcher handoff.
Pass typed records through bounded processing runtimes while preserving backpressure, ordering, and offset tracking.
Remove obsolete demo dispatcher settings, environment wiring, and documentation.

<a id="infra-4"></a>
### INFRA-4 - Revise Grafana dashboards for consumer metrics

_Date: 2026-04-29_

Updated the Grafana overview dashboard to match the renamed and expanded consumer metrics.
Panels were added or revised for runtime observability, including consumer activity and worker-oriented views.
This brought local and lab dashboards back in sync with the metrics emitted by the core and Micrometer modules.

<a id="infra-5"></a>
### INFRA-5 - Share Kubernetes test assets and add local k8s baseline

_Date: 2026-04-30_

Shared Helm charts, Grafana dashboards, and test definitions between AWS and local Kubernetes environments.
Added local Kubernetes smoke orchestration and baseline test assets so the same demo workloads could run outside AWS.
Prometheus and Grafana wiring gained topic-level visibility, improving the ability to compare app metrics with Kafka-side behavior.

<a id="infra-6"></a>
### INFRA-6 - Add AWS remote-write observability

_Date: 2026-04-30_

Added remote-write observability for AWS lab runs so metrics could survive lab teardown.
The runner gained Prometheus configuration templates, compose wiring, and scripts that capture pod-aware metrics on the runner.
AWS docs and Terraform outputs were updated to explain the new observability flow and its cleanup behavior.

<a id="demo-9"></a>
### DEMO-9 - Add stdout audit records for publishes and processed records

_Date: 2026-05-01_

Added structured stdout audit records for load-test publishes and processed demo consumer records.
The load-test producer path gained `LoadTestAuditLog`, while the demo application gained an `AuditLog` used by CKC and Spring Kafka consumers.
Helm values and orchestration scripts were updated so audit output could be enabled and collected consistently in lab runs.

<a id="infra-7"></a>
### INFRA-7 - Add local Kubernetes Fluent Bit audit log archive

_Date: 2026-05-01_

Added Fluent Bit log collection for the local Kubernetes lab.
The setup archived audit records into a temporary local folder so publish and consume traces could be inspected after a run.
Local k8s scripts and README guidance were updated to create the archive plumbing as part of lab setup.

<a id="demo-10"></a>
### DEMO-10 - Parameterize demo consumer runtime settings

_Date: 2026-05-01_

Exposed demo consumer worker and queue settings through application properties and Helm values.
Both CKC and Spring Kafka profile wiring were updated so load-test tuning could be changed without code edits.
Tests were added around property binding to keep configuration changes explicit and safe.

<a id="infra-8"></a>
### INFRA-8 - Tune the local Kubernetes baseline

_Date: 2026-05-02_

Adjusted the local Kubernetes baseline profile for more useful load-test behavior.
The work tuned Helm values, deployment settings, local lab scripts, and shared test definitions.
It also added or revised local capacity-search assets so baseline and exploratory runs used the same orchestration conventions.

<a id="infra-9"></a>
### INFRA-9 - Extract local Kubernetes manifests from setup scripts

_Date: 2026-05-02_

Moved local Kubernetes YAML out of setup scripts into explicit manifests and config files.
Kafka, observability, Redis values, Grafana datasource, Prometheus config, and Fluent Bit archive resources became versioned assets.
Helper scripts were kept for environment-specific values, making the lab setup easier to review and change.

<a id="global-1"></a>
### GLOBAL-1 - Shorten repository module names to `ckc-*`

_Date: 2026-05-02_

Renamed repository modules from the longer `coroutines-kafka-consumer-*` names to concise `ckc-*` directories.
The published artifact naming was preserved while source paths, Gradle settings, Docker files, docs, and tests moved to the shorter layout.
The change touched core, Micrometer, experiments, demo, contracts, stubs, load-test, and infrastructure references.

<a id="global-2"></a>
### GLOBAL-2 - Separate production, demo, infrastructure, and experiment layout

_Date: 2026-05-13_

Restructure the repository so top-level module directories represent production library artifacts.
Move demo modules under `demo/`, demo-owned infrastructure under `demo/infra/`, and benchmark/prototype code under `experiments/`.
Update Gradle wiring, scripts, and documentation references so the new layout remains buildable and discoverable.

<a id="infra-10"></a>
### INFRA-10 - Add Kafka lag metrics to local k8s and AWS smoke observability

_Date: 2026-05-02_

Added Kafka lag visibility to both local Kubernetes and AWS smoke observability flows.
The local lab gained a Kafka exporter manifest and Prometheus scrape configuration, while AWS runner update scripts and docs were adjusted.
Grafana dashboards were extended so consumer behavior could be compared against broker-side lag during smoke and load runs.

<a id="infra-11"></a>
### INFRA-11 - Clean Redis and recreate Kafka topics during lab setup

_Date: 2026-05-05_

Added setup steps that clean Redis state and recreate Kafka topics from deployment settings in the selected test definition.
Shared orchestration gained dedicated helpers for Redis flush and topic preparation, then wired them into the local and AWS run flow.
This made repeated lab runs less dependent on leftover state from previous tests.

<a id="infra-12"></a>
### INFRA-12 - Separate observability ports and validate local k8s baseline

_Date: 2026-05-05_

Separated local-dev, local-k8s, and AWS observability ports to avoid conflicts when environments coexist.
Updated tunnel scripts, runner templates, local manifests, compose files, and README instructions around the new port layout.
The task also validated the local Kubernetes baseline path and aligned test definitions with the cleaned setup flow.

<a id="demo-11"></a>
### DEMO-11 - Rewrite load-test generator around a shared load profile

_Date: 2026-05-05_

Reworked the load-test generator to use a shared load profile with separate lifecycle and telemetry rates.
The generator was changed to stop when the schedule ends instead of relying on an open-ended run.
Configuration tests and generator tests were added, and shared test definitions were updated to use the new profile shape.

<a id="infra-13"></a>
### INFRA-13 - Aggregate Grafana metric rates over 30s windows

_Date: 2026-05-05_

Changed Grafana dashboard rate queries to use 30-second windows.
The adjustment made local-dev panels less noisy while still preserving enough responsiveness for short smoke runs.
This was a dashboard-only observability refinement against the shared CKC overview dashboard.

<a id="infra-14"></a>
### INFRA-14 - Replace worker utilization dashboard panels

_Date: 2026-05-06_

Replaced snapshot-based worker utilization views with busy-time utilization queries.
The demo consumer metrics emission was adjusted so the dashboard could display utilization based on meaningful active time.
The shared Grafana dashboard was updated to make worker saturation easier to interpret during load tests.

<a id="demo-12"></a>
### DEMO-12 - Add demo consumer experiment controls

_Date: 2026-05-06_

Added experiment controls to the demo consumer configuration.
The demo can now toggle processing behavior and choose deserialization dispatcher behavior through properties.
README and property-binding tests were updated so the controls are discoverable and safe to tune for experiments.

<a id="demo-13"></a>
### DEMO-13 - Split demo services into blocking and suspend paths

_Date: 2026-05-06_

Separated demo business services into explicit blocking and suspend execution paths.
Consumer handlers were kept thin, delegating business work to services instead of mixing framework callbacks with domain logic.
Tests around order querying and lifecycle service behavior were updated to cover the reshaped service boundaries.

<a id="demo-14"></a>
### DEMO-14 - Add comparable Spring Kafka record metrics

_Date: 2026-05-06_

Added Spring Kafka record metrics so Spring and CKC consumers could be compared on the same dashboard.
The metrics include a shared consumer implementation tag, allowing dashboard queries to split CKC and Spring Kafka behavior consistently.
Spring listener and service code were updated, and Grafana panels were revised to include the new implementation dimension.

<a id="demo-15"></a>
### DEMO-15 - Add demo consumer profile info metric

_Date: 2026-05-11_

Move demo consumer implementation identity out of high-volume record metric tags.
Add a static profile info metric that identifies the active demo consumer implementation and Spring profile for timeline-style observability.
Keep record metrics focused on consumer, topic, and event labels so dashboard comparisons do not multiply all record series by implementation.

<a id="demo-16"></a>
### DEMO-16 - Add blocking Confluent Parallel Consumer demo implementation

_Date: 2026-05-15_

Added a third demo consumer implementation backed by Confluent Parallel Consumer.
The implementation reuses the existing blocking demo business services so it can be compared with the Spring Kafka blocking path.
Native Parallel Consumer Micrometer metrics are registered for the Confluent path instead of the CKC-style record metrics.
The first implementation stays focused on the demo application; infrastructure dashboards can follow separately if needed.

<a id="demo-17"></a>
### DEMO-17 - Keep Confluent profile metric without CKC record metrics

_Date: 2026-05-16_

Keep the dedicated demo consumer profile gauge available for every consumer implementation.
Scope CKC and Spring Kafka record metric beans to their own profiles so Confluent Parallel Consumer only exports the profile gauge plus native PC metrics.
This keeps Grafana profile visibility without pulling CKC-style record metrics into the Confluent profile.

<a id="demo-18"></a>
### DEMO-18 - Enable Confluent PC processing-time histograms

_Date: 2026-05-18_

Enable percentile histogram buckets for the native Confluent Parallel Consumer user-function processing timer.
Keep the setting in demo application metrics configuration so Grafana can query PC processing-time percentiles later.
Add coverage around the Confluent profile context to guard the demo metrics distribution setting.

<a id="demo-19"></a>
### DEMO-19 - Make lifecycle processing mode configurable

_Date: 2026-05-22_

Add a CKC order lifecycle consumer setting for selecting the processing mode used by the demo.
Keep the default as `AT_LEAST_ONCE_NO_ORDERING` so existing demo behavior remains unchanged.
Allow load tests and local runs to opt into key-ordered lifecycle processing through configuration.
Preserve telemetry's freshness-first default through the same runtime settings shape.

<a id="demo-20"></a>
### DEMO-20 - Reorganize demo domain around batches and cauldrons

_Date: 2026-05-23_

Redesign the demo lifecycle so orders are grouped into batches before cauldron brewing starts.
Split order, batch, and cauldron aggregate events across aggregate topics and add brewing-step and bottling events.
Add an order flavour model result stored separately in Redis, keep ETA recalculation driven by cauldron telemetry, and expose runtime model latency controls in stubs.
Reorganize demo handlers, consumer wiring, and model-client packages so business logic stays separate from consumer implementation details.

<a id="demo-21"></a>
### DEMO-21 - Clean up demo service package layout

_Date: 2026-05-23_

Remove the redundant event handler adapter layer added during the demo domain reorganization.
Place order, batch, and cauldron business logic in aggregate-specific service packages.
Keep the latency-only processing switch in consumer wiring so business services remain direct and focused.
Preserve behavior while making the demo business core easier to navigate.

<a id="demo-22"></a>
### DEMO-22 - Move sample event builders to tests

_Date: 2026-05-23_

Remove demo sample event builders from main application sources.
Keep only the cauldron telemetry fixture currently used by tests.
Drop unused sample batch event data so production demo code contains no example-only fixtures.

<a id="demo-23"></a>
### DEMO-23 - Unify demo domain model and ML package naming

_Date: 2026-05-23_

Move order, batch, flavour, and ETA context state classes into a dedicated demo domain model package.
Use the same domain model types for Redis persistence and API responses where the shapes are identical.
Rename external ML client packages to `ml` so domain `model` remains unambiguous.

<a id="demo-24"></a>
### DEMO-24 - Flatten demo domain model files

_Date: 2026-05-23_

Split the demo domain model into top-level files named after the domain classes.
Replace the temporary `*State` class names and aliases with direct `Order`, `Batch`, `EtaContext`, and `OrderFlavour` classes.
Keep repository persistence and API responses on the same domain model types.

<a id="demo-25"></a>
### DEMO-25 - Rename order consumer configuration

_Date: 2026-05-23_

Rename order-event consumer beans, variables, and runtime settings from lifecycle-oriented names to order-oriented names.
Keep lifecycle terminology only where it describes event contracts or load-test lifecycle traffic rather than a specific consumer.
Update demo Helm values and environment wiring so order consumer tuning uses order-prefixed names.

<a id="demo-26"></a>
### DEMO-26 - Rework load-test event generation

_Date: 2026-05-24_

Replace capacity-driven load-test generation with event-type generators that keep topic and event-type traffic density stable.
Use state queues for real entities and fake-prefixed fallback entities while the simulated world is warming up.
Run generators with elapsed-time permit accumulation so rates follow wall-clock time instead of a fixed tick loop.

<a id="demo-27"></a>
### DEMO-27 - Use async suspend model clients

_Date: 2026-05-25_

Replace the suspend model-client transport with a coroutine-native HTTP client shared across model endpoints.
Keep ETA and flavour clients as separate domain adapters while avoiding separate transport pools per model.
Gate sync and suspend model-client beans by demo profile so inactive consumer paths do not allocate unused HTTP resources.

<a id="demo-28"></a>
### DEMO-28 - Add Armeria model-client transport

_Date: 2026-05-25_

Add an Armeria-backed suspend model-client implementation alongside the existing Ktor CIO implementation.
Expose the selected suspend transport through demo model configuration so CKC runs can compare HTTP client behavior without changing consumer profiles.
Keep ETA and flavour domain clients separate while sharing the selected transport resources.

<a id="demo-29"></a>
### DEMO-29 - Use Armeria for demo stubs

_Date: 2026-05-26_

Replace the Ktor Netty based demo stubs server with Armeria while preserving the existing `/health`, `/config`, `/eta`, and `/flavour` endpoints.
Keep latency profile behavior and JSON response shapes unchanged so model-client load tests remain comparable.
Reduce the number of server-side event-loop threads visible during local and lab profiling.

<a id="demo-30"></a>
### DEMO-30 - Add in-process load-test workers

_Date: 2026-05-26_

Add configurable load-test generator workers inside one JVM.
Each worker runs with its own generator identity and simulation state, while sharing the configured publisher resources.
Keep external shard identity separate from internal worker identity so AWS/Kubernetes shards do not overlap with local process parallelism.
Treat `BASE_TPS` as the process-level target and split it across workers, with compact generated ids such as `order-1-5-00021212`.

<a id="demo-31"></a>
### DEMO-31 - Add model-call metrics

_Date: 2026-05-28_

Add Micrometer metrics around demo model-client calls so load tests can inspect model throughput and latency directly.
Expose model name, operation, client mode, and outcome tags without tying the metric to a specific HTTP transport.
Enable histogram buckets for the model-call timer so Prometheus percentile queries can use p50, p95, and p99.

<a id="demo-32"></a>
### DEMO-32 - Add fixed-fleet telemetry and Redis TTL retention

_Date: 2026-05-28_

Add a load-test mode that keeps a fixed cauldron fleet active so telemetry key cardinality can be controlled independently of the business pipeline.
Keep generated telemetry on the full processing path by pairing fleet cauldrons with live batch state instead of sending batchless events.
Retain demo Redis state for a bounded period with TTL so completed orders remain queryable after completion without explicit active-batch deletes.

<a id="demo-33"></a>
### DEMO-33 - Move demo audit to Redis

_Date: 2026-05-28_

Replace file-backed audit records with compact append-only Redis list entries for published and processed demo messages.
Keep processed audit writes inside record completion: suspend CKC paths await Redis without blocking dispatcher threads, while sync profiles block naturally.
Write generator publish acknowledgements asynchronously and drain outstanding Redis writes before normal generator shutdown.
Read the complete run audit from Redis for loss, duplicate, and latency analysis across pod failure scenarios.

<a id="demo-34"></a>
### DEMO-34 - Add CKC sync profile

_Date: 2026-05-29_

Add a `ckc-sync` Spring profile for comparing CKC runtime behavior with blocking demo service calls.
Keep the consumer implementation on CKC while routing record processing work through the IO dispatcher.
Reuse the existing synchronous order, batch, and cauldron business service variants so the profile models blocking application logic explicitly.
Cover the profile with a Spring context test and document the local run command.

<a id="demo-35"></a>
### DEMO-35 - Add Kafka consumer fetch settings

_Date: 2026-05-29_

Add demo application properties for `fetch.min.bytes`, `fetch.max.wait.ms`, and `max.poll.records`.
Wire those settings into all demo consumer profiles so CKC, CKC sync, Spring Kafka, and Confluent Parallel Consumer can be compared with the same Kafka consumer fetch behavior.
Keep defaults aligned with Kafka client defaults unless an experiment overrides them.

<a id="demo-36"></a>
### DEMO-36 - Add pause and resume metrics

_Date: 2026-05-29_

Add a CKC metric signal for Kafka consumer pause and resume events caused by downstream backpressure.
Expose the events through the Micrometer adapter so demo dashboards can correlate lower poll duration with paused intake.
Keep the metric lightweight and tagged by action so it can be queried as pause and resume rates.

<a id="infra-15"></a>
### INFRA-15 - Add lightweight internal k3s lab

_Date: 2026-05-08_

Added an internal k3s lab for running the demo stack on a dedicated Linux host.
The lab uses host-managed Kafka, Redis, Grafana, and stubs, with scripts for install, image loading, base deployment, test preparation, and execution.
Internal Helm values, Kubernetes assets, Grafana provisioning, host tuning scripts, and dedicated test definitions were added for this environment.

<a id="infra-16"></a>
### INFRA-16 - Move local-dev topic creation into scripts

_Date: 2026-05-11_

Removed the local-dev compose topic initialization service from the environment definition.
Added explicit local-dev helper scripts for starting, stopping, and creating Kafka topics through the running Kafka container.
Topic partition counts are now supplied through script arguments or interactive prompts, and topic recreation prints the previous and target partition counts.

<a id="infra-17"></a>
### INFRA-17 - Reorganize the consumer dashboard

_Date: 2026-05-11_

Reorganize Grafana consumer panels around record-level lifecycle and telemetry views.
Make throughput, processing duration, and record age panels work for both CKC and Spring Kafka by sourcing dashboard variables from shared record metrics.
Keep CKC-only runtime panels separate from the cross-implementation record comparisons.
Enable Prometheus percentile histogram buckets for processing duration so percentile panels can show p50, p95, and p99 after the app restarts.
Keep record age panels on average and max values to show whether messages are waiting in topics too long without adding age histogram cardinality.

<a id="infra-18"></a>
### INFRA-18 - Rework profile dashboard

_Date: 2026-05-11_

Update Grafana after moving implementation identity out of record metrics.
Remove the implementation dashboard variable and query record panels without `consumer_impl`.
Add profile visibility from the dedicated demo consumer profile info metric so active implementation periods can be inspected separately from throughput and latency.

<a id="infra-19"></a>
### INFRA-19 - Centralize demo infrastructure temporary files

_Date: 2026-05-13_

Reorganized demo infrastructure scripts so generated temporary state is written under the repository root `.demo-infra` directory.
Moved local Kubernetes runner state, internal lab state, AWS SSM temp files, and Python temporary work directories into the centralized location.
Kept script outputs predictable across local Kubernetes, AWS, and internal lab flows while reducing root-level clutter from ad hoc folders.

<a id="infra-20"></a>
### INFRA-20 - Remove local Kubernetes lab

_Date: 2026-05-14_

Removed the minikube-based local Kubernetes lab now that useful load checks have moved to the internal lab.
Kept local machine development focused on the `local-dev` environment.
Updated infrastructure documentation and references so the supported environment split is explicit.
Renamed the internal baseline test label away from the old local Kubernetes wording.

<a id="infra-21"></a>
### INFRA-21 - Add internal lab wakeup helper

_Date: 2026-05-14_

Add a standalone Python Wake-on-LAN helper for the internal lab host.
Support direct MAC/IP arguments and optional local `.demo-infra/internal-lab/lab.env` defaults.
Document how to wake the host and optionally wait for SSH readiness without depending on platform-specific tools.
Keep the user-facing entrypoint in `scripts/`, place helper implementation under `scripts/helpers/`, and refresh repo working notes for the current `demo/infra` layout.

<a id="infra-22"></a>
### INFRA-22 - Add Confluent Parallel Consumer dashboard metrics

_Date: 2026-05-16_

Update Grafana dashboards to use Spring profile identity without repeating consumer implementation labels.
Add Confluent Parallel Consumer metric panels for overlapping throughput and processing-time comparisons.
Add a Confluent-specific section for native Parallel Consumer runtime signals.

<a id="infra-23"></a>
### INFRA-23 - Add Confluent offset encoder dashboard metrics

_Date: 2026-05-16_

Extend the Confluent Parallel Consumer dashboard section with offset encoder metrics.
Add panels for offset encoding time, offset encoding usage, metadata space used, and payload ratio used.
Split the Confluent shard and partition counts into separate panels so the dashboard legends stay readable.
Keep `demo/infra/shared/grafana` as the single dashboard source and have the internal lab copy shared dashboard assets during installation.

<a id="infra-24"></a>
### INFRA-24 - Clean up Grafana load-test dashboard panels

_Date: 2026-05-18_

Rework the shared Grafana dashboard for load-test result analysis rather than live monitoring.
Keep Consumer Profile as a single full-width timeline panel and remove redundant profile summary panels.
Replace small stat panels with consistent half-width time-series panels, dropping duplicate signal views where they add noise.
Rename the record sections and panels around domain event streams: Order Events and Cauldron Events.
Add Confluent Parallel Consumer series to the Order Events throughput and processing panels, and move JVM Threads to the end of runtime panels.
Add matching Confluent Parallel Consumer series to the Cauldron Events throughput and processing panels.
Keep the MSK CloudWatch lag panels on the same dashboard row for easier load-test comparison.
Order the Java Runtime panels as CPU, GC pause, memory, GC rate, and threads.
Place MSK CloudWatch Time Lag before Offset Lag in the Kafka Lag section.
Remove duplicated Confluent Parallel Consumer throughput and processing-time panels now covered by domain event panels.
Extend the processing duration selector with default avg and max options alongside p50, p95, and p99.
Use Grafana's adaptive `$__rate_interval` for Prometheus rate windows so short load tests are not smoothed by fixed two-minute windows.

<a id="infra-25"></a>
### INFRA-25 - Add ordered lifecycle runtime observability

_Date: 2026-05-22_

Expose lifecycle and telemetry processing modes through the shared demo Helm chart.
Set CKC demo deployment profiles to key-ordered lifecycle processing while leaving telemetry freshness-first.
Update the CKC runtime dashboard section with active-worker and bounded-queue utilization panels for ordered runtime analysis.

<a id="infra-26"></a>
### INFRA-26 - Update demo infrastructure for aggregate event streams

_Date: 2026-05-23_

Update Kafka topic creation and test orchestration defaults for `order.events.v1`, `batch.events.v1`, and `cauldron.events.v1`.
Wire batch consumer runtime settings through Helm alongside order and cauldron settings.
Refresh local-dev and internal-lab topic/group reset scripts so repeated runs start from a clean aggregate-stream state.
Update Grafana metric selectors so runtime panels include the new batch consumer stream.

<a id="infra-27"></a>
### INFRA-27 - Switch local-dev Kafka to Redpanda

_Date: 2026-05-24_

Replace the local-dev Kafka container with Redpanda while keeping the external bootstrap endpoint on `localhost:9092`.
Adjust local helper scripts and documentation so topic management continues to work against the local broker.
Keep the change scoped to the local development Docker Compose environment.

<a id="infra-28"></a>
### INFRA-28 - Add local-dev process scripts

_Date: 2026-05-24_

Add local-dev helpers for running and stopping the load-test generator as a local process.
Add matching helpers for running and stopping the demo stubs service with selectable env profiles.
Add a separate local demo app runner with selectable app profiles and runtime settings.
Add a single interactive `run-test.sh` orchestration entrypoint for compose startup, stubs, topics, load-test execution, and cleanup.
Store local run configuration, pid files, and logs under `.demo-infra/local-dev` so repo-root temporary state stays centralized.

<a id="infra-29"></a>
### INFRA-29 - Use Redpanda and local interactive lab load tests

_Date: 2026-05-26_

Switch the internal lab host broker from Apache Kafka to Redpanda while keeping the same Kafka API endpoint for apps and local load tests.
Bind the external broker listener on all host interfaces and advertise the lab host IP so laptop-started generators receive a reachable broker address.
Update lab reset and install verification scripts to use `rpk` for topic and consumer-group operations.
Rework the internal lab `run-test.sh` flow so it prepares the selected test definition, starts the load generator as a local Java process, and allows interactive early stop with `q`.
Make the lab runner compare local demo image fingerprints with the lab host and automatically rebuild/load images when they are stale or absent.

<a id="infra-30"></a>
### INFRA-30 - Add host service CPU and Redpanda lag observability

_Date: 2026-05-28_

Add process-exporter to the internal-lab host Docker Compose stack so Prometheus can scrape CPU and memory for host-managed Redpanda and Redis processes.
Expose the process-exporter endpoint to in-cluster Prometheus through the existing external service pattern and add Grafana panels for host service CPU and memory.
Update Kafka exporter topic filters for the aggregate topic names used after the Redpanda migration so consumer lag panels are populated again.

<a id="infra-31"></a>
### INFRA-31 - Increase internal-lab Redpanda and Redis resources

_Date: 2026-05-28_

Raise the internal-lab Redpanda container from one CPU and a 512M Redpanda memory budget to two CPU shards and a 3G Redpanda memory budget.
Increase the Docker memory limit to 4G so Redpanda has headroom outside the Seastar allocator during high-partition consumer load tests.
Raise Redis maxmemory to 2G, align its Docker memory limit, and use noeviction so state pressure fails visibly instead of dropping keys.
Keep the change scoped to host-managed internal lab services used by optilab.

<a id="infra-32"></a>
### INFRA-32 - Refresh Grafana dashboard coverage

_Date: 2026-05-28_

Rework the shared Grafana dashboard so host service CPU is shown in millicores and split between Redpanda and Redis.
Clarify Kafka offset lag panels and fix missing lag visibility for Spring Kafka where possible.
Add missing batch-stream and pod CPU panels, remove low-value JVM CPU panels, and review panels for recently added demo metrics.
Add model-call, drop-throughput, and OffsetTracker capacity panels so newer demo and CKC metrics have dashboard coverage.

<a id="infra-33"></a>
### INFRA-33 - Run internal-lab runtime on the lab host

_Date: 2026-05-28_

Keep local Gradle builds so uncommitted workspace changes can be tested without committing them first.
Replace the local image archive workflow with an update step that syncs built runtime artifacts to the lab host.
Move Docker image rebuild/loading and load-test generator execution onto the lab host so the laptop is only used for install/update orchestration.
Update local-dev and AWS build scripts to use the same split Gradle runtime distributions instead of removed fat-jar tasks.
Keep local internal-lab scripts limited to `install-lab.sh` and `update-lab.sh`; move lab runtime scripts and Python helpers under copied assets.
Make `install-lab.sh` read or prompt for a lab host from the single local lab state file, and add a lab-side cleanup script for rebuilding the server from scratch.
Reduce local lab configuration to `LAB_HOST`, derive SSH from that host, and keep the resolved node IP only in lab-side config for Kubernetes endpoints and Redpanda advertising.

<a id="infra-34"></a>
### INFRA-34 - Add CKC sync infrastructure profile

_Date: 2026-05-29_

Add infrastructure wiring so the internal lab can deploy and test the `ckc-sync` demo profile.
Keep the new profile aligned with existing CKC baseline settings while selecting the blocking CKC Spring profile.
Expose the demo processing enablement switch through Helm as `env.processingEnabled`.
Add a dedicated test definition so sync CKC runs can be selected without editing shared baseline files.
Validate the new Helm values profile and definition references with local rendering and lint checks.

<a id="infra-35"></a>
### INFRA-35 - Add CKC pause/resume dashboard panel

_Date: 2026-05-29_

Add Grafana dashboard visibility for the CKC backpressure pause/resume metric.
Place the panel near CKC poll and queue pressure panels so paused intake can be correlated with lower poll duration.
Use per-consumer and action labels to show pause and resume rates separately.

<a id="infra-36"></a>
### INFRA-36 - Mount synced Grafana dashboards

_Date: 2026-05-29_

Make internal-lab Grafana read dashboards from the workspace path that `update-lab.sh` refreshes.
Keep generated provisioning files under the runtime Grafana directory because the Prometheus datasource still needs lab host templating.
Remove the stale dashboard copy step so dashboard updates no longer require manual copying after lab updates.
Reapply the Grafana compose service during lab updates so existing labs switch to the synced dashboard mount.
Align fresh installs with the same workspace-backed shared infra path.

<a id="infra-37"></a>
### INFRA-37 - Wire Helm consumer fetch settings

_Date: 2026-05-29_

Add Helm values and deployment environment variables for Kafka consumer `fetch.min.bytes`, `fetch.max.wait.ms`, and `max.poll.records`.
Set shared chart defaults to an 8 KiB fetch minimum, 250 ms max wait, and 500 records per poll.
Apply the same fetch settings across demo Helm profiles so CKC, CKC sync, Spring Kafka, and Confluent Parallel Consumer lab runs use comparable consumer fetch behavior.

<a id="infra-38"></a>
### INFRA-38 - Simplify internal-lab test workflow

_Date: 2026-05-30_

Separate reusable internal-lab deployment profiles from load-test definitions.
Configure the already deployed demo stubs through their HTTP API before each test run.
Replace persistent test selection with one interactive run command for choosing a deployment and a test.
Keep AWS orchestration and timed failure scenarios out of scope for this task.
Remove obsolete noop profiles by exposing processing enablement as an interactive Helm override.

<a id="doc-1"></a>
### DOC-1 - Add documentation task scope

_Date: 2026-05-10_

Added `DOC` as the scope for repository documentation, task history, working rules, and project notes.
The tracked task table gained `DOC-1` so documentation-only work no longer needs to be filed under infrastructure.
The local working rules were also updated, but that file is currently ignored by Git in this repository.

<a id="doc-2"></a>
### DOC-2 - Expand `TASKS.md` with linked task history

_Date: 2026-05-10_

Added internal links from the task table to detailed task notes below the table.
Restored retrospective descriptions by reading git history, changed files, and the current code layout rather than relying only on commit messages.
Kept the table as the high-level tracker while making `TASKS.md` usable as a chronological project history.

<a id="doc-3"></a>
### DOC-3 - Add initial OSS README

_Date: 2026-06-09_

Add the first repository-level README for OSS positioning.
Document what CKC is trying to solve and which Kafka-adjacent projects are not direct benchmark equivalents.
Capture the kotlin-kafka investigation outcome as a related-project note instead of keeping a misleading demo benchmark profile.

<a id="doc-4"></a>
### DOC-4 - Refine Micrometer README wording

_Date: 2026-07-08_

Clarify that `ConsumerMetrics` is an interface supplied to CKC consumers.
Tighten the Micrometer module introduction so it describes backend export without exposing factory details too early.
Make filtering, percentile, and histogram sections explicit that CKC relies on Micrometer or framework-level configuration for those concerns.

<a id="doc-5"></a>
### DOC-5 - Remove README alternatives

_Date: 2026-07-24_

Remove the repository-level README section that named related projects and alternative libraries.
Keep the main README focused on CKC's own processing modes, offset tracking, modules, and current project status.

<a id="doc-6"></a>
### DOC-6 - Update README modules

_Date: 2026-07-24_

Refresh the repository-level README module list to include the Spring Boot starter, demo contracts, and demo stubs.
Keep the module descriptions concise while matching the current Gradle module layout.

<a id="demo-37"></a>
### DEMO-37 - Remove Ktor remnants

_Date: 2026-05-31_

Remove the obsolete Ktor CIO model-client implementation from the demo application.
Keep Armeria as the only suspend HTTP transport for the CKC profile.
Drop transport selection settings and align demo Helm defaults and context tests with the single supported path.

<a id="infra-39"></a>
### INFRA-39 - Add interactive audit and metrics settings

_Date: 2026-05-31_

Expose audit logging as an interactive internal-lab test-run setting.
Add a selectable consumer metrics implementation for comparing Micrometer-backed and no-op record processing.
Wire both settings through the internal-lab deployment path while preserving existing defaults and explicit non-interactive flags.
Add CKC and Spring Kafka context coverage for the no-op consumer metrics configuration.
Present every interactive runner choice as a numbered list and reuse the previous test definition as the default selection.

<a id="demo-38"></a>
### DEMO-38 - Add shared CKC worker dispatcher

_Date: 2026-06-01_

Add a configurable fixed thread pool shared by suspend CKC demo consumers.
Keep per-consumer worker concurrency settings independent from the shared physical thread limit.
Retain `Dispatchers.IO` for the CKC sync profile because its handlers execute blocking service calls.

<a id="infra-40"></a>
### INFRA-40 - Add interactive CKC worker dispatcher threads

_Date: 2026-06-01_

Expose the suspend CKC shared worker dispatcher thread count through Helm.
Add an internal-lab runner prompt and CLI override for changing the thread count between runs.
Persist the previous selection so repeated experiments keep the same physical worker limit by default.

<a id="demo-39"></a>
### DEMO-39 - Replace Tomcat with Armeria

_Date: 2026-06-01_

Replace the demo application's embedded Tomcat server with Armeria to reduce thread overhead during load tests.
Serve the existing order query API through an Armeria annotated service.
Keep health and Prometheus Actuator endpoints available on the existing port and paths.
Limit consumer-side Armeria server threads and make the reference query API opt-in through the `api` profile.

<a id="demo-40"></a>
### DEMO-40 - Add audit analyzer progress and topic summaries

_Date: 2026-06-01_

Report Redis audit download progress in ten-percent increments.
Keep progress on stderr so the persisted summary remains focused on analysis results.
Print the existing loss, duplicate, and latency measurements for the complete audit and for each demo topic.

<a id="demo-41"></a>
### DEMO-41 - Use direct Lettuce Redis access

_Date: 2026-06-01_

Replace the suspend demo Redis path with direct Lettuce coroutine commands.
Keep blocking demo profiles on direct synchronous Lettuce commands.
Preserve Redis data formats and audit completion semantics so the same internal-lab baseline can compare overhead.
Retain the change after two sequential baseline comparisons showed a stable 10-15% throughput improvement.

<a id="demo-42"></a>
### DEMO-42 - Add async Confluent Parallel Consumer profile

_Date: 2026-06-01_

Add a separate Reactor-backed Confluent Parallel Consumer profile for a fair async comparison with CKC.
Bridge the existing suspend business path into `Mono` processing and complete each record only after suspend audit acknowledgement.
Run suspend work on the configured fixed worker dispatcher and avoid the Reactor adapter's default bounded-elastic pool.
Keep the existing blocking Confluent Parallel Consumer profile available as a separate baseline.

<a id="demo-43"></a>
### DEMO-43 - Remove demo Redis state TTL

_Date: 2026-06-01_

Store demo Redis state without expiration so long-running load tests retain batch and cauldron state.
Rely on the existing test-runner Redis reset before each run instead of time-based cleanup.
Apply the same behavior to synchronous and suspend repository paths.

<a id="demo-44"></a>
### DEMO-44 - Align external consumer processing modes

_Date: 2026-06-01_

Map CKC processing-mode settings to the corresponding Confluent Parallel Consumer ordering.
Discard stale records before external-adapter business processing when freshness-first mode is selected.
Reject processing modes that Spring Kafka cannot model faithfully instead of silently running a different comparison.

<a id="infra-41"></a>
### INFRA-41 - Group Helm profiles by environment

_Date: 2026-06-01_

Split demo Helm deployment profiles into explicit `aws` and `internal-lab` directories.
Keep environment runners scoped to their own profiles so interactive selection does not mix unrelated presets.
Duplicate shared smoke and HPA presets where both environments need an independently discoverable profile.
Replace obsolete demo-stubs latency-named profiles with fixed `internal-lab` and `aws-hpa` deployment presets.
Reduce internal-lab demo profiles to concise consumer-oriented names and remove unused HPA and alternate CKC presets.

<a id="core-26"></a>
### CORE-26 - Add ordering queue metrics

_Date: 2026-06-02_

Expose current and maximum ordered-runtime queue sizes separately from the shared admission queue.
Count only records waiting behind an in-flight key or partition so low-contention traffic is visible directly.
Publish the gauges through the Micrometer adapter with stable zero values for unordered runtimes.

<a id="core-27"></a>
### CORE-27 - Advance offsets after handled processing failures

_Date: 2026-06-02_

Treat a successfully handled terminal processing failure as a completed record for offset tracking.
Preserve at-least-once behavior when the failure handler itself fails by leaving the offset unprocessed.
Add regression coverage for skipped records and failing terminal handlers.

<a id="core-28"></a>
### CORE-28 - Add freshness-first processing by key

_Date: 2026-06-12_

Add a bounded freshness-first-by-key runtime for telemetry-style streams with finite active key cardinality.
Keep only the newest queued record for each key and drop older queued records for the same key intentionally.
Drop records for new keys when queued key-lane admission is full, and document capacity tuning around active keys and drop metrics.
Expose stable drop reasons so replacement drops can be distinguished from key-lane saturation.

<a id="core-29"></a>
### CORE-29 - Refactor Micrometer module documentation

_Date: 2026-07-05_

Split the Micrometer adapter module into clearer API, implementation, naming, and record-tag schema pieces.
Document the metric prefix, custom tag schema, Prometheus label-set constraints, and the exported metric surface.
Remove counters duplicated by timer counts and export record age as a timer so histogram and percentile configuration is consistent for duration-like metrics.
Rename the configured Micrometer entry point to `MicrometerConsumerMetricsSchema` and expose `metricPrefix` instead of an application-specific prefix name.
Require a metric prefix while keeping the `ckc` namespace permanent in every factory-created metric name.
Keep `consumer_id` present on all CKC meters, using `default` when no logical consumer id is supplied, so Prometheus label sets stay stable.
Replace object-handle custom tags with string-key record-driven tag schemas, per-consumer extractor maps, and default schema values for missing record-driven tags.
Add README examples, exported metric tables, filtering/histogram notes, and Grafana screenshots that explain record-driven custom tags.

<a id="infra-42"></a>
### INFRA-42 - Show Reactor Parallel Consumer metrics

_Date: 2026-06-02_

Expand Grafana Parallel Consumer selectors to include blocking and Reactor-backed Confluent profiles.
Keep native PC metric tags distinct so historical runs remain attributable to the selected Spring profile.
Show CKC ordering-queue current and maximum values next to the existing runtime pressure panels.
Aggregate application CKC, Parallel Consumer, model, pod-resource, and JVM series across pods by default and provide an optional per-pod dashboard view.
Apply the shared duration statistic selector to successful record-age panels, using average outside the max view.
Restart Grafana during internal-lab updates so synchronized dashboard definitions are reloaded immediately.
Collapse dashboard sections by default while keeping the shorter profile timeline visible on initial load.

<a id="infra-43"></a>
### INFRA-43 - Update internal-lab images incrementally

_Date: 2026-06-02_

Avoid synchronizing unchanged Docker build contexts during routine lab updates.
Rebuild only images whose service-specific fingerprints changed or are missing from k3s.
Restart demo stubs only when their image changes, while preserving first-time deployment behavior.

<a id="demo-45"></a>
### DEMO-45 - Persist demo-stubs settings in Redis

_Date: 2026-06-02_

Persist the active demo-stubs latency and failure profile under a fixed Redis key.
Restore the last configured profile when a stubs pod starts so resiliency tests keep stable model behavior.
Publish settings updates through Redis so every live stubs pod applies endpoint changes without a restart.
Use the existing lab Redis service and retain baseline defaults when no saved profile exists.

<a id="demo-46"></a>
### DEMO-46 - Replace Redis audit with TCP audit logging

_Date: 2026-06-03_

Replace Redis audit writes in the demo application and load-test generator with compact line-based TCP audit logging.
Include the test run id and stable writer identity in every audit record so downstream collection stays stateless.
Keep audit failures visible enough to invalidate a run instead of silently dropping experiment data.

<a id="demo-47"></a>
### DEMO-47 - Switch demo audit transport to Logback TCP appenders

_Date: 2026-06-03_

Replace the demo application's and load-test generator's custom TCP audit senders with Logback-managed TCP appenders.
Keep the current Fluent Bit JSON-over-TCP ingestion contract so internal-lab audit collection stays unchanged during the transport swap.
Remove the remaining self-managed socket audit transport code once both sender paths use the shared logging-based contract.
Add `F` audit records for terminal processing failures across CKC, Spring Kafka, and Confluent demo consumer paths.
Shrink audit payloads by removing run and writer identifiers from each line, using `|` separators, and splitting publish and consumer record schemas.

<a id="demo-48"></a>
### DEMO-48 - Add crash endpoint with audit flush

_Date: 2026-06-04_

Add an internal demo HTTP endpoint that forces the application to die on demand for resiliency experiments.
Flush and stop the dedicated `AUDIT_TCP` Logback appender before halting the JVM so in-flight audit lines have a chance to leave the process.
Keep the shutdown path intentionally hard by using a direct JVM halt instead of a normal Spring shutdown.

<a id="demo-49"></a>
### DEMO-49 - Align Spring Kafka commit cadence

_Date: 2026-06-05_

Configure Spring Kafka lifecycle listeners to use time-based commits instead of the default batch-after-poll acknowledgement.
Keep the default interval aligned with Kafka's `auto.commit.interval.ms` default so lifecycle and telemetry streams are comparable.
Make the auto-commit split explicit: lifecycle streams use Spring-managed commits, while telemetry keeps Kafka auto-commit.

<a id="demo-50"></a>
### DEMO-50 - Rework load generator delegation

_Date: 2026-06-05_

Replace fake fallback entities in the demo load-test generator with bounded prerequisite-driven generation.
Keep the string-based load profile and existing per-topic traffic split while letting requested events emit real upstream events when state is cold.
Report generator outcomes as emitted, delegated, and blocked instead of real versus fake.
Remove the obsolete fake entity prefix configuration from load-test config and local/internal-lab launch paths.

<a id="demo-51"></a>
### DEMO-51 - Add brewing-step key bursts

_Date: 2026-06-05_

Add configurable same-key burst generation for `BATCH_BREWING_STEP_COMPLETED` load-test events.
Keep each burst within the remaining brewing steps for the selected batch so lifecycle state remains valid.
Count burst messages in generator diagnostics so reported emitted traffic matches producer output.

<a id="demo-52"></a>
### DEMO-52 - Add brewing-step registry receipts

_Date: 2026-06-05_

Add a legacy HTTP registry acknowledgement for `BATCH_BREWING_STEP_COMPLETED` processing.
Persist registry receipt data so step processing has a realistic external acceptance gate before audit completion.
Keep the registry endpoint configurable separately from existing model endpoints while allowing local stubs to serve all dependencies.

<a id="demo-53"></a>
### DEMO-53 - Add naive Spring Kafka coroutine profile

_Date: 2026-06-07_

Add a separate `spring-kafka-coroutines-naive` profile for comparing a simple Spring Kafka batch-listener admission path with coroutine workers.
Keep the implementation isolated from CKC runtime code while reusing demo contracts, suspend business services, audit logging, and shared record metrics.
Use bounded channels and blocking listener-side admission so committed/enqueued records can be lost during graceful shutdown or crash scenarios.

<a id="demo-54"></a>
### DEMO-54 - Flush audit last on graceful shutdown

_Date: 2026-06-11_

Add a demo application lifecycle component that keeps the dedicated TCP audit appender alive until the final Spring shutdown phase.
Reuse the existing Logback audit flusher so normal graceful shutdown and the internal crash endpoint share the same flush-and-stop path.
Emit a compact shutdown marker before flushing and log audit appender state so shutdown ordering can be verified from pod logs and packet captures.
Log freshness-first dropped records as explicit audit terminal outcomes and report them separately in the audit analyzer.
Let closed-channel admission failures escape the naive Spring Kafka listener instead of swallowing them as successful batch handling.
Recover naive Spring Kafka batch admission failures without retry backoff, audit recovered records as dropped, and stop listener containers promptly before closing worker channels.
Add an optional local-dev Docker Compose audit profile that runs Fluent Bit and archives audit chunks under `.demo-infra`.

<a id="demo-55"></a>
### DEMO-55 - Align consumer retry audit semantics

_Date: 2026-06-19_

Make demo audit records distinguish retryable processing attempts from terminal consumer outcomes.
Keep `C`, `D`, and `F` aligned across CKC, Spring Kafka, Confluent Parallel Consumer, and the naive coroutine profile.
Configure bounded retry behavior for demo failures that are expected to come mostly from Redis and Armeria client calls.
Update the shared audit analyzer and tests so retry attempts do not look like conflicting terminal outcomes.
Add drop reason details to demo audit records and analyzer summaries, including already-processed metadata skips after rebalance.
Switch the demo telemetry default to freshness-first-by-key for the CKC comparison profile and raise internal-lab CKC queue capacities.

<a id="demo-56"></a>
### DEMO-56 - Add alternative record age metrics

_Date: 2026-06-23_

Emit CKC-style record age measurements from alternative demo consumer implementations.
Enable percentile histograms for the record age metric so freshness-first runs expose queueing and staleness behavior.
Update the shared Grafana dashboard to compare record age percentiles across CKC and alternative consumer profiles.

<a id="demo-57"></a>
### DEMO-57 - Add cauldron telemetry gap metrics

_Date: 2026-06-24_

Measure the event-time gap between consecutive processed cauldron telemetry updates using Redis-backed ETA context state.
Keep the metric resilient to consumer rebalance by deriving the previous timestamp from persisted business state instead of per-pod memory.
Expose the gap distribution in Grafana so freshness-first runs show how often each cauldron state is refreshed.

<a id="demo-58"></a>
### DEMO-58 - Unify external record metrics

_Date: 2026-07-01_

Bring Confluent Parallel Consumer profiles onto the same CKC-style record metric adapter used by Spring Kafka external profiles.
Record freshness-first stale drops as `ckc.record.dropped` in addition to audit records.
Keep adapter-specific retry and acknowledgement behavior while sharing processed, failed, and dropped metric semantics.

<a id="demo-59"></a>
### DEMO-59 - Stabilize demo context tests

_Date: 2026-07-02_

Fix demo Spring context tests that can fail with Armeria bind conflicts when multiple profile contexts run in the same Gradle test task.
Keep the full `ckc-demo` test task runnable so merge checks do not rely only on targeted test subsets.

<a id="demo-60"></a>
### DEMO-60 - Add CKC sync Loom profile

_Date: 2026-07-03_

Add a `ckc-sync-loom` Spring profile for comparing blocking CKC demo handlers on virtual threads.
Reuse the existing synchronous demo services while making the processing dispatcher differ from the `ckc-sync` IO baseline.
Cover the profile identity and bean wiring with demo Spring context tests.

<a id="infra-44"></a>
### INFRA-44 - Add dedicated Fluent Bit audit ingestion

_Date: 2026-06-03_

Run a dedicated Fluent Bit audit collector alongside internal-lab host services and prepare the same ingestion model for AWS EKS.
Archive compact audit records per run without reusing Redis as a temporary store.
Fail internal-lab runs fast when the audit collector is unavailable or cannot keep up with the generated load.

<a id="infra-45"></a>
### INFRA-45 - Update compact audit archive and analyzer flow

_Date: 2026-06-04_

Update the internal-lab audit analyzer to understand the compact `P`, `C`, and `F` payload formats now emitted by the demo app and load-test.
Drop dependence on per-record run and writer identifiers by cleaning the shared live audit log before each test run and archiving only fresh records.
Keep the existing Fluent Bit JSON-over-TCP collector and internal-lab orchestration, but align the file parsing and summary outputs with the new payload contract.

<a id="infra-46"></a>
### INFRA-46 - Fix internal-lab Redpanda script compatibility

_Date: 2026-06-04_

Fix the internal-lab Kafka exporter startup flags so the observability container starts cleanly against the current exporter image.
Reduce noisy exporter readiness failures during `update-lab.sh` while keeping lag metrics optional for test execution.
Keep `run-test.sh` drain waiting functional on Redpanda by preserving or tightening the existing `rpk`-based fallback when Prometheus lag metrics are unavailable.
Persist internal-lab Prometheus TSDB on the lab host and avoid unconditional Prometheus restarts during routine lab updates.
Split internal-lab update fingerprints so test-definition and Helm-only changes can skip unnecessary Gradle builds, base redeploys, and stubs restarts.

<a id="infra-47"></a>
### INFRA-47 - Add chunked local audit archive analysis

_Date: 2026-06-05_

Routed internal-lab Fluent Bit audit records into a local audit archiver instead of one long-lived file.
The archiver writes completed gzip chunks under the live audit directory and resets cleanly before each run.
The audit analyzer now supports chunk directories, gzip input, watch mode, stop-file finalization, and visible run-test progress during test execution.
Filtered internal-lab Redpanda lag fallback series so the dashboard does not show blank consumer-group legends.
Kept the AWS audit path untouched until the local lab flow has stabilized.

<a id="infra-48"></a>
### INFRA-48 - Restore Redpanda CPU dashboard panel

_Date: 2026-06-05_

Diagnose the empty Redpanda CPU panel in the internal-lab Grafana dashboard.
Replace the process-exporter-based CPU and memory queries with Redpanda's native public metrics.
Keep the CPU panel unit in millicores and the memory panel in bytes so they remain comparable with the existing host service panels.

<a id="infra-49"></a>
### INFRA-49 - Clamp Redpanda CPU panel

_Date: 2026-06-05_

Clamp the Redpanda CPU dashboard query to the internal-lab Redpanda shard capacity.
Prevent native public-metrics counter spikes from rendering impossible CPU values in Grafana.
Keep the panel in millicores so normal readings stay comparable with the other host-service CPU panels.

<a id="infra-50"></a>
### INFRA-50 - Add audit processing order analysis

_Date: 2026-06-05_

Expand the internal-lab audit analyzer with terminal processing order checks.
Report out-of-order terminal records by Kafka partition and by `(topic, partition, message key)`.
Keep the checks usable for comparing CKC and Confluent ordered-by-key and ordered-by-partition modes.

<a id="infra-51"></a>
### INFRA-51 - Optimize audit analyzer memory use

_Date: 2026-06-06_

Investigate why chunked internal-lab audit analysis still grows memory without bound.
Change the analyzer from full-record retention to bounded aggregation: close and evict records after both publish and terminal outcomes are accounted for.
Keep only open records for a short timeout window and preserve aggregate counters, latency buckets, duplicate counts, conflict counts, and order checks.
Set internal-lab load-test topics to short rolling retention, about five minutes by default, so multi-hour runs do not retain obsolete Kafka data.

<a id="infra-52"></a>
### INFRA-52 - Use process-exporter Redpanda CPU metrics

_Date: 2026-06-06_

Switch the internal-lab Redpanda CPU dashboard panel from native `redpanda_cpu_busy_seconds_total` to process-exporter CPU accounting.
Keep Redpanda and Redis host-service CPU panels based on the same metric family so stop-time native counter spikes do not hide normal CPU load.
Restart process-exporter after host services are up so the Redpanda process group is present before Grafana uses it.

<a id="infra-53"></a>
### INFRA-53 - Reduce audit analyzer CPU cost

_Date: 2026-06-06_

Benchmark the Python audit analyzer on real internal-lab gzip chunks before and after optimization.
Reduce per-record CPU overhead in the streaming hot path so live analysis does not compete with the load test for a full CPU core.
Keep the bounded-memory behavior, processing-order checks, duplicate counters, and latency summaries added by the previous analyzer tasks.
Use a lighter live-run summary mode and tuple-backed record keys after validating the change against 10.85M real audit records on optilab.

<a id="infra-54"></a>
### INFRA-54 - Restore per-topic audit order summaries

_Date: 2026-06-07_

Restore topic-level visibility for audit processing-order checks after the optimized live-run summary hid mixed-topic behavior.
Track per-topic order counters inside the existing partition/key order pass instead of rebuilding full per-topic audit state.
Restore full per-topic audit summaries in internal-lab runs, including published, processed, missing, duplicate, without-publish, order, and latency counters.
Move internal-lab audit analysis out of the load-test runtime path: collect chunks during the run, then run the analyzer once after the generator exits and consumer lag drains.
Replace the legacy text report with `summary.yaml`, remove online-analysis flags from the analyzer path, and keep ordering output focused on out-of-order counters only.
Include the selected run configuration in the YAML report and remove static latency summaries so delivery correctness stays the focus.

<a id="infra-55"></a>
### INFRA-55 - Refactor lab infrastructure entrypoints

_Date: 2026-06-15_

Refactor demo infrastructure so local scripts only create, update, or connect to target lab hosts.
Move long-running test execution behind target-host entrypoints that can be run from `tmux`.
Split environment-owned Helm assets while keeping shared orchestration and audit-analysis logic reusable.
Remove the PowerShell script surface and keep Windows usage centered on Git Bash-compatible shell entrypoints.
Move internal-lab entrypoints into `assets/bin`, implementation scripts into `assets/libexec`, and reusable audit tools into `shared/audit`.
Reshape AWS so local scripts create/update/connect, while lab lifecycle and test commands live under runner-side assets.

<a id="infra-56"></a>
### INFRA-56 - Add freshness fairness audit metrics

_Date: 2026-06-15_

Add audit analyzer metrics that show per-key telemetry processing fairness under lossy freshness-first modes.
Report distribution skew, starvation gaps, and processed/dropped ratios for cauldron telemetry keys.
Add internal-lab test and deployment profiles that generate telemetry-only fixed-fleet pressure for comparing `FRESHNESS_FIRST_DROP_OLDEST`, `FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY`, and stale-threshold discard behavior.

<a id="infra-57"></a>
### INFRA-57 - Add test definition chaos steps

_Date: 2026-06-16_

Start adding a chaos-steps section to test definitions with offsets from test start, scenario type, and scenario parameters.
Cover initial Kubernetes pod disruption scenarios: deleting a random pod and triggering the internal crash endpoint in a random pod.
Cover demo-stubs runtime profile changes, including switching to a named profile and resetting back to the default profile.
Add an internal-lab chaos test definition for the 15-minute 3000 TPS scenario.
Replace the custom audit archiver with Fluent Bit file output, analyze a single completed audit log offline, and gzip it after analysis.
Remove noisy per-ack load-test stdout logging and make analyzer delivery matching exact by default for long chaos delays.

<a id="infra-58"></a>
### INFRA-58 - Reorganize internal-lab server runtime layout

_Date: 2026-06-27_

Replace source-oriented server directories such as `assets`, `shared`, and `workspace` with responsibility-oriented runtime paths.
Keep local repository ownership intact while mapping uploaded files to lab-host `bin`, `libexec`, `helpers`, `helm`, `docker`, `grafana`, and `test-definitions` directories.
Clean up install and update scripts so fresh installs and incremental updates produce the same lab-host structure.

<a id="infra-59"></a>
### INFRA-59 - Add internal-lab test bundles

_Date: 2026-06-27_

Add bundle definitions for sequentially running the same internal-lab test against multiple deployment profiles.
Provide a lab-host bundle runner that calls the existing single-test runner for each bundle entry and records a per-bundle summary.
Start with a comparison bundle based on the current lab settings plus Confluent Reactor and naive Spring Kafka profiles.

<a id="infra-60"></a>
### INFRA-60 - Add audit freshness gap distributions

_Date: 2026-06-30_

Add audit analyzer output that counts how many dropped same-key records preceded each processed record.
Report the distribution alongside existing freshness fairness summaries so freshness-first-by-key runs show actual per-key refresh behavior.
Include timing context for dropped-to-processed gaps where audit timestamps allow it.

<a id="infra-61"></a>
### INFRA-61 - Extend internal-lab Prometheus retention

_Date: 2026-07-01_

Keep internal-lab Prometheus scraping at a 15-second interval for load-test charts with lower storage churn.
Increase TSDB retention from a short same-day window to three days so recent runs remain visible after midnight.
Raise the retention size cap while keeping an explicit disk guard for the dedicated lab host.

<a id="infra-62"></a>
### INFRA-62 - Remove native PC record dashboard metrics

_Date: 2026-07-02_

Remove native Confluent Parallel Consumer record throughput, failure, and processing-duration series from the shared Grafana dashboard.
Use the unified `ckc.record.*` metrics for Confluent profiles after the external metric adapter change.

<a id="infra-63"></a>
### INFRA-63 - Add CKC sync Loom lab profile

_Date: 2026-07-03_

Add an internal-lab Helm deployment profile for the `ckc-sync-loom` demo profile.
Keep the profile aligned with the existing `ckc-sync` baseline so tests can compare dispatcher behavior directly.
Add a small internal-lab bundle for running the IO and Loom CKC sync profiles back to back.

<a id="infra-64"></a>
### INFRA-64 - Add application pod aggregate panels

_Date: 2026-07-03_

Update the Grafana Application Pods CPU and memory panels to honor selected pod filters.
Keep per-pod series visible while adding sum and average aggregate series for the selected pods.
Make deployment-level and typical-pod resource usage visible in the same panel.

<a id="infra-65"></a>
### INFRA-65 - Add internal-lab network chaos

_Date: 2026-07-04_

Add scheduled internal-lab chaos steps for Redis and Kafka network degradation.
Support reversible host-service disruption scenarios that fit the existing test-definition DSL.
Document example scenarios so lab runs can exercise slow downstream state, slow Kafka access, and service restarts.
Add a network-chaos smoke definition for validating the host-level tc/iptables path.
Add a targeted queue-backlog crash comparison with large order/batch worker queues and low worker concurrency to expose listener-accepted records lost on app crashes.

<a id="infra-66"></a>
### INFRA-66 - Add event-type aggregation toggle

_Date: 2026-07-07_

Add a Grafana dashboard variable that switches CKC order and batch record panels between per-event-type series and aggregated event-type series.
Keep the existing split-by-event-type view as the default so current dashboard behavior is preserved.

<a id="core-30"></a>
### CORE-30 - Add Spring Boot starter

_Date: 2026-07-08_

Added a production Spring Boot starter module for configuring CKC consumers from application properties.
The starter discovers annotated `CkcConsumer` beans, binds each bean to a named consumer configuration, and manages CKC lifecycle through Spring.
The first iteration keeps the API focused on class-level consumer declarations instead of Spring Kafka-style method listener annotations.

<a id="core-31"></a>
### CORE-31 - Rename Micrometer metrics schema API

_Date: 2026-07-09_

Rename the Micrometer consumer metrics entry point from factory-oriented naming to schema-oriented naming.
Fold record-driven tag schema declarations into the metrics schema API so Spring configuration can model metric families directly.
Update KDoc, README examples, demo wiring, and tests around the new naming.

<a id="core-32"></a>
### CORE-32 - Add Spring Boot metrics configuration

_Date: 2026-07-09_

Add Spring Boot configuration for choosing CKC metrics implementation and declaring Micrometer metric schemas.
Move record-driven Micrometer tag extractors and custom `ConsumerMetrics` resolution to annotated beans.
Keep business consumer interfaces focused on processing while metrics wiring stays in Spring infrastructure.

<a id="core-33"></a>
### CORE-33 - Add Spring Boot retry schemas

_Date: 2026-07-09_

Add named retry schemas to the Spring Boot starter so consumers can share ordered retry rules.
Resolve exception class names from configuration into the existing core `RetryPolicy` model.
Support a default retry schema and per-consumer schema overrides without inline retry rule shortcuts.

<a id="core-34"></a>
### CORE-34 - Add Spring Boot lifecycle controls

_Date: 2026-07-09_

Add configurable Spring lifecycle phase and bounded shutdown for starter-managed CKC consumers.
Keep graceful drain and commit semantics in core while making starter shutdown wait time explicit.
Log consumer startup and shutdown diagnostics so configured consumers are visible during application boot.

<a id="core-35"></a>
### CORE-35 - Add Spring Boot startup banner

_Date: 2026-07-09_

Add a minimal CKC banner to the Spring Boot starter startup logs.
Expose the starter implementation version through jar manifest metadata and fall back to a development marker on plain classpaths.

<a id="core-36"></a>
### CORE-36 - Add Spring Boot startup validation

_Date: 2026-07-09_

Validate starter-managed consumer declarations before building CKC runtimes.
Fail fast on duplicate handlers, missing handlers or configuration, invalid subscriptions, missing Kafka essentials, and unknown schemas.
Improve startup diagnostics so each resolved consumer logs its handler, cluster, subscription, group, processing, retry, and metrics configuration.

<a id="core-37"></a>
### CORE-37 - Add Spring Boot configuration metadata

_Date: 2026-07-09_

Add starter configuration metadata so IDEs can offer completion and descriptions for `ckc.*` properties.
Document the full configuration structure in the starter README, including lifecycle, metrics, retry schemas, clusters, and consumers.

<a id="core-38"></a>
### CORE-38 - Add Spring Boot dispatcher definitions

_Date: 2026-07-10_

Add named processing dispatcher definitions to the Spring Boot starter.
Keep built-in coroutine dispatchers available through reserved names while allowing configured fixed-thread and virtual-thread dispatchers.
Let consumers reference dispatchers by name so runtime threading remains visible in application configuration.
Update the CKC Spring Boot demo profile to use a configured fixed-thread dispatcher definition.

<a id="core-39"></a>
### CORE-39 - Add Spring Boot health indicators

_Date: 2026-07-10_

Add optional Spring Boot Actuator health integration for starter-managed CKC consumers.
Report registered consumers, auto-startup settings, running state, subscriptions, cluster, and processing configuration.
Keep this first health layer based on starter lifecycle state until core exposes deeper poll-loop and partition runtime snapshots.

<a id="core-40"></a>
### CORE-40 - Add runtime state snapshots

_Date: 2026-07-10_

Expose lightweight runtime state snapshots from CKC consumers.
Include lifecycle, poll-loop, partition, and processing-runtime state that can be read without blocking Kafka poll threads.
Use the snapshots in Spring Boot health details as the next step toward richer readiness and degraded-state diagnostics.

<a id="core-41"></a>
### CORE-41 - Rename ProcessingMode values

_Date: 2026-07-13_

Rename public `ProcessingMode` enum values to make ordering and freshness behavior clearer in configuration.
Update repository-owned demo, infra, starter metadata, and documentation references to the new names.
Do not keep compatibility aliases for the old pre-release names.

<a id="core-42"></a>
### CORE-42 - Add freshness max record age

_Date: 2026-07-13_

Add an optional freshness-first max record age setting for dropping stale records before user handling.
Reject non-null freshness expiry configuration for at-least-once modes so delivery semantics stay explicit.
Expose the setting through repository-owned Spring Boot and demo configuration.

<a id="core-43"></a>
### CORE-43 - Rename processing runtimes

_Date: 2026-07-13_

Rename internal record processing runtime classes so their names align with the current `ProcessingMode` values.
Keep behavior unchanged while updating core wiring and tests.

<a id="core-44"></a>
### CORE-44 - Add processing MDC context

_Date: 2026-07-15_

Add an optional record processing context hook to CKC core.
Wire the Spring Boot starter to provide coroutine-safe MDC context for record processing and failure handling.
Keep the disabled path lightweight so applications can turn MDC off without per-record map or MDCContext allocation.

<a id="core-45"></a>
### CORE-45 - Harden starter startup diagnostics

_Date: 2026-07-15_

Audit the Spring Boot starter validation surface before the first release.
Close gaps in startup diagnostics and lifecycle shutdown behavior tests.
Keep the work focused on starter-managed consumers without changing demo infrastructure.
Align `SmartLifecycle.isRunning()` with the lifecycle bean state so manual-only consumers still receive shutdown callbacks.

<a id="core-46"></a>
### CORE-46 - Split starter auto-configuration internals

_Date: 2026-07-15_

Refactor the large Spring Boot starter auto-configuration source file into focused internal implementation files.
Keep the existing public annotations, properties, lifecycle, registry, and configuration behavior unchanged.
Use the existing starter and demo profile tests as regression coverage.
Leave `CkcSpringBootAutoConfiguration` as the small Spring entrypoint and move lifecycle, runtime resolution, validation, metrics, retry, dispatcher, MDC, and banner logic into internal files.

<a id="core-47"></a>
### CORE-47 - Add starter public API KDoc

_Date: 2026-07-15_

Add concise KDoc to the Spring Boot starter contracts that users and code readers are expected to see.
Document the consumer contract, binding annotation, registry, properties root, and metrics annotations.
Keep implementation helpers undocumented unless a short comment clarifies their role.
Cover lifecycle and auto-configuration entrypoints without adding noisy comments to internal helper code.

<a id="core-48"></a>
### CORE-48 - Polish starter release surface

_Date: 2026-07-15_

Review the Spring Boot starter release surface after the recent configuration additions.
Keep configuration metadata, README examples, demo profile settings, and documented defaults aligned with the implementation.
Use starter and demo profile tests as regression coverage.
Document the full demo profile as the runnable reference and add profile assertions for lifecycle, health, MDC, dispatcher, retry, and cluster defaults.

<a id="demo-61"></a>
### DEMO-61 - Add CKC Spring Boot demo profile

_Date: 2026-07-09_

Added a parallel demo profile named `ckc-spring-boot` that exercises the Spring Boot starter in a normal application shape.
Kept the existing hand-wired `ckc` profiles intact while moving the new profile's CKC runtime settings into application configuration.
The demo profile keeps code focused on annotated consumer classes and business handling.

<a id="demo-62"></a>
### DEMO-62 - Add CKC Spring Boot audit metrics

_Date: 2026-07-09_

Use the starter custom metrics hook in the `ckc-spring-boot` demo profile.
Keep Micrometer record metrics while wrapping retry and drop callbacks with demo audit logging.
This lets internal-lab audit analysis see the same terminal and retry signals for starter-backed CKC consumers.

<a id="demo-63"></a>
### DEMO-63 - Add configurable demo processing dispatchers

_Date: 2026-07-13_

Replace profile-specific dispatcher experiments with a runtime dispatcher setting for demo consumers that use coroutine dispatchers.
Keep existing default behavior while allowing fixed threads, `Dispatchers.Default`, `Dispatchers.IO`, or virtual threads where the profile supports them.
Remove the need for a separate `ckc-sync-loom` Spring profile by selecting virtual threads through configuration.
Keep the legacy internal-lab `ckc-sync-loom` overlay as a compatibility alias for `ckc-sync` plus virtual dispatcher mode until the Helm profile cleanup task removes it.

<a id="demo-64"></a>
### DEMO-64 - Add optional Lettuce metrics

_Date: 2026-07-16_

Enable native Lettuce Micrometer command latency metrics for the demo application Redis client.
Keep the setting optional so Redis client metric cardinality can be disabled when it is not needed.
Expose the setting through internal-lab test launch as `--lettuce-metrics true|false` and bundle metadata.
Add Grafana visibility for Redis command throughput and latency on the shared dashboard.

<a id="demo-65"></a>
### DEMO-65 - Disable load-test audit appender when audit is off

_Date: 2026-07-17_

Prevent the load-test process from initializing the audit TCP appender when `AUDIT_LOG_ENABLED=false`.
Keep publish audit records available when audit logging is enabled.
Cover the disabled path so smoke runs without audit do not emit connection-refused warnings.

<a id="demo-66"></a>
### DEMO-66 - Add profile timeline labels

_Date: 2026-07-20_

Add a small demo profile label component for the profile timeline metric.
Keep plain names for profiles where dispatcher variants are not meaningful.
Include dispatcher names and fixed worker counts for CKC, CKC sync, and comparable coroutine/parallel-consumer demo profiles.

<a id="demo-67"></a>
### DEMO-67 - Add Thread Stats metrics

_Date: 2026-07-26_

Connect the demo application to the local Thread Stats Spring Boot starter.
Expose bounded JVM platform-thread activity metrics through the existing Micrometer/Prometheus endpoint.
Start with reusable thread-name groups for CKC workers, Kafka clients, Armeria, model clients, Redis, and JVM/system threads.
Leave Grafana dashboard panels and raw thread dump artifact collection for follow-up tasks.

<a id="infra-67"></a>
### INFRA-67 - Add CKC Spring Boot lab profile

_Date: 2026-07-09_

Added internal-lab Helm deployment and test-bundle support for running the `ckc-spring-boot` demo profile.
Kept it parallel to existing CKC profiles so the starter-backed application shape can be smoke-tested without replacing hand-wired CKC deployments.

<a id="infra-68"></a>
### INFRA-68 - Add selectable internal-lab Kafka broker

_Date: 2026-07-10_

Add an internal-lab broker selector so tests can run against either Redpanda or Apache Kafka while preserving the existing Kafka API endpoint.
Run the Apache Kafka option on the official `apache/kafka:4.3.1` image with share-group broker settings enabled for single-node experiments.
Keep topic/group reset scripts compatible with both broker implementations.
Generalize Grafana broker CPU visibility so Redpanda and Apache Kafka runs can be inspected from the same dashboard.
Carry the selected broker through run metadata, drain waiting, chaos service actions, and internal-lab documentation.

<a id="infra-69"></a>
### INFRA-69 - Add dynamic internal-lab run planner

_Date: 2026-07-11_

Replace static internal-lab deployment profile selection with a generated run plan based on consumer profile, base TPS, capacity factor, stubs latency, and processing modes.
Keep existing runner controls for processing, audit logging, metrics, worker dispatcher threads, Kafka implementation, and environment overrides.
Print the full computed plan before destructive setup and persist it in run metadata and generated lab state for post-run analysis.
Use measured per-topic capacity models from test definitions when available, support explicit per-topic processing modes, and allow profile-scoped manual plan edits before setup.

<a id="infra-70"></a>
### INFRA-70 - Simplify internal-lab Helm profiles

_Date: 2026-07-13_

Reduce internal-lab Helm overlays to a single generic manual/debug profile while generated run plans own Spring profile, topic partitions, and tuning.
Move experiment variants such as partition ordering, freshness-first, queue-loss, and virtual dispatcher selection into explicit run-test flags and bundle entries.
Move test definitions and internal-lab bundles out of `demo/infra/shared` into `demo/infra/internal-lab/assets` and AWS-owned directories so shared infra only carries orchestration, audit, and Grafana assets.
Add a bundle snippet helper that converts the latest tuned single run into a ready-to-paste bundle `tests:` item.
Make dispatcher selection profile-aware and allow fixed worker thread tuning only when the selected dispatcher is `FIXED`.
Show external hardcoded stale-record filtering as `HARDCODED_FRESHNESS_FIRST_DROP_EXPIRED` while mapping generated application values to the existing enum.
Give worker-based `AT_LEAST_ONCE_PARTITION_ORDERING` topics enough partitions while keeping pollers fixed and scaling workers.
Reuse previous processing modes only when the selected run profile is unchanged; otherwise fall back to the new profile defaults.
Let interactive run-plan edits change per-topic processing modes and show each editable field on its own prompt block.
Prompt for per-topic processing modes before generating the run plan so capacity calculations use the selected modes.

<a id="infra-71"></a>
### INFRA-71 - Add selectable run replicas

_Date: 2026-07-15_

Make the internal-lab dynamic run replica count selectable before plan generation.
Use the selected replica count when rounding topic partitions and computing per-pod workers or pollers.
Keep the profile default as the fallback for non-interactive runs and unchanged previous-profile launches.
Persist the chosen replica count into run metadata/current deployment state and carry it through bundle snippets.
Keep generated worker-based topic partitions at least equal to replica count so every pod can receive an assignment.

<a id="infra-72"></a>
### INFRA-72 - Add selectable demo-stubs replicas

_Date: 2026-07-16_

Add an internal-lab test-run parameter for selecting how many demo-stubs pods to run.
Pass the selected count through stubs deployment, current deployment state, and run metadata.
Keep the chart default as the fallback for existing non-interactive runs.

<a id="infra-73"></a>
### INFRA-73 - Refine Grafana overview controls

_Date: 2026-07-16_

Add a common top-level throughput panel so load-test progress can be compared against the target rate at a glance.
Rename the top dashboard row to cover shared run-level signals instead of only the active consumer profile.
Restore the event-type breakdown control wording while keeping split and aggregated behavior for event and Redis command panels.

<a id="infra-74"></a>
### INFRA-74 - Add step-rate test definition

_Date: 2026-07-16_

Add an internal-lab `step-rate` test definition for controlled throughput discovery.
Ramp the load by ten percentage points over one minute, then hold each step for three minutes.
Continue the sequence through 100 percent of the selected base TPS and finish with a short cool-down.

<a id="infra-75"></a>
### INFRA-75 - Fix Grafana breakdown toggle

_Date: 2026-07-16_

Keep the Grafana event breakdown variable to exactly two visible choices: split and aggregated.
Use a normalized `breakdown` label so event panels split by event type and Lettuce panels split by Redis command.
Avoid comma-separated custom variable values that Grafana expands into extra choices.

<a id="infra-76"></a>
### INFRA-76 - Add internal-lab Loki log collection

_Date: 2026-07-17_

Add persistent internal-lab application log collection so pod restarts do not erase useful runtime logs.
Wire Loki into the host observability stack and provision it as a Grafana datasource.
Deploy a Kubernetes log collector that forwards pod stdout/stderr with run, namespace, pod, container, and application labels.

<a id="infra-77"></a>
### INFRA-77 - Move internal-lab artifacts into results

_Date: 2026-07-17_

Move internal-lab run artifacts out of the historical top-level audit folder and into `/opt/ckc-lab/results/runs/<run-id>`.
Keep audit records, analyzer output, run metadata, and runner logs together under each run directory.
Store bundle logs and summaries under `/opt/ckc-lab/results/bundles/<bundle-set-id>` so later bundle export work has a stable root.

<a id="infra-78"></a>
### INFRA-78 - Use test-definition base TPS defaults

_Date: 2026-07-17_

Default internal-lab dynamic run planning to the selected test definition's `load_test.base_tps`.
Stop carrying a previous deployment's `BASE_TPS` into unrelated smoke or comparison runs.
Keep explicit `--base-rate` and interactive overrides available for intentional load changes.

<a id="infra-79"></a>
### INFRA-79 - Add internal-lab result export

_Date: 2026-07-17_

Add a lab-side export command for packaging run and bundle result artifacts into a portable archive.
Include copied run/bundle files, Grafana dashboard provisioning, a manifest, and Loki log extracts keyed by run id.
Keep Prometheus/Grafana replay out of scope for this first export step.

<a id="infra-80"></a>
### INFRA-80 - Add internal-lab result restore

_Date: 2026-07-17_

Add a local restore workflow for exported internal-lab result archives.
Provide Docker Compose wiring for Grafana and Loki using the exported dashboards and provisioning.
Import exported Loki JSONL records back into Loki so archived pod logs can be inspected after the lab run is gone.

<a id="infra-81"></a>
### INFRA-81 - Export and restore internal-lab metrics

_Date: 2026-07-18_

Export internal-lab Prometheus metrics together with result archives.
Add a restore runner that starts Docker Compose, imports exported metrics and Loki logs, waits for `q`, then tears down the local stack.
Remove redundant per-run load-test stdout files now that pod logs are exported through Loki.

<a id="infra-82"></a>
### INFRA-82 - Continue bundles after failed tests

_Date: 2026-07-18_

Keep internal-lab bundles running remaining tests after one test fails.
Preserve failed run directories in bundle summaries so exports include negative results for comparison.
Keep explicit user interruption as a stop condition.

<a id="infra-83"></a>
### INFRA-83 - Restructure result exports

_Date: 2026-07-19_

Export internal-lab results as directories instead of a single archive.
Limit Prometheus snapshot blocks to the selected run or bundle time window.
Keep restore-ready logs and metrics in a tar archive, write a readable summary, and copy audit files separately per run.

<a id="infra-84"></a>
### INFRA-84 - Print restore dashboard link

_Date: 2026-07-19_

Print a direct Grafana dashboard link when running a restored export.
Use the exported metrics or Loki time window from `manifest.json` so the link opens on the experiment interval.
Keep the plain Grafana, Prometheus, and Loki service links visible for fallback navigation.

<a id="infra-85"></a>
### INFRA-85 - Replace bundles with experiment targets

_Date: 2026-07-20_

Rename the internal-lab comparison bundle concept to experiments.
Model each experiment as one test definition and base TPS executed against explicit consumer targets.
Keep per-target planning latency assumptions in the experiment instead of using a capacity factor.
Move mutable workload YAML under a dedicated internal-lab workloads catalog.
Move reusable consumer-profile planner capabilities into the shared workloads catalog and keep deployment/env overrides in experiment definitions.
Keep the manual-run helper by turning it into a target draft generator for copy-pasting into experiments.
Have the planner emit work-channel capacity, including freshness-by-key telemetry capacity based on the effective fixed fleet.
Make result export default to the latest experiment and autodetect explicit run or experiment ids.
Export Prometheus metrics through bounded query-range blocks instead of copying whole snapshot blocks.
Keep the exported dashboard summary compact and preserve bare Prometheus metrics used by state-timeline panels.
Export raw Prometheus samples instead of query-range evaluation samples so timeline panels do not get lookback overlap.
Use a short restored-Prometheus query lookback to avoid extending rebuilt info gauges across target boundaries.
Keep export helper links readable and print direct Dashboard, Prometheus, and Loki restore links.

<a id="infra-86"></a>
### INFRA-86 - Prebuild Loki restore data

_Date: 2026-07-23_

Move Loki log ingestion from local restore startup into the export phase.
Build a ready-to-mount Loki data directory with the same Loki image and config carried by the export.
Keep restore startup focused on copying prepared Prometheus and Loki data into runtime directories and starting Grafana.

<a id="infra-87"></a>
### INFRA-87 - Expand sync dispatcher comparison

_Date: 2026-07-23_

Replace the dispatcher-focused experiment with `consumer-capacity-comparison` and extend it with external consumer baselines.
Add a `capacity_6min` test definition for order and batch capacity runs.
Add Confluent Parallel Consumer Reactor and Spring Kafka targets alongside the existing CKC sync dispatcher variants.
Keep the experiment focused on comparable internal-lab target configuration without changing runtime code.

<a id="infra-88"></a>
### INFRA-88 - Add experiment target Helm overrides

_Date: 2026-07-23_

Add target-scoped Helm override support for generated internal-lab experiment runs.
Allow experiments to tune demo pod `env.javaToolOptions` and Kubernetes resource requests or limits per target.
Use the override path to give the Spring Kafka baseline more JVM and pod memory without changing every experiment target.

<a id="infra-89"></a>
### INFRA-89 - Add queue capacity experiment

_Date: 2026-07-24_

Add target-level queue capacity overrides to generated internal-lab profile runs.
Create a queue capacity comparison experiment for CKC fixed dispatcher variants.
Include a Spring Kafka coroutine-naive target to compare its simpler admission/backpressure behavior against CKC pause/resume.

<a id="infra-90"></a>
### INFRA-90 - Add Thread Stats dashboard panels

_Date: 2026-07-26_

Extend the shared Grafana overview dashboard with Thread Stats panels.
Show grouped platform-thread counts, state counts, CPU usage, CPU-time rate, and allocation rate.
Keep the panels based on bounded `group` and `state` labels emitted by the Thread Stats Micrometer integration.
Leave raw thread dump collection and exported report artifacts to a separate follow-up task.

<a id="infra-91"></a>
### INFRA-91 - Apply pod filter to Thread Stats panels

_Date: 2026-07-26_

Apply the dashboard `pod` variable to all Thread Stats panel PromQL expressions.
Keep the existing `pod_grouping` selector behavior so panels can still switch between total and per-pod views.
Verify that a concrete pod selector restricts Thread Stats series to that pod.

<a id="demo-68"></a>
### DEMO-68 - Split Armeria Thread Stats groups

_Date: 2026-07-26_

Split the demo Thread Stats Armeria catch-all group into client and server groups.
Classify Armeria boss, event-loop, and blocking-task threads as server activity so idle server threads do not hide client/common activity.
Keep a final `armeria-other` fallback for future Armeria-managed thread names.

<a id="demo-69"></a>
### DEMO-69 - Expose Thread Stats Actuator snapshot

_Date: 2026-07-28_

Expose the Thread Stats Actuator endpoint through the demo application's Armeria-only HTTP setup.
Provide Boot 3.5 web endpoint discovery beans for the non-web Armeria context so Armeria's actuator starter can mount exposed endpoints.
Return grouped snapshot JSON from `/actuator/threadstats/groups` for ad hoc load-test inspection.
Remove stale demo assertions and config for Thread Stats history, logging, and dump properties that are no longer present in the current starter snapshot.
Cover the endpoint with a Spring Boot demo HTTP test.

<a id="demo-70"></a>
### DEMO-70 - Keep Armeria Actuator on the probe port

_Date: 2026-07-28_

Restore the demo Armeria internal-services port to `${SERVER_PORT:8080}` so Kubernetes startup, readiness, and liveness probes keep hitting `/actuator/health` on the application port.
Tighten the HTTP test to call Actuator endpoints through the primary Armeria server port instead of accepting any active server port.
Keep Thread Stats snapshot exposure on the same Actuator surface as health and Prometheus.

<a id="demo-71"></a>
### DEMO-71 - Classify Spring Kafka Thread Stats groups

_Date: 2026-07-28_

Add Thread Stats rules for regular Spring Kafka listener threads so lab runs no longer put the main consumer pools in `other`.
Classify Spring task scheduler, audit TCP appender, JDK HTTP client, Spring lifecycle, and `DestroyJavaVM` support threads.
Cover the expected rule bindings in the demo Spring Boot context test.

<a id="demo-72"></a>
### DEMO-72 - Classify virtual-thread runtime threads

_Date: 2026-07-28_

Add Thread Stats rules for JVM virtual-thread carrier workers and the virtual-thread unparker.
Keep these JVM runtime support threads separate from CKC workers, Kafka clients, and HTTP client pools.
Cover the expected rule bindings in the demo Thread Stats configuration test.

<a id="demo-73"></a>
### DEMO-73 - Classify common ForkJoinPool threads

_Date: 2026-07-28_

Add a Thread Stats rule for JVM common ForkJoinPool worker threads observed during CKC sync virtual-thread runs.
Keep common-pool runtime support separate from the virtual-thread carrier pool group.
Cover the rule in the demo Thread Stats configuration test.

<a id="demo-74"></a>
### DEMO-74 - Add sync JDK HTTP virtual executor flag

_Date: 2026-07-28_

Add an experimental demo setting for building sync JDK HTTP clients with a virtual-thread executor.
Share one configured JDK HTTP client across sync model and registry clients.
Keep the default JDK HTTP client executor behavior unchanged unless the flag is enabled.
Cover the default and virtual executor bindings in demo tests.

<a id="demo-75"></a>
### DEMO-75 - Add Spring Kafka thread-pool profile

_Date: 2026-07-28_

Add a Spring Kafka profile that consumes batches with low poller concurrency and hands records to bounded fixed platform-thread pools.
Use the existing synchronous demo business services so the profile isolates OS-thread processing from coroutine and virtual-thread processing.
Reuse Spring Kafka-style metrics, audit, retry, and freshness handling while giving the profile a distinct timeline label.

<a id="demo-76"></a>
### DEMO-76 - Use one demo Kafka consumer group

_Date: 2026-07-29_

Replace the per-topic demo Kafka consumer group configuration with one application-level group id.
Keep topic offsets separate through Kafka's group/topic/partition offset key instead of separate group names.
Rename Spring Kafka listener ids to a shared `spring-kafka-consumer-*` prefix so Thread Stats rules do not need one prefix per Spring Kafka profile.

<a id="demo-77"></a>
### DEMO-77 - Adapt Thread Stats cached actuator interval

_Date: 2026-07-29_

Remove the demo's manual Armeria web endpoint discovery workaround now that the Thread Stats starter orders itself before Armeria actuator discovery.
Treat `/actuator/threadstats/groups` as a cached latest-interval view instead of an on-demand sampler.
Update the actuator test to wait for `available=true` with a short sampling interval.

<a id="demo-78"></a>
### DEMO-78 - Keep Spring Kafka listener ids separate from group ids

_Date: 2026-07-29_

Set Spring Kafka listener annotations to keep their stable listener ids from becoming Kafka consumer group ids.
Preserve the shared demo group id supplied by the listener container consumer factories.
Cover the annotation contract so future listener-id changes do not reintroduce per-listener groups.

<a id="demo-79"></a>
### DEMO-79 - Add Spring Kafka virtual-thread workers

_Date: 2026-08-02_

Add a `spring-kafka-virtual-thread-pool` demo profile that keeps Spring Kafka batch pollers separate from business processing.
Run accepted records on virtual-thread-per-task workers behind the configured worker concurrency and queue admission limits.
Expose Thread Stats grouping and profile metrics for the virtual worker profile.
Allow internal-lab experiment targets to override generated parallelism knobs while keeping concrete partitions, workers, and pollers calculated by the planner.
Add a 10-minute 3m/6m/1m load-test definition and a Spring Kafka Thread Stats progression experiment for screenshot runs at 5k TPS.
Allow experiment defaults to provide `planning_latency` so only targets with different latency assumptions need local overrides.
Force that progression experiment to use the default JDK HTTP client executor so ordinary Spring Kafka runs do not inherit virtual threads from a previous deployment.
Tune Kafka consumer fetch batching in that progression experiment to reduce small-response broker noise during high-partition screenshot runs.
Raise worker queue capacities for thread-pool progression targets to twice the tuned `max.poll.records` value so worker admission does not dominate the comparison.
Pass Kafka consumer fetch overrides from experiment environment through lab prepare into generated demo Helm values.

Verification: targeted `:ckc-demo:test` profile/config tests passed, `plan-run.py` accepted the new manual partition/worker/poller shape, changed Python helpers passed `py_compile`, and changed shell scripts passed `bash -n`.

<a id="demo-80"></a>
### DEMO-80 - Add load-test producer batching controls

_Date: 2026-08-03_

Expose load-test Kafka producer `linger.ms`, `batch.size`, `compression.type`, and `buffer.memory` through environment-backed configuration.
Pass producer batching overrides through the internal lab runner and include them in run metadata for later pcap and broker CPU analysis.
Set the Thread Stats progression experiment defaults to use a larger producer linger, batch size, and buffer for many-partition comparisons.

<a id="infra-92"></a>
### INFRA-92 - Restart demo after lab image update

_Date: 2026-07-28_

Teach `update-lab.sh` to restart the existing `ckc-demo` deployment when the demo image fingerprint changes.
Wait for the rollout to complete so a lab update does not leave the cluster running stale pods against a freshly loaded `latest` image.
Report whether the demo deployment was restarted in the update summary.

<a id="infra-93"></a>
### INFRA-93 - Improve interactive run-test defaults

_Date: 2026-07-28_

Improve the internal-lab interactive `run-test.sh` path so dispatcher and planning-latency inputs use profile-aware defaults.
Keep generated run plans reproducible by storing the defaults in the shared consumer-profile catalog instead of ad hoc Bash constants.
Allow dynamic run planning to use those defaults when explicit latency flags are omitted.
Print an explicit interactive note when the selected profile does not support dispatcher selection.

<a id="infra-94"></a>
### INFRA-94 - Expose JDK HTTP executor run setting

_Date: 2026-07-28_

Add a first-class internal-lab `run-test.sh` flag for selecting the demo sync JDK HTTP client executor mode.
Wire the setting through generated Helm values, prepared deployments, current deployment state, run metadata, and experiment target env mapping.
Document how experiments can enable `JDK_HTTP_CLIENT_EXECUTOR: VIRTUAL` for sync model-client targets.

<a id="infra-95"></a>
### INFRA-95 - Add Spring Kafka thread-pool lab profile

_Date: 2026-07-28_

Add the Spring Kafka thread-pool profile to the shared internal-lab consumer profile catalog.
Make run planning expose the profile with OS-thread worker concurrency while keeping poll loop concurrency low.
Wire the profile into comparison experiments and consumer-group reset/drain helpers so it can run from both interactive tests and experiment definitions.

<a id="infra-96"></a>
### INFRA-96 - Use one demo Kafka consumer group in infra

_Date: 2026-07-29_

Expose the unified demo Kafka consumer group id through Helm values and deployment environment.
Collapse internal-lab reset and drain helpers from per-topic Spring Kafka group lists to the single `ckc-demo` group.
Update Kafka exporter filters, Grafana lag queries, and lab documentation to follow the unified group id.

<a id="infra-97"></a>
### INFRA-97 - Collect Thread Stats snapshots during runs

_Date: 2026-07-29_

Collect Thread Stats text snapshots from every running demo pod while an internal-lab load test is active.
Write timestamped, pod-delimited blocks to each run's result directory so experiment targets keep their own thread evidence.
Use the Kubernetes pod proxy to address pods directly without requiring HTTP tools inside the demo container.

<a id="infra-98"></a>
### INFRA-98 - Default internal-lab tests to Apache Kafka

_Date: 2026-08-01_

Make Apache Kafka the default broker implementation for internal-lab test runs.
Keep Redpanda available through the existing `--kafka-implementation redpanda` override and environment variable.
Align helper fallbacks and documentation so non-interactive runs use the same default as interactive runs.

Verification: `bash -n` passed for changed shell scripts, `python -m py_compile` passed for changed Python helpers, and `git diff --check` passed.

<a id="infra-99"></a>
### INFRA-99 - Attach Thread Stats agent to Apache Kafka

_Date: 2026-08-01_

Build the local Thread Stats Java agent from the sibling repository during internal-lab install and update flows.
Mount the agent into the Apache Kafka host container and expose its Prometheus endpoint on a separate port and scrape job.
Add Grafana broker Thread Stats panels that query `ckc-kafka-thread-stats` so Kafka JVM metrics stay separate from demo app metrics.
Clear `KAFKA_OPTS` for Kafka CLI helper commands so admin tools do not try to start a second agent on the broker metrics port.
Polish the Kafka agent grouping from the live optilab `/threadstats` report and restart Kafka during base redeploys so bind-mounted agent config changes take effect.
Make the Grafana application pod selector time-range aware and hide pod names from app legends when the current range/filter resolves to a single pod.

Verification: changed shell scripts passed `bash -n`, changed Python helpers passed `py_compile`, Docker Compose rendered with the Apache Kafka profile, dashboard JSON parsed, `thread-stats-agent` Maven package succeeded, and a local `-javaagent` smoke run scraped Prometheus metrics.

<a id="demo-81"></a>
### DEMO-81 - Add selectable demo HTTP clients

_Date: 2026-08-04_

Add JDK `HttpClient.sendAsync` implementations for the suspend demo model and registry clients.
Select Armeria or JDK transport with one application property while preserving the existing client interfaces and processing profiles.
Add the complementary sync-client selector so virtual-thread processing can compare JDK `send` with Armeria async I/O followed by synchronous completion waiting.
Use the option for a one-off optilab comparison before deciding whether to remove Armeria from the demo application.
Keep Armeria as the default transport for both suspend and synchronous clients after it proved more CPU-efficient in the comparison; retain JDK as an explicit experimental option.

Verification: property-binding, JDK suspend-profile, explicit JDK sync-profile, and default Armeria sync-profile context tests passed, including confirmation that each option omits the unselected client beans. The full demo suite passed 93 of 94 tests; the unrelated existing Thread Stats `/groups` endpoint test fails against the locally installed newer Thread Stats endpoint format.

<a id="infra-100"></a>
### INFRA-100 - Deploy Armeria HTTP defaults

_Date: 2026-08-04_

Deploy the updated demo image with Armeria as the synchronous and suspend HTTP-client default to optilab.
Reduce the one-off HTTP comparison to Armeria virtual-thread and coroutine targets followed by one explicit JDK coroutine target.
Make every retained transport selection explicit so stale application defaults cannot change the experiment meaning.
Add a small server-only comparison of Spring Kafka coroutine-naive and CKC, each using one fixed dispatcher thread and Armeria.

Verification: `update-lab.sh` rebuilt and loaded the demo image, restarted the deployment, and completed its rollout. The server-side HTTP experiment parser resolved three targets with explicit Armeria, Armeria, and JDK transports respectively; the replacement pod is ready on the new image. Both naive-versus-CKC targets passed server-side dry-run planning with matching load, queue, dispatcher, and Armeria settings.

<a id="infra-101"></a>
### INFRA-101 - Add grouped Thread Stats panels

_Date: 2026-08-05_

Pair detailed and smoothly stacked Thread Stats panels for CPU usage, CPU time rate, and allocation rate.
Aggregate stacked series into stable Business, Kafka, HTTP client, Redis client, and Other categories.
Treat CKC poll threads as Kafka work and virtual-thread runtime threads as business work for the demo profiles.
Use compact color-only legends throughout the Thread Stats section and keep thread counts below the comparison rows.

Verification: dashboard JSON parsed successfully, Thread Stats panel ids and layout were validated, the repository Thread Stats row matched the reviewed live dashboard exactly, and all 20 panel PromQL expressions parsed successfully against the optilab Prometheus API.

<a id="infra-102"></a>
### INFRA-102 - Show end-to-end processing latency in Grafana

_Date: 2026-08-06_

Replace the obsolete successful record-age queries with the new successful end-to-end processing latency metric.
Rename the order, batch, and cauldron panels so the dashboard presents the consumer's primary latency SLA directly.
Remove the obsolete success error-label filter from queries because the replacement metric is emitted only for successful records.

Verification: dashboard JSON parsed successfully, all three target panels retained five statistic queries, and all 15 changed PromQL expressions parsed successfully against the optilab Prometheus API.

<a id="core-49"></a>
### CORE-49 - Add adaptive at-least-once commit triggers

_Date: 2026-08-05_

Separate the contiguous processed frontier from the last successfully committed offset so failed commits remain retryable.
Advance partition trackers between commits and trigger a commit when either the pending record threshold or the time interval is reached.
Expose the record threshold through the core API and Spring Boot configuration while retaining the interval as a low-traffic fallback.

Verification: focused core offset, poll-loop, builder, and processing tests passed; the complete Spring Boot starter suite passed.
The unrelated timing-sensitive runtime queue-size test remains flaky in the complete core suite and passes in isolation.

<a id="core-50"></a>
### CORE-50 - Compact oversized OffsetTracker buffers

_Date: 2026-08-06_

Add an internal compaction operation that preserves live processed offsets while shrinking unused ring capacity.
Use hysteresis to avoid grow/shrink churn during ordinary workload variation.
Compact before commit snapshots so metadata serialization and post-restart tracker capacity reflect the useful state.

Verification: OffsetTracker, partition commit-data, metadata serializer, and poll-loop tests passed.

<a id="core-51"></a>
### CORE-51 - Replace record age with end-to-end latency

_Date: 2026-08-06_

Replace the processing-start record-age timer with latency measured from the Kafka record timestamp through successful terminal processing.
Remove the obsolete record-age metric and its failure series rather than retaining overlapping telemetry before the first release.
Align the core metrics contract, Micrometer schema, tests, and module documentation with the new SLA-oriented meaning.

Verification: the complete core, Micrometer, and Spring Boot starter test suites passed, as did focused demo metric and CKC profile tests.
The complete demo suite passed 93 of 94 tests; the unrelated existing Thread Stats endpoint-format test still fails.

<a id="demo-82"></a>
### DEMO-82 - Fix the Thread Stats actuator endpoint test

_Date: 2026-08-06_

Diagnose the persistent demo test failure against the current Thread Stats Spring Boot starter.
Align the endpoint request and assertions with the supported cached-report representation without weakening readiness coverage.
Run the focused test repeatedly and restore a clean complete demo test suite.

Verification: the focused endpoint test passed in three independent runs, and the complete demo suite passed all 94 tests.

<a id="infra-103"></a>
### INFRA-103 - Add demo context-switch observability

_Date: 2026-08-06_

Track the Kubernetes demo JVM through the internal-lab host process exporter.
Expose voluntary and nonvoluntary process context-switch rates in the shared Grafana dashboard.
Keep the process matcher specific enough to exclude other Java workloads on optilab.

Use thread-level exporter counters so the panel covers every JVM platform thread and avoids the process-level counter underflow observed when a pod PID changes.
Verification: the matcher selected exactly one live demo JVM, the exporter exposed both switch types, dashboard JSON and PromQL validation passed, and the deployed optilab Prometheus and Grafana APIs returned the new series and panel.

<a id="infra-104"></a>
### INFRA-104 - Align application Thread Stats dashboard metrics

_Date: 2026-08-06_

Replace obsolete application Thread Stats CPU, thread-count, and thread-state metric names with the unified schema.
Keep the allocation panels unchanged because their metric name remains compatible.
Validate the updated detailed and category queries against the active optilab experiment before updating the live dashboard without restarting workloads.

Verification: dashboard JSON parsed successfully, all 14 changed PromQL expressions parsed against the active optilab Prometheus, and the live Grafana API loaded the corrected panels while preserving the in-progress context-switch panel.

<a id="infra-105"></a>
### INFRA-105 - Isolate application Thread Stats panels

_Date: 2026-08-06_

Add an explicit demo scrape-job matcher to every application Thread Stats query.
Keep the existing pod selector while preventing its all-value regex from matching Kafka agent series that have no pod label.
Validate detailed and category panels against the active optilab experiment and update live Grafana without restarting workloads.

Verification: dashboard JSON parsed successfully, all 20 application Thread Stats targets executed against optilab Prometheus, broker-only groups were excluded, and live Grafana reloaded all scoped queries without restarting the experiment.

<a id="infra-106"></a>
### INFRA-106 - Generate experiment reports

_Date: 2026-08-07_

Generate a local human-readable Markdown report for every completed internal-lab experiment.
Build a stable report model from experiment definitions, run metadata, audit summaries, reusable SLA profiles, and Prometheus measurements.
Render deterministic GitHub-compatible SVG diagrams and comparison charts without coupling analysis to Markdown generation.
Evaluate exact per-record end-to-end latency from audit publish/processed pairs, including post-load drain, against profile limits and allowed violation percentages.
Show processed records, latency misses, miss percentage, maximum observed latency, and separate delivery/latency/overall results in the comparison table.
Plot load in TPS against elapsed `HH:MM`, align phase names and minute/second durations with their segments, and place chronological chaos annotations on separate levels below the chart.
Keep Evidence Bundle export and repository publication as explicit manual operations.

Verification: all 17 experiment-report and audit-analyzer tests passed, Python sources compiled, and the historical queue-backlog preview regenerated successfully.

<a id="demo-83"></a>
### DEMO-83 - Add duration-based chaos scenarios

_Date: 2026-08-08_

Replace command-style paired chaos steps with semantic instantaneous and duration-based scenarios.
Generate recovery actions automatically for duration-based degradation and outage scenarios.
Guarantee cleanup when a run finishes, fails, or is interrupted, and reject ambiguous overlapping scenarios for the same target.
Migrate the current demo test definitions without retaining compatibility with historical experiment definitions.

Verification: 24 chaos-scenario, experiment-report, and audit-analyzer tests passed; Python and Bash syntax checks passed; all current chaos definitions normalized through the new contract.

<a id="infra-107"></a>
### INFRA-107 - Render semantic chaos timelines

_Date: 2026-08-08_

Render duration-based chaos scenarios as translucent ranges and instantaneous scenarios as timeline markers.
Keep load phases aligned with the load curve and chaos descriptions in non-overlapping lanes below the chart.
Protect elapsed-time labels from vertical marker lines and add separate action and service icon slots with self-contained SVG output.
Bundle selected Kubernetes, Kafka, Redis, and Fluent Bit artwork, add a project-owned HTTP-stubs gear glyph, and retain deterministic fallbacks for unknown targets.
Keep elapsed-time labels below the plot, add solid full-height vertical grid lines, gently round load-profile corners, and align each colored scenario line with its action icon.
Use width-aware elapsed ticks, higher-contrast axes and chaos overlays, and a subtle rounded frame around the complete timeline.
Format elapsed positions as compact durations rather than clock times and remove redundant tick marks from the gridded axis.
Render stub-degradation events as expanded comparison cards containing only affected HTTP downstreams and highlighting changed p90/p95/p99/p100 delay and error-rate values.

Verification: all 27 chaos-scenario, experiment-report, and audit-analyzer tests passed; Python and Bash syntax checks passed; the queue-backlog preview rendered a three-row stub comparison, one instant marker, compact elapsed labels, and paired icon slots for both cards.

<a id="demo-84"></a>
### DEMO-84 - Scale load-test producers by topic throughput

_Date: 2026-08-11_

Model each topic as an independently scaled producer service with a configurable messages-per-second capacity per producer.
Build stable per-topic Kafka producer pools from the peak load-profile throughput while preserving same-key producer affinity.
Expose bounded Kafka producer and generator diagnostics for inspecting batching, compression, throughput, latency, backpressure, and failures.

Verification: all 28 load-test tests passed, the application distribution built successfully, and a live dry-run scrape returned per-topic pool and sent/acked/failed metrics from the embedded Prometheus endpoint.

<a id="infra-108"></a>
### INFRA-108 - Observe scaled load-test producers

_Date: 2026-08-11_

Pass per-topic producer capacity from internal-lab test definitions into the load-test runtime and keep its lab metrics endpoint fixed on port 9405.
Expose the host load-test metrics endpoint to Kubernetes Prometheus without changing the single-process internal-lab execution model.
Add Grafana producer panels for pool size, throughput, batching, compression, latency, buffer pressure, retries, and failures.

Verification: all 21 internal-lab tests passed; Python, Bash, POSIX shell, YAML, dashboard JSON, and 20 PromQL expressions validated; optilab smoke run `20260811T131027Z` completed successfully with configured pool sizes `2/2/2`, an `UP` Prometheus target, persisted capacity metadata, and samples in all 10 live Grafana producer panels.

<a id="demo-85"></a>
### DEMO-85 - Classify CPC Kafka threads

_Date: 2026-08-14_

Classify Confluent Parallel Consumer `pc-broker-poll`, `pc-control`, and `pc-pool-` threads in the existing `kafka-client` Thread Stats group.
Classify the Kafka Micrometer binder's `micrometer-kafka-metrics` threads in the same group.
Keep the Reactor processing dispatcher in the separate `confluent-parallel-worker` business group.
Cover the CPC thread-name rules in the demo configuration test.

Verification: the focused Thread Stats configuration test passed, all CPC names from the completed run resolved to the intended Kafka and business groups, and the updated demo image rolled out successfully on optilab. A live CPC actuator snapshot classified `micrometer-kafka-metrics` under Kafka and contained no `OTHER` section.

<a id="infra-109"></a>
### INFRA-109 - Compare reserved CKC workers under large poll batches

_Date: 2026-08-22_

Add a single-topic internal-lab experiment that compares 40 and 200 CKC coroutine workers on one fixed dispatcher thread and on a `ckc-sync` virtual dispatcher restricted to one carrier thread.
Shape Kafka producer and consumer batching so steady-state polls deliver at least 500 telemetry records while 40 workers remain sufficient for the configured suspend-only processing latency.
Run the real Redis/HTTP processing path and degrade all demo-stub latencies from 1 ms to 10 ms for one minute so the reserved workers are exercised during a controlled latency spike.
Keep Lettuce command metrics enabled so downstream Redis rate and latency remain observable during the comparison.
Expose poll-batch, active-worker, processing-worker CPU/allocation, and context-switch measurements in generated experiment reports so the workload premise and worker fan-out are visible alongside CPU and throughput.
Automatically disable the telemetry freshness-age limit in generated plans that select an at-least-once processing mode.
Avoid false missing-image failures in lab preparation by making the container-image checks safe under Bash `pipefail`.

Verification: all 22 internal-lab tests passed; Python and Bash syntax checks passed; all generated run plans resolved to one partition, one poll loop, required parallelism 36, and configured concurrency 40/200. Live processing-enabled optilab experiment `20260823T154958Z`, with Lettuce metrics enabled and both fail-fast VT targets first, completed all four targets and passed the large-poll-batch SLA with 597-674 average records per poll and 933-1000 maximum records per poll. During the one-minute slowdown, both 40-worker targets fell to about 3.2K records/s and accumulated about 66K-69K lag, while both 200-worker targets sustained about 4.5K records/s without additional lag. The actuator and Prometheus contained per-command Lettuce completion histograms, and the live VT deployment retained exactly one `ForkJoinPool-1-worker-1` carrier.

<a id="infra-112"></a>
### INFRA-112 - Store per-pod Thread Stats diagnostic artifacts

_Date: 2026-08-24_

Replace the monolithic Thread Stats snapshot log with paired timestamped JSON and readable text artifacts grouped by application pod.
Collect a full snapshot from every running demo pod once per minute while preserving pod identity and collection status in a machine-readable index.
Expose collection coverage in run metadata and experiment reports, and keep the artifact layout compatible with local and cloud Kubernetes access.

Verification: all 26 internal-lab tests passed; Python and Bash syntax checks passed; a live optilab collection discovered the running demo pod through Kubernetes, stored a readable 4.6 KiB text report beside its normalized 14.2 KiB full JSON snapshot, and reported 100% coverage without discovery or snapshot failures.

<a id="demo-86"></a>
### DEMO-86 - Add packet-capture tooling to lab images

_Date: 2026-08-24_

Install `tcpdump` in the demo application and load-test container images used by local and cloud lab runs.
Keep packet capture dormant by default; Kubernetes capabilities, scheduling, collection, and analysis remain infrastructure concerns.
Verify both images expose the tool without changing their application entrypoints.
Allow the load-test Gradle distribution into its Docker build context so the declared image can be built by the shared AWS workflow.

Verification: both Gradle distributions and Docker images built successfully; both containers expose tcpdump 4.99.6 with libpcap 1.10.6 while retaining their original application entrypoints.

<a id="infra-113"></a>
### INFRA-113 - Add scheduled packet captures

_Date: 2026-08-24_

Add semantic `diagnostic_steps` that schedule bounded packet captures from the load-test timeline without treating observation as chaos.
Grant `NET_RAW` and mount bounded capture storage only when diagnostics are enabled, then retrieve completed files before pod or Job cleanup.
Use the same artifact contract for application and load-test targets across optilab and AWS, with host capture adapting the current optilab load generator.
Compress captures on the runner, preserve structured status and checksums, and expose capture coverage in experiment reports and Evidence Bundles.
Validate the full optilab path with a required two-point smoke capture: 180 consumer-side packets and 348 producer-side packets, with no files left in the pod.

<a id="infra-114"></a>
### INFRA-114 - Analyze Kafka packet captures

_Date: 2026-08-24_

Analyze every captured Kafka connection and aggregate request/response message counts by API type for producer and consumer observation points.
Report connection counts, wire bytes, TCP/IP overhead, Kafka payload, record-batch overhead, and compression savings with explicit unavailable estimates for encrypted traffic.
Persist machine-readable JSON plus a readable text summary beside each run, and render paired producer/consumer comparison bars for every experiment target.
Rebuild the missing analyzer around tshark and native Kafka RecordBatch decompression, keeping the same post-workload path suitable for optilab and AWS artifacts.

Verification: all 36 internal-lab tests and 3 focused analyzer tests passed; Python and Bash syntax checks passed. Live optilab smoke run `20260824T142956Z` resolved `eth0` for the application and `br-cf23c25e43fb` from the active Kafka Docker network for the host producer. Both captures had zero retransmissions and no duplicate interface observations; TCP payload equalled Kafka PDU bytes exactly at both points. Automatic JSON/text analysis reported 16 Produce request/response messages and 8 LZ4 batches on the producer side, plus 106 Kafka messages and 7 LZ4 batches on the consumer side.

<a id="infra-115"></a>
### INFRA-115 - Compare Kafka compression across parallelism models

_Date: 2026-08-24_

Add a ten-minute, 5K TPS experiment comparing Spring Kafka parallelism backed by 200 partitions with CKC parallelism backed by 200 workers over three partitions.
Run both consumer layouts first without producer compression and then with LZ4, keeping workload, batching, processing, and resource settings fixed.
Capture producer and consumer traffic twice during steady load and report wire/batch compression alongside application, producer, and broker resource cost.
Classify the load generator in process-exporter and include its CPU/RSS in the report; raise the analyzer CSV field limit for reassembled Kafka payloads larger than 128 KiB.
Add per-configuration totals for producer wire, consumer wire, message values, record attributes, useful logical payload, and record metadata.
Normalize differing fixed-duration capture samples with separate producer and consumer logical-payload-to-wire ratios.

<a id="demo-87"></a>
### DEMO-87 - Randomize telemetry diagnostics payloads

_Date: 2026-08-24_

Replace the repeating telemetry diagnostics byte pattern with independently generated random bytes for every event.
Preserve the configured payload size, including zero-length payloads, and cover size and per-event variation with focused tests.
Keep compression experiments representative by preventing large Kafka record batches from exploiting an artificial cross-record pattern.

Verification: `./gradlew :ckc-demo-load-test:test` passed, including focused coverage for independently randomized 256-byte payloads and zero-length payloads.

<a id="infra-116"></a>
### INFRA-116 - Compare random and empty telemetry payload compression

_Date: 2026-08-24_

Extend the ten-minute, 5K TPS compression comparison to a full Spring/CKC, none/LZ4, random-256/empty payload matrix.
Keep the application topology, processing cost, producer batching, resource limits, Thread Stats cadence, and packet-capture points identical across all eight targets.
Use payload-to-wire ratios and the existing record-batch decomposition to separate realistic compression from protocol and polling overhead.

Verification: all 36 internal-lab tests passed and all eight dry-run plans resolved the intended topology, codec, and diagnostics payload size. Optilab experiment set `20260824T180504Z` completed all eight ten-minute targets with throughput SLA PASS, 10/10 Thread Stats snapshots, and 4/4 successful captures per target. Random 256-byte payloads raised the LZ4 ratio to 70.95% for Spring and 62.25% for CKC, while empty payloads reached 37.97% and 18.39%; CKC used about 0.94-0.95 application cores versus 2.31-2.35 for Spring.

<a id="demo-88"></a>
### DEMO-88 - Add experiment identity and topic-specific Kafka settings

_Date: 2026-08-27_

Pass the experiment target name into the demo profile-info metric while retaining the Spring profile as diagnostic metadata.
Allow load-test producer batching settings and demo consumer fetch settings to vary by topic with shared settings as backwards-compatible fallbacks.
Expose the resolved settings in diagnostics so reports can describe the actual Kafka client configuration used by each run.

Verification: `./gradlew :ckc-demo:test :ckc-demo-load-test:test` passed with focused coverage for explicit experiment profile labels, topic consumer override resolution, Spring Kafka factory properties, and topic producer fallback behavior.

<a id="demo-89"></a>
### DEMO-89 - Reconfigure load-test producers during a run

_Date: 2026-08-27_

Accept a scheduled sequence of per-topic Kafka producer configuration changes in the load-test process.
Replace active producer pools safely without racing concurrent sends, preserving asynchronous acknowledgements through a bounded flush and close transition.
Emit structured events with actual start, completion, and failure timestamps so orchestration can build reports and Grafana annotations from observed execution.

Verification: `./gradlew :ckc-demo-load-test:test` passed with schedule parsing, lazy and active pool replacement, generation-scoped Kafka metrics cleanup, and actual structured start/success event coverage.

<a id="infra-117"></a>
### INFRA-117 - Make experiment tests self-contained

_Date: 2026-08-27_

Allow an experiment-level `test` section to extend a reusable test-definition preset, override any mapping value, replace lists, or define a complete test inline.
Materialize and validate the resolved test before planning targets, then use that exact artifact for every run and later report generation.
Retain compatibility with existing `test_definition` experiments while making presets optional for experiment-specific workloads.
Wire readable target names, per-topic Kafka producer/consumer settings, and scheduled producer reconfiguration from the resolved experiment into local and shared runners.

Verification: all 42 internal-lab unit tests passed; modified Python helpers compiled, Bash scripts passed syntax checks, and the internal-lab demo Helm chart rendered successfully.

<a id="infra-118"></a>
### INFRA-118 - Add experiment event annotations

_Date: 2026-08-27_

Collect actual producer reconfiguration, chaos, and diagnostic lifecycle events into one per-run JSONL timeline.
Show observed events in the experiment report and publish them as Grafana annotations during live runs.
Include the timeline in exported bundles and replay its annotations into the bundle's local Grafana instance.

The run wrapper now preserves load-test stdout, consumes its structured producer events, and combines them with actual chaos and diagnostic lifecycle records under a locked JSONL journal.
Experiment reports render the observed target-aware timeline and retain the raw journal; the live and restored dashboards expose the same events through Grafana's annotations API.

Verification: all 44 internal-lab unit tests passed; the load-test event wrapper was exercised end to end, modified Python files compiled, Bash scripts passed syntax checks, the Helm chart rendered, and the dashboard JSON annotation layer was validated.

<a id="infra-119"></a>
### INFRA-119 - Compare Spring Kafka producer linger sweeps

_Date: 2026-08-27_

Add a 5000 TPS telemetry experiment for the standard Spring Kafka consumer with identical LZ4 and uncompressed targets.
Start producers at `linger.ms=0`, warm up for two minutes, then increase linger by 100 ms every minute through 1000 ms.
Capture representative Kafka traffic near the beginning, middle, and end of the sweep while runtime events mark every actual reconfiguration.

Verification: the resolved experiment validated as a 13-minute load profile with ten ordered producer changes, three diagnostic captures, and two Spring Kafka targets; all 44 internal-lab unit tests passed. The experiment was not executed.

<a id="demo-90"></a>
### DEMO-90 - Remove runtime producer reconfiguration

_Date: 2026-08-27_

Remove scheduled producer configuration changes, switchable producer pools, and producer-generation metrics from the load-test application.
Return each topic producer pool to one immutable configuration for the full process lifetime while retaining topic-specific producer settings.
This avoids accumulating retired Kafka producer metrics and resources during a run.

Verification: `./gradlew :ckc-demo-load-test:test` passed.

<a id="infra-120"></a>
### INFRA-120 - Make experiment annotations optional

_Date: 2026-08-27_

Disable live and restored-bundle Grafana annotations by default while retaining the experiment event journal and report timeline.
Remove producer reconfiguration schedules and their load-test event wrapper from local and shared orchestration.
Replace the runtime linger sweep with independent five-minute Spring Kafka targets for every compression and linger configuration.

The comparison now contains 22 static targets: `linger.ms=0..1000` in 100 ms increments for both LZ4 and no compression. Each target includes one steady-state packet capture, while Grafana annotation publishing and bundle replay remain explicitly opt-in.

Verification: all 44 internal-lab unit tests passed; modified Python files compiled, Bash scripts passed syntax checks, the dashboard JSON parsed, and the resolved experiment validated as 22 fixed five-minute targets. The experiment was not executed.

<a id="infra-121"></a>
### INFRA-121 - Annotate test-run starts in Grafana

_Date: 2026-08-28_

Publish one compact, filterable Grafana annotation when each target load-test process starts.
Include the experiment target, run id, profile, load, parallelism, and relevant Kafka producer settings.
Keep detailed chaos and diagnostic annotations behind their existing opt-in flag and retain the complete JSONL report timeline.

Run-start annotations are enabled by default and carry filterable experiment, target, profile, compression, linger, and run tags plus compact topology, load, producer, and consumer details. Exported bundles replay run starts by default while detailed event replay remains opt-in.

Verification: all 46 internal-lab unit tests passed; modified Python files compiled, Bash scripts passed syntax checks, and the annotation helper was exercised against real run metadata. `update-lab.sh` completed on optilab; installed assets matched the repository, Grafana reported healthy, and all lab Kubernetes workloads were Ready. No experiment was started.

<a id="infra-122"></a>
### INFRA-122 - Keep run annotations variant-only

_Date: 2026-08-28_

Replace the verbose run-start annotation body with a compact label derived from the part of target names that differs between experiment runs.
Keep complete run configuration in run metadata and the exported experiment summary instead of duplicating it in Grafana markers.

For the Spring Kafka linger comparison the 22 markers now read only `lz4 · lingerN` or `none · lingerN`; `run_id` remains a service tag rather than annotation text.

Verification: all 48 internal-lab unit tests passed; modified Python files compiled, Bash scripts passed syntax checks, and all 22 resolved experiment labels were checked. Optilab was updated, installed assets matched the repository, the installed helper produced a variant-only marker, and Grafana remained healthy. No experiment was started.

<a id="infra-123"></a>
### INFRA-123 - Make run annotation labels explicit

_Date: 2026-08-28_

Allow experiment targets to define the exact short text shown in their run-start annotation instead of inferring parameter semantics from target names.
Reduce Grafana annotation tags to one tag containing only the event type.

The short lab comparison now uses `compression.type=lz4` and `compression.type=none`, while both targets retain the same `linger.ms=200` outside the annotation text.

Verification: all 48 internal-lab unit tests passed; modified Python files compiled and Bash scripts passed syntax checks. Optilab was updated, installed helpers matched the repository, a mocked installed publisher produced exactly one `run_started` tag, and the lab-only experiment resolved with no diagnostics or chaos. No experiment was started.

<a id="infra-124"></a>
### INFRA-124 - Interleave compression targets by linger

_Date: 2026-08-28_

Order the long Spring Kafka linger comparison as adjacent uncompressed and LZ4 target pairs for each increasing `linger.ms` value.
Give every target an explicit annotation label naming both varying producer parameters.

The sequence now runs `none` then `lz4` at each linger value from 0 through 1000 ms before advancing by 100 ms.

Verification: all 48 internal-lab unit tests passed; the resolved experiment validated as 11 ordered compression pairs with 22 five-minute targets and explicit labels. Optilab was updated and its installed experiment matched the repository byte-for-byte. The experiment was not started.

<a id="infra-125"></a>
### INFRA-125 - Add an ephemeral AWS experiment smoke workflow

_Date: 2026-08-29_

Run an end-to-end AWS smoke experiment from any prepared checkout without depending on optilab-specific paths or a pre-existing runner.
Create the runner, disposable lab, and artifact transport for one session; download a portable local result before deleting every session-owned AWS resource.
Keep Terraform state and resumable lifecycle metadata under the checkout-local ignored work area, tag and inventory every resource for later cost attribution, and verify cleanup independently after teardown.
Reuse the shared test, audit, diagnostics, metrics, logs, and report assets so the first smoke is a vertical slice toward longer production-like experiments.

Live verification: `smoke-20260829-a6` completed successfully in `eu-central-1` with an ephemeral EKS cluster, three Kubernetes Kafka brokers, Kubernetes Redis, and a checkout-created SSM runner. All 517 published records reached one terminal processed outcome with no failures, missing terminal records, duplicates, or terminal records without publish.

The audit, application and runner logs, resolved test, Grafana dashboard, and VictoriaMetrics data were downloaded and bundled locally before teardown. Independent post-cleanup checks found no EKS clusters, live EC2 instances, EBS volumes, NAT gateways, or session S3 buckets; only the intentionally persistent ECR image repositories remain.

Follow-up verification found an empty, untagged EKS control-plane CloudWatch log group created outside Terraform ownership. The live residue was deleted, EKS control-plane logging was disabled for the disposable lab, and cleanup now explicitly deletes and independently verifies the exact log-group name.

The final result bundle now embeds a self-contained Docker restore kit with VictoriaMetrics, Grafana, dashboard/data-source provisioning, and one-command startup. Finalization rebuilds the manifest after local audit and session metadata are added, so the manifest covers the complete portable report rather than only the S3 transport payload.

Portable restore verification used a freshly extracted `smoke-20260829-a6` archive outside the repository: Grafana 11.6 started successfully, provisioned the 17-panel CKC Overview dashboard, reported a healthy Prometheus datasource, and queried 221 metric names from the archived VictoriaMetrics database. The bundled close script then removed both containers and their Docker network.

Grafana restore now binds to `0.0.0.0:3002` by default for access from another host, with optional port and bind-address arguments for local-only or alternate bindings. Docker inspection verified the rebuilt portable bundle published the test port on `HostIp=0.0.0.0`; documentation warns that the default Grafana credentials must not be exposed to an untrusted network.

<a id="infra-126"></a>
### INFRA-126 - Share result bundles across local and AWS labs

_Date: 2026-08-30_

Extract the mature internal-lab dashboard patching, experiment summary, time-window selection, manifest, and Docker restore behavior into a shared result-bundle foundation.
Use thin internal-lab and AWS adapters, explicit environment capabilities, and a stable telemetry label schema so each bundle keeps relevant panels without showing known-empty environment-specific sections.
Complete AWS application, load-generator, Kafka, pod-resource, logs, and annotation collection, and preserve anonymous read-only Grafana access in portable reports.
Verify the result with an approximately ten-minute AWS smoke reaching at least 5,000 TPS, then validate dashboard data coverage, audit correctness, autonomous restore, and complete AWS teardown.

Live verification: `smoke-20260830-5k-b` ran the 600-second `smoke-5k` profile in `eu-central-1` with two load shards targeting 5,000 messages/s. The portable 74 MiB result contains 8,840,853 audit records, 9,224 Loki log lines, the exact experiment time range, anonymous read-only Grafana access, and environment-aware dashboard capabilities.

The restored VictoriaMetrics database exposes application, load-test, Kafka lag, Thread Stats, Lettuce, and per-pod CPU/memory series; Grafana and Loki were queried successfully through their anonymous datasource proxies. AWS-only finalization excludes the three host-service rows and the unsupported demo process context-switch panel while retaining the shared dashboard source and useful pod panels.

The load deliberately exceeded the small three-node smoke lab: 5,717,532 records were published, 1,168,972 processed, 1,954,323 cauldron records dropped with `queue_overflow`, and 2,594,229 order/batch records remained without terminal outcomes when the run ended. The result therefore verifies high-volume collection and overload visibility, not a correctness/pass capacity target.

Post-teardown verification reported `CLEAN`: no active instances, volumes, NAT gateways, EIPs, ENIs, subnets, security groups, VPCs, endpoints, peerings, session bucket, or EKS log group remained. Cleanup now distinguishes authoritative service state from stale Resource Groups Tagging API history, preventing deleted resources from creating a false incomplete result.

_Follow-up: 2026-08-31_

Reopened after restored-bundle inspection exposed incomplete sharing: AWS still generated a separate experiment summary, its logs/reset links and annotations were non-functional, mode-specific empty panels remained, and cAdvisor samples started late without blocking the workload. Complete the shared presentation/event pipeline, add telemetry readiness and coverage validation, link each target to its exact time range, then repeat the ten-minute AWS smoke with 100 load-generator workers.

The shared presentation now renders the same experiment summary and target table for internal-lab and AWS, including exact reset/log links and target-name time links. Portable restore imports run events as Grafana annotations with authenticated administration while preserving anonymous dashboard and Explore access; capability filtering removes MSK-only panels from the Kubernetes Kafka result.

`smoke-20260831-5k-d` completed the 600-second, 5,000 messages/s profile with one load shard, 100 load-generator workers, two application replicas, and 100 order/batch/telemetry workers per replica. Telemetry readiness blocked workload start until application, Kafka exporter, Thread Stats, cAdvisor, CPU, and memory signals were live; coverage passed all seven required families with first samples 3.876-67.0 seconds after the recorded workload start.

The result contains 2,867,428 published records and 2,512,573 terminal outcomes. The deliberate overload left 354,855 non-terminal order/batch records and a 372,387-record lag at the optional one-minute drain deadline, which is recorded as `TIMEOUT` without misclassifying the telemetry smoke as failed.

Portable verification restored 69 shared dashboard panels, 44,252 Loki records, one visible run-start annotation, working anonymous Explore/reset/profile links, and no irrelevant MSK panels. Teardown pre-deleted the managed node group, found no detached CNI ENIs, destroyed all Terraform stacks and the S3 bucket, and independently reported `CLEAN` with no active billable session resources.

<a id="infra-127"></a>
### INFRA-127 - Run a 20-minute MSK and ElastiCache capacity test

_Date: 2026-09-01_

Replace the undersized in-cluster Redis/Kafka smoke dependencies with an explicitly sized ElastiCache replication group and non-burstable MSK brokers.
Run CKC with a fixed one-thread processing dispatcher at 10,000 messages/s for 20 minutes, including a ten-minute ramp for HPA and JVM stabilization, so dependency stability, backlog, and steady-state behavior are visible.
Install the EKS metrics-server add-on so application and stub CPU-based HPAs receive the resource metrics required to scale.
Use three `m7i.xlarge` workers, explicit load-generator and observability resources, stronger stub CPU limits, and topology spreading so shared-node contention does not masquerade as application saturation.
Capture dependency health and restart evidence in the portable result, verify dashboard and audit artifacts, then destroy and independently audit every session-owned AWS resource.

The completed run exposed one-minute default Alloy scrapes and a five-minute default HPA downscale window: the latter removed a healthy third application pod while the ten-minute ramp was still rising. Use explicit 15-second scrapes for in-cluster signals and a 600-second downscale stabilization window for the AWS HPA profiles; MSK CloudWatch panels remain one-minute by design.

Continuously stream Kubernetes workload logs through the shared Alloy/Loki path so logs survive HPA pod deletion. Preserve `application`, `namespace`, `pod`, `container`, `node`, `profile`, `environment`, and `run_id` labels in the portable Loki export, while retaining labeled runner-file logs as a fallback.

Separate the existing Thread Stats `audit` group from `Other` in the three shared category panels for CPU time, allocations, and CPU usage, making audit transport overhead directly visible in both internal-lab and AWS result dashboards.

<a id="infra-128"></a>
### INFRA-128 - Unify experiment orchestration across internal-lab and AWS

_Date: 2026-09-01_

Move the experiment, resolved-test, target, consumer-profile, planning, lifecycle-event, and comparative-report model into `demo/infra/shared`, retaining compatibility entrypoints while the two environments migrate.
Keep one immutable lab profile for an experiment, allow each target to select its consumer profile and override deployment or any nested test setting, and persist the fully resolved test and lab configuration for every target.
Use environment adapters for installed internal-lab services versus disposable AWS provisioning, artifact transport, CloudWatch/cost data, provider-specific chaos, and verified cloud teardown.
Replace the AWS-only `app_profile` presets with explicit target consumer profiles plus deployment/resources/scaling policy, migrate existing definitions, and prove the shared path with internal tests followed by a small disposable AWS smoke.
Validate the shared path with AWS session `s-20260902-091243-ff0dd2`: the target, metrics coverage, audit SLA, result report, and portable bundle completed successfully, followed by independently verified clean teardown.

<a id="infra-129"></a>
### INFRA-129 - Preserve AWS workload logs

_Date: 2026-09-02_

Export Kubernetes logs from the start of target orchestration so application startup and deployment diagnostics are retained even when the workload starts later.
Keep the metrics dashboard focused on the measured workload while allowing log links to open the wider orchestration interval.
Validate expected application, stub, and load-test Loki streams during AWS smoke runs so incomplete log bundles cannot silently pass.
Validate session `s-20260902-131428-73b049` with 730 application, 8 stub, and 18 load-test log records, a widened `Open logs` interval, successful audit and metrics coverage, and independently verified clean AWS teardown.

<a id="infra-130"></a>
### INFRA-130 - Sync shared internal-lab workloads

_Date: 2026-09-02_

Preserve the environment-specific experiment directory while syncing shared test definitions, SLA profiles, and consumer profiles into the installed internal lab.
Add regression coverage for the installed workload layout and validate the shared experiment path with the local `smoke-repeat` experiment.
Validate experiment set `20260902T145139Z`: both targets completed with passing delivery and latency SLAs, complete application log labels, and healthy Kafka exporter metrics.

<a id="infra-131"></a>
### INFRA-131 - Add an AWS Spring Kafka and CKC 10k comparison

_Date: 2026-09-03_

Add a twenty-minute, 10,000 messages/s AWS comparison on the fixed MSK and ElastiCache lab profile.
Run Spring Kafka with the synchronous JDK HTTP client and CKC with its suspend client, using one application pod for each target.
Provision topic and consumer parallelism with thirty percent headroom over the planner's latency-based requirement.
Keep audit collection enabled while explicitly disabling chaos and packet-capture diagnostics; prepare and validate the definition without starting AWS resources.

Verification: both targets materialized with the expected topology and Spring Kafka JDK client selection; the Helm chart rendered and linted successfully, 6 shared orchestration tests, 28 AWS tests, and 53 internal-lab tests passed. No AWS session was started.

<a id="demo-91"></a>
### DEMO-91 - Adopt two-level Thread Stats grouping

_Date: 2026-09-04_

Install the updated sibling Thread Stats snapshot and migrate the demo application from a flat rule list to explicit categories containing named groups.
Preserve the existing bounded thread classification while making each dashboard-level category part of the emitted metric schema.
Update focused configuration and actuator coverage for the new category and group contract.

Verification: the sibling Thread Stats Maven reactor installed the updated snapshot after 63 unit tests and the Java-agent integration test passed. All 96 `ckc-demo` tests passed against that snapshot, including the Actuator endpoint and category-aware configuration assertions.

<a id="infra-132"></a>
### INFRA-132 - Use explicit Thread Stats categories

_Date: 2026-09-04_

Migrate the internal-lab Kafka Java agent to the two-level category and group configuration.
Replace Grafana and experiment-report group regular expressions that synthesize categories with direct category-label aggregation or selection.
Collapse each category-level Grafana panel to one query grouped by the explicit `category` label.
Preserve configuration order in stacked category panels through an optional, count-width metric `category` prefix, and strip that prefix generically from group-level panels.
Update the installed optilab runtime and validate the shared dashboard and telemetry contract with the `smoke-repeat` experiment.

Verification: all 96 demo tests, 6 dashboard bundle tests, and 53 internal-lab tests passed. The optilab `smoke-repeat` experiment set `20260904T102937Z` completed both targets with passing SLA; the final installed endpoints expose count-width ordered categories (`1` through `7` for the demo), and non-stacked panels remove the prefix generically.

<a id="infra-133"></a>
### INFRA-133 - Define the canonical experiment contract

_Date: 2026-09-04_

Introduce one self-contained experiment document containing workload, acceptance criteria, targets, and environment definitions.
Resolve and validate the document into a canonical runtime snapshot, including explicit environment capability checks before provisioning.
Retain a bounded compatibility path for existing experiment, test-definition, SLA-profile, and consumer-profile inputs while later tasks migrate execution and remove the legacy model.

The versioned JSON Schema, portable two-environment smoke example, and validation CLI document the new authoring boundary and emit one immutable selected-environment snapshot with defaults and target workload overrides fully resolved.

Verification: 15 shared orchestration tests, 53 internal-lab tests, and 28 AWS tests passed; the canonical smoke validated and rendered for AWS, all modified Python modules compiled, and the schema passed Draft 2020-12 validation against the example.

<a id="infra-134"></a>
### INFRA-134 - Generate experiment deployment plans

_Date: 2026-09-04_

Generate one typed deployment plan from each resolved target instead of treating Helm values or Terraform profiles as user-authored workload configuration.
Materialize deterministic Kubernetes resources for project-owned workloads and JSON Terraform variables for the selected AWS lab while retaining pinned third-party Helm releases as adapter details.
Preserve the generated desired-state inputs as inspectable run artifacts for later inclusion in the canonical evidence bundle.

Canonical materialization now emits path-independent target deployment plans and structured AWS Terraform inputs, while a shared renderer produces project-owned application, stubs, workload, and load-generator Kubernetes resources after runtime endpoints and image digests are bound.
The portable example defines the complete AWS lab topology directly and pins the currently validated Kafka and Redis third-party chart versions instead of selecting external Terraform profiles or floating Helm releases.

Verification: 17 shared orchestration tests, 53 internal-lab tests, and 28 AWS tests passed; six generated Kubernetes documents round-tripped through YAML, the AWS Terraform input mapping was checked field-by-field, all modified Python modules compiled, and the canonical example continued to pass its Draft 2020-12 schema.

<a id="infra-135"></a>
### INFRA-135 - Run experiments through shared orchestration

_Date: 2026-09-04_

Provide one repository entrypoint that validates an experiment, selects an explicitly configured environment, and delegates environment operations through a shared lifecycle-adapter contract.
Keep installed internal-lab execution and disposable AWS provisioning as bounded adapters while sharing resolution, command semantics, status handling, and interruption behavior.
Retain compatibility wrappers during migration so the following artifact task can replace environment-specific finalization without changing how experiments are started.

The repository-level command now validates the selected canonical environment before dispatch, forwards termination signals, uses bounded root SSH for installed internal-lab execution, and invokes the existing disposable AWS lifecycle with experiment-owned region and Terraform inputs.
Both adapters consume inline acceptance rules; environment-specific legacy entrypoints remain available while the shared artifact finalizer is introduced next.

Verification: 20 shared orchestration tests, 53 internal-lab tests, and 29 AWS tests passed; canonical AWS session state was materialized without provisioning resources, modified Python modules compiled, Bash entrypoints passed syntax checks, and the shared CLI help/argument contract was exercised.

<a id="infra-136"></a>
### INFRA-136 - Produce canonical experiment artifacts

_Date: 2026-09-04_

Replace environment-specific export and packaging outcomes with one shared, atomic finalizer for successful, failed, and interrupted experiments.
Produce a Markdown report with its image assets, a self-contained evidence tarball with one restore kit, and a separately verifiable audit tarball containing raw audit data and analyzer evidence.
Use one versioned layout, manifests, checksums, and secret-redaction policy for internal-lab and AWS; environment differences remain explicit evidence content rather than different archive structures.

The shared finalizer now stages and atomically publishes `report.md` with `report-assets/`, `evidence.tar.gz`, and `audit.tar.gz`; it also emits a diagnostic report after early failures or interruptions.
Both environments call that finalizer, raw audit streams remain independently checksummed, external internal-lab run directories are included, and the evidence archive applies a documented secret-redaction policy.
The evidence bundle contains one pinned Grafana/Loki/VictoriaMetrics restore kit, while successful reports identify only their execution environment and status as environment-specific presentation data.

Verification: 42 shared tests, 53 internal-lab tests, and 29 AWS tests passed; modified Python modules compiled, restore Bash entrypoints passed syntax checks, and the archive test verified layout, report links, checksums, audit separation, metric preservation, redaction, fallback reports, and absence of partial outputs.

<a id="infra-137"></a>
### INFRA-137 - Migrate canonical experiments and remove profile catalogs

_Date: 2026-09-04_

Convert maintained internal-lab and AWS experiments into self-contained canonical files and make the shared repository entrypoint the documented way to run them.
Remove legacy test-definition, SLA-profile, consumer-profile, and Terraform profile paths once no maintained experiment references them.
Keep generic static Terraform modules, but drive them only with generated experiment inputs and preserve those generated files in canonical evidence.

All 15 maintained experiments now live in `demo/infra/experiments` as schema-versioned, self-contained documents with inline workload, acceptance, implementation, target, and environment configuration.
Canonical materialization writes an implementation profile file from that snapshot and no longer reads a repository catalog; internal-lab passes it through to the low-level compatibility runner.
The duplicated environment experiment directories, shared workload catalogs, installed workload paths, and AWS Terraform `.tfvars` profiles were removed; AWS Terraform now receives only generated JSON plus runtime session bindings.

Verification: all 15 experiments passed both canonical resolution and Draft 2020-12 schema validation and materialized without an external profile path; 21 shared orchestration tests, 53 internal-lab tests, and 29 AWS tests passed, and modified Python and Bash entrypoints passed syntax checks.

<a id="infra-138"></a>
### INFRA-138 - Generate project-owned deployments

_Date: 2026-09-04_

Apply application, stubs, and load-test Kubernetes resources generated from the resolved deployment plan instead of maintaining project-owned Helm charts.
Keep Helm only for pinned third-party Kafka and Redis releases, whose chart and version are declared by the experiment environment.
Preserve the exact generated manifests in experiment evidence for both internal-lab and AWS.

The shared deployment-plan renderer now creates the application, stubs, services, optional HPA, workload ConfigMap, and load-test Job from the resolved experiment plus explicit runtime bindings.
Internal-lab and AWS apply those generated files directly and retain them beside the resolved target; the repository-owned application and stubs Helm charts and their environment-specific values/deploy scripts were removed.
AWS load-test deployment now uses the same renderer, including audit, resource, timing, and packet-capture settings; Helm remains only for pinned third-party Kafka and Redis releases declared in the experiment.

Verification: 23 shared orchestration/result tests, 53 internal-lab tests, and 27 AWS tests passed; modified Python and Bash entrypoints passed syntax checks and the diff passed whitespace validation.

<a id="infra-139"></a>
### INFRA-139 - Share evidence collection and restore preparation

_Date: 2026-09-04_

Move metrics, workload-log, dashboard, and offline-restore preparation into one shared evidence pipeline.
Make environment adapters provide only source endpoints and transport details, then feed the same canonical finalizer layout.
Remove the duplicated AWS and internal-lab restore implementations after compatibility coverage proves the shared path.

The shared collector now exports canonical Loki JSONL and Prometheus query-range TSDB blocks from adapter-supplied endpoints and records source failures in an evidence collection manifest.
One shared preparation step builds archived log streams, environment-aware dashboards, capability metadata, and the fully provisioned offline restore kit for both environments.
Internal-lab automatic and manual exports now produce the canonical three-artifact contract; AWS no longer emits the legacy result archive, and both environment-specific restore trees were removed.

Verification: 24 shared orchestration/result tests, 6 shared dashboard tests, 53 internal-lab tests, and 27 AWS tests passed; modified Python and Bash files passed syntax checks and the diff passed whitespace validation.

<a id="infra-140"></a>
### INFRA-140 - Remove legacy experiment indirection

_Date: 2026-09-04_

Remove external test-definition, SLA-profile, and consumer-profile resolution from the canonical experiment API now that all maintained experiments are self-contained.
Update reporting terminology and raw links to point at the resolved experiment and target snapshots.
Document the shared experiment runner as the only supported operator entrypoint and keep environment run-test scripts as private compatibility backends.

The resolver now rejects every legacy shape, materialization uses only the inline implementation catalog, and the remaining shared workload helpers no longer carry a `test_definition` module boundary.
Internal-lab synchronization preserves the canonical experiment catalog and independently owned shared helpers; checkout-side execution bootstraps shared packages without cwd assumptions, and canonical deployment plans cannot inherit interactive stub-replica overrides.
The finalizer also ignores absent run-directory fields instead of interpreting them as the process cwd, preventing an early failed target from copying unrelated host files into evidence.
Final Markdown reports no longer link to unpackaged `raw/` files: they identify the exact evidence paths for per-run details and describe the remaining offline contents as part of `evidence.tar.gz`.
The shared restore stack runs with the invoking user's UID and GID and pre-creates the Grafana dashboard mount, so closing a restored result leaves no root-owned runtime files behind.

Verification: 35 shared orchestration/result tests, 6 shared dashboard tests, 50 internal-lab tests, and 27 AWS tests passed; all 15 supported experiment/environment variants validated. Internal-lab experiment set `20260905T044153Z` completed both targets with passing delivery and latency acceptance, collected 3,443 labeled Loki records and one 102,346-sample metrics block, and produced the canonical report, evidence, and audit outputs. AWS session `s-20260905-051756-46249e` completed its `ckc` target with passing delivery acceptance, produced the same canonical outputs, and independently verified cleanup with no live session resources. Its evidence archive imported 8,568 Loki records and restored into Grafana 11.6, Loki, and VictoriaMetrics with 7,709 metric series; the user-owned restore stack and temporary files were then removed without elevated access.

<a id="infra-141"></a>
### INFRA-141 - Build human-readable evidence archives

_Date: 2026-09-05_

Publish each run under an experiment-and-UTC-timestamp directory containing `report/` plus distinctly named evidence and audit archives.
Replace result-tree copying with an explicit evidence whitelist organized around the report, restore data, deployment commands and inputs, and environment lab construction.
Provide one foreground `run-grafana.sh` that restores the offline stack and cleans it up when the user presses `q` or interrupts it.

The finalizer now publishes `<experiment>-<UTC timestamp>/report/` plus evidence and audit archives carrying the same unambiguous result name.
Evidence is assembled from an explicit whitelist into `report`, `restore`, `deployment`, and `lab`; controller state, transport manifests, arbitrary result JSON, absolute host paths, Terraform state, and duplicated raw audit records are excluded.
AWS evidence preserves controller commands, exact Terraform modules and resolved variables, the runner lab entrypoint, generated Kubernetes resources, and generated Helm values and commands when charts are used; internal-lab evidence records its commands and fixed-lab boundary.
One root `run-grafana.sh` selects VictoriaMetrics for AWS snapshots or Prometheus for internal-lab TSDB blocks, imports Loki data, waits for `q` or interruption, and removes its user-owned runtime without a second script. Archive names now use `ckc-experiment-<experiment>-<UTC minute>-evidence.tar.gz` and `-audit.tar.gz`; both archives unpack into the same matching root, with the audit archive contributing only `audit/`. Audit targets are stored directly as `targetN.<name>/` with one uncompressed `audit.log`, without the historical `runs` directory or nested audit archives.

Verification: 17 shared orchestration tests, 6 finalizer tests, 6 dashboard tests, 10 report tests, 50 internal-lab tests, and 28 AWS tests passed; Python and Bash syntax, Compose rendering, whitespace, archive whitelists, portable paths, and interactive restore cleanup were validated. Internal-lab experiment `20260905T134441Z` completed both smoke targets with passing acceptance, collected 3,522 Loki records and a 116,297-sample metrics block, and published `smoke-repeat-20260905T134441Z`. Its exported evidence restored Grafana 11.6, both application Loki streams, 555 Prometheus head series, and 11,911 series at a historical experiment timestamp, then stopped cleanly on `q`.

<a id="infra-142"></a>
### INFRA-142 - Reorganize Grafana dashboard groups

_Date: 2026-09-07_

Reorganize the shared Grafana overview around delivery outcomes, downstream dependencies, application diagnostics, infrastructure, and load-generator details.
Rename model- and Lettuce-specific dashboard navigation to technology-neutral HTTP and Redis call groups.
Add stacked category-level User and System CPU panels beside the existing Thread Stats total CPU view.

Verification: dashboard JSON and 6 shared dashboard tests passed; all 50 internal-lab tests passed; Prometheus accepted the User and System expressions and live Grafana loaded both panels. Internal-lab was updated and `smoke-repeat` completed both targets (`20260907T050805Z`, `20260907T051100Z`) with exit code 0 and audit summaries.

<a id="infra-143"></a>
### INFRA-143 - Add a simple Spring Kafka JDK HTTP and CKC fixed.1 comparison

_Date: 2026-09-07_

Add a two-target, ten-minute 5,000 messages/s experiment suitable for a direct local or AWS comparison.
Run one Spring Kafka application with synchronous JDK HTTP and one CKC application on a single fixed dispatcher worker.
Keep the workload, stubs, one-pod topology, audit, and acceptance contract identical between targets.

Verification: canonical resolution succeeded for both `internal-lab` and AWS. Materialization confirmed 5,000 TPS, Spring Kafka JDK HTTP, and one CKC fixed dispatcher worker; 14 shared experiment-orchestration unit tests passed, and the diff passed whitespace validation. The experiment was not run.

Live verification: `update-lab.sh` refreshed optilab successfully (63 Thread Stats tests passed), then experiment set `20260907T052954Z` completed both ten-minute targets with exit code 0. Spring processed 2,863,555 records at 4,775.51 records/s and 2.404 application cores; `ckc.fixed.1` processed 2,863,161 at 4,862.24 records/s and 1.163 cores. Both targets had zero missing terminal records, duplicates, failures, and conflicting outcomes, with 100% Thread Stats snapshot coverage. The report and evidence were generated under `/opt/ckc-lab/results/experiments/20260907T052954Z`.

<a id="infra-144"></a>
### INFRA-144 - Clarify Grafana thread panel titles

_Date: 2026-09-07_

Remove the redundant `Thread Stats` prefix from application and Kafka dashboard panel titles.
Name total CPU panels explicitly, keeping `Total`, `User`, and `System` immediately visible for category comparisons.

Verification: dashboard JSON parsed and all 6 dashboard tests passed. The three category panels use CPU-time-rate expressions and are titled `Total`, `User`, and `System CPU Time Rate by Category`; `Thread Stats` remains the application and Kafka section label. `update-lab.sh` installed the dashboard byte-for-byte on optilab. `smoke-repeat` set `20260907T081404Z` completed both targets with delivery and latency SLA PASS, required Loki labels, and Kafka exporter lag metrics available.

<a id="infra-145"></a>
### INFRA-145 - Simplify canonical experiment contract

_Date: 2026-09-07_

Replace implementation catalogs, inherited defaults, and generic acceptance rules with a readable, explicit experiment definition.
Move topic identity, traffic share, and maximum end-to-end latency into the workload; keep every target's comparison-relevant runtime setting beside that target.
Migrate the canonical experiment catalog and retain resolved deployment artifacts as evidence rather than configuration inputs.

Verification: 46 shared orchestration, internal-lab planning, and AWS-session unit tests passed. Every canonical experiment validated for each environment it declares. The Spring JDK versus CKC 5k comparison now fixes every CKC topic at two partitions and captures one 15-second Kafka tcpdump window in the middle of the steady-load phase.

<a id="infra-146"></a>
### INFRA-146 - Build lightweight evidence model

_Date: 2026-09-07_

Replace generic acceptance criteria and pass/fail evaluation with directly reported delivery, latency, and freshness evidence.
Report metrics per workload topic, including successful-processing gaps, duplicate processing, latency-limit exceedances, latency percentiles, and trailing freshness-drop series.

Verification: 57 audit, orchestration, internal-lab planning, and AWS-session unit tests passed. Audit summaries now calculate per-topic E2E count/p50/p95/p99/max, configured limit exceedances, successful-processing gaps, and trailing freshness-drop series; both runners supply limits from the canonical workload topics.

<a id="infra-147"></a>
### INFRA-147 - Redesign evidence report

_Date: 2026-09-07_

Render the experiment as a concise evidence report: its planned load and chaos timeline, target comparison, and one topic-grouped result table.
Remove acceptance verdicts, actual-event timeline rendering, and auxiliary comparison graphs from the report surface.

Verification: 57 audit, orchestration, internal-lab planning, and AWS-session unit tests passed; report modules compile. The report now emits only its planned load/chaos SVG and a topic-grouped comparison table with evidence-bundle and audit-archive links.

<a id="infra-148"></a>
### INFRA-148 - Add topic-level Kafka network evidence

_Date: 2026-09-07_

Derive producer, consumer, and total captured-wire bytes per application message for every scheduled Kafka tcpdump window.
Show optional network evidence beside the matching topic results, including the planned capture window and observed message rate.
Preserve the report's lightweight surface and remove stale internal-lab test expectations for acceptance verdicts and observed-event graphs.

Verification: internal-lab tests (50) and packet-capture tests (5) pass. The installed lab was updated and `smoke-repeat` completed both targets; its report contains the planned-only load graph, topic comparison table, freshness histogram, and evidence/audit links.

<a id="infra-149"></a>
### INFRA-149 - Fix CKC fixed parallelism

_Date: 2026-09-07_

The fixed CKC target now declares only `workers` as its parallelism source. Each topic keeps an explicit two-partition setting, so the comparison cannot silently derive concurrency from the partition count.

<a id="infra-150"></a>
### INFRA-150 - Allow fixed partitions with worker-only parallelism

_Date: 2026-09-07_

Treat explicit Kafka partition counts as fixed topic settings independent of worker concurrency. This permits the CKC comparison's two-partition topics together with `parallelism: [workers]`.

<a id="infra-151"></a>
### INFRA-151 - Use the installed TShark Kafka topic field

_Date: 2026-09-07_

Use `kafka.topic_name`, the field exposed by the lab's TShark version, so scheduled captures produce topic-level network evidence instead of failing during analysis.

<a id="infra-152"></a>
### INFRA-152 - Preserve topic network evidence with a fallback allocation

_Date: 2026-09-07_

When high-rate TShark output cannot reconstruct canonical topic names, allocate captured bytes by the audit's observed per-topic publish share and label the result as an estimate.

Verification: the 5k/s comparison completed both targets; both scheduled producer/application capture pairs were re-analyzed successfully and the final report contains network rows for all three topics.

<a id="infra-153"></a>
### INFRA-153 - Persist Kafka topic UUID metadata and raw diagnostics

_Date: 2026-09-08_

Persist the broker topic UUID mapping when test topics are prepared, use it to associate packet-capture Fetch records with canonical topics, and preserve raw capture and Thread Stats artifacts in the evidence archive.

The 5k/s comparison now has JDK Spring, Armeria Spring, and fixed-dispatcher CKC/Armeria targets; reports also record the active synchronous HTTP client.

Verification: shared orchestration (17), internal-lab (50), and PCAP/evidence-bundle (13) tests pass. The installed lab completed `smoke-repeat`; its final bundle contains the new diagnostics tree. A direct post-fix broker snapshot confirmed three separate topic UUID mappings, and the old real PCAP decodes Fetch v17 UUIDs without topic-key heuristics.

<a id="infra-154"></a>
### INFRA-154 - Consolidate the experiment report comparison table

_Date: 2026-09-08_

Replace the split report result layout with one sectioned HTML comparison table covering target configuration, application, producer, broker, topic, freshness, and complete wire-traffic evidence.

Separate intentional drops from failures and missing outcomes, render exact audit latency percentiles, and use one shared outer-tail cutoff for freshness histograms. Report rounded producer, consumer, and additive total bytes per message while retaining all captured Kafka protocol and TCP traffic in the estimate.

Render topic configuration as individual rows and preserve whether the implementation has dedicated processing workers. Classic Spring Kafka now reports listener concurrency without exposing its unused worker and queue defaults; the synchronous-client implementation detail is presented simply as the HTTP client.

Business-logic mode is explicit in the implementation plan so reports distinguish blocking services from non-blocking suspend services and select the corresponding HTTP client. The comparison table keeps ordinary cells white and normal-weight, reserving emphasis for major sections and neutral topic headers that include their E2E target.

Verification: all 51 internal-lab tests pass. The preserved 5k/s experiment was regenerated offline without another workload run; its shared freshness boundary is 11 and its producer-buffer maximum was recovered from stored Prometheus data.

<a id="infra-155"></a>
### INFRA-155 - Capture environment evidence and render experiment topology

_Date: 2026-09-10_

Capture a resolved, factual description of the environment used by each experiment and render it as a compact SVG topology at the beginning of the evidence report.
Describe AWS region, EKS workers, Kafka placement and broker storage for cloud runs; describe CPU, memory, storage, network, and Kubernetes resources for the internal lab.
Show where the producer, stubs, application target, and Kafka run, while retaining exact resolved inputs in the evidence bundle.

The shared runner now captures Kubernetes server and node facts plus the actual pod-to-node placement at the start of every workload. Internal-lab runs also record host CPU model, logical CPU count, maximum frequency, and physical RAM. AWS Terraform exposes the resolved EKS worker and MSK settings; the disposable lab carries them into each target snapshot. The report renders `environment-topology.svg` before the planned-load diagram, and the full source snapshot remains in every target metadata file.

Verification: Python compilation, AWS Bash syntax, Terraform formatting, and whitespace validation passed. All 51 internal-lab tests, 28 AWS tests, 42 shared audit/orchestration/result tests, and 12 shared dashboard/result-bundle tests passed.

<a id="infra-156"></a>
### INFRA-156 - Show planned stub latency in experiment reports

_Date: 2026-09-10_

Render each dependency stub's configured latency distribution as part of the experiment setup, separately from each target's planned message-handling time.
Show changes caused by stub-degradation scenarios on the planned timeline so reported end-to-end latency can be read in context.

The report now renders a planned dependency-stub latency SVG with p90, p95, p99, and maximum response delays for every configured stub. It appears beside the environment and planned-load diagrams, labels the values as dependency delays, and retains the existing target-level planned handling-time rows separately. Existing chaos cards continue to show stub-degradation changes on the timeline.

Verification: report Python compilation, experiment-report tests (11), and whitespace validation passed.

<a id="infra-157"></a>
### INFRA-157 - Add a steady-state measurement window

_Date: 2026-09-10_

Allow an experiment to declare one optional window after warm-up, draw it on the planned load and chaos diagram, and label its exact boundaries.
Report full-run evidence alongside metrics collected only inside that steady-state interval, using one common relative window for every target.

The canonical workload now accepts one named measurement window and resolves it into every target. The report shades that interval on the planned load chart, separately queries Prometheus for it, and renders its throughput, resource, and delivery cohort evidence. Audit analysis now supports a publication-time cohort: terminal outcomes remain eligible after the window ends, avoiding false missing outcomes at its right boundary.

The 5k/s comparison declares `steady-state` from 02:00 through 09:00. Internal-lab set `20260910T143304Z` completed all three targets and generated the full-run and steady-state report.

Verification: canonical internal-lab resolution, 11 experiment-report tests, 7 contract tests, 11 audit/report tests, Python compilation, and whitespace validation passed.

<a id="infra-158"></a>
### INFRA-158 - Present the measurement window in the planned timeline

_Date: 2026-09-10_

Move the steady-state measurement-window annotation into the same planned-card visual language used for chaos scenarios.
Use a stopwatch icon, an unobtrusive translucent interval overlay, and a timeline connector; start the 5k/s comparison window later in steady load.

The measurement window is now rendered through the existing planned scenario-card loop as a `measurement` stage. It shares the same translucent interval overlay, boundaries, connector, card geometry, and timing label as duration-based chaos scenarios, with only a green stopwatch action icon distinguishing its purpose. The 5k/s comparison measures from 04:00 through 09:00.

Verification: report SVG compiled, all 11 experiment-report tests passed, and the diff passed whitespace validation.

<a id="infra-159"></a>
### INFRA-159 - Render diagnostic steps in the planned timeline

_Date: 2026-09-10_

Show scheduled diagnostic steps, including Kafka tcpdump, in the planned timeline using the same interval-card mechanism as chaos and measurement stages.

Scheduled tcpdump steps now enter the existing planned-stage renderer as diagnostic intervals. They use a blue capture icon, translucent interval overlay, timeline connector, and the standard lower card; the 5k/s comparison therefore shows its `kafka-steady` capture at 05:00–05:15.

Verification: report SVG compiled, all 11 experiment-report tests passed, and the diff passed whitespace validation.

<a id="infra-160"></a>
### INFRA-160 - Harden windowed evidence reporting

_Date: 2026-09-11_

Make publication-window audit analysis independent of interleaved producer and consumer record order and expose the complete topic-level window evidence.
Clarify metric time bases, planned versus actual rates, diagnostic labels, environment-evidence failures, network comparability, and evidence links before the next 5k/s run.

Window audit analysis now selects publication keys in a first pass, then analyzes every matching terminal event in a second pass. Window tables include total and per-topic delivery, duplicates, latency targets, freshness evidence, and resource metrics; traffic rows expose decoded sample sizes and explain partition-sensitive batching.

The internal-lab runner now records its bare-metal hardware, k3s version and capacity, workload placement, and host-container Kafka and Redis limits. Reports omit stale environment diagrams when evidence is absent and label lifecycle, load, and measurement-window time bases explicitly.

Verification: 53 internal-lab tests, 12 audit tests, Python compilation, Bash syntax validation, and whitespace validation passed. Regenerating historical set `20260910T143304Z` confirmed zero missing terminal outcomes for all three measurement-window cohorts.

<a id="demo-92"></a>
### DEMO-92 - Account for delegated events in load rate

_Date: 2026-09-11_

Count prerequisite lifecycle events against the generator's permits so the actual aggregate publish rate follows the configured load profile.
Keep prerequisite generation for valid simulated domain state while preventing it from silently raising a planned 5,000 messages/s plateau to roughly 5,320 messages/s.

`EmitResult` now exposes its complete publication count and the rate controller spends permits for both the requested event and every delegated prerequisite. The real `smoke-repeat` run produced 86.6 and 87.0 messages/s against a planned 87.5 messages/s full-profile average.

Verification: all `ckc-demo-load-test` tests passed from clean task execution, including a delegated-publication rate-budget regression test. Internal-lab set `20260911T045715Z` completed both targets with zero failed or missing outcomes, complete required Loki labels, live Kafka exporter metrics, and populated bare-metal environment evidence.

<a id="infra-161"></a>
### INFRA-161 - Refine the comparison report

_Date: 2026-09-11_

Present the first target as the comparison baseline and add compact multiplicative comparisons to the most important steady-state results.
Redraw internal-lab topology around the real host and Kubernetes boundaries, correct traffic relationships, and expose the runtime limits and versions needed to interpret shared-host measurements.
Improve report hierarchy, evidence navigation, topic ordering, freshness visibility, and metric labels using the completed experiment data without rerunning the workload.
Regenerated and finalized the completed comparison report from preserved evidence; verified all SVGs, archive links, and compressed bundles.

<a id="infra-162"></a>
### INFRA-162 - Enrich the internal-lab environment topology

_Date: 2026-09-11_

Capture the host CPU frequency limit and the resolved internal-lab observability components alongside existing environment evidence.
Separate Kubernetes and Docker visually, add portable embedded service icons, and route primary traffic with orthogonal connectors that avoid report cards.
Regenerate the completed comparison report from preserved evidence without rerunning the workload.
The completed report now shows the 2 GHz configured cap against the 3 GHz hardware maximum, embeds the available brand icons, and groups the resolved metrics and logging services by runtime boundary.
Verification: all 11 internal-lab test modules and six finalizer tests passed; the published SVG, relative archive links, and both compressed bundles were validated.

<a id="infra-163"></a>
### INFRA-163 - Space and align the environment topology

_Date: 2026-09-12_

Align the host load generator with Docker services, place exporters in the normal observability flow, and add vertical space around every group.
Route experiment traffic with longer straight approaches so connector corners do not crowd arrowheads or service cards.
Regenerate only the environment-topology SVG for the completed comparison report.
The published diagram is now 820 px high, aligns the load generator with the Docker cards, places exporters on their own full-width row, and gives every arrowhead a longer straight approach.
Verification: the report-rendering tests passed, both SVG copies parse successfully, their geometry assertions pass, and the working and published files are byte-identical.

<a id="infra-164"></a>
### INFRA-164 - Polish environment service identity and runtime evidence

_Date: 2026-09-12_

Name the demo application and stubs after their repository projects and replace generic JDK marks with purpose-specific laboratory and load-generator artwork.
Use the official Alloy and Loki artwork, give each exporter its own row and icon, and record the Java runtime version for every JVM component.
Regenerate only the environment-topology SVG for the completed comparison report.
The completed diagram identifies CKC demo app and CKC demo stubs, uses laboratory and speedometer glyphs, and embeds official Grafana Alloy and Loki artwork plus distinct exporter glyphs.
Captured evidence records Java 21.0.12 for the application, stubs, and load generator, and Java 21.0.11 for Kafka.
Verification: 13 report-rendering tests and 60 update-lab build tests passed; all 18 service SVG assets and both byte-identical report SVG copies parse successfully.

<a id="infra-165"></a>
### INFRA-165 - Refine environment topology alignment

_Date: 2026-09-12_

Vertically center single-line labels beside their service icons.
Lower the Kubernetes observability group and remove the small dogleg from the application-to-Redis connector.
Regenerate only the environment-topology SVG for the completed comparison report.
The rendered topology now centers single-line service labels beside their icons and gives the Redis route one clean right-angle turn.
Verification: 13 report-rendering tests and the update-lab build passed; both published SVG copies parse successfully and are byte-identical.

<a id="infra-166"></a>
### INFRA-166 - Unify environment topology card layout

_Date: 2026-09-12_

Use the same icon-and-title header followed by full-width detail lines for the load generator, Kubernetes, and Docker groups.
Increase the diagram height and spacing so the unified layout remains airy.
Regenerate only the environment-topology SVG for the completed comparison report.
The load generator, Kubernetes, and Docker headers now share one layout, with their detail text aligned below the icon edge.
Verification: 13 report-rendering tests and the update-lab build passed; both 900 px-high SVG copies parse successfully and are byte-identical.

<a id="infra-167"></a>
### INFRA-167 - Add topic contracts and comparison champions

_Date: 2026-09-12_

Declare delivery and ordering requirements per workload topic and show them beside each topic E2E target.
Render audit key-order evidence only as a requirement result for ordered topics, while labeling telemetry as freshness-first without delivery or ordering guarantees.
Use restrained green highlighting for winners in comparable performance rows and regenerate the completed report from preserved evidence.
The report now shows per-topic delivery and ordering contracts, audit ordering PASS results for order and batch over both intervals, and no ordering verdict for telemetry.
Five lower-is-better steady-state winners receive compact green highlighting; throughput and tied correctness outcomes remain neutral.
Verification: 53 internal-lab, 17 orchestration, 12 result-bundle, and 60 update-lab build tests passed; the report ZIP and both final archives were rebuilt and validated.

<a id="infra-168"></a>
### INFRA-168 - Highlight Kafka broker CPU

_Date: 2026-09-12_

Add steady-state Kafka broker CPU beside application CPU in the report highlights, including the baseline multiplier.
Replace the green champion badge with restrained green text.
Regenerate the completed report and downloadable report ZIP from preserved evidence.
The highlight shows the broker at 0.468, 0.479, and 0.058 cores, making CKC 8.10× lower than the baseline from the unrounded measurements.
Verification: all 53 internal-lab tests and 60 update-lab build tests passed; the final report, full archives, and downloadable ZIP were rebuilt and validated.

<a id="infra-169"></a>
### INFRA-169 - Split consumer contract checks

_Date: 2026-09-12_

Render topic names separately from their E2E SLA and consumer contract descriptions.
Replace the combined delivery outcome with individual missing, failure, duplicate, orphan-outcome, conflict, and required-ordering checks.
Use compact green and red status text while keeping intentional freshness-first drops neutral, then rebuild the completed report artifacts.
The completed report now presents the topic name above its E2E SLA and consumer contract, with each applicable audit check rendered independently.
Telemetry ordering evidence is excluded from the per-key requirement because its freshness-first contract guarantees neither delivery nor ordering.
Verification: all 53 internal-lab tests and 60 update-lab build tests passed; the final report, full archives, and downloadable ZIP were rebuilt and validated.

<a id="core-52"></a>
### CORE-52 - Serialize freshness-first successors by key

_Date: 2026-09-12_

Prevent multiple workers from processing the in-flight record and its queued successor for the same key concurrently.
Keep only the newest pending successor while preserving concurrency across different keys.
Add a deterministic multi-worker regression test for the ordering inversion found in experiment audit evidence.
The successor now enters the shared work channel only after the current handler finishes, while other keys remain concurrent.
Verification: the regression test failed against the previous runtime and passes after the fix; all unit tests and the project check excluding integration tests passed.
The full integration suite passed its earlier Kafka scenarios but was interrupted after an unrelated deserialization-failure test deadlocked in its nested `runBlocking` stop assertion.
Internal-lab validation run `20260912T143157Z` processed 1,076,231 telemetry records with zero per-key ordering inversions; its 240–540 s steady window sustained 4,997 msg/s with clean delivery evidence across all topics.


<a id="demo-93"></a>
### DEMO-93 - Add rate-scaled telemetry fleet

_Date: 2026-09-12_

Generate telemetry at a configurable fixed interval per key and scale throughput by changing the active fleet size.
Prepare the isolated telemetry batch corpus directly in Redis before measured Kafka traffic begins.
Keep ordinary batch lifecycle state separate from the telemetry corpus and document the resolved generation model visually.
Expose the fleet source, interval, and derived peak key count in experiment reports and use the derived keyspace for freshness-channel planning.
Internal-lab smoke experiment `20260913T021620Z` completed both targets with clean delivery and ordering; all 5,135 observed per-key gaps were at least 5,000 ms.

<a id="demo-94"></a>
### DEMO-94 - Compare Spring Kafka and CKC under ETA saturation

_Date: 2026-09-13_

Run the established 5k/s Spring Kafka versus CKC comparison with ETA latency degradation aligned to the steady measurement window.
Size the degraded ETA latency above the configured telemetry concurrency capacity while preserving the five-second per-key publication cadence.
Derive the CKC freshness queue from peak fleet cardinality so new keys are not rejected by an undersized queue.
Separate freshness drop reasons, distinguish processed- and published-cohort E2E compliance, flag queue-full admission failures, and carry baseline champion styling through detailed metrics.
Preserve audit, metrics, logs, packet capture, and the generated experiment report for comparison.

<a id="infra-170"></a>
### INFRA-170 - Use application-scoped Thread Stats context-switch metrics

_Date: 2026-09-13_

Install the sibling Thread Stats update and enable per-thread Linux context-switch sampling for the demo application.
Replace host-derived application context-switch queries in the shared Grafana dashboard and experiment reports.
Retain process-exporter only for the Kafka, Redis, and load-generator host-process signals that still depend on it.
Refresh the installed internal lab and verify the new application metric through a complete experiment run.
The lab entrypoints now install both the sibling Spring starter and Java agent before building the demo, so a clean update does not depend on a previously populated Maven cache.
Verification: 77 sibling Thread Stats tests, all 96 demo tests, 58 internal-lab tests, 21 orchestration tests, and 13 result-bundle tests passed. The optilab rollout exposed both context-switch types with pod labels, both total and per-pod dashboard PromQL variants executed successfully, and the live Grafana API loaded the new panel.
Smoke set `20260913T172948Z` completed both targets with clean delivery evidence, 100% Thread Stats snapshot coverage, required Loki labels, Kafka exporter lag series, and preserved report artifacts. It also exposed a sibling Thread Stats defect: every application context-switch series and both report values remained zero under load because the sampler reads `/proc/self/status`, whose counters cover only the JVM process leader, while the pod had substantial counters across `/proc/1/task/*/status`.
The sibling implementation now reads `/proc/self/task/<tid>/status`, reuses best-effort Java/native matching, keeps native TID as the counter identity, aggregates deltas into bounded thread groups, and exports `thread_stats_context_switches_total{category,group,type}`. Disabled or unavailable sampling emits no misleading zero-only metric family.
After 78 sibling Thread Stats checks and the repository checks passed, smoke set `20260914T041702Z` completed both targets with exit code 0. Its runs `20260914T041713Z` and `20260914T042018Z` processed all 6,855 and 6,890 published records with zero failures, missing outcomes, duplicates, unmatched terminals, conflicts, or ordering violations; each captured 4/4 Thread Stats snapshots (100% coverage), and all 1,663 and 1,645 Loki records carried the required labels. The report records non-zero application context-switch averages of 1,332/s and 1,354/s, and live Prometheus attributes workload activity to `ckc-worker` and the other configured groups.
The installed dashboard contains the grouped Thread Stats query and no old process context-switch query. Process exporter remains because broker, Redis, and load-generator CPU/RSS reporting still consumes its metrics; Kafka exporter exposes six current lag series.
The Thread Stats row also includes separate smooth stacked category panels for voluntary and non-voluntary switches. Both total and per-pod PromQL variants executed successfully against live Prometheus (7 category series total and 14 category/pod series), and Grafana loaded the installed panels with normal stacking and smooth interpolation.

<a id="infra-171"></a>
### INFRA-171 - Package the latest completed experiment report

_Date: 2026-09-14_

Add a lightweight internal-lab command that selects the latest experiment set and refuses to fall back while its report is still being finalized.
Package each report Markdown file and its SVG assets without rebuilding the full evidence bundle.
Print the stable archive path for a small client script to invoke remotely, download, and extract.
Verification: all 59 internal-lab tests passed; the installed command packaged the latest real report and its three SVG assets into a readable ZIP.

<a id="infra-172"></a>
### INFRA-172 - Label report sources and target configuration

_Date: 2026-09-14_

Add compact source badges for audit, Prometheus, and packet-capture metrics.
Move target configuration into its own table before highlights and detailed results.
Expose effective per-topic producer and consumer settings that materially affect the comparison.
Record load-producer defaults in future run metadata so saved evidence remains self-describing.
Keep execution and evaluation outcomes in the results section rather than mixing them with target inputs.
Render the audit, Prometheus, and capture legend as separate lines with the same colored circular badges used beside metrics, and keep aggregate Kafka traffic to one concise highlights row.
Label the legend explicitly as metric sources and identify capture-derived values as network packet capture.
Verification: all 59 internal-lab tests passed; the latest saved three-target experiment report was regenerated without a new run, inspected for source labels and effective Kafka settings, and packaged with all three SVG assets.

<a id="infra-173"></a>
### INFRA-173 - Add a tuned Spring Kafka comparison target

_Date: 2026-09-14_

Keep the JDK Spring Kafka target as the baseline and identify the Armeria target explicitly as tuned.
Use stronger consumer fetch batching for the tuned Spring and CKC targets while preserving equivalent settings between them.
Increase load-producer linger consistently across every target so the generated workload remains comparable and low per-partition rates still form useful record batches.
Verification: canonical internal-lab validation and full target materialization passed; generated deployment plans contain 8 KiB for the JDK baseline, 32 KiB for tuned Spring and CKC, and 500 ms producer linger for all targets. The installed optilab YAML matches the repository file byte for byte.

<a id="infra-174"></a>
### INFRA-174 - Tune batching without chaos

_Date: 2026-09-14_

Prepare a separate no-chaos comparison with explicit per-topic producer and consumer settings.
Balance producer linger and consumer fetch wait together against each topic E2E limit, and increase CKC processing concurrency.
Harden packet-capture parsing against malformed TShark Kafka text fields so large Produce requests retain raw batch evidence.
Verification: 8 packet-capture tests, 18 orchestration tests, and all 59 internal-lab tests pass. Internal-lab and AWS materialization preserve fetch waits 100 ms above their matching producer linger. Reanalysis of the failed CKC producer capture reports 70,674 records in 156 batches with no warnings. The installed YAML checksum matches the repository and both run entrypoints are executable; no workload was launched automatically.


<a id="infra-175"></a>
### INFRA-175 - Notify on report readiness and skip archives

_Date: 2026-09-14_

Emit a Telegram-hook event only after generated experiment reports are ready.
Add an explicit fast-iteration option that retains reports while skipping evidence collection and both artifact archives.
Keep the complete evidence contract as the default for ordinary experiment runs.
Verification: all 61 internal-lab tests pass. The installed runner exposes `--skip-archives`, the installed Telegram hook enables `report_ready` by default, and installed file checksums match the repository. The lab was updated without launching an experiment.

<a id="infra-176"></a>
### INFRA-176 - Clarify steady-state report highlights

_Date: 2026-09-15_

Replace the all-topic latency aggregate with one p99 row per topic.
Use direct labels for lost, intentionally dropped, and per-key ordering violation counts.
Hide zero-valued internal audit integrity checks while retaining visible failures.
Verification: all 62 internal-lab tests pass. The installed report generator rebuilt the latest saved experiment with all three topic p99 rows and the new delivery labels; obsolete highlight rows are absent. The lightweight latest-report archive was refreshed without launching a workload.

<a id="infra-177"></a>
### INFRA-177 - Refine comparison report and CKC tuning

_Date: 2026-09-15_

Focus highlights on comparable numeric results, baseline deltas, and champions without status labels.
Reorganize detailed results around full-run and steady-state topic evidence, followed by resources and Kafka wire traffic.
Present intentional freshness drops as counts and published shares while keeping nonzero audit-integrity anomalies conspicuous.
Prepare the CKC target with 300 ms producer linger, 350 ms consumer fetch wait, and 500 processing workers per topic.
Verification: all 62 internal-lab tests and all 22 experiment-orchestration tests pass, including internal-lab and AWS materialization checks. The installed report generator and experiment definition match the repository checksums. The saved `20260914T181947Z` report and `latest-report.zip` were rebuilt without launching a workload.

<a id="infra-178"></a>
### INFRA-178 - Align report intervals and topic compression evidence

_Date: 2026-09-15_

Use exact Kafka topic names in latency highlights.
Give steady-state and full-run results the same summary-then-topic structure, with steady-state first.
Keep Kafka broker and network evidence after interval results.
Extend packet-capture summaries with per-topic payload, encoded-record, and batch-compression measurements.
Verification: all 62 internal-lab tests and 30 focused pcap/orchestration tests pass. All three saved runs from `20260914T181947Z` were reanalyzed successfully from retained pcaps. The installed report shows exact topic names, symmetric steady/full sections, and per-topic payload, record-size, and LZ4 compression evidence; `latest-report.zip` was refreshed without launching a workload.

<a id="infra-179"></a>
### INFRA-179 - Compact Telegram progress notifications

_Date: 2026-09-15_

Keep experiment-start and report-ready notifications detailed and identifiable.
Reduce intermediate experiment progress notifications to one-line phase transitions.
Use stable icons and explicit `started`, `completed`, and `failed` wording for quick scanning.
Verification: all 65 internal-lab tests pass, both modified Python files compile, and the installed Telegram hook matches the repository checksum. The lab assets were updated without rebuilding images, restarting deployments, or launching an experiment.

<a id="infra-180"></a>
### INFRA-180 - Compare degraded downstream tail latency

_Date: 2026-09-15_

Derive a two-target experiment from the latest no-chaos Spring JDK and CKC tuning comparison, removing only the Spring Armeria target.
Degrade ETA, flavour, and registry together from 05:00 through 08:00 by setting p99 to 500 ms and p100 to 2000 ms, affecting the slowest 5% of calls while preserving all other workload, target, and environment settings.
Add a structural regression test that detects drift from the source experiment outside the intended target removal and chaos addition.
Verification: all 23 experiment-orchestration tests and all 65 internal-lab tests pass. The installed definition checksum matches the repository; optilab was updated without launching an experiment.

<a id="infra-181"></a>
### INFRA-181 - Add a three-node Kafka cluster

_Date: 2026-09-15_

Add an internal-lab topology option that runs three Apache Kafka broker/controller nodes in one KRaft quorum while retaining the lightweight single-node topology.
Use replicated topics and durable per-node storage so one broker can fail and recover without discarding the cluster state.
Make bootstrap discovery, administration, observability, evidence, and chaos operations aware of the selected topology and individual broker identities.
Cover broker pause, crash/restart, and recovery behavior without automatically launching a workload experiment.
Verification: all 68 internal-lab and 24 experiment-orchestration tests pass; Python, Bash, POSIX shell, Compose, canonical experiment, and whitespace validation pass. The installed optilab cluster formed a three-voter quorum, exposed three healthy Thread Stats targets, retained `acks=all` writes with RF=3/min ISR=2 while broker 1 was paused, and recovered broker 2 after a hard crash with zero follower lag. Installed helper and experiment checksums match the repository; no workload experiment was launched.

<a id="infra-182"></a>
### INFRA-182 - Configure Kafka clusters per experiment

_Date: 2026-09-15_

Move the internal-lab Kafka topology, broker count, topic replication settings, and per-broker resource limits into one validated experiment-owned configuration.
Materialize the resolved settings through Compose, topic preparation, run metadata, and evidence while preserving the existing single-node defaults.
Keep broker-specific chaos steps in the workload scenario and reject configurations that the installed lab cannot safely realize.
Verification: all 25 experiment-orchestration and 69 internal-lab tests pass; Python, Bash, POSIX shell, Compose, canonical experiment, and whitespace checks pass. Installed assets match repository checksums. The resolved three-node configuration produced three healthy brokers with 1 CPU, 2 GiB memory, 1 GiB heap, RF=3, min ISR=2, a three-voter quorum, and zero follower lag; no workload experiment was launched.

<a id="infra-183"></a>
### INFRA-183 - Separate Kafka Thread Stats ports

_Date: 2026-09-16_

Move the internal-lab Kafka Thread Stats host endpoints away from the load-test metrics port.
Keep broker identity labels and Kubernetes/Prometheus discovery aligned with the new dedicated port range.
Prevent a three-node Kafka cluster from causing the load generator to fail at startup with an address-in-use error.
Verification: all 25 experiment-orchestration and 70 internal-lab tests pass; Bash, POSIX shell, Compose, and whitespace checks pass. The installed three-node cluster exposes healthy Thread Stats endpoints on ports 9414-9416, all three Prometheus targets are up with their broker labels, and load-test port 9405 is free. Installed asset checksums match the repository; no workload experiment was launched automatically.

<a id="demo-95"></a>
### DEMO-95 - Expand audit appender buffers

_Date: 2026-09-16_

Increase the asynchronous audit event ring and TCP write buffers consistently in the demo consumer and load-test producer.
Absorb callback bursts after Kafka leader failover without blocking Kafka network or application processing threads.
Cover both runtime logging configurations with one contract test so producer and consumer capacity cannot drift.
Verification: demo and load-test Gradle tests pass, all 71 internal-lab tests pass, and the installed consumer image and load-test runtime contain the 65,536-event ring and 65,536-byte write-buffer settings. The consumer deployment rolled out successfully; no workload experiment was launched automatically.

<a id="infra-184"></a>
### INFRA-184 - Compare Kafka client failover at 2k/s

_Date: 2026-09-16_

Run CKC and Spring Kafka targets against the same three-broker cluster, load profile, and broker pause/crash schedule at a shared 2,000 TPS.
Run Spring Kafka first as the comparison baseline, followed by CKC.
Use three partitions per CKC topic so each broker can lead one partition, and provision Spring Kafka with 30 percent parallelism headroom rounded up to broker-aligned multiples of three.
Keep replication factor three and minimum ISR two fixed for both targets so the run exposes their failover detection, interruption, recovery, and drain behavior.
Verification: the focused materialization contract, all 26 experiment-orchestration tests, and all 71 internal-lab tests pass. The installed lab contains only the renamed 2k comparison definition with the resolved 3/3/3 and 24/18/75 partition counts; no workload experiment was launched automatically.

<a id="infra-185"></a>
### INFRA-185 - Compare CKC pollers and partitions at 2k/s

_Date: 2026-09-16_

Derive a new experiment from the no-chaos comparison and replace its Spring Armeria target with CKC fixed-one variants that isolate Spring-sized partition counts from poll-loop concurrency at 2k/s.
Keep the Spring JDK baseline, compare one CKC poller per partition with one poller per topic, and retain a minimal CKC target with three partitions per topic.
Run every target against the same three-broker Kafka cluster with replicated topics, without adding broker failures or other chaos.
Verification: all 27 experiment-orchestration tests and all 71 internal-lab tests pass; the 2k definition validates and materializes with 24/18/75 Spring-sized partitions and 3/3/3 minimal CKC partitions for internal-lab and AWS. The installed optilab definition matches the repository checksum, the locally built demo image is restored in k3s, and the demo deployment is healthy; no replacement workload experiment was launched automatically.

<a id="infra-186"></a>
### INFRA-186 - Add Kafka request efficiency evidence

_Date: 2026-09-16_

Expose Fetch and Produce request counts, rates, and average request and response sizes from packet-capture analysis in the experiment report.
Make consumer fragmentation and producer batching efficiency directly comparable across targets.
Keep Kafka protocol-message measurements distinct from the existing full-wire traffic accounting.
Verification: all 8 packet-capture analyzer tests and all 71 internal-lab tests pass; the modified Python sources compile and whitespace validation passes. No experiment was launched.

<a id="infra-187"></a>
### INFRA-187 - Add packet capture to smoke-repeat

_Date: 2026-09-16_

Capture Kafka traffic from the application and load-test producer during the repeatable smoke experiment.
Place the bounded capture inside the stable smoke phase so generated reports contain consumer Fetch and producer Produce evidence.
Synchronize the updated experiment definition to the installed internal lab without launching it automatically.
Verification: the canonical experiment validates for internal-lab, all 27 experiment-orchestration tests and all 71 internal-lab tests pass, and whitespace validation passes. The installed definition checksum matches the repository, with both tcpdump and tshark available; no smoke experiment was launched automatically.

<a id="infra-188"></a>
### INFRA-188 - Group network analysis by capture and topic

_Date: 2026-09-17_

Render one Kafka network analysis section per explicitly named tcpdump step and omit network sections when none were configured.
Group request efficiency and wire evidence by topic while preserving multi-topic Kafka exchanges in an explicit shared bucket.
Show capture names in load-profile annotations and rename the smoke capture to describe its max-load window.
Verification: all 9 packet-capture analyzer, 20 experiment-report, 27 experiment-orchestration, and 73 internal-lab tests pass; the modified Python files compile, the smoke definition validates, and whitespace validation passes. Installed smoke, analyzer, Markdown renderer, and SVG renderer checksums match the repository; no experiment was launched automatically.

<a id="infra-189"></a>
### INFRA-189 - Refine Fetch attribution and smoke measurement

_Date: 2026-09-17_

Separate genuinely multi-topic Kafka exchanges from unattributed capture-boundary traffic and infer empty incremental Fetch exchanges from unambiguous TCP streams.
Extend smoke-repeat to five minutes with 30-second warmup and cooldown phases, a final one-minute max-load measurement window, and a centered packet capture.
Keep the metric-source legend visible in reports that do not define a measurement window.
Verification: all 9 packet-capture analyzer, 20 experiment-report, 28 experiment-orchestration, and 73 internal-lab tests pass; modified Python files compile, the five-minute smoke definition validates, and whitespace validation passes. Installed smoke, analyzer, and report renderer checksums match the repository. Reanalysis of the latest real smoke capture attributed every formerly shared Fetch exchange to one topic, leaving no multi-topic or unattributed bucket; no new experiment was launched automatically.

<a id="infra-190"></a>
### INFRA-190 - Unify per-topic Kafka network metrics

_Date: 2026-09-17_

Combine request-efficiency and wire-traffic evidence into one uninterrupted table for each captured topic.
Order rows from decoded-record diagnostics and traffic shape through request batching and compression to the final wire cost.
Keep characteristic traffic values unranked and reserve comparison emphasis for efficiency outcomes.
Verification: all 20 experiment-report and all 73 internal-lab tests pass; modified Python files compile and whitespace validation passes. The installed report renderer checksum matches the repository; no smoke experiment was launched automatically.

<a id="infra-191"></a>
### INFRA-191 - Report messages per Kafka record batch

_Date: 2026-09-17_

Calculate average producer messages per topic-level Kafka record batch from packet-capture evidence.
Place the batching result immediately before compression so partitioning and producer linger effects remain visible.
Treat fuller record batches as a comparable efficiency outcome and highlight the highest value.
Verification: all 20 experiment-report and all 73 internal-lab tests pass; modified Python files compile and whitespace validation passes. The installed report renderer checksum matches the repository; no smoke experiment was launched automatically.

<a id="infra-192"></a>
### INFRA-192 - Refine experiment report semantics

_Date: 2026-09-17_

Replace the dependency-latency SVG with an explicit HTTP downstream planning table including topic usage, invocation share, and errors.
Make publish volume diagnostic, compare successful processing by its share of published records, and scope freshness-only outcomes to freshness-first topics.
Normalize displayed processing modes and render freshness histograms without comparative deltas, highlighting each target's trailing zero region.
Verification: all 21 experiment-report and all 74 internal-lab tests pass; modified Python files compile and whitespace validation passes. Installed Markdown, SVG, and report-generation helpers match repository checksums; no experiment was launched automatically.

<a id="infra-193"></a>
### INFRA-193 - Shorten the single-target smoke experiment

_Date: 2026-09-17_

Remove the redundant second smoke target and reduce the load profile to one minute.
Keep minimal max-load measurement and Kafka capture windows so smoke reports still exercise windowed and network sections.
Use the shortest whole-second duration supported by the canonical experiment contract.
Verification: all 28 experiment-orchestration and all 74 internal-lab tests pass; the canonical smoke definition validates, modified Python compiles, and whitespace validation passes. The installed smoke definition matches the repository checksum; no smoke experiment was launched automatically.

<a id="infra-194"></a>
### INFRA-194 - Strengthen one-minute smoke traffic

_Date: 2026-09-17_

Raise the single smoke target to 1,000 messages per second while retaining its one-minute load profile.
Measure the final 30 seconds of maximum load and center a ten-second Kafka packet capture within that window.
Keep smoke reports lightweight but populated with representative audit, Prometheus, and packet-capture evidence.
Verification: all 28 experiment-orchestration and all 74 internal-lab tests pass; the canonical smoke definition validates, modified Python compiles, and whitespace validation passes. The installed smoke definition matches the repository checksum; no smoke experiment was launched automatically.

<a id="infra-195"></a>
### INFRA-195 - Reorder Kafka network analysis story

_Date: 2026-09-17_

Present each captured topic as input and batching, Kafka protocol behavior, then total wire cost.
Omit capture-duration-dependent decoded-record and request totals, and render topic-only headings across the full comparison table.
Keep protocol comparison focused on records per exchange and request rates rather than intermediate request and response PDU sizes.
Restore an aggregate All topics wire-cost block at the end of each named capture while keeping wire calculations and attribution semantics unchanged.
Verification: all 21 experiment-report and all 74 internal-lab tests pass; modified Python files compile and whitespace validation passes. The installed report renderer checksum matches the repository; no smoke experiment was launched automatically.

<a id="infra-196"></a>
### INFRA-196 - Add a CKC repeatability experiment

_Date: 2026-09-17_

Add an internal-lab A/A experiment derived from a recent successful three-broker Happy Path run.
Run the same CKC target twice with an identical 20-minute load profile so the report exposes run-to-run variability on unchanged hardware.
Keep the experiment compatible with report-only execution that skips evidence and audit archives.
Verification: the canonical experiment validates with a three-broker cluster, a 20-minute load profile, a 15-minute measurement window, and structurally identical targets; all 28 orchestration and 74 internal-lab tests pass. The installed definition checksum matches the repository, and no experiment was launched automatically.

<a id="infra-197"></a>
### INFRA-197 - Refine experiment report framing

_Date: 2026-09-19_

Give generated reports a clear CKC Lab document title, experiment name, and execution timing.
Present the experiment description as an explicit goal near the top of the report.
Restyle planned HTTP stub behavior consistently with the other report tables and compact downstream context beneath each name.
Verification: all 74 internal-lab tests pass; modified Python files compile and whitespace validation passes. The installed report renderer checksum matches the repository, and no smoke experiment was launched automatically.

<a id="core-53"></a>
### CORE-53 - Track non-contiguous Kafka offsets

_Date: 2026-09-18_

Detect gaps in the monotonically increasing offsets Kafka delivers for each partition and mark only the missing ranges as complete.
Keep actual records pending until their handlers finish so out-of-order worker completion retains the existing at-least-once commit boundary.
Cover compacted, filtered, and retention-style gaps without reimplementing Kafka's `auto.offset.reset` policy inside CKC.
Verification: all 112 core unit tests pass, including range tracking, ring wrap, large-gap compaction, multi-poll gaps, and an in-flight record before a gap.
Real-Kafka filtered-gap and `earliest`/`latest` retention tests pass together with focused metadata commit, metadata restore, and rebalance regressions.
Production `markProcessed` JMH results match `master` after keeping range validation and synchronization off the contiguous-offset hot path.
The complete integration suite was not run because of the pre-existing deserialization-failure shutdown hang tracked separately from this task.

<a id="core-54"></a>
### CORE-54 - Complete terminal-failure shutdown

_Date: 2026-09-19_

Stop all poll loops through the terminal-failure path instead of waiting for graceful drain signals that a failed loop cannot complete.
Preserve the original consumer failure for callers while closing the processing runtime and Kafka consumers deterministically.
Cover poll-loop, multi-loop, and processing failures with unit tests and retain the real-Kafka deserialization-failure regression.
Verification: all 114 core unit tests and all 17 real-Kafka integration tests pass, including terminal poll-loop, sibling cancellation, processing failure, deserialization failure, retention-gap, and rebalance coverage.

<a id="core-55"></a>
### CORE-55 - Preserve active processing across rebalance

_Date: 2026-09-19_

Exercise partition revocation while records from that partition are still in flight or queued for processing.
Commit only the contiguous completed frontier during revoke and allow unfinished records to be redelivered to the new partition owner.
Cover the state transition with focused unit tests and a real-Kafka two-consumer rebalance regression without duplicating the existing happy-path scenario.
Verification: all 115 core unit tests and all 18 real-Kafka integration tests pass, including active offset holes during partition revocation and redelivery to the new partition owner.

<a id="core-56"></a>
### CORE-56 - Reprocess after a backward group offset reset

_Date: 2026-09-19_

Reset an inactive consumer group's committed offset backwards through the Kafka Admin API.
Restart CKC from the new authoritative offset and verify that the reset range is processed and committed again.
Keep the scenario separate from retention gaps, rebalance handling, and non-standard reuse of stale CKC offset metadata.
Verification: all 115 core unit tests and all 19 real-Kafka integration tests pass, including metadata replacement during the administrative reset and reprocessing from the reset offset.

<a id="core-57"></a>
### CORE-57 - Bind versioned offset metadata to its commit context

_Date: 2026-09-19_

Add an explicit CKC format signature and version around offset-tracker metadata.
Bind each snapshot to its consumer group, topic partition, and Kafka committed offset, with corruption detection.
Reject legacy, foreign, stale, transplanted, unsupported, or malformed metadata and fall back to the authoritative Kafka offset.
Verification: all 121 core unit tests and all 20 real-Kafka integration tests pass, including valid metadata restoration and rejection of stale metadata after a backward reset.

<a id="core-58"></a>
### CORE-58 - Preserve byte-array key content equality

_Date: 2026-09-19_

Treat deserialized `ByteArray` keys with equal content as the same identity in both key-based runtimes.
Keep the key identity stable if application code mutates the record key during processing.
Verify ordered processing and freshness replacement for equal byte-array content, while preserving concurrency for different content.
Verification: all 124 core unit tests and all 21 real-Kafka integration tests pass.

<a id="core-59"></a>
### CORE-59 - Recover after a single broker pause

_Date: 2026-09-19_

Pause the real-Kafka Testcontainer while an active consumer has completed work awaiting commit.
Resume the same broker and verify that the same consumer recovers polling and commits without terminal failure.
Process and commit a new record after recovery to prove continued liveness.
No production change was required: the existing poll loop retries the failed commit and remains live.
Verification: all 124 core unit tests and all 22 real-Kafka integration tests pass.

<a id="core-60"></a>
### CORE-60 - Recover after a single broker stop and restart

_Date: 2026-09-20_

Gracefully stop and restart the existing real-Kafka Testcontainer with stable storage and host port binding.
Verify retry of an offset commit that fails while the broker is stopped.
Verify coordinator recovery, continued polling, and processing of a new record by the same consumer instance.
Keep the Testcontainer host port stable because Docker remaps randomly published ports across a restart.
No production change was required; all 124 core unit tests and all 23 real-Kafka integration tests pass.

<a id="core-61"></a>
### CORE-61 - Recover after a single broker kill and restart

_Date: 2026-09-20_

Kill the active real-Kafka container without allowing a graceful broker shutdown.
Restart the same container with its existing storage and stable host port binding.
Verify failed commit retry, coordinator recovery, and continued processing by the same consumer instance.
No production change was required; all 124 core unit tests and all 24 real-Kafka integration tests pass.

<a id="demo-96"></a>
### DEMO-96 - Use Thread Stats sampling defaults

_Date: 2026-09-21_

Remove application and standalone-agent sampling interval overrides after the Thread Stats default is aligned with the lab's 15-second Prometheus scrape interval.
Keep short test-only intervals explicit and retain the application's deliberate per-thread context-switch enablement.
Verify the Spring context inherits the 15-second library default instead of binding an application-local value.
Verification: all `ckc-demo` tests and all 74 internal-lab tests pass; whitespace validation passes.

<a id="demo-97"></a>
### DEMO-97 - Make the demo-stub request timeout configurable

_Date: 2026-09-21_

Allow synthetic downstream delays to exceed Armeria's default ten-second server request timeout.
Disable the timeout by default so the stub honors the configured latency distribution, while retaining an environment override for bounded runs.
Wire the parsed value into Armeria's server builder and cover default, override, and validation behavior with focused tests.
Verification: all `ckc-demo-stubs` tests pass; whitespace validation passes.

<a id="infra-199"></a>
### INFRA-199 - Report dynamic stub latency distributions

_Date: 2026-09-21_

Replace fixed stub latency fields in the canonical experiment contract with mergeable percentile maps.
Preserve fully resolved distributions in experiment evidence and pass the dynamic settings to demo-stubs.
Render ETA, flavour, and registry distributions as responsive HTML cards with percentile values in rows.
Reuse the load-profile topic palette in the cards and explain percentile bucket boundaries directly below them.
Verification: all 22 catalog experiments validate; all 75 internal-lab, 27 focused shared-orchestration, 28 AWS runner, and `ckc-demo-stubs` tests pass; whitespace validation passes.

<a id="infra-200"></a>
### INFRA-200 - Clarify the smoke experiment timeline

_Date: 2026-09-21_

Rename the current local `smoke-repeat` experiment to `smoke` and give the existing AWS-only smoke an explicit filename.
Add a 25–45 second stub degradation to exercise dynamic percentile reporting in the short local run.
Label the measurement window explicitly on the planned load timeline alongside diagnostic and chaos annotations.
Verification: all 22 catalog experiments validate; all 75 internal-lab, 27 focused shared-orchestration, and 28 AWS runner tests pass; whitespace validation passes.

<a id="infra-201"></a>
### INFRA-201 - Refine stub report presentation

_Date: 2026-09-21_

Resolve effective baseline delays for percentile boundaries introduced only by a degradation override instead of rendering missing values.
Use the topic color for the whole card border while keeping the topic badge and neutral card body.
Remove the top accent and special p100 row treatment for a quieter report layout.
Arrange each degraded downstream's percentile comparison vertically so arbitrary distributions grow downward rather than widening the timeline card.
Order all timeline cards chronologically from bottom to top so their time-anchored connectors form a mostly non-overlapping staircase.
Verification: all 75 internal-lab tests pass; whitespace validation passes.

<a id="infra-202"></a>
### INFRA-202 - Finish stalled runs and extend Kafka windows

_Date: 2026-09-22_

Stop waiting for a fully drained consumer after publication has finished and processing has made no progress for a bounded idle period.
Increase experiment Kafka retention and the consumer-group processing window so deliberately long latency tails remain available and assigned.
Share the drain-progress state machine between internal-lab and AWS and preserve timeout as an independent safety limit.
Verification: all 75 internal-lab, 29 AWS runner, and focused shared orchestration tests pass; Python and shell syntax checks pass.

<a id="infra-203"></a>
### INFRA-203 - Add a bounded 2k/s tail-latency comparison

_Date: 2026-09-22_

Compare CKC and Confluent Parallel Consumer with a production-style Spring Kafka/JDK baseline at 2k messages per second.
Keep normal stub latency outside a five-minute degradation window and make only the slowest 0.5% of downstream calls take one minute during that window.
Run order, batch, and cauldron telemetry traffic together, use Spring as the first report baseline, and apply the same SerialGC settings to every target.
Size Spring Kafka partitions from the resulting mean processing latency while retaining the intentionally compact three-partition CKC and CPC topology and a one-second end-to-end requirement.
Verification: all 35 experiment-orchestration and 75 internal-lab tests pass; the canonical experiment validates, whitespace validation passes, and the installed optilab definition matches the repository checksum. No workload experiment was launched automatically.

<a id="infra-204"></a>
### INFRA-204 - Support multiple measurement windows

_Date: 2026-09-22_

Allow an experiment to define several named measurement intervals while retaining compatibility with existing single-window definitions.
Collect Prometheus and audit evidence independently for every window and render each interval in the workload timeline and result highlights.
Keep the generic capability separate from the subsequent tail-latency experiment timeline refinement.
Verification: all 37 experiment-orchestration, 76 internal-lab, 29 AWS, and 14 result-bundle tests pass; Python compilation, JSON schema parsing, and whitespace validation pass.

<a id="infra-205"></a>
### INFRA-205 - Compare baseline and degraded tail-latency windows

_Date: 2026-09-22_

Extend the 2k/s tail-latency run so warm baseline behavior and the five-minute degradation have separate measurement evidence.
Capture Kafka traffic once in each measurement interval and retain a two-minute recovery interval after normal stub latency is restored.
Keep target topology, traffic distribution, JVM settings, and end-to-end requirements unchanged from the completed comparison definition.
Verification: all 37 experiment-orchestration and 76 internal-lab tests pass; the canonical experiment validates and whitespace validation passes. No workload experiment was launched automatically.

<a id="infra-206"></a>
### INFRA-206 - Exercise two measurement windows in smoke

_Date: 2026-09-22_

Extend smoke to two minutes, use an 80-second max-load measurement interval, and add a 40-second interval after stub degradation ends.
Leave enough time for several Prometheus samples in both windows while keeping the existing chaos and packet-capture schedule.
Verification: all 37 experiment-orchestration and 76 internal-lab tests pass; the canonical smoke validates and whitespace validation passes. No smoke run was launched automatically.

<a id="infra-207"></a>
### INFRA-207 - Show duration brackets on workload timelines

_Date: 2026-09-22_

Render every duration-based measurement, chaos, and diagnostic event with an explicit horizontal start-to-end arrow in a dedicated band between the plot and all cards.
Order arrow lanes chronologically from top to bottom, continue each start guide through its arrow to the matching card, and stop the end guide at the arrow.
Keep cards in the opposite bottom-to-top chronological order.
Keep instantaneous event markers unchanged so duration ranges remain a distinct visual layer.
Verification: all 76 internal-lab and 14 result-bundle tests pass; a current two-window smoke model renders one bounded, in-canvas arrow lane for every duration event, and Python and whitespace validation pass.

<a id="demo-99"></a>
### DEMO-99 - Configure the consumer maximum poll interval

_Date: 2026-09-22_

Expose `max.poll.interval.ms` through the shared demo consumer settings used by CKC, Spring Kafka, and Confluent Parallel Consumer profiles.
Allow experiment infrastructure to keep slow batch listeners in their consumer group while deliberately exercising long processing tails.
Verification: all `ckc-demo` tests pass; whitespace validation passes.

<a id="demo-98"></a>
### DEMO-98 - Support arbitrary demo-stub latency percentiles

_Date: 2026-09-21_

Replace the fixed p90/p95/p99/p100 latency fields with an ordered percentile distribution.
Accept arbitrary percentile keys such as p50, p75, and p999 while retaining p100 as the required terminal bucket.
Sample with sufficient precision for sub-percent tail buckets and validate malformed or incomplete distributions.
Verification: all `ckc-demo-stubs` tests pass; whitespace validation passes.

<a id="core-62"></a>
### CORE-62 - Observe offset commit metadata encoding

_Date: 2026-09-23_

Expose the candidate size and CKC size-limit utilization of offset metadata prepared for Kafka commits.
Report uncompressed and encoded payload sizes plus their compression ratio without partition-cardinality tags.
Distinguish metadata included in a commit from candidates rejected for exceeding CKC's local size limit.
Verification: all `ckc-core` and `ckc-micrometer` tests pass; whitespace validation passes.

<a id="core-63"></a>
### CORE-63 - Add optional Kafka client metrics

_Date: 2026-09-23_

Expose the Kafka consumer lifecycle needed by metrics adapters without coupling core to Micrometer.
Allow `ckc-micrometer` schemas to bind native `kafka.consumer.*` meters with logical consumer and poll-loop tags.
Keep native Kafka client metrics disabled by default so existing applications retain their current metric volume.
Verification: all `ckc-core`, `ckc-micrometer`, and `ckc-spring-boot-starter` tests pass; whitespace validation passes.

<a id="infra-208"></a>
### INFRA-208 - Restore native consumer observability

_Date: 2026-09-23_

Restore native Confluent Parallel Consumer metrics and their dedicated Grafana section.
Keep the full section in live dashboards while omitting it from evidence bundles whose run metadata contains no CPC targets.
Correct the restored encoding and offset-payload views to match the metrics emitted by the current Parallel Consumer version.
Bind native Apache Kafka consumer metrics for CKC, Spring Kafka, and Parallel Consumer with a common logical consumer tag.
Add a shared Kafka client runtime dashboard covering poll health, fetches, commits, group coordination, and client-side lag.
Verification: `ckc-core`, `ckc-micrometer`, and `ckc-demo` tests pass; shared result-bundle and internal-lab tests pass; whitespace validation passes.

<a id="infra-209"></a>
### INFRA-209 - Refine CKC runtime observability

_Date: 2026-09-24_

Move record-drop telemetry from the CKC-specific runtime section into the shared Cauldron events section.
Replace noisy per-partition offset-tracker series with aggregate total and maximum views.
Visualize CKC offset commit metadata payload size, compression effectiveness, and size-limit utilization in purpose-specific panels.
Clarify panel and filter semantics, split aggregate and per-pod resources, and improve Redis, Kafka lag, Parallel Consumer, and Thread Stats views.
Keep one canonical dashboard while materializing only environment-relevant host-service and MSK panels for live labs and evidence bundles.

<a id="infra-210"></a>
### INFRA-210 - Introduce configurable non-root internal-lab bootstrap

_Date: 2026-09-25_

Replace the root-owned single-host installer state with a validated local lab configuration and an interactive setup path.
Use one privileged, idempotent bootstrap phase to prepare the host and create a dedicated runtime user.
Run subsequent synchronization and deployment work through that unprivileged account while retaining the current single-host experiment behavior.
Keep the configuration model extensible to the planned split application topology without implementing the second node in this task.
The `lab.sh init/bootstrap/up` workflow now owns setup, the shared experiment runner resolves the installed runtime from the local YAML, and the only passwordless sudo command imports a fixed image archive into k3s.
Verification: 82 internal-lab tests and three shared-runner tests passed with Python compilation, Bash syntax, and whitespace validation. A clean real bootstrap and two non-root updates completed on optilab; k3s and every persistent service are healthy, arbitrary passwordless sudo is denied, and CPU policy remains dynamic with turbo disabled by firmware.

<a id="infra-211"></a>
### INFRA-211 - Add a managed asynchronous experiment lifecycle

_Date: 2026-09-25_

Start experiments from the repository as detached user services and expose one command surface for start, status, logs, and stop.
Prevent runtime synchronization while a managed experiment is active and retain enough state to identify the experiment and environment.
Acquire a fixed 2 GHz CPU policy only for the experiment lifetime and restore the exact previous policy after success, failure, or stop.
Install Telegram configuration without committing secrets and keep all ordinary lifecycle operations under the dedicated runtime user.
The repository command now supports detached start, status, logs, and graceful stop; synchronization refuses to run while the managed service is active.
Verification: 88 internal-lab tests and three shared-runner tests passed with Python compilation, Bash syntax, systemd unit validation, and whitespace checks. The installed service failure path restored the exact prior CPU policy, scoped sudo denied arbitrary commands, Telegram secrets remained mode `0600`, and persistent lab pods remained healthy; no workload experiment was started.

<a id="infra-212"></a>
### INFRA-212 - Support a configurable two-host internal lab

_Date: 2026-09-25_

Extend the validated lab configuration with an optional application worker while preserving the single-host setup.
Bootstrap and join the worker to the controller-managed k3s cluster without assuming a direct physical link between hosts.
Place only application workloads on the worker and retain orchestration, test tooling, and persistent dependencies on the controller.
Keep repository-driven setup, update, and managed experiment commands consistent across both topologies.
The setup wizard and YAML model now support both single-host and split-application layouts, joining the worker as a labeled k3s agent without assuming a direct cable or a particular interface.
Application images are imported into both containerd stores, while node selectors retain services, stubs, observability, and orchestration on the controller and place only `ckc-demo` on the worker.
The managed lifecycle acquires and exactly restores CPU policy on both nodes through three passwordless helpers that accept no arguments; the worker runs neither Docker nor privileged orchestration tooling.
Verification: 92 internal-lab tests and five shared orchestration tests passed with Bash syntax, Python compilation, systemd validation, and whitespace checks. The real optilab cluster reports both nodes Ready, controller services are placed on optilab, images and network dependencies are available on optilab2, and a two-node 2 GHz acquire/release cycle restored every prior CPU policy value. No workload experiment was launched.

<a id="infra-213"></a>
### INFRA-213 - Fix non-root smoke diagnostics and metrics export

_Date: 2026-09-25_

Keep pod packet capture compatible with the deliberately minimal container capability set.
Create portable Prometheus blocks as the non-root runtime UID/GID so result collection can copy their metadata safely.
Re-run the managed two-host smoke and verify diagnostics, metrics, audit analysis, report generation, and CPU restoration.
Pod captures now retain the container's existing root identity explicitly, while host capture continues under the capability-limited runtime user.
Promtool writes TSDB blocks with the caller's UID/GID, preventing root-owned metadata from breaking evidence collection.
Verification: the two-host smoke completed with exit code 0; all three required captures succeeded, collection reported no errors, Loki exported 1,603 records, Prometheus exported 7,210 series and 79,538 samples into one block, and audit matched all 108,598 publications without missing terminal outcomes or duplicates. Application pods ran on optilab2, supporting workloads stayed on optilab, and both hosts restored their pre-experiment CPU policies.

<a id="infra-214"></a>
### INFRA-214 - Unify experiment lifecycle notifications

_Date: 2026-09-25_

Define one high-signal notification contract for internal-lab and AWS experiment controllers.
Include environment, Kafka shape, target details, and planned workload duration in the start notification.
Emit report and bundle readiness in lifecycle order and reserve the terminal completion event for fully finalized artifacts and cleanup state.
Keep Telegram credentials local to the controller environment and never transport them into disposable AWS infrastructure.
The shared notifier now renders detailed starts, measurement completion, report readiness, bundle readiness, and exactly one terminal success or failure event in lifecycle order.
Internal-lab delays completion until final artifacts exist and reports artifact-stage failures; AWS sends from the checkout-local controller and includes verified cleanup state without copying Telegram secrets into cloud resources.
Verification: 96 internal-lab tests, 30 AWS tests, and 29 shared notification/orchestration tests passed with Python compilation, Bash syntax, and whitespace checks. The updated runtime was installed on optilab without rebuilding workloads, its installed renderer produced the expected detailed messages, and the local AWS controller safely recognized the configured Telegram keys without exposing their values. No experiment was launched.

<a id="infra-215"></a>
### INFRA-215 - Quiesce internal-lab application workloads after experiments

_Date: 2026-09-25_

Scale the demo application and its stubs to zero after the final target has drained.
Run cleanup after success, failure, managed stop, and artifact-finalization errors while preserving deployment objects for inspection.
Complete the terminal lifecycle notification only after the idle state is verified.
The non-root runtime now deletes the application HPA, scales both application deployments to zero, and waits until their pods are gone without stopping persistent dependencies.
Cleanup is idempotent, runs on normal and exceptional lifecycle paths, affects the final exit status when incomplete, and contributes verified application and cleanup state to the terminal notification.
Verification: 98 internal-lab tests passed with Python compilation, POSIX shell syntax, and whitespace checks. The helper was installed and exercised on optilab: it reduced `ckc-demo` from two replicas and `ckc-demo-stubs` from one replica to zero, left no workload pods, and retained both Prometheus and log-collector pods. No experiment was launched.

<a id="infra-216"></a>
### INFRA-216 - Add conditional Kafka warm-up

_Date: 2026-09-25_

Detect actual broker creation or replacement instead of warming Kafka before every internal-lab target.
Run one fixed three-minute producer-and-consumer workload after redeployment, notify Telegram once, and mark only its start in live Grafana.
Keep warm-up logs, topics, identities, and metrics outside the measured run evidence; warm every newly provisioned AWS Kafka runtime once.
The shared warm-up now drives 1,800,000 one-kilobyte records at 10,000 records/s through a temporary 12-partition topic, cleans its topic and group, and emits only a start notification and annotation.
Internal-lab fingerprints the selected containers by identity and actual start time, so stable target resets skip warm-up while creation, topology replacement, and out-of-band restarts trigger it once. AWS warms every disposable Kafka runtime, then starts a fresh VictoriaMetrics store so warm-up samples cannot enter the evidence archive.
Measurement metrics now begin exactly at workload start while Loki retains the earlier orchestration and application-startup window. Verification: 101 internal-lab tests, 32 AWS tests, and six focused shared warm-up/result-window tests passed with Python compilation, shell syntax, and whitespace checks. The updated runtime was installed on optilab without rebuilding images; its helper and reset script were verified, both application deployments remain at zero, and no experiment was launched.

<a id="infra-217"></a>
### INFRA-217 - Show live managed experiment progress

_Date: 2026-09-25_

Persist atomic machine-readable progress from the internal-lab experiment orchestrator.
Report the current lifecycle step, target identity, elapsed time, estimated remaining workload time, and drain state through `lab.sh experiment status`.
Retain the final progress document for post-run inspection without inferring state from free-form logs.
The runner now updates one atomic progress document across preparation, conditional Kafka warm-up, target workload, consumer drain, audit analysis, application quiescing, reporting, evidence collection, bundle creation, and terminal states.
Managed status renders the target position and name, workload elapsed time and ETA, and live drain lag; JSON status exposes the complete progress document for automation. Terminal elapsed time is frozen at completion or failure, and each new request clears stale progress before systemd starts it.
Verification: 105 internal-lab tests passed with Bash/POSIX shell syntax, Python compilation, and whitespace checks. The runtime was installed on optilab, a temporary drain progress record rendered correctly through the real status command, the record was removed afterward, and both application deployments were returned to zero replicas. No experiment was launched for this task.

<a id="infra-218"></a>
### INFRA-218 - Restore fast incremental lab updates

_Date: 2026-09-25_

Resolve the Thread Stats starter and Java agent from one declared dependency version without building the neighboring project during lab updates.
Add an aggregate update fingerprint so an unchanged checkout reaches experiment start after one bounded remote freshness check.
Keep changed experiment and runtime synchronization delta-based for remote operation over ordinary Wi-Fi links.
The update now reuses local Maven snapshot artifacts, falls back to normal Gradle repository resolution for the agent, skips unchanged Telegram credentials, and uses rsync for changed files when available.
Fingerprint ordering is fixed to the C locale; installations written by the initial locale-dependent implementation migrate their metadata without rebuilding or transferring artifacts.
Verification: 107 internal-lab tests, Bash and Python syntax checks, Gradle agent staging and demo compilation, and whitespace checks passed. A real optilab update completed without building Thread Stats; the existing `en_US.UTF-8` fingerprint migrated without a Docker rebuild, and immediate unchanged runs under both `en_US.UTF-8` and `C` transferred no files and completed in 0.83 and 0.81 seconds. Both application deployments remained at zero replicas afterward.

<a id="infra-219"></a>
### INFRA-219 - Render the two-host internal-lab report topology

_Date: 2026-09-25_

Capture controller and application-worker host facts separately while retaining actual Kubernetes pod placement.
Render distinct physical-host and Kubernetes boundaries for a two-host internal lab, with Docker and controller workloads on the controller and the demo application on its worker.
Preserve the existing compact single-host topology and describe the inter-host connection without assuming a direct cable or fixed network speed.
Environment snapshots now retain per-host roles, Kubernetes node facts, and local or runtime-SSH hardware evidence. The renderer also derives split placement from legacy `nodes` and `workloads` snapshots, so saved two-host experiments can be regenerated without another workload run.
The final layout reports each host's actual processor and memory, keeps network explanation in concise report prose, and routes application traffic to Kafka, Redis, and stubs through separate clear corridors without overlapping service cards or host borders.
Connector attachment is geometry-driven: a lone edge connection is centered, two connections divide the edge into thirds, and vertical runs between adjacent rectangles use the centerline of the available gap. Both host headers state the 2 GHz CPU cap applied during measurement.
Host boundaries, sibling columns, and nested service groups use a consistent 25 px inset and gap. Controller content now begins at the same distance below its hardware summary as worker content, eliminating the cramped header and asymmetric right edge.
The lab configuration distinguishes a direct application link from an ordinary LAN, while evidence discovers the actual route, endpoint interfaces, negotiated speed, duplex, and link state. The optilab report therefore identifies its direct 1 Gbit/s full-duplex Ethernet connection instead of presenting generic alternatives.
Verification: 111 internal-lab tests passed with Python compilation, Bash syntax, and whitespace checks. The runtime update synchronized only assets and report code without rebuilding images; real worker evidence identified optilab2 independently and measured `eno1`/`enp1s0` as on-link 1,000 Mbit/s full-duplex endpoints. The latest smoke report, lightweight report ZIP, canonical final report, and evidence archive were regenerated from preserved data and contain the refined two-host topology, including the optilab2 Intel i5-8500T and 8 GiB RAM. Both application deployments remained at zero replicas.

<a id="infra-220"></a>
### INFRA-220 - Raise the tail-latency comparison to 5k/s

_Date: 2026-09-25_

Rename the bounded tail-latency comparison so its identity reflects a 5,000 messages/s workload.
Raise the aggregate load and every per-topic producer capacity from 2,000 to 5,000 messages/s while preserving the Spring Kafka, CKC, and Confluent Parallel Consumer targets and evidence windows.
Verification: all seven shared experiment materialization tests passed, including explicit checks for the 5,000 messages/s aggregate rate and per-topic producer capacities. No reference to the retired 2k experiment identity remains.
The first live run exposed that k3s had selected the hosts' management Wi-Fi interfaces for Flannel despite using direct-link node addresses. Extend bootstrap reconciliation to derive and persist each node's Flannel interface from the route to its peer so cross-node pod traffic follows the configured lab network.
Verification: 112 internal-lab tests passed. Re-running bootstrap selected `eno1` and `enp1s0`, changed both Flannel public addresses to `10.10.20.x`, reduced cross-node pod RTT from roughly 325 ms to 0.57 ms, and reduced transfer time for the 6 MB application metrics response from 12-15 seconds to 0.27-0.30 seconds. Prometheus reported the application target up with a 0.32-second scrape, and the stopped experiment's lingering application deployments were returned to zero replicas.

<a id="infra-221"></a>
### INFRA-221 - Cancel managed internal-lab experiments immediately

_Date: 2026-09-26_

Make an explicit managed experiment stop cancel active work immediately instead of draining consumers or producing reports and evidence bundles.
Record a minimal cancelled status and notification while retaining partial diagnostic logs outside the successful-result path.
Guarantee that application workloads are quiesced and the experiment CPU policy is released even when graceful process termination fails.
The managed service now signals its complete control group, while the experiment runner forwards cancellation to the active target process group and escalates boundedly if it does not exit. Cancelled result sets contain `cancelled.json` but no success `summary.json`, report, evidence collection, or bundle.
Verification: 116 internal-lab tests passed with Python, Bash, POSIX shell, systemd-unit, and whitespace validation. Incremental deployment synchronized only changed assets, installed the control-group service, rebuilt no images, and left both application deployments at zero replicas. A live experiment was not started automatically.

<a id="infra-222"></a>
### INFRA-222 - Isolate Kafka warm-up clients

_Date: 2026-09-26_

Run Kafka warm-up producer and consumer clients outside the memory-limited broker container so their JVM heaps cannot restart Kafka.
Remove the dashboard-wide warm-up annotation because only Kafka panels contain useful data during this phase.
Abort the experiment when target preparation fails instead of repeating the failed warm-up for every remaining target.
Warm-up clients now run in disposable 512 MiB containers with 128-256 MiB JVM heaps and the broker's network namespace; stale warm-up topics, groups, and containers are removed automatically.
Verification: 118 internal-lab tests, five shared warm-up tests, and 32 AWS tests passed with Python, shell, and whitespace validation. Incremental deployment rebuilt no images. A live isolated warm-up produced and consumed 1,800,000 records at approximately 10,000/s while client containers used about 170 MiB each; the 4 GiB Kafka container stayed below 1.7 GiB and did not restart. All temporary containers, topics, and groups were removed afterward.

<a id="infra-223"></a>
### INFRA-223 - Notify actual target start

_Date: 2026-09-26_

Send a Telegram lifecycle event only after a target's load generator has actually started, following any Kafka warm-up and deployment preparation.
Include target position, identity, and expected workload duration so the notification also serves as the implicit end of warm-up.
Remove the earlier pre-preparation `test_started` event to keep one unambiguous target-start meaning.
The run-start publisher now emits `target_started` beside the existing run event and Grafana target annotation, using the persisted run metadata as the single source of target identity and workload details.
Verification: 121 internal-lab tests and seven shared notification/warm-up tests passed with Python, Bash, and whitespace validation. Incremental deployment rebuilt no images, synchronized the new helper and Telegram formatter, and left the inactive lab at zero application replicas.

<a id="infra-224"></a>
### INFRA-224 - Retune Spring Kafka partition planning

_Date: 2026-09-26_

Measure Spring Kafka's per-topic processing latency during the stable 5,000 messages/s interval before downstream degradation begins.
Apply a 25% planning margin to the observed means and recalculate Spring's topic partitions and pollers so the comparison does not begin capacity-constrained.
The first run's exact two-minute baseline window measured 10.91 ms for order, 6.84 ms for batch, and 32.32 ms for telemetry; telemetry dropped about 30,337 stale records before degradation while sustaining only about 1,726 of its requested 2,000 messages/s.
Round the buffered planning latencies upward to 14, 9, and 41 ms, producing 25, 12, and 82 Spring partitions respectively at the experiment's 35/25/40 percent traffic split.
Remove the fixed partition and poller overrides so future load-rate changes are recalculated by the planner instead of silently retaining obsolete counts.
Verification: all seven shared materialization tests passed and assert both the measured planning inputs and the calculated 25/12/82 partition topology. The incremental lab update rebuilt no images or base services, synchronized the revised experiment, and left the managed experiment inactive.

<a id="infra-225"></a>
### INFRA-225 - Preserve two-host environment evidence

_Date: 2026-09-26_

Export the installed lab topology to child evidence collectors so managed experiments retain the worker CPU model, measured CPU cap, and inter-host link details.
Reject incomplete split-host evidence instead of silently rendering Kubernetes-only fallbacks.
Repair the latest experiment's preserved environment snapshot and regenerate its environment diagram without repeating audit analysis.
The run entrypoint now exports the installed topology to child collectors, while the collector discovers the configured worker even without an active application pod and bounds every external probe to five seconds.
Split-host evidence fails explicitly when the worker, its CPU model, the applied frequency cap, or direct-link endpoint details are missing.
Verification: 126 internal-lab tests passed, followed by 19 focused environment and synchronization tests after the final validation guard. Incremental updates rebuilt no images or services. A live capped probe identified the controller i5-8500 and worker i5-8500T at 2 GHz plus the direct 1 Gbit/s full-duplex `eno1`/`enp1s0` link; both CPU policies were released afterward and both application deployments remain at zero replicas.

<a id="infra-226"></a>
### INFRA-226 - Parallel single-pass audit analysis

_Date: 2026-09-26_

Quiesce application workloads immediately after the last measured target, before audit analysis and report generation.
Analyze independent target audit logs concurrently with two workers by default on the 16 GiB controller, with an explicit override for larger machines.
Calculate the complete audit and all configured measurement windows in one pass per target, then reuse the persisted window results during report generation.
Expose target-level analysis progress instead of hiding repeated analyzer work behind the generic report phase.
Apply the same persisted-window contract and bounded target parallelism to AWS analysis and explicit report reanalysis.
Verification: 132 internal-lab, 32 AWS, and 13 analyzer tests passed. Incremental installation rebuilt and redeployed nothing. On two real 7.2-million-record target logs, analysis used 198% CPU and completed both in 2m51s; complete totals and topic summaries matched the existing results, while each new summary also contained both configured measurement windows.

<a id="infra-227"></a>
### INFRA-227 - Optimize post-run pipeline

_Date: 2026-09-26_

Release the fixed 2 GHz measurement policy as soon as application workloads are stopped.
Reduce audit analyzer memory enough to run all three independent targets concurrently on the six-core, 16 GiB controller.
Profile and remove avoidable work from evidence collection and bundle creation.
Validate timing, memory use, and result equivalence against preserved real audit files without rewriting experiment artifacts.
The analyzer now retains per-topic matching state only, derives aggregate totals from those results, and routes measurement-window records through the existing open/closed state instead of duplicate cohort sets.
Audit bundles preserve already-compressed streams as concatenated `audit.log.gz` members and use fast outer compression, avoiding a full decompression and recompression cycle.
Verification: 132 internal-lab, 32 AWS, 13 analyzer, and eight focused result-bundle tests passed. Three real 7.2-million-record audits completed concurrently in 2m09s at 279% CPU with identical full YAML results, a 2.3 GiB per-process peak, and about 5.7 GiB available memory at peak. The same full bundle finalized in 8.5s instead of roughly six minutes; its audit archive grew from 148 MiB to 206 MiB. Live acquire/release checks applied 2 GHz to both nodes and restored the controller to 4.1 GHz and worker to 2.1 GHz. Incremental installation rebuilt and redeployed nothing, and application workloads remain at zero replicas.

<a id="infra-228"></a>
### INFRA-228 - Per-target application placement comparison

_Date: 2026-09-26_

Allow an experiment target to place the application on the controller or the dedicated application worker while retaining the environment default.
Persist the requested and actual placement for every target and group report topology diagrams by the resolved workload placement.
Include the chosen placement in experiment-start and target-start notifications so detached runs remain unambiguous.
Add an eight-minute 5,000 messages/s placement experiment with a two-minute warm-up, five-minute maximum stage, one-minute cool-down, and a three-minute measurement window beginning at minute four.
Add an otherwise identical 10,000 messages/s variant to expose the placement-dependent capacity limit without changing the lab or target runtime settings.
Run Spring and CKC on the controller first, followed by Spring and CKC on the worker, without changing the fixed lab configuration between targets.
Verification: 137 internal-lab, 32 AWS, and 40 shared orchestration tests passed; the installed lab updated incrementally without rebuilding images or redeploying workloads.
Fixed the preparation boundary to preserve the target-specific application selector when `prepare-test.sh` reloads the installed lab environment; controller and worker manifests were rendered and checked independently.
The 10,000 messages/s variant resolves Spring to 49 / 23 / 164 partitions and pollers while retaining CKC's three partitions, one poller, and 500 workers per topic; validation, materialization, and all 40 shared orchestration tests passed, and the installed lab updated without rebuilding or redeploying images.
Its four targets retain a 1 CPU request and 3 GiB memory limit but omit the CPU limit, allowing the capacity comparison to use all CPU available on each selected host without CFS quota throttling.
The 10,000 messages/s experiment uses three one-core Kafka brokers, replication factor three, and minimum ISR two; CKC retains exactly three partitions per topic while Spring retains its capacity-planned partition counts.

<a id="infra-229"></a>
### INFRA-229 - Experiment-owned target preparation

_Date: 2026-09-26_

Prepare the fixed Kafka and Redis runtime once per experiment instead of invoking Docker Compose for every target.
Keep target preparation limited to application teardown, state reset, topic recreation, readiness checks, and deployment.
Replace continuous JVM-based Kafka health checks with lightweight liveness checks and explicit bounded quorum and ISR readiness validation.
Remove the public standalone internal-lab test runner and keep target execution as an experiment-internal operation.
Verification: 140 internal-lab, 40 shared orchestration, and 32 AWS tests passed; shell and Compose validation passed. The installed lab removed the public runner, installed the guarded internal target executor, and reports the lightweight Kafka health check as healthy without rebuilding application images.

<a id="infra-230"></a>
### INFRA-230 - Fix Kafka topic readiness parsing

_Date: 2026-09-26_

Make the Apache Kafka full-ISR readiness parser compatible with Ubuntu `mawk` and cover real Kafka topic-description output with an executable regression test.
Keep the warm-up duration distinct from subsequent target topic preparation in failure diagnosis.
Verification: all 141 internal-lab tests passed. The installed parser accepted the live 49-, 23-, and 164-partition topics at replication factor three, and the incremental lab update rebuilt and redeployed nothing.

<a id="infra-231"></a>
### INFRA-231 - Retune 10k target parallelism

_Date: 2026-09-26_

Round Spring topic partition and poller counts up to multiples of the three Kafka brokers using the measured split-host processing latency plus capacity headroom.
Increase only the saturated CKC telemetry worker pool; retain the order and batch worker counts that sustained their full input rates.
Verification: 141 internal-lab and 41 shared orchestration tests passed. Materialization produced Spring partition/poller counts of 84 / 57 / 321 and CKC worker counts of 500 / 500 / 900 for both placements. The completed experiment remained untouched; the subsequent incremental installation rebuilt and redeployed nothing.

<a id="infra-232"></a>
### INFRA-232 - CKC replica scaling at 10k

_Date: 2026-09-26_

Add a focused four-target experiment comparing one and two CKC replicas on the controller and application worker.
Keep the three-broker Kafka lab, three partitions per topic, per-pod worker pools, load profile, and measurement window fixed so the result isolates process-level scaling.
Verification: 141 internal-lab and 42 shared orchestration tests passed. All four targets materialized with replicas 1 / 2 / 1 / 2, three partitions and one poller per topic, and per-pod worker pools of 500 / 500 / 900. The experiment installed incrementally without rebuilding images or redeploying the base lab.

<a id="doc-7"></a>
### DOC-7 - Document internal-lab CPU equivalence

_Date: 2026-09-27_

Record a repeatable single-thread CPU comparison of the controller and application worker at the experiment's fixed 2 GHz policy.
Document the measured results and the resulting assumption that placement comparisons use computationally equivalent nodes.
Treat inter-host network effects as part of the intended split topology rather than an uncontrolled CPU-capacity difference.
Verification: the documented three-run means reproduce as 685.36 and 685.69 events/s, a 0.05% difference; Markdown whitespace validation passed.

<a id="infra-233"></a>
### INFRA-233 - Select restore ports automatically

_Date: 2026-09-27_

Probe the restore bind address and select the first available Grafana and Loki ports from their documented defaults.
Keep explicit environment overrides strict so a requested occupied port fails instead of silently moving.
Print the resolved dashboard URL and document concurrent bundle restore behavior for internal-lab and AWS evidence.
Verification: 141 internal-lab, 32 AWS, and 36 result-bundle tests passed together with Bash, Python, Compose, and whitespace validation. Against the live lab's occupied port 3000, automatic selection returned 3001 while an explicit request failed with the expected diagnostic.

<a id="infra-234"></a>
### INFRA-234 - Preserve redacted Loki JSONL

_Date: 2026-09-27_

Parse exported Loki JSONL structurally before applying portable-path and secret redaction.
Serialize every transformed record back to one valid JSON line and reject malformed source evidence with its file and line number.
Re-export the latest completed experiment so its offline Grafana stack can import the preserved logs without repeating the workload.
Verification: 141 internal-lab, 32 AWS, and 38 result-bundle tests passed. Structural redaction preserved all 4,987 Loki records across the four real target exports, the regenerated evidence archive restored successfully at ports 3002/3102, Grafana became ready, all 4,987 records imported, and quitting removed every restore container and listener.

<a id="infra-235"></a>
### INFRA-235 - Two-hour CKC resilience experiment

_Date: 2026-09-27_

Add one two-replica CKC target at 7,000 messages/s on the isolated application worker for a two-hour sustained run.
Exercise ten separately measured recovery episodes spanning stub latency, pod deletion and crash, replica scale-up and scale-down, Redis disruption, and Kafka broker failures.
Add a canonical deployment-scale chaos action while keeping every scheduled failure executable by the non-root lab runtime.
Verification: 143 internal-lab, 43 shared orchestration, 32 AWS, and 38 result-bundle tests passed; the canonical experiment resolved to one 120-minute target, ten measurement windows, and twelve chaos actions, and the installed lab files match the repository sources.

<a id="infra-236"></a>
### INFRA-236 - Compact exact audit analysis

_Date: 2026-09-27_

Replace per-message retained Python objects with compact offset state while preserving exact whole-run duplicate, conflict, delivery, latency, ordering, freshness, and measurement-window results.
Spool full message keys into bounded disk shards for exact per-key ordering, and avoid per-line seek calls while reading plain audit files.
Verification: 15 analyzer, 143 internal-lab, 43 shared orchestration, 32 AWS, and 38 result-bundle tests passed; a 7.8-million-record real audit matched its prior summary exactly with 43 MiB peak RSS.
The preserved 96.7-million-record resilience audit completed in 23m17s with 341 MiB peak RSS instead of being OOM-killed above 10 GiB; its report, report ZIP, evidence bundle, and audit bundle were generated successfully.
Reports show replay drops after successful processing as plain expected-behavior rows, split between `already_processed` and freshness-policy outcomes, and reserve anomalous terminal conflicts for genuinely unexpected outcome orderings.

<a id="infra-237"></a>
### INFRA-237 - Make chaos timeline labels descriptive

_Date: 2026-09-28_

Make every workload-diagram chaos card identify the affected application or service without relying on its icon.
Include operational parameters such as replica transitions, Kafka broker ids, network impairment, and recovery behavior where applicable.
Derive consecutive application replica transitions when all experiment targets share the same initial replica count, and allow wider cards for parameter-rich labels.
Verification: 144 internal-lab, 43 shared orchestration, and 32 AWS tests passed; the two-hour resilience definition resolves to explicit application, Redis, and Kafka actions without regenerating prior artifacts.

<a id="infra-238"></a>
### INFRA-238 - Reduce Telegram experiment notification noise

_Date: 2026-09-28_

Show uniform workload rate and duration once at experiment start instead of repeating them for every target.
Keep target-start messages focused on target identity, profile, placement, replicas, and the remaining target workload duration.
Describe the configured internal-lab host topology rather than reporting only the controller hostname.
Retain per-target rate or duration details only when a target genuinely overrides the common workload, and use natural singular/plural component counts.
Verification: 146 internal-lab, 32 AWS, and 2 shared notification tests passed; the installed split-host lab matches the repository notification sources without rebuilding images or redeploying workloads.

<a id="infra-239"></a>
### INFRA-239 - Retune Kafka failover comparison for 5k

_Date: 2026-09-28_

Return the Kafka broker failover comparison to 5,000 messages/s on the split-host internal lab.
Place three replicas of each application target on the isolated application worker and remove application CPU quotas.
Keep Spring Kafka partition counts divisible by the three brokers while preserving the focused broker pause and crash sequence.
Use per-pod Spring poller counts whose three-replica totals match the topic partitions, while CKC assigns one three-partition poll loop to each replica.
Permit the next target to accept and warm a broker restart caused by declared Kafka crash chaos, while still rejecting container replacement, missing containers, or brokers that did not recover.
Verification: 148 internal-lab, 43 shared orchestration, and 12 chaos tests passed; canonical validation and installed-lab inspection confirmed 5k, worker placement, three replicas, broker-aligned partitions, planned-restart recovery, and removal of the superseded 2k definition without rebuilding or redeploying workloads.

<a id="infra-240"></a>
### INFRA-240 - Add a durable Telegram notification outbox

_Date: 2026-09-28_

Persist internal-lab Telegram lifecycle notifications before attempting delivery.
Retry queued messages in order after temporary DNS or network failures without blocking experiment execution.
Retain failed messages across experiment completion and host restarts while keeping successful delivery cleanup bounded.
Quarantine permanent Telegram 4xx responses so invalid messages cannot block later lifecycle events.
Verification: all 152 internal-lab tests passed; the installed `ckc-telegram-dispatch.timer` is enabled and active with an empty pending queue, without rebuilding images or redeploying workloads.

<a id="infra-241"></a>
### INFRA-241 - Add repeating composite chaos sequences

_Date: 2026-09-28_

Compose existing chaos actions and explicit delays into a sequential cycle that repeats within a fixed time window.
Estimate the next full cycle from completed-cycle durations and stop before the remaining window is too short.
Preserve detailed iteration events while presenting the repeated sequence compactly in experiment reports.
Ensure interrupted or failed sequences recover active duration-based actions before the executor exits.
Add a 5k Spring Kafka versus CKC acceptance experiment with two-to-three-to-two replica churn across a ten-minute measurement window on the split application host.
Extend the comparison to eight hours total, four hours per target, and disable delivery auditing so the endurance run retains metrics without producing or analyzing a large audit stream.
Validate load-profile syntax against the actual load-generator grammar before preparing a target, preventing unsupported compound duration tokens from failing only after deployment.
Disable per-consumer native Kafka metrics in the endurance comparison, avoiding tens of thousands of short-lived time series per Spring pod while preserving shared processing and resource measurements.
Verification: 159 internal-lab, 28 focused shared orchestration/materialization, and 32 AWS tests passed; all 24 internal-lab experiment definitions pass the stricter load-profile validation, and the six-CPU worker can schedule the experiment's 4.5-CPU peak request with headroom.

<a id="infra-242"></a>
### INFRA-242 - Harden long replica-churn observability

_Date: 2026-09-29_

Keep Prometheus healthy while high-concurrency deployments repeatedly replace pods during long experiments.
Fall back to Kafka-native lag inspection when Prometheus is temporarily unavailable during consumer drain.
Aggregate resource usage by time rather than summing every historical pod series created during replica churn.
Enable delivery auditing for the eight-hour Spring Kafka versus CKC endurance comparison without restoring high-cardinality Kafka client metrics.
Verification: 163 internal-lab tests and 42 focused report/materialization tests pass; the installed Prometheus is ready with a 2 GiB limit, accepts the churn-safe queries, and the previous report was regenerated from the surviving TSDB data without starting an experiment.

<a id="infra-243"></a>
### INFRA-243 - Render detailed repeating chaos sequences

_Date: 2026-09-29_

Render a repeating sequence as one structured report card whose nested actions retain the icons, labels, timing, and parameter detail of standalone chaos cards.
Keep multi-line degradation detail inside the enclosing sequence card instead of collapsing the cycle into an ambiguous one-line summary.
Add distinct scale, repeat, and delay symbols, preserve default application and stub targets in report normalization, and size the enclosing card from all nested rows.
Exercise the composite card in the two-minute smoke experiment with a repeating ETA degradation-and-recovery cycle, leaving replica placement unchanged.
Verification: 164 internal-lab, 28 shared materialization/contract, and 32 AWS tests pass; the installed runtime is updated without starting an experiment or regenerating prior reports.

<a id="infra-244"></a>
### INFRA-244 - Compare SLA miss rates

_Date: 2026-09-29_

Keep the intuitive within-SLA percentage as the primary value while exposing the complementary miss rate and exact count.
Calculate relative improvement and highlight the winner from messages outside the limit instead of ratios between success percentages close to 100%.
Handle zero-miss baselines and targets without misleading infinite multipliers.
Use the same complementary comparison for freshness-first on-time outcomes, where the complement also includes messages without a processed outcome.
Verification: 166 internal-lab report/orchestration tests and 32 AWS tests pass; the installed report runtime is updated without starting an experiment or modifying prior reports.

<a id="infra-245"></a>
### INFRA-245 - Add AWS dependency observability

_Date: 2026-09-29_

Capture the broker, storage, network, request, and credit metrics needed to identify the active Amazon MSK capacity limit.
Add Redis, load-generator, stub, application, and EKS resource evidence so a sizing run can distinguish dependency saturation from consumer capacity.
Preserve the additional measurements in the portable evidence bundle and present a compact component-level capacity summary in the experiment report.
Prepare observability for a later fixed-replica CKC sizing experiment without starting an AWS run.
Verification: 167 internal-lab, 33 AWS session, and 26 dashboard/evidence tests pass; shell syntax, Terraform formatting, dashboard JSON, Python compilation, and whitespace validation pass without starting an experiment.

<a id="infra-246"></a>
### INFRA-246 - Add an AWS CKC sizing experiment

_Date: 2026-09-29_

Add a temporary twenty-minute AWS experiment that holds 50,000 messages per second after application readiness.
Run twelve fixed CKC replicas against twelve topic partitions with one requested CPU per pod, no CPU limit, and no HPA.
Exclude the first three minutes as JIT and runtime warm-up, then measure the remaining seventeen minutes.
Use the dependency observability from INFRA-245 to identify MSK, Redis, generator, stub, application, or EKS saturation without launching the experiment automatically.
Keep application auditing disabled so a 60-million-message sizing run measures the workload rather than audit transport and analysis overhead.
Verification: the canonical AWS definition validates and materializes to the intended Terraform inputs and Kubernetes resources; 167 internal-lab, 47 shared orchestration, and 33 AWS session tests pass with Python and whitespace validation, without launching an experiment.

<a id="infra-247"></a>
### INFRA-247 - Harden AWS runner bootstrap

_Date: 2026-09-29_

Keep EC2 user data safely below the platform limit by transferring large runner assets after instance startup.
Make ECR image checks non-interactive so `--skip-build-images` cannot wait for an AWS CLI pager.
Preserve complete Terraform output in the session logs while continuing to stream progress to the terminal.
Verification: 35 AWS session tests, Python compilation, shell syntax, Terraform formatting and validation, and whitespace validation pass; compressed runner user data is 1,932 bytes against the 16,384-byte EC2 limit, without launching an experiment.

<a id="infra-248"></a>
### INFRA-248 - Stabilize the AWS sizing run

_Date: 2026-09-29_

Give the temporary EKS fleet enough headroom to schedule the fixed application replicas, generator, stubs, and observability workloads together.
Emit the actual AWS target start and preserve notification delivery outcomes for diagnosis.
Do not report cleanup as incomplete when an optional pre-destroy optimization fails but final independent verification proves the session clean.
Handle audit-disabled sizing runs without attempting to analyze an intentionally empty audit stream.
Verification: 167 internal-lab, 3 shared notification, 47 shared orchestration, and 38 AWS session tests pass with Python and whitespace validation; no AWS experiment was launched.

<a id="infra-249"></a>
### INFRA-249 - Fit the AWS sizing run into current capacity

_Date: 2026-09-29_

Return the temporary EKS fleet to the five `m7i.xlarge` nodes already proven to launch in the account.
Use scheduling requests rather than CPU limits to reserve enough capacity for twelve CKC replicas and the generator while retaining burst headroom.
Run the corrected twenty-minute sizing experiment after local validation and preserve its evidence and cleanup result.

<a id="demo-100"></a>
### DEMO-100 - Bound brewing burst simulation state

_Date: 2026-09-29_

Apply each same-key brewing-step burst to one simulated batch without retaining intermediate copies in the brewing queue.
Keep the simulated brewing population bounded by active cauldrons during sustained generation.
Add regression coverage for repeated bursts and lifecycle completion.
Verification: all `ckc-demo-load-test` tests pass; whitespace validation passes.

<a id="demo-101"></a>
### DEMO-101 - Restore bounded Redis state retention

_Date: 2026-10-01_

Expire every demo business-state key ten minutes after its latest write so sustained high-rate experiments cannot exhaust Redis memory.
Apply the same atomic Redis TTL operation to synchronous and coroutine repository paths, including brewing-step receipts.
Retain explicit Redis flushing between targets while keeping active workflow state alive well beyond the experiment latency SLA.
Verification: all `ckc-demo` tests pass; whitespace validation passes.

<a id="demo-102"></a>
### DEMO-102 - Disable high-cardinality consumer metrics by default

_Date: 2026-10-01_

Disable per-KafkaConsumer client metrics by default while retaining an explicit opt-in switch.
Add a separate opt-in for Spring Kafka listener timers so hundreds of listener containers do not multiply redundant timer series.
Keep the shared demo processing, end-to-end latency, audit, and Thread Stats evidence unchanged across implementations.
Verification: all `ckc-demo` tests pass; whitespace validation passes.

<a id="infra-250"></a>
### INFRA-250 - Correct MSK CloudWatch capacity metrics

_Date: 2026-09-30_

Collect Amazon MSK CPU metrics using their case-sensitive CloudWatch names.
Convert network-processor and request-handler idle ratios into utilization percentages on the correct `0..100` scale.
Add contract coverage for the exporter configuration and report queries.
Verification: all 38 AWS and 167 internal-lab tests pass; shell syntax, Python compilation, and whitespace validation pass; the installed internal lab is updated without starting an experiment.

<a id="infra-251"></a>
### INFRA-251 - Harden evidence-bundle Loki restore

_Date: 2026-09-30_

Raise the local restore-only Loki ingestion allowance for large experiment log bundles.
Retry rate-limited Loki pushes with bounded backoff so transient import bursts do not tear down Grafana restore.
Add focused regression coverage for successful imports after HTTP 429 responses.
Verification: 42 result-bundle, 38 AWS, and 167 internal-lab tests pass; Loki accepts the restore configuration; the current 78,311-record AWS evidence bundle restores successfully; the installed internal lab is updated without starting an experiment.

<a id="infra-252"></a>
### INFRA-252 - Stream AWS audit chunks during experiments

_Date: 2026-09-30_

Write immutable compressed AWS audit chunks to the session S3 bucket throughout each target instead of uploading one large file only after the workload ends.
Prefetch completed chunks on the internal lab while the target is running, verify the final stream marker, and analyze the complete local set only after AWS cleanup.
Retain the runner-local audit file as a recovery fallback and cover streaming, fallback, and audit-disabled execution without launching an experiment automatically.
Prepare the 50k sizing rerun with one-second fleet telemetry, full audit, twelve fixed CKC replicas, and three non-burstable `kafka.m7g.large` brokers.
Verification: 42 AWS, 47 shared orchestration, and 58 audit/result-bundle tests pass; Python compilation, Bash syntax, ShellCheck, whitespace validation, and the Fluent Bit 4.2.3 S3 plugin capability check pass. No AWS experiment was launched.

<a id="infra-253"></a>
### INFRA-253 - Tune AWS Kafka batching at 50k

_Date: 2026-09-30_

Match the AWS sizing workload to the proven production-like Kafka producer and consumer batching used by internal-lab comparisons.
Use the intended ten-thousand-cauldron fleet and avoid fragmenting 50k/s across dozens of low-rate producer clients.
Correct the Grafana conversion of MSK idle ratios so network-processor and request-handler utilization render on the proper percentage scale.
Propagate producer-capacity settings into AWS jobs, repair ElastiCache CPU metric naming, and keep streamed audit S3 keys consistent with Fluent Bit's required leading slash.
Verification: 47 shared orchestration, 42 result-bundle, 167 internal-lab, and 43 AWS tests pass; load-generator tests, Python compilation, Bash syntax, dashboard JSON, and whitespace validation pass. No experiment was launched.

<a id="infra-254"></a>
### INFRA-254 - Expand AWS lifecycle notifications

_Date: 2026-09-30_

Report workload completion independently from audit finalization so operators know when measured traffic has stopped.
Announce artifact collection, paid-resource cleanup, local audit analysis, and evidence-bundle preparation with concise phase-specific Telegram messages.
Keep terminal success or failure notifications after verified cleanup while exposing enough intermediate state to distinguish useful work from AWS teardown latency.
Read streamed audit objects with the normalized S3 key returned by AWS so audit finalization does not falsely fail after a successful upload.
Verification: 44 AWS, 15 notification, and 168 internal-lab tests pass; Python compilation, Bash syntax, ShellCheck, and whitespace validation pass. No experiment was launched.

<a id="infra-255"></a>
### INFRA-255 - Compare AWS targets on one fixed lab

_Date: 2026-10-01_

Run CKC and Spring Kafka sequentially against one fixed non-burstable AWS lab so their application, dependency, and MSK measurements are directly comparable.
Ramp traffic from zero for three minutes before the full 50k steady-state window to isolate startup and JIT cost from measured capacity.
Reserve 32 EKS vCPU for both targets so shared cluster pressure does not cap Spring before its application demand can be measured.
Render the actual flat producer settings preserved in run metadata, including per-topic overrides, instead of unrelated report defaults.
Keep audit streaming, lifecycle notifications, cleanup verification, and offline evidence generation enabled for both targets.
Verification: 47 shared orchestration, 44 AWS, and 169 internal-lab tests pass; Python compilation and whitespace validation pass. No experiment was launched.

<a id="infra-256"></a>
### INFRA-256 - Report long AWS target phases

_Date: 2026-10-01_

Notify operators when a completed AWS workload has spent more than thirty seconds draining consumer lag.
Report audit-stream finalization that lasts more than thirty seconds so post-workload silence has an explicit cause.
Include concrete MSK broker, ElastiCache node, and EKS worker types and counts in the experiment-start message.
Keep phase notifications tied to observed runner lifecycle markers rather than inferred workload duration.
Verification: 48 AWS, 16 notification, and 170 internal-lab tests pass; Python compilation and whitespace validation pass. No experiment was launched.

<a id="infra-257"></a>
### INFRA-257 - Harden AWS Spring observability

_Date: 2026-10-01_

Make telemetry readiness depend on an application metric shared by CKC and Spring Kafka profiles.
Give Alloy enough memory headroom and publish runner phase events through S3 while the SSM command is still active.
Treat zero lag observed at the drain deadline as drained and pin the comparison experiment's redundant high-cardinality metrics off.
Add regression coverage for the readiness, live progress, and drain boundary behavior without launching an experiment automatically.
Verification: 52 AWS, 47 shared orchestration, and 170 internal-lab tests pass; Python compilation, Bash syntax, YAML assertions, and whitespace validation pass. The installed internal lab is updated; no experiment was launched.

<a id="infra-258"></a>
### INFRA-258 - Derive the AWS target watchdog

_Date: 2026-10-01_

Replace the original smoke-runner's fixed thirty-minute SSM execution timeout with a per-target emergency watchdog.
Account for workload duration, consumer drain, telemetry settling, and a large setup and evidence-collection safety allowance.
Keep a one-hour minimum and preserve an operator-supplied timeout only as a lower bound, never as a normal-phase deadline.
Cover short and long target calculations and persist the resolved watchdog in session evidence without launching an experiment automatically.
Verification: all 53 AWS tests pass; Python compilation and whitespace validation pass. The failed session cleanup is independently confirmed CLEAN; no new experiment was launched.

<a id="infra-259"></a>
### INFRA-259 - Distribute load across generator shards

_Date: 2026-10-01_

Treat `base_tps` as the aggregate experiment rate and distribute it deterministically across physical load-generator pods.
Keep generator identities disjoint while distributing the telemetry fleet across shards without multiplying its global cardinality.
Run the AWS 50k comparison with five generator pods capped at approximately 10k messages per second each.
Add regression coverage for uneven TPS division, fleet sizing, deployment manifests, and capacity planning without launching an experiment automatically.
Verification: load-test JVM tests, 49 shared orchestration, 53 AWS, and 170 internal-lab tests pass; Python compilation, exact 10k fleet materialization, and whitespace validation pass. The installed internal lab is updated; no experiment was launched.

<a id="infra-260"></a>
### INFRA-260 - Split AWS sizing experiments

_Date: 2026-10-01_

Preserve the successful CKC 50k workload as a standalone three-broker `kafka.m7g.large` baseline.
Move Spring Kafka into an independent sizing experiment so its MSK capacity can grow without rerunning CKC.
Start Spring sizing at three `kafka.m7g.xlarge` brokers while keeping workload, EKS, Redis, and observability settings comparable.
Validate both definitions and their rendered AWS resources without launching either experiment automatically.
Verification: 50 shared orchestration and 54 AWS tests pass; both experiments resolve and materialize with identical workload and infrastructure except for identity and MSK broker type. Python compilation and whitespace validation pass; no experiment was launched.

<a id="infra-261"></a>
### INFRA-261 - Fix AWS topic lifecycle

_Date: 2026-10-01_

Keep broker warm-up isolated on disposable `ckc.warmup.v1.*` topics and stop provisioning experiment topics during AWS lab creation.
Create business topics only during target preparation and wait for MSK deletion by exact topic-list membership rather than `describe` exit status.
Retry creation while MSK still reports a topic marked for deletion and detect a failed Kafka admin pod without waiting for the full timeout.
Add regression coverage for the generated admin workflow and AWS lab bootstrap without launching an experiment automatically.
Verification: 59 AWS, 50 shared orchestration, and 170 internal-lab tests pass; the generated Kafka admin script executes the asynchronous-deletion regression scenario successfully. Python compilation, Bash syntax, ShellCheck, and whitespace validation pass. The installed internal lab is updated; no experiment was launched.

<a id="infra-262"></a>
### INFRA-262 - Run the internal-lab load generator in Kubernetes

_Date: 2026-10-02_

Move internal-lab load generation from a host process to the shared indexed Kubernetes Job used by AWS.
Allow experiments to place application, stubs, and generator workloads on semantic controller or worker node roles.
Keep independent generator state shards while executing them on separately bounded coroutine dispatcher threads.
Add a local single-broker noop 50k qualification experiment and preserve aggregate TPS division inside each indexed generator pod.
Validate the generator tests and both shared/internal orchestration suites, then install the updated runtime and image on both lab nodes without starting the experiment.
Retune the qualification run to the cloud-sized 336/156/420 partition topology at a 30/30/40 traffic mix with 5,000 CKC workers per topic.
Collect producer sent, acknowledged, and failed counters through Kubernetes pod discovery, use them in audit-free reports, and make Prometheus reconciliation restart-safe.
Honor non-required consumer drain in internal-lab runs and report the aggregate telemetry fleet correctly across generator shards.
Diagnose the first high-partition qualification failure as generator JVM heap exhaustion and give load jobs an explicit, validated Java options setting.
Size each qualification shard with a 768 MiB heap inside a 1280 MiB container limit so Kafka batch allocation has headroom without overcommitting the worker node.
Verification: 51 shared orchestration and 171 internal-lab tests pass; Python compilation and whitespace validation pass, and the installed experiment contains the explicit heap and container limit. No experiment was launched automatically.
Normalize the experiment-level `PROCESSING_ENABLED` compatibility setting to the application's real `DEMO_CONSUMER_PROCESSING_ENABLED` environment variable so noop runs cannot silently execute downstream model calls.
Verification: the rendered noop deployment contains `DEMO_CONSUMER_PROCESSING_ENABLED=false` and omits the ineffective alias; 51 shared orchestration and 171 internal-lab tests pass, and the installed runtime is updated without launching a workload.
After the corrected noop run reached roughly 43.3k/s, attribute the remaining publisher ceiling to exhausted 64 MiB producer buffers caused by 512 KiB batches across hundreds of partitions.
Reduce every qualification producer batch allocation to 32 KiB while retaining the 300 ms linger, 64 MiB buffer, and two dispatcher threads for an isolated follow-up measurement.
Verification: the installed experiment renders 32 KiB topic batches; 51 shared orchestration and 171 internal-lab tests pass, with Python compilation and whitespace validation clean. No workload was launched automatically.

<a id="infra-263"></a>
### INFRA-263 - Prepare the Spring Kafka AWS qualification run

_Date: 2026-10-02_

Keep the next AWS run as a fixed-capacity requirement qualification rather than a final cost or autoscaling comparison.
Transfer the locally proven two-shard generator heap, dispatcher, batching, compression, and buffer configuration to Spring Kafka.
Exercise the cloud-sized 336/156/420 partition topology at 30/30/40 traffic with 20,000 telemetry keys while retaining real processing and incremental audit evidence.
Leave the generous fixed EKS and `kafka.m7g.xlarge` MSK capacity unchanged so the run can reveal application and broker requirements without autoscaling effects.
Verification: 51 shared orchestration and 59 AWS tests pass; the materialized Job has two shards, the proven producer settings and bounded heap, while the Spring deployment keeps processing and audit enabled. Python compilation and whitespace validation pass; no AWS experiment was launched.

<a id="infra-264"></a>
### INFRA-264 - Improve AWS provisioning notifications

_Date: 2026-10-02_

Separate the initial experiment summary with blank lines so infrastructure, workload, and target details remain readable on a phone.
Notify when the disposable runner finishes bootstrap and when the controller begins Terraform creation of the paid EKS, MSK, and Redis lab.
Keep these progress events enabled by default and include the concrete runner and lab resource shape in their messages.
Verification: 59 AWS and 172 internal-lab tests pass; Python compilation and whitespace validation pass, and the shared formatter is installed locally. The active AWS session remains unchanged because it runs from its launch-time snapshot.

<a id="infra-265"></a>
### INFRA-265 - Guard Spring qualification parallelism

_Date: 2026-10-02_

Correct the Spring 50k qualification plan after CKC poller overrides accidentally serialized each topic to one consumer per pod.
Apply explicit planning headroom for application, downstream, and JVM contention under the intended concurrent load.
Reject qualification plans whose partitions or aggregate Spring pollers cannot provide their planned processing capacity.
Add regression coverage for the rendered per-topic concurrency before another paid AWS run.
Use a 30% qualification reserve, producing 276/180/1068 partitions and 23/15/89 Spring pollers per pod for order, batch, and telemetry respectively.
Verification: 128 shared, 59 AWS, and 172 internal-lab tests pass; Python compilation and whitespace validation pass, and the updated shared runtime is installed on optilab. No experiment or smoke workload was launched.

<a id="infra-266"></a>
### INFRA-266 - Unify measurement-window configuration

_Date: 2026-10-02_

Remove the legacy singular `measurement_window` field from the canonical experiment schema and runtime readers.
Represent one or many named measurement windows uniformly through the `measurement_windows` list.
Migrate all maintained experiments, fixtures, reports, and audit paths to the canonical list form.
Require every list item to have a unique explicit name and reject the removed singular field as an unknown contract property.
Verification: all 36 experiment/environment combinations validate; 128 shared, 59 AWS, and 172 internal-lab tests pass. Python compilation and whitespace validation pass, and the updated runtime and experiments are installed on optilab without launching a workload.

<a id="infra-267"></a>
### INFRA-267 - Harden the Spring 50k qualification

_Date: 2026-10-02_

Use a deliberately fast downstream profile and one explicit planning reserve so the comparison cannot depend on inflated blocking latency.
Scale the shared stub service behind its existing Kubernetes Service and give every stub pod explicit resources.
Keep the resulting partition topology inside the recommended MSK `m7g.xlarge` partition envelope.
Capture the complete steady interval together with early, middle, and late diagnostic windows.
Verification: 129 shared, 59 AWS, and 172 internal-lab tests pass. Python compilation and whitespace validation pass, and the updated runtime and experiments are installed on optilab without launching a workload.

<a id="infra-268"></a>
### INFRA-268 - Use literal runtime environment names

_Date: 2026-10-02_

Remove the special `PROCESSING_ENABLED` alias and use the application's real environment variable name in experiment definitions.
Apply `runtime.env` unchanged after generated deployment values so explicit experiment settings have final precedence.
Migrate maintained experiments and fixtures to the literal environment name and protect the behavior with tests.
Verification: all 36 experiment/environment combinations validate; 130 shared, 59 AWS, and 172 internal-lab tests pass. Whitespace validation passes, and the updated runtime and experiments are installed on optilab without launching a workload.

<a id="infra-269"></a>
### INFRA-269 - Align the CKC 50k qualification workload

_Date: 2026-10-02_

Match the CKC qualification traffic mix, fleet, generator, stub profile, and measurement windows to the completed Spring qualification.
Retain three `kafka.m7g.large` brokers with twelve partitions per topic and one poller per application pod.
Use workers as the only scalable concurrency dimension and keep 100 coroutine workers per topic and pod so downstream concurrency cannot constrain the CKC result.
Verification: the CKC and Spring workload sections are identical; all 36 experiment/environment combinations validate; 130 shared, 59 AWS, and 172 internal-lab tests pass. Whitespace validation passes, and the updated experiment is installed on optilab without launching a workload.

<a id="infra-270"></a>
### INFRA-270 - Package the latest cross-environment report

_Date: 2026-10-02_

Extend the lightweight latest-report archive command to inspect completed internal-lab and AWS results.
Select the newest available generated report by modification time and retain the existing Markdown-and-SVG ZIP contract.
Install the repository result location with the lab runtime so the command works outside the checkout.
Preserve the established `/opt/ckc-lab/results/exports/latest-report.zip` download path while allowing an explicit output override.
Verification: 172 internal-lab tests pass; shell syntax and whitespace validation pass; the installed command selects the latest AWS result and produces a readable ZIP at the established download path.

<a id="infra-271"></a>
### INFRA-271 - Complete the AWS environment topology

_Date: 2026-10-02_

Show EKS workloads, managed dependencies, and runner-hosted observability as explicit deployment boundaries.
Render the load generator and every infrastructure service with its existing icon assets.
Route business and telemetry flows orthogonally without crossing service cards.
Capture stub, Alloy, and Kafka-exporter placement and persist the complete AWS observability inventory for future reports.
Correct the AWS environment prose and resource summaries, including Kubernetes millicore totals and memory-only limits.
Match the quieter internal-lab presentation with one branded AWS boundary and no decorative telemetry arrows over the component layout.
Preserve the topology routing convention: center single edge connections, distribute paired connections at edge thirds, and center transit segments in inter-card gaps.
Give all data-flow cards one height, align them to two rows, and eliminate bends where connected cards share a row.
Capture the actual Java runtime version from representative application, stub, and load-generator pods for AWS evidence.
Keep scheduling detail out of the topology: show pod counts or HPA ranges consistently and reserve node placement and shard mechanics for supporting tables and documentation.
Label Kafka exporter by its offsets-and-lag responsibility and show concise deployment sizing for workloads, observability pods, runner containers, and managed Redis nodes.
Use the outer AWS boundary as the sole cloud grouping and present every runner observability service with the same icon-and-name treatment.
Separate the runner EC2 host from its nested Docker runtime and persist the runner instance and root-volume configuration in experiment evidence.
Restore the compact EKS worker configuration, use the official EC2 service icon, separate runner configuration from purpose, and remove the redundant data-flow legend.
Verification: focused AWS topology rendering, 62 AWS, and 173 internal-lab tests pass; Python and whitespace validation pass. The updated renderer is installed on optilab, and the completed Spring AWS report and latest-report ZIP were regenerated without launching a workload.

<a id="infra-272"></a>
### INFRA-272 - Select a historical completed report

_Date: 2026-10-03_

Allow the report packager to select the newest, previous, or older completed result using a non-negative numeric offset.
Pass the optional offset through the Termux download helper while preserving its no-argument behavior.
Reject invalid offsets and report when the requested history depth is unavailable.
Verification: 174 internal-lab tests pass; Bash syntax and whitespace validation pass; the installed command selects historical reports and restores the newest archive afterward without launching a workload.

<a id="infra-273"></a>
### INFRA-273 - Place the load generator inside Kubernetes

_Date: 2026-10-03_

Render the internal-lab load generator as the indexed Kubernetes Job it has become rather than as a host process.
Move it inside the controller Kubernetes boundary in both one-host and split-host topologies and reroute its Kafka flow.
Show the configured pod count, Java runtime, and pod resources without reviving node-placement labels.
Complete the generator and stub cards with actual run-time scale, workload, Java, and resource details, including explicit uncapped-resource wording.
Give canonical load generators and stubs explicit CPU/RAM requests and memory limits while deliberately leaving CPU limits unset to avoid benchmark throttling.
Verification: 56 shared orchestration and 174 internal-lab tests pass; materialized smoke manifests contain the expected resource contracts. The updated runtime is installed without rewriting reports or launching a workload.

<a id="infra-274"></a>
### INFRA-274 - Filter environment metrics and repair generator diagnostics

_Date: 2026-10-03_

Keep host Kafka/Redis and managed AWS capacity rows specific to the environment that produced the report.
Select only the indexed load-generator Job pods for packet capture and render those Jobs with the required capture volume and capability.
Prevent a required generator diagnostic from falsely failing and aborting an otherwise healthy experiment.
Verification: 56 shared orchestration and 175 internal-lab tests pass; Bash/Python syntax and whitespace validation pass. The corrected runtime is installed on optilab without launching a workload or rewriting completed reports.

<a id="infra-275"></a>
### INFRA-275 - Compare Spring Kafka consumer scaling at 8k

_Date: 2026-10-03_

Add a local three-target Spring Kafka experiment that holds 8k traffic, placement, application replicas, and downstream latency constant.
Size the baseline from the latest AWS Spring planning latencies with 30% headroom, then compare one, two, and four times that partition and consumer count.
Give every target a three-minute ramp and seven-minute full-load measurement window so the resulting latency and resource costs remain directly comparable.
Verification: 57 shared orchestration and 175 internal-lab tests pass; all targets materialize with broker-balanced 27/24/90, 54/48/180, and 108/96/360 partition/poller counts. The renamed 8k experiment is installed incrementally, the obsolete 5k definition is removed, and no workload was launched.

<a id="infra-276"></a>
### INFRA-276 - Isolate and autoscale AWS application capacity

_Date: 2026-10-04_

Split AWS EKS workers into fixed support and dedicated autoscaling application managed node groups.
Enforce workload placement with labels, taints, required scheduling constraints, and explicit resource requests.
Install node autoscaling and retain enough fixed support capacity for the generator, stubs, and cluster services.
Add a production-like CKC experiment that ramps from zero to 50k TPS, holds the peak, and cools down while HPA scales two to six one-core-request replicas over six partitions per topic.
Expose application and support node-group capacity separately in experiment evidence and reports.
Verification: Terraform formatting and validation pass; 63 AWS, 64 focused orchestration, 175 internal-lab, and 26 dashboard tests pass. No AWS infrastructure or workload was launched.

<a id="infra-277"></a>
### INFRA-277 - Remove the runner-local AWS audit fallback

_Date: 2026-10-04_

Make immutable gzip chunks streamed through the Fluent Bit S3 output the sole AWS audit evidence path.
Remove the unbounded uncompressed runner-local audit copy and its legacy end-of-run archive fallback.
Keep bounded on-disk buffering, unlimited upload retries, incremental optilab prefetch, and strict final inventory validation.
Verify runner-side S3 writes before workload startup so configuration, permission, and connectivity failures are caught before measurements begin.
Verification: runner Terraform validation, Bash syntax, ShellCheck, Python compilation, whitespace validation, and all 63 AWS tests pass. No AWS infrastructure or workload was launched.

<a id="infra-278"></a>
### INFRA-278 - Harden AWS CKC 50k ramp capacity

_Date: 2026-10-04_

Grant Cluster Autoscaler the Kubernetes Lease permissions required for leader election.
Increase the fixed support pool to two `m7i.xlarge` nodes so generators, stubs, observability, and system pods have explicit headroom at 50k TPS.
Increase each MSK broker volume to 100 GiB for the sixty-minute audited workload.
Verification: the autoscaler manifest parses as six valid Kubernetes documents with exact leader-election RBAC; Terraform validates; 64 AWS and 58 shared orchestration tests pass; the materialized plan resolves to the intended node pools, broker storage, HPA, partitions, load profile, and audit settings. No AWS infrastructure or workload was launched.

<a id="infra-279"></a>
### INFRA-279 - Fix the Cluster Autoscaler IAM role name

_Date: 2026-10-04_

Derive the Cluster Autoscaler IAM role prefix from a compact environment hash so every generated prefix stays below AWS's 38-character limit.
Cover the actual session-shaped environment name that exposed the failure during Terraform planning.
Verification: a real Terraform plan using the failed session's variables succeeds; Terraform validation and all 65 AWS tests pass. The failed session cleanup completed with no remaining AWS resources.

<a id="infra-280"></a>
### INFRA-280 - Fix the AWS audit-stream write probe

_Date: 2026-10-04_

Use a regular temporary file for the S3 audit-stream write probe because AWS CLI v2 rejects `/dev/null` as a blob file.
Keep the probe body empty, remove it immediately after the request, and cover the command shape with the AWS session tests.
Verification: Bash syntax, whitespace validation, and all 60 AWS session tests pass. ShellCheck is unavailable on the controller host. No workload was launched.

<a id="infra-281"></a>
### INFRA-281 - Stream AWS telemetry incrementally

_Date: 2026-10-04_

Persist Loki logs and VictoriaMetrics samples as independently verifiable immutable S3 chunks while an AWS target is running.
Prefetch both streams to the controller so runner teardown cannot discard already collected telemetry, and isolate stream finalization failures from other artifacts.
Export only closed full-minute windows during a run, then freeze the single partial tail at the `STOP` timestamp so finalization cannot chase the advancing wall clock indefinitely.
Prefer the compact final VictoriaMetrics archive when it exists, retaining incremental native chunks strictly as the runner-failure fallback instead of duplicating both forms in a bundle.
Pack two 800m-request application pods onto each `m7i.large` node so the HPA experiment exercises node capacity while leaving room for EKS DaemonSets.
Allow the application node group to grow to eight workers and HPA to twelve replicas so infrastructure ceilings do not force artificial vertical saturation.
Use twelve partitions per topic so every maximum-scale replica receives useful work and partition leaders remain balanced across three brokers.
Verification: all 69 AWS tests and the focused orchestration tests pass; Python and Bash syntax plus whitespace validation pass. Native export/import was exercised against VictoriaMetrics 1.102.1. A live AWS run exposed both the moving-boundary defect and insufficient headroom at 900m; its existing chunks were preserved and the fixed streamer successfully produced the final manifest.

<a id="infra-282"></a>
### INFRA-282 - Clarify experiment report measurements

_Date: 2026-10-06_

Remove redundant explicit full-run measurement windows while retaining the canonical full-run result.
Clip measurement shading to the load profile and expose configured versus observed application pod and node scaling ranges.
Select the correct Kafka CPU source per environment, report only actual per-key processing intervals, and split JVM thread context switches by type.
Group workload, application, network, support, and managed-dependency measurements explicitly and document what the network counters include.
Regenerate the latest AWS report from its preserved audit and metrics evidence after backing up the original report.
Verification: all 177 internal-lab tests, all 69 AWS tests, 17 audit analyzer tests, Python compilation, and whitespace validation pass; no experiment was launched.
<a id="demo-103"></a>
### DEMO-103 - Isolate Spring Kafka topic consumers

_Date: 2026-10-07_

Allow order, batch, and telemetry Spring Kafka listeners to be enabled independently while preserving the current all-enabled default.
Give every topic consumer an independently configurable group id with the existing global group id as the compatibility fallback.
Keep one application artifact so Kubernetes can run topic-specific deployments without maintaining separate builds.
Apply the same startup switches and group-id resolution to the blocking, thread-pool, and coroutine-naive Spring Kafka profiles.
Verification: all `ckc-demo` tests and focused configuration/profile tests pass; whitespace validation passes.

<a id="infra-283"></a>
### INFRA-283 - Autoscale Spring topic workloads independently

_Date: 2026-10-07_

Extend the portable experiment model with optional per-topic application workloads while preserving the existing combined deployment shape.
Render independent Spring order, batch, and telemetry Deployments with topic-scoped group ids, resources, concurrency, and autoscaling.
Drive each workload from CPU plus sustained topic lag pressure and retain the inputs, replica histories, and aggregate cost evidence in reports.
Qualify the production-style topology locally before using it for the full AWS ramp.
Verification: demo, orchestration, internal-lab, report, and AWS tests pass; KEDA accepts all generated resources in a server-side dry-run.

<a id="infra-284"></a>
### INFRA-284 - Use native KEDA Kafka lag scaling

_Date: 2026-10-07_

Replace the custom lag-age and growth-pressure formula with KEDA's built-in Kafka scaler for the Spring baseline.
Scale each topic deployment from its own consumer-group lag while retaining CPU as an independent safety signal.
Define and document lag thresholds as target backlog per replica so the resulting replica calculation follows standard KEDA/HPA semantics.
Remove the Prometheus autoscaling dependency while retaining Prometheus strictly for experiment observability and reporting.
Verification: 62 shared orchestration, 177 internal-lab, and 69 AWS tests pass; shell/Python/whitespace checks pass; the installed lab is updated and Kubernetes accepts all generated resources in a server-side dry-run. No experiment was launched.

<a id="infra-285"></a>
### INFRA-285 - Refine the Spring autoscaling qualification

_Date: 2026-10-07_

Replace the immediate 5k load with staged 3k and 5k ramps that expose scaling and recovery behavior.
Degrade only the order downstream so telemetry freshness drops cannot reduce unrelated application CPU.
Fit the maximum replica set on the worker while retaining full Kafka partition concurrency.
Use only active deployment consumer groups during drain and accept Kubernetes fully qualified deployment resource names during cleanup.
Verification: 63 shared orchestration, 180 internal-lab, and 71 AWS tests pass; shell/Python/whitespace checks pass; the installed lab is updated and Kubernetes accepts the generated resources in a server-side dry-run. No experiment was launched.
Reopened to calibrate the native Kafka scaler against measured fixed-replica Spring capacity before freezing the production baseline for CKC comparison.
Archived Prometheus data shows healthy 3k median committed-offset lag of roughly 2.9k / 2.9k / 3.9k, already above the previous five-replica KEDA boundaries.
Add a no-audit calibration run comparing fixed 3 / 3 / 3 saturation-boundary capacity with a planned 4 / 4 / 5 configuration carrying 30% headroom.
Verification: 63 shared orchestration and 181 internal-lab tests pass; both generated target manifests are accepted by Kubernetes server-side dry-run and the installed lab is updated. The calibration experiment remains intentionally unstarted.
Freeze the final production-like workload mix at 40% order, 40% batch, and 20% telemetry for the local calibration and paired AWS 50k Spring/CKC definitions.
Use 10k telemetry keys at 50k aggregate TPS so the 10k telemetry messages/s represent an approximately one-second per-key interval.
Rebase the local fixed-capacity calibration on 3 / 3 / 2 saturation-boundary replicas and 5 / 5 / 3 replicas with 30% planned headroom, using 27 / 21 / 30 balanced Kafka partitions.
Verification: 63 shared orchestration, 181 internal-lab, and 71 AWS tests pass; both revised local targets pass Kubernetes server-side dry-run and the installed lab is updated. The revised calibration remains intentionally unstarted.
The completed 40/40/20 calibration sustained 5k with 5 / 5 / 3 replicas at 4,999 records/s; order and batch p99 stayed below one second while telemetry p99 fell from 9.85 seconds at 3 / 3 / 2 to 741 milliseconds.
Calibrate native KEDA thresholds from observed p95 steady-state lag per replica: 1,500 for order and batch, and 1,250 for telemetry. Retain the measured 5 / 5 / 3 capacity ceiling and align the qualification partitions and traffic mix with the calibration.
Verification: 63 shared orchestration, 181 internal-lab, and 71 AWS tests pass; the calibrated manifests are accepted by Kubernetes server-side dry-run and the installed lab is updated. The follow-up autoscaling qualification remains intentionally unstarted.
The first qualification exposed two scenario defects: its 139 ms mean degraded stub latency left five order replicas below incoming capacity, while a six-minute recovery could never outlast the ten-minute HPA scale-down stabilization window.
Reduce the degraded flavour distribution to a measured recoverable range and extend the 3k recovery plateau to twenty minutes so scale-out can overtake ingress and scale-down can be observed before the 5k ramp.
Verification: 63 shared orchestration and 181 internal-lab tests pass; whitespace checks pass and the revised experiment is installed without rebuilding or redeploying application images.
The qualification demonstrated the intended local production baseline: order lag triggered scale-out to five replicas, recoverable degradation let processing overtake ingress, and the conservative HPA policy produced an observable 5 -> 4 scale-down before the subsequent load ramp required renewed growth.

<a id="infra-286"></a>
### INFRA-286 - Split the evidence-bundle Grafana restore lifecycle

_Date: 2026-10-08_

Replace the foreground key-reading restore launcher with explicit detached start and stop commands.
Report each material restore phase so large metrics and Loki imports no longer look stalled over remote terminals.
Keep port selection, VPN bind-address configuration, reusable imported data, and per-bundle Compose isolation intact.
Keep anonymous read-only Grafana access so restored dashboards never require a login or password.
Verification: 19 focused result-bundle tests, 63 shared orchestration tests, 181 internal-lab tests, and 71 AWS tests pass; Bash/Python/Compose/whitespace checks pass. The installed lab was updated after the active experiment completed. The latest CKC AWS bundle and all eight retained AWS evidence bundles were rebuilt or safely repacked and passed gzip, launcher, and archive-contract checks.

<a id="infra-287"></a>
### INFRA-287 - Enable Grafana Explore in restored evidence

_Date: 2026-10-08_

Retain passwordless access while granting the disposable bundle-local anonymous session Grafana's Editor role.
Expose Explore and ad-hoc dashboard/query editing without granting Grafana server or data-source administration.
Update generated bundle guidance so it describes the actual interactive access contract instead of read-only viewing.
Verification: 17 focused result-bundle tests and Compose/whitespace checks pass. The live restored AWS Grafana reports anonymous `datasources:explore` and `datasources:query` permissions; the latest CKC bundle and all eight retained AWS bundles pass gzip and Editor-role contract checks. The active experiment's installed finalizer is updated without modifying its running workloads.

<a id="infra-288"></a>
### INFRA-288 - Qualify CKC autoscaling and burstable MSK

_Date: 2026-10-09_

Qualify CKC from one pod and one application node through a gradual 50k TPS ramp.
Use 850m pod requests, native CPU HPA at 75%, twelve partitions per topic, and a 40/40/20 workload mix.
Exercise three burstable MSK T3 brokers while preserving broker CPU-credit, latency, lag, and delivery evidence.
Provide a checkout-local SSM helper that exposes live runner Grafana through the optilab VPN address.
The AWS qualification scaled from one to seven pods and one to four application nodes; steady application CPU was 4.24 cores while T3 broker credits accumulated and broker executor pools remained about 99% idle.
The audit covered 104,985,478 published records with no missing terminal outcomes; the result supports an 85% HPA target for an even six-pod final plateau.
Correct the CloudWatch-exporter CPU-credit metric name in both the dashboard and report, then regenerate the completed report and evidence bundle with populated credit values.
Suppress one-scrape cAdvisor gaps in replica counts so missing node samples no longer resemble HPA scale-down and immediate recovery.
Verification: 76 orchestration, AWS session, and report-query tests pass; the focused AWS dashboard tests pass; the completed audit, regenerated report, and both canonical archives are verified.

<a id="infra-289"></a>
### INFRA-289 - Compact report chaos timeline

_Date: 2026-10-09_

Make duration arrows and dashed event connectors visually lighter and keep plot annotations below the load-profile line.
Remove redundant event-type wording from cards and reduce horizontal padding while preserving the connector-aware card ordering.
Add an action-icon legend below the timeline so compact cards remain self-explanatory.
Keep card contents within compact frames, left-align the detached `Experiment events and stages` key, and omit all card and key spacing when the timeline has no annotations.
Size card headers with glyph-aware text estimates and use symmetric eight-pixel margins around a sixteen-pixel title/time gap with its separator at the midpoint.
Match the key hierarchy to the report's metric-source legend with a slightly larger semibold heading and regular-weight item labels.
Verification: all 183 internal-lab tests pass; the latest completed AWS report timeline is regenerated in place and parses as valid SVG.

<a id="infra-290"></a>
### INFRA-290 - Qualify Spring autoscaling at 50k TPS

_Date: 2026-10-09_

Prepare a Spring Kafka AWS qualification with the same 50k ramp and workload mix used for CKC.
Keep the production baseline split by topic and scale each deployment with native KEDA Kafka lag signals.
Size pollers, partitions, pods, application nodes, and Kafka brokers from measured capacity rather than a permanently oversized fixed cluster.
Bound indexed load-test Job names with a deterministic hash while retaining the full run id in runtime metadata, preventing long AWS target ids from exceeding Kubernetes DNS-label limits.
Pre-run verification: all 65 shared orchestration tests, all 72 AWS tests, and all 184 internal-lab tests pass; the experiment materializes to three KEDA workloads with broker-balanced planned capacity.

<a id="infra-291"></a>
### INFRA-291 - Compare CKC partition assignment strategies

_Date: 2026-10-09_

Add an internal-lab experiment comparing CKC range and round-robin assignors across ten fixed application replicas.
Keep Kafka and workload topology fixed between sequential targets: twelve partitions per topic, 5k TPS at a 40/40/20 mix, and no audit collection.
Run each target through a three-minute ramp and seven-minute full-load plateau with HPA and application CPU limits disabled.
Preserve evidence for per-pod partition placement, CPU balance, and consumer-group rebalance duration comparison.
Verification: all 63 shared orchestration tests, all 184 internal-lab tests, all CKC demo tests, and the focused dashboard tests pass; both generated target manifests are accepted by Kubernetes server-side dry-run. The installed lab, demo image, experiment definition, and dashboard are updated. The comparison experiment remains intentionally unstarted.

<a id="demo-104"></a>
### DEMO-104 - Delay load-generator publication until its scheduled start

_Date: 2026-10-10_

Prepared every generator shard and Kafka producer before its assigned timestamp, then activated the profile without accumulating rate permits during the wait.
Recorded shard arming, profile activation, first send and acknowledgment, generation completion, and producer flush with run, attempt, and shard identities.
Applied the contract to rate-controlled and fleet-telemetry generators, including already-past timestamps; indexed generator Jobs do not retry a failed shard and use the pod UID as the fallback attempt identity.
Verification: focused shared deployment-plan tests and the complete `:ckc-demo-load-test:test` suite pass.

<a id="demo-105"></a>
### DEMO-105 - Prevent fleet telemetry scheduling drift

_Date: 2026-10-22_

Schedule each fleet key from its previous planned deadline instead of publication completion time, preserving the configured per-key phase under producer overhead.
Skip deadlines already missed rather than emitting catch-up bursts, while keeping every future deadline aligned to the original interval grid.
Verify the fix against the local 50k TLS reproduction that decayed from 9.36k/s to 1.76k/s across a ten-minute steady plateau.
Verification: all 47 load-test module tests and Gradle `check` pass; the rebuilt load-test image is installed on both internal-lab nodes. The post-fix experiment remains an explicit operator action.

<a id="infra-292"></a>
### INFRA-292 - AWS target scheduling and production-like long-run evidence

_Date: 2026-10-10_

Implemented sequential AWS CKC and Spring target orchestration, including target-specific MSK resizing, scheduling, reset, TLS transport, evidence, and cost-accounting plumbing. Experiment execution remains an explicit operator action.
Kafka transport is a lab property: AWS selects MSK plaintext or TLS endpoints, while internal Apache Kafka provisions a lab-local CA and TLS listener and passes the CA to workload clients. TLS remains explicitly unsupported for the Redpanda internal-lab implementation.
The lab preserves Kafka containers for an identical runtime configuration, so warm-up runs only after a genuine broker change. Internal Apache Kafka TLS is pinned to TLS 1.3.
Telegram announces generator preparation and, once its pods are ready, the scheduled workload start and remaining wait. TLS network accounting is intentionally deferred to a dedicated diagnostic step rather than TLS packet decryption.

<a id="infra-293"></a>
### INFRA-293 - Kafka network counters

_Date: 2026-10-13_

Done: add a `kafka-network-counters` diagnostic step for internal-lab and AWS EKS on EC2.
It will collect nftables RX/TX counters for configured Kafka TCP ports from producer and consumer pod network namespaces every five seconds, without packet capture or TLS decryption.
The measurement selects a continuous window with unchanged pod UIDs and restart counts, then divides aggregate client bytes by successful audit completions within the same bounds.
The shared internal-lab/AWS report now leads with goal, compact measurement-window outcomes, load and topology, target differences, detailed evidence, diagnostics, and methodology; repeated full-run and Kafka-client detail is collapsed.
Freshness-first topics report completed per-key temporal gaps with shared adaptive tail thresholds derived from the compared targets, while unfinished gaps and empty threshold rows are excluded.
Detailed evidence adds processing and saturation signals plus input/output, latency, lag/queue, and conditional HPA time-series panels; generated reports carry generator time/version and discard obsolete SVG assets before export.

<a id="infra-294"></a>
### INFRA-294 - Make Kafka transport target-specific

_Date: 2026-10-14_

Made AWS MSK and internal-lab Kafka expose plaintext and TLS concurrently, with transport and port selected per target.
Bound network counters and tcpdump capture filters to the resolved target transport, and added the sequential CKC 5k plaintext-versus-TLS internal-lab experiment.
Forced TShark to decode every captured plaintext broker port as Kafka; it previously counted wire bytes from all brokers but decoded records only from port 9092, inflating packet-capture bytes per message.
Reanalyzed the preserved TLS A/B run and regenerated its report: plaintext pcap now reports 308 bytes per message versus 283 from nftables, with the remaining link-layer accounting difference expected.

<a id="infra-295"></a>
### INFRA-295 - Always-on Kafka network metrics

_Date: 2026-10-14_

Replaced scheduled nftables diagnostics with a target-owned Prometheus exporter sidecar for application and load-test pods.
The feature defaults to enabled, supports an explicit target opt-out, and uses the resolved Kafka transport ports without exposing a port setting in experiment definitions.
Made exporter initialization and collection mandatory telemetry readiness and coverage checks for the current run; successful report output no longer renders a redundant network-counter status row.
Report aggregation now reads continuous counters at the exact boundaries of each measurement window and isolates every numerator and denominator by run ID.
The successful internal TLS A/B evidence confirms the sidecar, Prometheus scrape, Grafana Kafka/Redis/HTTP panels, and per-window report rendering.

<a id="infra-296"></a>
### INFRA-296 - Collect AWS cost evidence

_Date: 2026-10-15_

Record Cost Explorer evidence for the exact session tags and experiment time range, including the service-level cost breakdown and data-availability state.
Keep raw API responses and collection metadata in the evidence bundle so delayed AWS billing data remains auditable rather than being reported as a false zero.
Use the pre-existing `SessionId` resource tag as the attribution key, verify that it is an active cost-allocation tag, and provide a post-teardown refresh command that does not recreate infrastructure.

<a id="infra-297"></a>
### INFRA-297 - Compare Spring, CKC, and CKC-sync virtual threads locally

_Date: 2026-10-16_

Prepare an internal-lab TLS experiment at 5k TPS with sequential Spring/JDK, fixed-single-worker CKC, and CKC-sync virtual-thread targets.
Constrain the virtual-thread scheduler to one carrier so its business execution model is directly comparable to CKC's single worker dispatcher.
Measure the middle of the 15-minute steady plateau and preserve a later 30-second TLS packet capture from both application and load-test pods.
Verification: 52 focused shared orchestration tests and 193 internal-lab tests pass; the manifest materializes all three targets with TLS, the 7m–11m window, the 11m30s TLS pcap, and both one-carrier scheduler flags. The installed lab was synchronized and a dry-run request completed without starting a workload.

<a id="infra-298"></a>
### INFRA-298 - Upgrade provisioned MSK to Kafka 4.1

_Date: 2026-10-16_

Replace the retired 3.7.x MSK version in AWS experiment definitions and the Terraform default with KRaft-only 4.1.x.kraft.
Keep Standard broker types, which support Kafka 4.1 and enable later evaluation of the Kafka Queues preview feature.
Update every provisioned-MSK experiment and the Terraform default, with a regression test that requires 4.1.x.kraft consistently.
Verification: 40 shared orchestration tests, 72 AWS session tests, and Terraform validation pass. No AWS workload was launched.

<a id="infra-299"></a>
### INFRA-299 - Use Serial GC for experiment JVMs

_Date: 2026-10-16_

Make `-XX:+UseSerialGC` the load-test and application JVM defaults and replace every explicit G1 override.
Apply the application default while resolving every canonical target, so manifests that omit JVM options do not silently fall back to the JDK's G1 default.
Verification: 53 shared orchestration tests and 194 internal-lab tests pass; an audit confirms that every explicit application option selects Serial GC.

<a id="infra-300"></a>
### INFRA-300 - Forward dash-prefixed application JVM options safely

_Date: 2026-10-16_

Pass JVM options with an equals-form CLI argument so values such as `-XX:+UseSerialGC` cannot be parsed as a new planner option.
Verification: 26 focused runner tests, 195 internal-lab tests, and 41 shared orchestration tests pass.

<a id="infra-301"></a>
### INFRA-301 - Accept equals-form JVM options in the target runner

_Date: 2026-10-16_

Teach the shell target runner to retain `--demo-java-tool-options=<value>` as one planner argument instead of treating it as a second positional test definition.
Verification: Bash syntax check, 43 focused tests, and 196 internal-lab tests pass.

<a id="infra-302"></a>
### INFRA-302 - Remove fixed-dispatcher settings from the virtual-thread target

_Date: 2026-10-16_

Keep the one-carrier JVM scheduler bounds for CKC-sync/VT, but do not inherit `WORKER_DISPATCHER_THREADS`, which is valid only for a fixed dispatcher.
Verification: materialization asserts fixed and virtual dispatcher settings separately; 53 shared and 196 internal-lab tests pass.

<a id="infra-304"></a>
### INFRA-304 - Prepare hourly TLS AWS 50k qualification

_Date: 2026-10-17_

Added the three-target AWS qualification: Spring/KEDA, fixed-one-worker CKC/HPA, then one-carrier virtual-thread CKC-sync/HPA. Each target runs at 50k TPS for one UTC-hour-aligned 60-minute profile: five linear samples approximate each half of a normalized normal curve from -4σ to its peak (0/1/6/28/73/100%), with a 10-minute 50k plateau inserted between them. The plateau is the single measurement window and Kafka transport is TLS.
MSK type transitions now preserve an equal type, resize a known increase, and replace the MSK cluster for a decrease. Replacement reconfigures the Kubernetes lab using the new broker endpoints before the next target.
Environment-level Kafka transport is now inherited by each materialized target unless that target explicitly selects a different listener; this keeps the qualification TLS-only despite its per-target MSK size overrides.
Verification: 111 AWS and shared orchestration unit tests plus Python compilation and whitespace checks pass. No AWS experiment was started.

<a id="infra-306"></a>
### INFRA-306 - Enable TLS for KEDA Kafka lag scaling

_Date: 2026-10-20_

Enable TLS metadata on KEDA Kafka lag triggers and prepare an unaligned, Spring-only 50k AWS requalification.
Use one in-process-sharded 50k/s generator instead of two external generator pods, with four dispatcher threads and a 1500m CPU / 1Gi memory request, and two four-worker stub pods. This keeps 2.1 vCPU of workload requests on the fixed single-node support pool before observability and EKS system pods; do not start the experiment automatically.

Configure generated KEDA Kafka lag triggers for the Kafka transport selected by the experiment.
Add TLS rendering coverage and prepare a Spring-only requalification without UTC-hour waiting.
Do not automatically start the AWS experiment.

<a id="infra-307"></a>
### INFRA-307 - Refine experiment report topology and target configuration

_Date: 2026-10-20_

Simplify report execution context, reorganize target configuration around execution and autoscaling models, and retain topic-specific E2E targets in a dedicated Topics configuration section.
Make AWS and internal-lab topology diagrams legible, consistently sized, and explicit about workload boundaries, runtime resources, scaling, telemetry, and environment-specific infrastructure.
Add autoscaled application capacity usage, including requested CPU-hours and AWS node-hours where available, and prepare the matching 5k local Spring/CKC autoscaling experiment.
Provide report-only regeneration from saved metrics and audit summaries, and prevent stale installed Python bytecode from hiding reporting changes.

<a id="infra-308"></a>
### INFRA-308 - Prepare short and long AWS qualifications

_Date: 2026-10-22_

Prepare a short hour-aligned Spring → CKC qualification and a long
Spring → CKC → CKC-sync/VT comparison. The long profile has 40k and 50k
twenty-minute plateaus separated by a 25k valley and uses the intended MSK
downscale between implementations. Carry forward the single-generator,
two-stub, TLS, Serial GC, and refreshable AWS process-profile setup.
Record the selected AWS profile during preflight, reject static environment
credentials that would override it, and verify profile inheritance by child processes.
Bound local disk use during long runs by pruning successfully uploaded per-target
audit and telemetry prefetch caches, while retaining failed-target caches for recovery.
Treat stale EKS Pod Identity tag records as deleted only after a direct EKS cluster
inventory confirms that their owning cluster no longer exists.
Do not launch an experiment automatically.

<a id="infra-309"></a>
### INFRA-309 - Qualify the single-pod 50k fleet-telemetry generator locally

_Date: 2026-10-22_

Add a short internal-lab TLS qualification that reproduces the AWS generator layout: one pod, four dispatcher threads, a 40/40/20 topic mix, and fleet telemetry at 50k/s.
Use a noop CKC consumer so the run measures real Kafka publication without application business work or audit overhead.
Use one TLS broker with RF=1 but retain the AWS 336/156/420 partition layout, reproducing producer batching overhead without tripling physical-disk writes through local replication.
Recover a stale completed or failed load-test Job left by an interrupted run, while still refusing to overlap a non-terminal Job.
Establish an unchanged baseline before correcting fleet-telemetry scheduling drift; do not launch the experiment automatically.
The unchanged baseline reproduced telemetry decay from 9.36k/s to 1.76k/s across a ten-minute 50k plateau while order and batch traffic remained stable and producer retries and errors stayed at zero.

<a id="infra-310"></a>
### INFRA-310 - Preserve internal-lab images across partial rebuilds

_Date: 2026-10-22_

Package and import the complete internal-lab application image set whenever any one image is rebuilt.
Keep partial source rebuilds fast while making the resulting archive sufficient to recover an empty k3s/containerd image store on both lab nodes.
Fail explicitly if a required image is missing from the controller Docker store instead of installing an incomplete runtime image set.

<a id="infra-311"></a>
### INFRA-311 - Upgrade AWS experiments to EKS 1.35

_Date: 2026-10-23_

Move provisioned AWS experiment clusters from EKS 1.33 extended support to
EKS 1.35 standard support, keeping kubectl and Cluster Autoscaler on the same
minor version. Update every maintained AWS experiment, Terraform defaults,
examples, and contract tests together.
Add a short AWS autoscaling smoke because the existing minimal smoke does not
exercise a dedicated application node group, HPA, or Cluster Autoscaler. Use
the smallest production-like provisioned MSK topology instead of spending test
time on an in-cluster Kafka implementation. Verify TLS network-counter
collection and cleanup through the normal evidence path. Keep the Terraform
Kafka transport contract aligned with the selected deployment mode: plaintext
in-cluster Kafka and dual-listener MSK.
Give the disposable Kubernetes Redis explicit memory headroom so the chart
defaults cannot OOM-kill it during the smoke workload.
Do not launch the smoke automatically.

<a id="infra-312"></a>
### INFRA-312 - Refine the single-node internal-lab report topology

_Date: 2026-10-23_

Bring the single-node internal-lab topology diagram to the same 1280-pixel-wide, readable layout and typography used by the AWS and two-node report variants.
Separate support and application workloads, expand resource details, align telemetry grids, and route data-flow arrows around the resulting boundaries.
Report capacity for the displayed physical host rather than unused cluster nodes, and regenerate the latest completed single-node report from saved evidence for visual validation.

<a id="infra-313"></a>
### INFRA-313 - Preserve target metrics and guard hot pods

_Date: 2026-10-23_

Keep the shared VictoriaMetrics history when a later target recreates and warms
MSK so every target remains available to the combined experiment report.
Extend combined-application autoscaling with an optional KEDA Prometheus guard
that complements average CPU utilization with sustained hottest-pod CPU.
Keep Grafana annotations visible throughout live and restored evidence sessions
by using anonymous editor access with per-session/per-port cookie names.
Keep AWS report packaging anchored to the primary checkout when the lab is
updated from a temporary linked worktree, and diagnose stale result roots.
Prepare Spring and CKC requalification with the fixed fleet generator; use 500
CKC workers per topic and retain autoscaling up to the existing safety maximum.
Do not launch the qualification automatically.

Local follow-up (2026-10-25): compare ordinary HPA with a single total Thread
Stats CPU signal excluding native-jit. Smooth the total after summation and
remove the hottest-pod trigger from replica-demand mode.

Verification: focused orchestration and internal-lab tests pass; dashboard,
contract, and materialization tests pass; Python compilation, Bash syntax,
experiment validation, and whitespace checks pass.

<a id="infra-314"></a>
### INFRA-314 - Add a fixed 1000m internal-lab load-step experiment

_Date: 2026-10-26_

Add short fixed-resource CKC experiments with one application pod and no
autoscaling. Include 2,000, 5,000, and 15,000 TPS step profiles plus immediate
5,000 and 15,000 TPS profiles held for four minutes.
Keep the application pod request fixed at 1,000 millicores without a CPU limit,
use 500 CKC workers per topic with one fixed dispatcher thread, and do not launch
the experiment automatically.
Verification: the canonical experiment validates for internal-lab, the resolved
target has one replica, disabled HPA, a 1000m CPU request with no CPU limit, and
500 workers per topic; the installed lab copy matches the repository file.

<a id="infra-315"></a>
### INFRA-315 - Synchronize internal-lab node clocks and guard cross-node E2E evidence

_Date: 2026-10-26_

Install and configure `chrony` during internal-lab bootstrap. The controller
follows the Ubuntu NTP pool and serves the application worker, which uses the
controller as its sole NTP source. Document the topology, verification commands,
and the 5 ms operational offset threshold for cross-node E2E measurements.

Correct report compliance rows so only valid E2E measurements contribute to SLA
misses; timestamp-invalid samples are shown separately as unmeasured. Verified
on the split lab: both chrony services are active and the worker selects the
controller at `10.10.20.2` with a microsecond-scale last offset.

<a id="doc-8"></a>
### DOC-8 - Document replay and ordering after failures

_Date: 2026-10-27_

Explain the processing-to-commit failure window and how commit metadata reduces replay.
Illustrate ordered replay with `A -> B -> failure -> A -> B` and distinguish it
from protection against application state regression or repeated external effects.
Document the absence of transactions and exactly-once guarantees without changing runtime behavior.

<a id="core-64"></a>
### CORE-64 - Make partition handoff and recovery lifecycle-safe

_Date: 2026-10-28_

Introduce per-assignment ownership generations through the poll and processing
pipelines so a revoked partition cannot start stale local work or receive stale
completion updates. Drain ordinary revoke and shutdown tails before final commits,
recover lost assignments without an application restart, and expose lifecycle state
and terminal failures to direct users and the Spring Boot starter.

<a id="infra-316"></a>
### INFRA-316 - Add a triangular 10k autoscaling experiment

_Date: 2026-10-28_

Add a separate internal-lab autoscaling experiment based on the existing CKC
Thread Stats comparison. Keep its targets and environment unchanged while
ramping linearly from zero to 10,000 TPS over ten minutes and back to zero over
the following ten minutes. Split reporting into ramp-up and ramp-down windows.
Verification: the experiment validates for internal-lab, and its target, runtime,
and lab configuration match the source experiment. Do not launch it automatically.

<a id="infra-317"></a>
### INFRA-317 - Classify lifecycle handoff audit outcomes

_Date: 2026-10-28_

Treat a lifecycle-discard followed by successful processing of the same Kafka
offset as a successful partition handoff rather than a conflicting terminal
outcome. Preserve the lifecycle discard evidence, expose a dedicated neutral
counter, and render it separately from genuine audit integrity failures.
Added exact, bounded, open-record, and report rendering regressions. Reanalysis
of both triangular autoscaling targets classified 112 and 32 lifecycle handoffs
respectively, with no unexpected terminal outcomes.

<a id="infra-318"></a>
### INFRA-318 - Focus the triangular autoscaling experiment

_Date: 2026-10-29_

Keep only the Thread Stats autoscaling target and use a one-second E2E threshold
for every topic. Extend the triangular profile with a five-minute maximum-load
plateau and measure ramp-up, the second half of the plateau, and ramp-down separately.
Verification: canonical internal-lab resolution produces one target, the expected
25-minute profile and three windows, and 1,000 ms limits for all topics; all
materialization tests pass. Do not launch the experiment automatically.

<a id="core-65"></a>
### CORE-65 - Report record handoff separately from terminal drops

_Date: 2026-10-29_

Introduce an explicit record-handoff lifecycle event for tracked at-least-once
records released after revoke or assignment loss. Keep terminal drop metrics for
records intentionally abandoned by processing policy, encode handoff as `H` in
demo audit logs, and treat it as non-terminal evidence in the analyzer and report.
Continue reading historical `D(lifecycle)` records as legacy handoffs.
Verification: core, Micrometer, and demo regression tests pass; analyzer tests
cover explicit and legacy handoff records, including unresolved handoffs.

<a id="core-66"></a>
### CORE-66 - Unify commit management across processing modes

_Date: 2026-10-29_

Require explicit Kafka offset management for every processing mode and drive
commits by either elapsed time or accepted-record count. Preserve completion-based
offset selection for at-least-once modes while allowing freshness-first modes to
commit their latest accepted positions, including intentionally dropped records.
Keep failed commit state retryable and distinguish final revoke/shutdown commits
from assignment loss. Add core, integration, and Spring regressions for both
triggers, failed retry state, explicit auto-commit rejection, and final commits.
Verification: core, Micrometer, and Spring starter unit tests pass. The full core
integration suite has one pre-existing failure in the active-offset-hole rebalance
scenario; the same isolated test also fails on the parent `master` commit.

<a id="core-67"></a>
### CORE-67 - Fix active rebalance integration test

_Date: 2026-10-29_

Align the active-offset-hole rebalance scenario with graceful revoke semantics:
observe that handoff has started, release blocked processing so revoke can drain,
then verify final commits prevent duplicate delivery to the new owner.
Verification: the isolated rebalance scenario, the core/Micrometer/Spring unit
suite, and all 23 core integration tests pass.

<a id="core-68"></a>
### CORE-68 - Make Spring consumer shutdown reliable

_Date: 2026-10-29_

Initiate shutdown for every running starter-managed consumer independently,
wait within one shared lifecycle deadline, and retain each consumer's failure.
Keep lifecycle and registry state truthful when one or more consumers do not
finish stopping, and update it automatically when a timed-out shutdown later
completes its background work.
Verification: core, Micrometer, and Spring starter tests pass, including new
multi-consumer failure/timeout, delayed-completion lifecycle, and parent-job
cancellation regressions; core integration tests remain green.

<a id="core-69"></a>
### CORE-69 - Release core consumer resources

_Date: 2026-10-29_

Close consumer-owned poll-loop executors and dispatchers after final shutdown,
and complete library-owned lifecycle jobs on normal, startup-failure, and
terminal-failure paths. Preserve idempotent stop behavior and leave externally
provided processing dispatchers under application ownership.
Verification: core, Micrometer, and Spring starter tests pass, including repeated
poll-thread creation, parent cancellation before and during shutdown, startup-failure,
terminal-failure, idempotent-stop, and external-dispatcher ownership regressions;
all 23 core integration tests pass.

<a id="core-70"></a>
### CORE-70 - Make partition metrics thread-safe

_Date: 2026-10-29_

Synchronize the complete partition-gauge bind and unbind operations, including
MeterRegistry registration and removal. Preserve exactly one live gauge set as
partition ownership moves between concurrent poll loops.
Verification: core, Micrometer, and Spring starter tests pass, including the
concurrent partition-transfer regression and transfer with the same stats instance;
all 23 core integration tests pass.

<a id="core-71"></a>
### CORE-71 - Bound offset tracking and apply backpressure

_Date: 2026-10-29_

Add a configurable per-partition offset-tracker limit with a small growing ring.
Pause only partitions whose tracking window is full, retain already-polled records
in a bounded stash, and resume them after the processed frontier frees capacity.
Coordinate tracker pressure with existing processing-queue backpressure and handle
large offset gaps without allocating for the entire gap.
Verification: core, Micrometer, and Spring starter tests pass, including bounded
growth, large-gap, multi-partition pause/resume, stash admission, configuration,
and validation regressions; all 23 core integration tests pass.
Review follow-up additionally covers restored processed ranges, independent release
of global queue pressure, the explicit two-batch stash budget, and propagation of
an active global pause to partitions added by a cooperative rebalance.

<a id="core-72"></a>
### CORE-72 - Safely restore offset metadata

_Date: 2026-10-29_

Validate declared snapshot sizes before decompression, use overflow-safe size
arithmetic, and reject malformed ring structures or snapshots above the configured
tracker limit. Fall back to Kafka committed offsets when metadata cannot be restored
while preserving the independent 4 KiB metadata-string budget and commits without
metadata.
Verification: core, Micrometer, and Spring starter tests pass, including malformed
size, ring-structure, metadata-budget, and reduced-limit fallback regressions; all
23 core integration tests pass.
Review follow-up also rejects ring heads outside the committed frontier word and
missing processed-prefix bits, falling back before tracker backpressure is applied.

<a id="core-73"></a>
### CORE-73 - Handle fatal JVM errors

_Date: 2026-10-29_

Separate fatal JVM errors from ordinary handler failures and cancellation. Bypass
retry policies and standard failure handlers, propagate the fatal error to terminal
consumer failure, and leave the affected record unacknowledged.
Verification: core, Micrometer, and Spring starter tests pass, including fatal-error
classification, retry/skip bypass, unchanged ordinary-error semantics, and terminal
consumer propagation regressions; all 23 core integration tests pass.

<a id="doc-9"></a>
### DOC-9 - Close stale in-progress tasks

_Date: 2026-10-29_

Mark the remaining CORE and INFRA task-tracker entries as complete so `TASKS.md`
contains no stale `IN_PROGRESS` status after the sequential CORE work finished.

<a id="infra-319"></a>
### INFRA-319 - Preserve stable pod legends

_Date: 2026-11-14_

Port the environment-independent Grafana legend behavior from archived GLOBAL-4
commit `712ec248`. Keep pod identities visible in pod-grouped panels even when only
one pod is present so scale-up and scale-down do not split one series across legend
formats. Preserve the combined view and add a regression test for every pod legend.
Verification: all 29 focused dashboard tests pass and the dashboard JSON validates.

<a id="infra-320"></a>
### INFRA-320 - Add node and per-core observability

_Date: 2026-11-14_

Port the environment-independent observability work from archived GLOBAL-4 commit
`27b9febe`. Collect host CPU, SoftIRQ, and softnet pressure from a lightweight node
exporter on every internal-lab Kubernetes node. Add aggregate node and per-logical-CPU
dashboard panels while keeping the shared dashboard filtered by environment.
Verification: all 30 dashboard tests and all 3 metrics-contract tests pass; shell
syntax checks and Kubernetes server-side dry-runs accept the deployment manifests.

<a id="infra-321"></a>
### INFRA-321 - Capture runtime Redis resource evidence

_Date: 2026-11-14_

Separate the evidence consistency goal of archived GLOBAL-4 INFRA-339 from its
Redis capacity increase. Read CPU and memory limits from the running Redis container
with the existing 1 CPU and 2 GiB values as a compatibility fallback. Keep the
`master` Compose sizing and Redis `maxmemory` configuration unchanged.
Verification: all 11 environment-evidence tests pass and the running lab reports
its actual 1 CPU / 4 GiB container limit. The full 190-test internal-lab suite has
the same two assertion failures and one helper-import error as the unchanged
baseline; Compose Redis sizing remains untouched.

<a id="infra-322"></a>
### INFRA-322 - Raise internal-lab Redis capacity

_Date: 2026-11-14_

Port the capacity portion of archived GLOBAL-4 INFRA-339 as an independent lab
configuration change. Raise Redis `maxmemory` to 3 GiB inside a 4 GiB container,
retain the `noeviction` policy, and preserve explicit runtime headroom. Keep the
capacity fixed for every target in an experiment rather than exposing a target override.
Verification: all 12 environment-evidence tests pass, Compose validation succeeds,
and the configuration retains 1 GiB of memory outside the Redis dataset limit.

<a id="global-5"></a>
### GLOBAL-5 - Shared-partition real-traffic warm-up

_Date: 2026-11-14_

Implement real-traffic warm-up over shared single-partition Kafka topics without a
coordinator, distributed reservations, replicated snapshots, or bootstrap quarantine.
Allow one donor to serve multiple isolated recipient sessions while preserving source
ownership, local fallback, draining, and the processing guarantees of main consumers.
Develop child tasks on branches based on this umbrella and merge them only back into
`GLOBAL-5_shared_partition_warmup` until publication is authorized separately.

<a id="doc-11"></a>
### DOC-11 - Define the GLOBAL-5 warm-up architecture

_Date: 2026-11-14_

Define protocol v6, participant state machines, validation, failure handling, and the
donor readiness criterion in the [GLOBAL-5 architecture](docs/design/shared-partition-warmup/README.md).
Record `2cdde950` as the selected GLOBAL-4 source and map reusable components to their
exact commits. Explicitly exclude coordinator, reservation, snapshot, retirement, and
quarantine code, then split delivery into reviewable CORE, DEMO, INFRA, and DOC tasks.

<a id="core-74"></a>
### CORE-74 - Implement the multi-session warm-up data plane

_Date: 2026-11-14_

Selectively adapt the terminal processing seam and data-plane primitives from archived
GLOBAL-4 commits `e83dae2d`, `f013ae6b`, `7e0918cc`, `e76be636`, `fc8708c2`,
`dec5ab81`, `9405c1fc`, `d88571f7`, and `33ab8172`. Support independent donor
sessions, atomic aggregate capacity, quota ramp, fair single-recipient selection, routed
remote results, and ownership-safe local fallback without reservations or global state.
Review hardening revalidates ownership before every first local handler attempt, distinguishes
the delegation deadline from external cancellation, and rejects session removal until inflight
work drains. Activation and removal are serialized, and removal seals admitted sessions against
late activation before releasing their capacity. Names, round-robin selection, result tracking,
and concurrency documentation now describe their actual effects and guarantees.
The focused processing/data-plane suite, the complete core unit suite, and the real-Kafka
`:ckc-core:integrationTest` suite pass. No smoke, load, chaos, or experiment run was started.

<a id="core-75"></a>
### CORE-75 - Filter foreign recipient sessions before processing

_Date: 2026-11-14_

Add a warm-up-only `PolledRecordSink` wrapper after poll-time ownership registration and before
the ordinary processing runtime. Admit records carrying exactly one matching session header;
discard foreign, stale, missing, duplicated, or malformed headers through existing ownership
bookkeeping without invoking business handling or ordinary terminal metrics.
Adapt the exact-header validation introduced by archived GLOBAL-4 commit `dec5ab81` to this earlier
poll boundary; the wrapper, offset closure, and queue-isolation behavior are new for the v6 contract.
Focused coverage passes for interleaved offsets, blocked own records, malformed headers, ownership
generation loss, and all processing modes. The complete core unit suite and the 23-test real-Kafka
`:ckc-core:integrationTest` suite pass; no smoke, load, chaos, or experiment run was started.

<a id="core-76"></a>
### CORE-76 - Implement warm-up discovery and activation

_Date: 2026-11-14_

Implement protocol-v6 control messages and coordinator-free recipient/donor discovery. Resolve and
prepare every source-to-destination mapping through its participant connection, atomically admit
selected donor sessions, assign recipient warm-up consumers from captured starting positions, and
gate all delegation on `RecipientReady`. Retain readiness that races donor preparation without
allowing cancellation, completion, or failed preparation to revive a terminal session. Any missing
donor or failed mapping preparation cold-starts the complete context and cleans partial resources.
Selectively adapt the bounded codec/transport and lifecycle seams from archived GLOBAL-4 commits
`20f7bead`, `69fa2fc`, `aa31b88c`, `be0018c8`, `ba75bc78`, and `33ab8172`; exclude coordinator,
reservation, snapshot, retirement, and quarantine state. Protocol v6 adds an explicit control
namespace, stateless offers, ownership-generation revalidation, local pending admission, and a
runtime that routes only locally owned recipient/donor sessions. Focused discovery tests, the full
core unit suite, and the 24-test real-Kafka `:ckc-core:integrationTest` suite pass. Review follow-up
adds participant-scoped Kafka metadata lookup, a real independently assigned recipient runtime at
the captured partition-0 position, cancellation-safe bounded cleanup, partial-readiness rollback,
typed transport send timeouts, and final local-mapping revalidation. No smoke, load, chaos, or
experiment run was started. Rollback follow-up converts donor drain expiry into an ordinary session
failure, waits for ownership-safe fallback before releasing capacity, and reports incomplete
recipient cleanup as a distinct result while retaining resources for a later cleanup attempt.

<a id="core-77"></a>
### CORE-77 - Complete and fail warm-up sessions safely

_Date: 2026-11-14_

Implement recipient-driven completion across every selected donor, bounded inflight drain and
acknowledgement, recipient consumer shutdown, and handoff to normal consumers. Fence terminal and
unknown sessions against late control messages, cancel unfinished preparation, clean late resources,
validate senders and mappings, and isolate loss or failure to the affected parallel session.
Selectively adapt the recipient-owned close ordering from archived GLOBAL-4 commit `005afa9c` and
the lifecycle cleanup guarantees from `45464da2` and `72048208`, without coordinator state,
reservations, snapshots, retirement, or emergency release. Donors now route remote results only for
exact sessions and destinations, stop admission before drain, convert their own drain deadline to
ownership-safe local fallback, retain bounded terminal fences, and expire abandoned sessions locally.
The full core unit suite and the 24-test real-Kafka `:ckc-core:integrationTest` suite pass. No smoke,
load, chaos, or experiment run was started.
Review hardening keeps every unexpired terminal fence effective under bounded storage, cancels the
actual preparation job on close, retains and retries failed late-resource cleanup, and makes repeated
successful recipient completion return the stored result without repeating messages or cleanup.
The final race fixes publish preparation completion even when cancellation wins before coroutine
dispatch, and use one retained-resource cleanup path for late and detached installed sessions so a
failed sender close remains retryable and cannot acknowledge completion early.
Concurrent preparation starts now create and install their single lazy job atomically, preventing a
losing launch from completing the winning preparation's shared terminal signal.

<a id="core-78"></a>
### CORE-78 - Configure warm-up Kafka connections and observability

_Date: 2026-11-15_

Selectively adapt GLOBAL-4 metadata discovery, Kafka client defaults and configuration merging,
remote-processing callback semantics, and warm-up metrics to the shared-partition protocol. Resolve
control metadata through the control connection and every destination through its participant
connection, with one bounded metadata timeout and context-wide cold fallback on incompatibility.
Preserve explicit user overrides while applying protocol-mandatory properties last; remote success
must report `processedRemotely=true` without duplicating ordinary processed, duration, or E2E
Micrometer observations. Foreign session records remain absent from terminal outcomes and ordinary
processing metrics. Cover configuration precedence, metadata diagnostics, callback routing, and
session-isolated metrics with focused unit and real-Kafka integration tests.
Implementation selectively adapts archived GLOBAL-4 commits `5b1eae53` (safe metadata fallback
diagnostics), `07e7fe26` (remote-processing and warm-up metrics), and `cb9ed640` (Kafka client
defaults and precedence). Metadata is resolved concurrently through the exact participant
connections under one preparation deadline, while the control connection validates its own topic.
Recipient clients receive bounded unique protocol identities, explicit overrides beat defaults,
and mandatory protocol settings retain final priority. Donor callbacks mark remote success without
duplicating Micrometer processed, duration, or E2E series; pending results aggregate across donor
sessions without high-cardinality session tags. Full core and Micrometer unit suites and all 24
real-Kafka integration tests pass. No smoke, load, chaos, or experiment run was started.
Review hardening serializes aggregate pending publication with its session-state update so a delayed
callback cannot restore a stale gauge value. Recipient Kafka client identities now include the full
destination coordinate, keeping concurrent mappings of one participant distinct in JMX and metrics.

<a id="core-79"></a>
### CORE-79 - Cover shared-partition warm-up with real Kafka and runtime

_Date: 2026-11-15_

Build a reusable real-Kafka acceptance harness around the v6 discovery, multi-session donor data
plane, independently assigned recipient consumers, and actual processing runtime. Cover concurrent
recipients and donors, mid-session joins, session filtering, late records, lifecycle drain and loss,
capacity reuse, total namespace restart without quarantine, context-wide metadata fallback, and
remote-success metric suppression. Assert handlers, source outcomes, offsets, lifecycle state,
metrics, released capacity, and absence of terminal consumer failure where applicable.
Thirteen real-Kafka acceptance tests provide layered coverage. Full-protocol cases use independent
tail-started Kafka control transports, discovery runtimes, donor activation, recipient readiness,
`ControlRecordCompleted`, `WarmupCompletionRequested`, and `DonorClosed`; they verify namespace
restart without history replay and metadata fallback followed by an actual cold main consumer.
Focused data-plane/runtime cases isolate concurrency, filtering, inflight loss, fair selection, and
capacity reuse through the actual source poll loop, forwarding producer, shared one-partition topic,
session-filtered recipients, and source commits. A narrow internal donor builder seam connects the
multi-session interceptor to the normal consumer runtime.
Recipient terminal result publication selectively adapts archived GLOBAL-4 commits `f013ae6b` and
`45464da2`: the metrics adapter publishes only after actual success/failure/drop observation, while
the bounded outbox preserves transport order and offers an acknowledged flush barrier. Foreign and
handed-off records publish no result. Review hardening closes the outbox on scope or sender
cancellation, shares one pending aggregator across donor sessions, retains prepared consumers before
startup, and proves that two pending sessions aggregate to two and drain to zero. Protocol harness
cleanup independently owns both control transports, validates recipient cleanup results, and reports
all shutdown failures; discovery deadlines now start immediately before discovery. Cancellation
regressions wait explicitly for outbox worker termination instead of relying on scheduler delays.
The Micrometer adapter test records a local success first and verifies that the subsequent remote
callback changes neither processed nor E2E counts. All 259 core unit tests, 27 Micrometer tests, and
37 real-Kafka integration tests pass. No smoke, load, chaos, or experiment run was started.

<a id="core-80"></a>
### CORE-80 - Expose the protocol-v6 warm-up DSL

_Date: 2026-11-15_

Added `trafficWarmupContext` and per-consumer `trafficWarmup` DSL entry points over protocol v6.
The context freezes heterogeneous typed participants on first start, coordinates one all-or-cold
recipient attempt, keeps donor service available after main readiness, and never owns main runtime
lifecycle. A payload-free logical session spans typed lanes while per-mapping quota, ramp, result
routing, pending accounting, and destination-cluster identity remain isolated.
Normalized records-per-second admission atomically limits whole logical sessions; participant loss,
late donor rejection, partial preparation, and stop during warm-up use bounded cleanup before cold
start. Public Kafka coverage exercises three payload types, two simultaneous recipients, late start,
registration freeze, stop rollback, and one-mapping metadata failure. All 264 core unit tests, 27
Micrometer tests, the full 43-test Kafka suite, and the final six-test public-DSL Kafka suite pass.
No smoke, load, chaos, or experiment run was started.

<a id="core-81"></a>
### CORE-81 - Add a joint consumer lifecycle container

_Date: 2026-11-16_

Added optional public `consumerContainer(...)` lifecycle composition for heterogeneous typed
consumers. Start invokes every fixed participant without readiness serialization, collective
readiness fails promptly, and concurrent stop callers share a container-owned attempt that survives
caller cancellation. `ConsumerContainerException` retains indexed causes for start, readiness, and
stop phases.
Per-participant completion is tracked independently from reported errors. Stop requests run
concurrently, completed cleanup is not repeated, and only incomplete participants are retried by a
later call. Stop-before-start is terminal, restart is unsupported, duplicate instances are rejected,
and an individually stopped consumer remains compatible with later container cleanup.
The managed lifecycle seam now distinguishes a terminal main-consumer error after released resources
from genuinely incomplete warm-up cleanup. Real-Kafka coverage runs three typed participants from one
shared context through the container and cold-starts participants from independent contexts. All 286
core unit tests and 46 real-Kafka integration tests pass. No smoke, load, chaos, or experiment run was
started.

<a id="core-82"></a>
### CORE-82 - Reuse the consumer container in the Spring Boot starter

_Date: 2026-11-16_

Replace the starter's duplicate joint shutdown, failure aggregation, and incomplete-cleanup tracking
with the core `ConsumerContainer` while preserving named individual control, automatic startup,
health, snapshots, shutdown deadlines, dispatcher ownership, and terminal-failure policy.
Keep a single fixed container across shutdown attempts, translate indexed lifecycle failures back to
Spring consumer names, and ensure a timed-out Spring wait neither cancels nor loses core cleanup.
Core now exposes a payload-independent participant adapter, per-participant stop on the shared
container, and a read-only progress snapshot. Individual and collective stops share the same cleanup
attempt; completed work is not repeated, incomplete work remains retryable, and fatal JVM failures
remain unwrapped. Starter shutdown errors retain the consumer name, lifecycle phase, cause,
unfinished set, and distinct Spring-timeout marker.
Coverage includes automatic/manual isolation, an empty starter, partial startup, concurrent named
and application stop, cancellation-safe retry, delayed cleanup after timeout, terminal and fatal
failures, real prepared-consumer shutdown, and shared or independent warm-up contexts. All 292 core
unit tests, 52 starter tests, and 46 real-Kafka integration tests pass. No smoke, load, chaos, or
experiment run was started.
Spring remains responsible for selecting and starting automatic or named manual consumers; CORE-82
reuses the shared container specifically for individual and application-wide shutdown coordination.

<a id="demo-106"></a>
### DEMO-106 - Connect shared-partition traffic warm-up

_Date: 2026-11-16_

Connected the three typed CKC demo consumers to one public protocol-v6 `trafficWarmupContext`, with
independent control, destination, and main Kafka connections. Order, batch, and cauldron mappings
have separate quota, initial quota, interval, and ramp settings; explicit empty SSL endpoint
identification remains a valid connection override. Disabling warm-up retains the original path.
The fixed core `ConsumerContainer` now starts and stops the heterogeneous consumers. Partial stop
failures do not skip siblings, incomplete cleanup stays retryable, and Spring lifecycle state is
cleared only after every participant releases its resources. The remote-aware metrics wrapper keeps
the compact audit format while forwarding `processedRemotely` to prevent duplicate Micrometer data.
The selective port adapts archived GLOBAL-4 commits `75d0d4ec`, `2259bf71`, `7b201c41`, `09ea7cf6`,
and `7483b708` to the v6 shared-partition contract without coordinator or reservation settings. All
110 demo tests pass. No smoke, load, chaos, or experiment run was started.

<a id="core-83"></a>
### CORE-83 - Recover warm-up transport after complete data loss

_Date: 2026-11-16_

Exercise complete warm-up Kafka broker and data loss through the public protocol-v6 DSL, followed by
topic recreation at the same address. Bound and terminate affected recipient and donor sessions,
preserve main-consumer processing and ownership-safe fallback, and restore control transport service
for new recipients without replaying or reviving old sessions. Keep ordinary client reconnection for
brief outages and introduce bounded transport recreation only where the real-Kafka scenario proves it
necessary.

Recipient runtimes now surface terminal warm-up consumer loss to the context. Graceful cleanup has a
bounded forced-close path, while donor inflight records retain their existing ownership-safe local
fallback. The control transport periodically validates the topic identity and current log position,
keeps clients across brief metadata outages, and replaces stale producer/consumer clients only after
confirmed recreation or bounded repeated validation failure. Initial startup still seeks to the
current tail; a replacement consumer reads the fresh control log from its beginning.

Real-Kafka coverage destroys the broker and all data with two active recipient sessions and nonempty
inflight, recreates one-partition topics at the same address, and proves cold fallback, donor
continuity, capacity release, metrics isolation, and successful warming of a new recipient without a
donor restart. Review fixes preserve the last locally admitted control offset when a longer outage
recreates a consumer for the same topic identity, while confirmed topic replacement alone resets the
cursor. Kafka-side identity timeouts, interruptible lookup, and bounded Admin shutdown keep context
stop finite. Focused recovery checks, all 299 core unit tests, and all 47 real-Kafka integration tests
pass. No smoke, load, chaos, or experiment run was started.

<a id="core-84"></a>
### CORE-84 - Bound control-consumer assignment waits

_Date: 2026-11-17_

Separate control-consumer assignment waiting from active transport validation. Continue polling
during initial group join and after revoke under an explicit assignment deadline; enable topic
identity and position recovery checks only after assignment and cursor positioning complete.
Preserve the cursor when recovering the same topic and retain the CORE-83 fresh-log behavior for a
confirmed topic replacement. Cover delayed initial and replacement assignments, bounded retry, and
shutdown while waiting without premature consumer recreation or repeated join/leave cycles.

The transport now enters an explicit assignment-wait state before initial join and after every
revoke. Recovery identity and position checks start only after the assigned partition has been
positioned. A 15-second assignment deadline produces a diagnosed, backoff-delayed replacement while
same-topic replacements retain their local cursor and confirmed topic recreation retains fresh-log
semantics. Deterministic tests cover initial assignment, revoke/reassignment, delayed replacement,
deadline retry, and shutdown. A real Kafka broker with a three-second initial rebalance delay proves
that readiness completes with exactly one consumer creation. Assignment positioning passes the
remaining deadline to Kafka `endOffsets` and `position` calls and rejects operations that return
after it. Deterministic regressions cover blocked initial log-end lookup and replacement position
initialization. All 306 core unit tests and all 48 real-Kafka integration tests pass; no experiment
run was started by this task.

<a id="core-85"></a>
### CORE-85 - Await warm-up producer acknowledgements without blocking IO workers

_Date: 2026-11-17_

Replace forwarding `KafkaProducer.send(...).get()` with callback-based suspension so each inflight
delegation does not occupy an elastic `Dispatchers.IO` worker while Kafka completes the request.
Bound only the potentially blocking producer submission stage, preserve delegation cancellation,
acknowledgement validation, session isolation, and bounded producer close, and document the contrast
with the already asynchronous load-test generator. Verify high concurrent inflight does not create
one blocked dispatcher task per record and that synchronous send failures, asynchronous failures,
cancellation, and successful acknowledgements retain the existing data-plane contract.

Forwarding now submits `KafkaProducer.send` through one shared four-way limited IO view and suspends
on its callback instead of blocking on `Future.get()`. Thus Kafka's potentially blocking submission
remains interruptible under the existing delegation deadline, while arbitrarily many acknowledged
or pending records do not each retain an IO worker. The control producer and load-test generator
already used asynchronous callbacks and required no equivalent change. Deterministic tests cover 64
simultaneous pending sends on one submission thread, cancellation, synchronous submission failure,
asynchronous callback failure, acknowledgement validation, and session-header replacement. All 310
core unit tests and all 48 real-Kafka integration tests pass; no experiment run was started.

<a id="core-86"></a>
### CORE-86 - Configure warm-up quota with a flexible string profile

_Date: 2026-11-18_

Replace the interim linear/quadratic ramp selector with one generator-style `quotaProfile` string
per mapping. Profiles combine absolute quotas, labelled holds, linear transitions, and zero-duration
jumps; they may increase or decrease and hold their final value until the donor session ends.

Parse and validate the profile once while building the participant configuration. Carry only its
normalized numeric initial quota and phases in mapping fingerprints and protocol-v6 control
messages, ignoring labels and formatting. Start each mapping/session profile lazily on its first
delegation attempt, preserve the current quota window across phase changes, discard unused budget
between windows, and charge admission against the profile peak.

Remove the interim `QuotaRampCurve`, initial quota, ramp duration, and quadratic formula. Adapt the
demo to one profile string per mapping and convert dependent experiments to explicit direct-linear
or staged profiles. All 320 core unit tests, 48 real-Kafka integration tests, 110 demo unit tests,
and 84 shared experiment-orchestration tests pass. No smoke, load, chaos, or experiment run was
started.

<a id="core-87"></a>
### CORE-87 - Bound and parallelize warm-up result delivery

_Date: 2026-11-18_

Replace the recipient session's single sequential completion sender with bounded concurrent result
delivery through the existing control transport. Define one outstanding-work budget covering
processing, queued terminal results, and sends awaiting Kafka acknowledgement; apply backpressure
before accepting delegated work instead of throwing from terminal callbacks after handlers finish.

Preserve all terminal outcomes, bounded memory and task counts, fair independent mappings, delivery
failure diagnostics, and recipient-driven drain. A barrier waits for every result accepted before
it while shutdown separately closes admission of new work. Delivery failures terminate only the
affected session through the existing bounded fallback and cleanup path; the public DSL does not
expose internal queue sizing.

Cover bursts above the former 1024-result limit, concurrent and out-of-order acknowledgements,
slow or failed transport, cancellation, concurrent flush/publication, freshness drops, and a
three-mapping real-Kafka profile stepping to 300 records per second.

Verified with the complete repository unit suite and a real-Kafka public-DSL scenario delivering
300 results for each of three typed mappings. No smoke, load, chaos, or experiment run was started.

<a id="core-88"></a>
### CORE-88 - Isolate warm-up protocol work on bounded named dispatchers

_Date: 2026-11-19_

Give each public warm-up context one owned execution resource with isolated coordination and
blocking-Kafka dispatchers, bounded parallelism, `ckc-warmup-<context>-<n>` thread names, lazy
thread creation, and idle expiry. Route protocol
lifecycle, control transport, metadata lookup, forwarding submission, and result delivery through
managed execution resources without moving recipient business handlers off their consumer's
processing dispatcher.
Keep blocking Kafka calls from starving deadlines and shutdown, and close the owned executor only
after all dependent sessions and clients have completed or exposed retryable cleanup.
The public context exposes a total service-thread limit and idle timeout; one coordination worker is
isolated from the shared blocking pool, while the continuously polling control consumer may retain
one blocking worker between sessions. Recipient handlers remain on their configured processing
dispatchers. Installed, late-prepared, partially prepared, and failed donor resources also close on
the blocking pool without allowing an early `DonorClosed`. Failed cleanup ownership is retained
independently of bounded and expiring terminal fences, and context shutdown performs another
bounded, retryable cleanup attempt before closing its executors. Context shutdown also tracks
cancelled preparations independently of admission: a late resource must finish its bounded cleanup
or remain owned for a later stop attempt before the execution resource can close. The complete core
unit suite and both public-DSL/shared-partition real-Kafka integration
classes pass; no smoke, load, chaos, or experiment run was started.

<a id="core-89"></a>
### CORE-89 - Stabilize control transport recovery checks

_Date: 2026-11-20_

Keep the control consumer in its normal continuous `poll()` loop through ordinary disconnects,
broker restarts, and temporary poll or metadata failures. Remove periodic position/end-offset
validation and never replace a healthy consumer because a short external check timed out.
Real-Kafka qualification showed that Kafka client 3.4.0 does not discover a completely new broker
generation at the same address through polling alone, even after fifteen seconds. Retain one
minimal asynchronous topic-ID sentinel for that CORE-83 case only: unavailable checks have no
effect, while a confirmed new ID replaces stale control clients and reads the new log from its
beginning. Initial-tail positioning, same-generation cursor preservation, assignment deadlines,
session fallback, and terminal authentication/configuration behavior remain bounded.
Assignment and sentinel detection share the same generation-change path, including producer
replacement; temporary assignment metadata failures use bounded retry instead of terminating the
transport, and temporary poll failures cannot postpone deadline or completed-sentinel handling.
Focused tests cover transient poll and identity-check failures, delayed assignment, a brief real
connection loss without replay or client replacement, and complete real-Kafka data loss with a
fresh log deliberately grown beyond the old numeric cursor. The recovered donor warms a new
recipient without application restart. No load, smoke, or experiment run was started.

<a id="infra-323"></a>
### INFRA-323 - Add an autonomous warm-up Kafka image

_Date: 2026-11-16_

Package a pinned Apache Kafka broker and continuous topic reconciler in one optional container for
the internal lab. Create and verify the configured protocol-v6 control and destination topics with
one partition and replication factor one, expose freshness-based readiness, and restore missing
topics after complete broker-data loss without changing or deleting existing topics.
Supervise broker and reconciliation processes with bounded operations and signal-safe shutdown;
an unexpected exit of either process terminates the container. Integrate the shared image into
internal-lab build/import, deployment, evidence, and verified cleanup while keeping the main Kafka
and application cold-start path independent. A bounded initial readiness gate proceeds to cold
application startup when the optional transport remains unavailable.

Selectively adapt the broker, topic, deployment gate, cleanup, and lifecycle seams from archived
GLOBAL-4 commits `088231fa`, `e3fba567`, `4d05e072`, `ebcd6513`, and `dae8a517`.
Replace the archived sidecar-style provisioner with one autonomous image and continuous
reconciliation. Eight script tests, all 82 shared orchestration tests, and 36 focused internal-lab
tests pass. The pinned Docker image builds and its real-container lifecycle passes retained-data
restart, incompatible metadata, complete data loss, topic restoration, reconciler failure, and
separate internal/external listener routing. Topic lookup quotes the Kafka CLI regex and verifies
the returned name exactly, so similarly named topics cannot satisfy reconciliation. The standalone
Compose example also starts healthy and serves topic metadata through its published external port.
The complete 195-test internal-lab suite retains the same two report/notification assertion
failures and one helper-import error documented on the unchanged baseline. The exact internal-lab
qualification definition is prepared but no smoke, load, chaos, or experiment run was started.

<a id="infra-324"></a>
### INFRA-324 - Port and tune the GLOBAL-4 sequential scale-up warm-up experiment

_Date: 2026-11-16_

Port the GLOBAL-4 local 16k warm-up versus cold scale-up experiment without changing its workload,
resource, processing-profile, HPA, or one-pod-at-a-time scaling settings. Replace the
archived protocol-v1 configuration and transport provisioning with the GLOBAL-5 public DSL wiring,
protocol-v6 topics, and the autonomous INFRA-323 warm-up Kafka. Preserve audit, metrics, evidence,
and report collection, validate the materialized experiment, and install it into the internal lab.
Prepare the exact operator command but do not start the experiment as part of this task.

The port is based on GLOBAL-4 commit `fa8fa0a1`. It retains the two-target 16k workload, forty-minute
linear ramp, five-minute steady interval, tuned Serial GC profiles, resource requests, twelve main
topic partitions, steady mapping quota/ramp values, and HPA limit of one added pod per 180 seconds.
The archived zero initial quota is minimally adapted to `1`, the lowest value accepted by protocol
v6. Other protocol wiring changes are v6 topics, per-mapping quota properties, independent
control/destination connections, and the INFRA-323 autonomous transport. An explicit target-level
disable keeps the cold baseline cold even though the experiment provisions the optional transport.
The first operator run exposed the incompatible zero value and was cancelled during application
startup; no load target ran. The corrected experiment is validated and installed for a fresh run.

The follow-up diagnostic run temporarily omits the cold baseline and caps every mapping at 50
forwarded records per second while preserving the initial quota, interval, and two-minute ramp.
The warm-up target captures application-pod
traffic from minute 11 through minute 16 with `tcp port 9092`, bracketing the first recipient warm-up
observed near minute 12 in prior runs. Main Kafka uses TLS port 19092, so it is excluded from this
capture. The warm-up broker remains a separate pod placed with the application workload on the
application node. The earlier definition and branch history retain the cold target for later comparison.
The focused materialization regression and all 70 contract, definition, deployment-plan,
materialization, and planner tests pass.

Run `20261117T100534Z` exposed a packet-capture shutdown race: tcpdump's rotation deadline and an
outer timeout expired together, leaving only two seconds to close the capture before SIGKILL. The
required diagnostic therefore stopped an otherwise running experiment with status 137. The runner
now uses one duration owner, sends SIGINT at the requested end, allows a bounded 30-second savefile
flush, and uses one deterministic capture path. Fifteen diagnostic tests include a real subprocess
regression proving that an interrupt-aware capture closes successfully at its deadline. A second
run reproduced status 137 and isolated it to GNU timeout signalling its managed process group inside
the demo image. Foreground timeout mode now signals tcpdump alone; the exact image command completes
with status zero, a closed PCAP, and tcpdump's terminal packet statistics. The final capture lifecycle
uses tcpdump's own `-G`/`-W 1` timed rotation as the normal completion path. A foreground timeout at
duration plus sixty seconds remains only as a bounded watchdog for an idle filter, because tcpdump
checks its rotation deadline when a matching packet arrives.

Run `20261117T113344Z` then completed the full long target, including audit analysis, evidence
collection, and one successful 11.3 MiB packet capture. For faster quota tuning, the experiment now
uses the short GLOBAL-4 fourth-pod diagnostic from commit `fa8fa0a1`: three pods ramp to and hold
12k, a one-second step to 16k triggers the fourth pod, and the run holds 16k for eight minutes.
Four comparable targets exercise per-mapping profiles `1→50/120s`, flat `50/120s`, `10→100/120s`,
and `1→50/180s`. Every target logs JDK 21 `jit+compilation=debug`, captures warm-up Kafka traffic
from minute three through minute eight, and retains identical workload, HPA, processing, and Kafka
settings. The materialization regression verifies all four resolved quota profiles and JIT flags.

The first short run showed that the one-minute initial ramp left the three donors with startup/JIT
tail, while an `800m` request made the fourth-pod threshold only 2.04 effective CPU and scaled during
the 12k plateau. The tuned definition uses a three-minute ramp to 12k, five minutes of stabilization,
a ten-minute ramp to 14k, a two-minute maximum plateau, and one-minute cooldown. The first two runs
of that profile measured a stable 1.96–2.02 non-JIT CPU at 12k and 2.32–2.34 at 14k. The initial
`950m` request could not scale because its effective three-pod threshold, including 10% scale-up
tolerance, was 2.664 CPU. A `775m` request lowers it to 2.174 CPU: the measured series crossed it
3.5–4.25 minutes before the 14k plateau while retaining about 8% headroom over the stabilized 12k
signal. Packet capture brackets the expected scale-up and warm-up from minute 13 through minute 18.
The experiment file and identifier use `14k` so installed and collected evidence cannot be confused
with the earlier 16k definition.

<a id="infra-325"></a>
### INFRA-325 - Replace continuous warm-up topic reconciliation with one-shot bootstrap

_Date: 2026-11-16_

Run topic preparation once after each warm-up Kafka broker start instead of continuously launching
Kafka CLI processes beside the broker. Fetch topic metadata in one bounded operation, create only
missing one-partition topics, verify the final configuration, and then leave only the broker
running. Base readiness on successful bootstrap for the current container start plus a lightweight
broker liveness check that does not start a JVM. Clear bootstrap state on every start and shutdown.

Document that manual topic deletion while the broker remains alive is not repaired automatically;
an operator restarts the container to repeat bootstrap. Preserve automatic recovery for the required
case of broker and data loss followed by container recreation, together with bounded startup,
signal-safe shutdown, retained-data restart, incompatible-metadata diagnostics, and cold fallback.

Bootstrap now reads all topic metadata with one Kafka CLI invocation, creates only missing topics,
and performs one final metadata read when creation occurred. Its successful exit leaves the broker
as the only supervised child. Readiness uses the current-start marker, broker PID, and a bounded TCP
check of the internal listener without starting a JVM. Nine script tests, all 82 shared orchestration
tests, nine focused internal-lab tests, experiment validation, and the real Docker lifecycle pass.
The lifecycle covers retained records, an empty replacement volume, incompatible metadata, finished
bootstrap, independent listeners, and container termination after broker exit. No experiment run was
started by this task.

<a id="infra-326"></a>
### INFRA-326 - Compare quadratic warm-up with cold scale-up

_Date: 2026-11-17_

Add a focused two-target internal-lab experiment using the tuned 14k three-to-four-pod scale-up.
Compare the CORE-86 default quadratic ramp from 1 to 150 records per second for each mapping over
three minutes with an otherwise identical target where traffic warm-up is disabled. Retain the same
load profile, four-minute upper plateau, HPA, resources, processing profile, Kafka topology, JIT
logging, packet capture, audit, metrics, and evidence so the warm and cold transitions are directly
comparable. Validate and install the experiment without starting it automatically.

The focused experiment contains exactly two targets: the CORE-86 default quadratic ramp from 1 to
150 records per second on each of three mappings over 180 seconds, and a cold target with
`TRAFFIC_WARMUP_ENABLED=false`. Both retain the tuned 14k load, three-to-four-pod HPA transition,
`775m` application request, four-minute upper plateau, JIT logging, and five-minute port-9092 packet
capture. A materialization regression verifies both rendered deployments and also updates the stale
INFRA-324 single-target expectations. Canonical validation, the two focused materialization tests,
and all 84 shared experiment-orchestration tests pass. No experiment run was started.

<a id="demo-107"></a>
### DEMO-107 - Configure warm-up quota profiles

_Date: 2026-11-17_

Expose one CORE `quotaProfile` string for every demo warm-up mapping and pass it unchanged into the
public warm-up DSL. Keep the constant profile `10` as the demo default and allow experiments to
define holds, linear transitions, and instantaneous changes without changing application code. The
focused demo configuration test covers defaults and independent mapping profiles.

<a id="demo-108"></a>
### DEMO-108 - Configure warm-up forwarding producer batch size

_Date: 2026-11-18_

Expose the forwarding producer `batch.size` independently from the main load-generator producers.
Keep the Kafka default-compatible 16 KiB demo value and allow experiments to raise it without
changing application code. Preserve the independently configurable forwarding `linger.ms`.
The focused binding test covers both the default and an explicit 32 KiB override.

<a id="demo-109"></a>
### DEMO-109 - Configure Redis business-state retention

_Date: 2026-11-20_

Expose the demo Redis business-state TTL as `demo.redis.state-retention`, retaining the existing
ten-minute default. Apply the configured retention consistently to synchronous and coroutine writes
and reject values shorter than one second. Allow long, high-throughput experiments to choose a
smaller bounded working set without changing business handlers.
The focused store regression and complete `ckc-demo` test suite pass.

<a id="infra-327"></a>
### INFRA-327 - Compare 300/s staged and direct-linear warm-up profiles

_Date: 2026-11-17_

Compare two two-minute profiles ending at 300 records per second for every mapping: a gentle
`1→5` ramp followed by explicit `50` and `300` steps and holds, and a direct `1→300` linear ramp.
Measure only the fourth-pod transition from minute 14 through 20 and the final settled plateau from
minute 21 through 22; omit the uninteresting initial-three-pod window and packet capture. Use a
32 KiB forwarding producer batch with the existing 15 ms linger for both targets.
Materialization verifies both exact profiles, the two normalized measurement windows, the absence
of diagnostics, and the forwarding producer settings. All 84 shared experiment-orchestration tests
pass; no experiment was started automatically.

<a id="infra-328"></a>
### INFRA-328 - Add a previously successful linear warm-up control

_Date: 2026-11-18_

Add the earlier linear `1→100` over 180 seconds profile as a third target beside the staged-step and
direct-linear `1→300` profiles. Keep workload, HPA, measurement windows, forwarding producer, and
all other settings identical so the rerun can distinguish profile effects from run-to-run scale-up
timing. Record that the first staged run cold-fell back after its recipient completion outbox filled;
that result measures an implementation limit rather than the intended quota profile alone.
The focused three-target materialization regression and all 84 shared experiment-orchestration tests
pass. No experiment was started automatically.

<a id="infra-329"></a>
### INFRA-329 - Rerun the linear warm-up reference after parallel result delivery

_Date: 2026-11-18_

Prepare a focused fourth-pod scale-up experiment after CORE-87 using the previously successful
linear `1→100` quota profile over three minutes for every mapping. Keep the 14k workload, HPA,
fourth-pod measurement windows, 32 KiB forwarding batch, and 15 ms linger unchanged from the
profile comparison so the result remains directly comparable. Omit initial-pod windows and packet
capture; add additional quota profiles only after this reference run is understood.
The focused materialization regression and all 85 shared orchestration tests pass. The installed
internal lab contains the new experiment and rebuilt CORE-87 demo image; the experiment itself was
not started automatically.

<a id="infra-330"></a>
### INFRA-330 - Rerun staged warm-up with controller-hosted stubs

_Date: 2026-11-18_

Compare a cold start with the staged `1→5→50→300` profile, direct-linear `1→300` over two
minutes, a two-stage linear `1→100→300` profile over `60s+60s`, and the `1→100` three-minute
reference after CORE-87. Keep the 14k workload, measurement windows, forwarding-producer settings,
and controller-hosted HTTP stubs identical across targets. Raise the application CPU request from
`775m` to `950m` so the fourth pod starts later in the 12k-to-14k ramp instead of during the initial
12k stabilization plateau.
The focused materialization regression and all 22 deployment-plan tests pass. The installed internal
lab contains the cold target first and all four warm-up profiles with identical placement and resource
settings; no load experiment was started automatically.

<a id="infra-331"></a>
### INFRA-331 - Compare linear warm-up profiles at 20k

_Date: 2026-11-19_

Prepare a new internal-lab experiment that raises the application-node plateau from 14k to 20k after
moving HTTP stubs to the controller. Keep a cold fourth-pod start as the first baseline and compare it
with the two-stage `1→100→300` profile, direct-linear `1→300` over two minutes, and the `1→100`
three-minute reference. Remove the unsuccessful staged-step profile, use a `1200m` application CPU
request, and retain the common measurement windows and forwarding-producer settings.
The focused materialization regression and all 23 deployment-plan tests pass. The experiment is
installed in the internal lab with the cold baseline first, three linear warm-up targets, 20k producer
capacity, and `1200m` application requests; it was not started automatically.

<a id="infra-332"></a>
### INFRA-332 - Keep internal-lab stubs persistent and prewarmed

_Date: 2026-11-19_

Keep compatible internal-lab stub processes running across targets and experiments instead of
scaling them to zero with each application cleanup. Apply the complete requested settings before
every experiment, verify the effective configuration and its version through REST, and run a
bounded representative prewarm whenever the process identity changes. Preserve image identity,
process identity, effective settings, and configuration timestamps in evidence, while rejecting
concurrent experiments that could configure the shared stubs incompatibly.
The stable stub pod template no longer changes with target run IDs, application cleanup leaves the
dependency running, and each target verifies every ready process before starting applications. A
bounded prewarm exercises all three business endpoints only for previously unseen process IDs;
target evidence includes configuration, content version, process/image identity, timing, and rate.
Focused internal-lab, deployment-plan, result-bundle, and complete demo-stubs tests pass; no load
experiment was started automatically.

<a id="infra-333"></a>
### INFRA-333 - Prewarm the optional warm-up Kafka broker before readiness

_Date: 2026-11-19_

Run a bounded one-shot broker prewarm after protocol-topic bootstrap on every warm-up Kafka
container start. Exercise a dedicated temporary topic with producer and consumer clients already
running, a smooth two-minute rate profile, and explicit record, byte, inflight, and cleanup bounds.
Open readiness only after acknowledged records have been consumed, clients have stopped, and the
temporary topic has been deleted; preserve evidence describing achieved work and failures.
The pinned image now builds a small bounded Kafka client, removes stale primer topics after an
interrupted start, and records actual acknowledgements, reads, bytes, rate, duration, and failures.
The 15 script tests, 86 shared orchestration tests, 28 focused internal-lab tests, image build, and
short real-broker lifecycle qualification pass; no experiment or smoke workload was started.

<a id="infra-334"></a>
### INFRA-334 - Expose warm-up service threads in observability

_Date: 2026-11-19_

Classify `ckc-warmup-*` threads separately from business handlers and Kafka client threads in the
demo Thread Stats configuration. Update shared dashboards and their contract tests so the category
is clearly identified as protocol service overhead rather than the complete cost of warm-up.
Prepare an internal-lab comparison command for thread count, CPU, and processing p99 without
starting the experiment automatically.
The demo configuration now reports `warmup-protocol / service-executor` independently while the
generic category panels retain the separate `business` and `kafka` costs. The Thread Stats dashboard
documents this accounting boundary. Focused demo and dashboard tests pass; the complete internal-lab
suite still reports three unrelated existing failures in chaos-helper imports, report wording, and
Telegram wording. No smoke or experiment was started.

<a id="infra-335"></a>
### INFRA-335 - Compare sequential cold and warmed scale-up at 22k TPS

_Date: 2026-11-19_

Start each target with one application pod and let the hot-pod HPA add at most one pod per scaling
step until four pods are running. Ramp traffic from zero to 22k TPS over 25 minutes, hold the peak
for ten minutes, and cool down over ten minutes.
Compare only a cold baseline and the best two-stage linear warm-up candidate, extending its second
`100→300` quota phase from 60 to 90 seconds while retaining the 60-second `1→100` first phase.
Use three measurement windows for the 25-minute scale-up, ten-minute peak plateau, and ten-minute
cooldown. Schema validation, focused materialization, and all 86 shared orchestration tests pass;
no experiment was started automatically.
The first attempted run exposed that persistent stubs had no readiness probe and declared port
`8080` while listening on `8085`; rollout could therefore finish before the HTTP server bound its
socket. Their manifest now publishes `8085` and gates readiness with `/health`, eliminating the
preparation race without a fixed sleep.
The first load attempt showed that the lab could not sustain the 24k peak, so the qualified maximum
was reduced to 22k without changing the ramp, plateau, cooldown, or warm-up comparison.
The first 22k cold target reached the demo Redis three-GiB `maxmemory` limit during the peak plateau;
use the new configurable five-minute state retention for both comparison targets so dependency OOM
does not invalidate the warm-up measurement.
Schema validation, the focused materialization regression, and all 86 shared orchestration tests pass
with the five-minute override rendered identically for the cold and warm targets.

<a id="infra-336"></a>
### INFRA-336 - Repeat sequential scale-up at a stable 20k TPS peak

_Date: 2026-11-20_

Retain the 25-minute one-to-four-pod ramp, ten-minute plateau, ten-minute cooldown, cold baseline,
and two-stage `1→100→300/s` warm-up comparison from INFRA-335. Reduce the fixed workload peak and
producer capacities from 22k to 20k TPS so the plateau remains below the lab's saturation boundary
and the control-transport recovery fix can be evaluated without the unrelated high-load collapse.
Rename the experiment and labels consistently, validate materialization, and install the updated
definition without starting the experiment automatically.
The canonical definition validates for internal-lab, its focused materialization regression passes,
and all 86 shared experiment-orchestration tests pass before installation.

<a id="demo-113"></a>
### DEMO-113 - Distribute stub requests across pod endpoints

_Date: 2026-11-21_

Configure Armeria model clients to discover ready stub pod addresses through DNS and select an endpoint for each request.
Preserve ordinary URL behavior for local development and non-lab deployments.
Verify request distribution and client lifecycle without launching an experiment.

<a id="infra-350"></a>
### INFRA-350 - Expose logical headless stub services

_Date: 2026-11-21_

Create ETA, flavour, and registry headless services over the shared stub deployment.
Configure experiment application URLs and enable pod-aware Armeria routing.
Keep the existing stub ClusterIP service for health checks and port forwarding.
Verification: all 23 deployment-plan tests pass for internal-lab and AWS rendering.

<a id="demo-114"></a>
### DEMO-114 - Accept root-path stub URLs

_Date: 2026-11-21_

Allow a trailing slash in HTTP origin URLs while retaining validation against non-root paths.
Cover both accepted origin forms and reject path-bearing overrides.
Verification: both ModelStubEndpointGroupsTest cases pass.

<a id="infra-351"></a>
### INFRA-351 - Keep ClusterIP stub routing for JDK clients

_Date: 2026-11-21_

Select lab stub URL topology after all runtime HTTP-client overrides are resolved.
Use the existing ClusterIP address for active JDK profiles and headless services for Armeria.
Cover both synchronous and suspend profiles in deployment-plan tests.
Verification: all 24 deployment-plan tests pass.

<a id="infra-352"></a>
### INFRA-352 - Report warm-up and dedicated Kafka resources

_Date: 2026-11-21_

Show the dedicated warm-up Kafka broker in the shared Grafana dashboard and account
for its resources inside measurement windows and across the full target lifecycle.
Preserve resource and application warm-up evidence for offline reports.
Keep the application warm-up state separate from the dedicated broker configuration.
The internal-lab installation was updated and the shared PromQL budget was checked
against synthetic samples. Workload experiments are launched on operator request.
The report uses configured broker requests over each target's execution interval,
including preparation, and shows available Prometheus CPU and memory independently.
The full-target and common measurement-window tables each include the combined budget.

<a id="infra-353"></a>
### INFRA-353 - Scope dedicated Warmup Kafka to enabled targets

_Date: 2026-11-21_

Deploy the dedicated warm-up broker only when the target runs application warm-up.
Set the CPU request to 300m in the sequential 20k A/B experiment.
Remove any previous broker before preparing a cold target and record the rendered
deployment state for resource accounting. Updated internal-lab and validated both
target manifests and budgets without launching a workload experiment.

<a id="infra-354"></a>
### INFRA-354 - Align internal-lab test expectations

_Date: 2026-11-21_

Check the current ownership handoff label in audit reports and the generator
submission message for scheduled starts. Keep the audit counter and wait-time
assertions in place.
All 219 internal-lab unit tests passed.

<a id="infra-355"></a>
### INFRA-355 - Show Warmup Kafka in internal-lab topology

_Date: 2026-11-21_

Keep application deployment settings in the target configuration and show the
dedicated warm-up broker where it runs, with a visual cue for target availability.
The target table identifies broker availability. Mixed diagrams show a dashed broker card.
Validated the installed report generator against saved OptiLab data.
Passed 220 internal-lab and 97 AWS unit tests.

<a id="infra-356"></a>
### INFRA-356 - Show target warm-up settings in experiment reports

_Date: 2026-11-21_

Capture resolved application warm-up settings and show them in the target comparison.
Show the application setting independently of broker deployment and include quota profiles,
intervals, timeouts, and producer settings. Rebuilt the archived 20k A/B report on OptiLab.
Passed 220 internal-lab, 97 AWS, and 9 shared report unit tests.

<a id="infra-357"></a>
### INFRA-357 - Condense warm-up settings in experiment reports

_Date: 2026-11-21_

Show one target status row and one warm-up load profile row per topic.
Distinguish unsupported targets, disabled warm-up, main Kafka, and dedicated Kafka.
Updated OptiLab and rebuilt the saved 20k A/B report. Passed 326 unit tests.

<a id="infra-358"></a>
### INFRA-358 - Group matching topic warm-up profiles

_Date: 2026-11-21_

Show the warm-up profile once if it matches across topics within every target.
Place differing profiles after the other settings for each topic.
Rebuilt the OptiLab 20k A/B report and verified both layouts. Passed 326 unit tests.

<a id="infra-359"></a>
### INFRA-359 - Highlight target configuration differences

_Date: 2026-11-21_

Emphasize settings that differ across targets, including topic and shared settings.
Use bold text and a tinted background for differences in target and topic settings.
Rebuilt the 20k A/B report on OptiLab. Passed 326 unit tests.

<a id="infra-360"></a>
### INFRA-360 - Bold differing target values

_Date: 2026-11-21_

Limit emphasis to target value cells and use the standard table colors.
Rebuilt the OptiLab report and verified that only the CSS rule changed. Passed 220 internal-lab tests.

<a id="infra-361"></a>
### INFRA-361 - Compare sequential warm-up profiles

_Date: 2026-11-22_

Use the sequential 20k workload to isolate changes in the per-topic warm-up quota.
Compare scale-up latency and compiler CPU across five warm targets.
The reference starts at 1/s. Try 10/s and 25/s at the same 60s breakpoint,
then reach 100/s at 30s or 90s from 10/s. All targets reach 300/s at 150s.
In runs 20261120T175805Z and 20261121T091138Z, the three scale-out pods peaked
at ages 77–104s in the first six minutes (native-jit CPU, 1m rate sampled every 15s).
Compare per-topic post-warm-up latency, lag, delegated throughput and audit results.

<a id="infra-362"></a>
### INFRA-362 - Run internal-lab experiments sequentially

_Date: 2026-11-22_

Validate the complete ordered YAML list before starting the managed service.
Run each definition through the existing runner and preserve its result directory, exit code, and report.
Expose queue and target progress in the CLI and mark experiment boundaries in the service log.
Serialize cancellation with launch so pending entries retain null exit codes and run IDs.

<a id="infra-363"></a>
### INFRA-363 - Configure the internal-lab Redis address

_Date: 2026-11-22_

Add an optional Redis endpoint address to the local lab configuration.
Use it to route Redis over the dedicated USB link on OptiLab.
Reconcile the Kubernetes endpoint during lab updates, including changes to the address alone.
Verified 221 internal-lab tests and a Redis PING from optilab2 through the Kubernetes service.

<a id="infra-364"></a>
### INFRA-364 - Select chaos pods by creation order

_Date: 2026-11-22_

Add an optional one-based index for pod deletion and crash steps.
Capture the selected pod identity and impact time in chaos events.
Preserve random selection of Ready pods when no index is configured.
Cover index normalization, candidate ordering, and crash evidence in unit tests.

<a id="infra-365"></a>
### INFRA-365 - Define four warm-up chaos experiments

_Date: 2026-11-22_

Reuse the first INFRA-361 target's processing and warm-up settings with the same 20k workload and HPA disabled.
Time manual scale-ups from observed pod starts and schedule failures inside the expected warm-up windows.
Document the launch commands and manual evidence checks for each independent experiment.
Validate the four canonical definitions and their shared workload, infrastructure, and runtime settings.

<a id="core-96"></a>
### CORE-96 - Detect warm-up donor and control-path loss

_Date: 2026-11-23_

Negotiate donor probes using v6-compatible Kafka headers and send replies over a bounded queue.
Keep the configurable 10s deadline through graceful donor drain until each DonorClosed arrives.
Publish interruption before waiting for stalled Kafka sends, then join result and probe senders during cleanup.
Fence donor sessions closed by an abort and classify Kafka and CKC ACK timeouts consistently.
Resolve the bounded sender cleanup retry before committing a single terminal outcome after DonorClosed.
Keep timeout metrics on abort and preserve the recorded session interruption or terminal outcome when a participant stops.
Passed 345 core tests, 114 demo tests, and 33 Kafka warm-up integration tests.

<a id="core-97"></a>
### CORE-97 - Extract the optional warm-up module

_Date: 2026-11-23_

Move traffic warm-up and the v6 protocol into a single opt-in artifact.
Use core extension points for record admission, processing, partition ownership, and lifecycle.
Keep the base starter and Micrometer adapter independent of warm-up.
Verify the runtime classpaths, both demo modes, and the wire payloads against CORE-96.
Run the Micrometer-free Kafka scenarios from Gradle `check` and reuse gauge values when a metrics binding is reused.
Include warm-up sources in the internal-lab demo image fingerprint.

<a id="core-98"></a>
### CORE-98 - Bound concurrent donor delegations

_Date: 2026-11-23_

Share a configurable inflight limit across donor sessions and participant mappings.
Process records locally on saturation without consuming mapping quota.
Release capacity when each admitted delegation finishes, including local fallback.
Cover concurrent admission and recovery with controlled results and a Kafka DSL scenario.
Passed 141 warm-up unit tests, 37 Kafka integration tests, and 2 Kafka scenarios without Micrometer.

<a id="core-99"></a>
### CORE-99 - Coordinate warm-up broker drain

_Date: 2026-11-23_

Reconstruct current broker membership up to the first drain request and require a final acknowledgement from each expected context.
Fence warm-up admission, drain donor and recipient resources, and preserve the selected recipient outcome independently of main readiness.
Verify offsets, shutdown races, and reconnect to a new broker generation with Kafka integration tests.
Run the broker CLI from the existing warm-up JAR with an isolated classpath.
Passed the warm-up unit suite and seven targeted Kafka scenarios, including a killed participant, delayed ACKs, and a restart with the same log.

<a id="infra-366"></a>
### INFRA-366 - Package warm-up broker drain

_Date: 2026-11-23_

Stage the standalone CLI and verify the lifecycle topic keeps the complete current epoch.
Run lifecycle coordination before Kafka SIGTERM within the pod grace period.
Route fresh final-confirmation connections to the old pod's advertised address during deletion.
Capture separate optilab evidence for planned shutdown and abrupt Kafka loss.
Passed the demo, orchestrator, internal-lab, and supervisor unit suites and the built-image Kafka stop and restart test.
Automate the two qualification targets with the established scale-up schedule and capture the broker and EndpointSlice evidence at impact.
Enable coordinated shutdown in the four established warm-up chaos experiments with their existing schedules.
Read run-scoped Loki lifecycle and final-confirmation logs with server-side filtering before the result limit. Replay of both failed qualification targets from experiment 20261124T060027Z recovered two warming sessions at each scheduled stop.
Passed 245 internal-lab tests and validated the qualification launch command in dry-run mode. Live qualification remains pending.
Live experiment 20261127T134756Z passed planned shutdown. Abrupt recovery exceeded the fixed 210-second wait and published a new broker epoch about 16 seconds after the timeout.
Split the qualification into separate planned and abrupt experiments with top-level workload and chaos schedules. Both use a 360-second recovery timeout before the fourth pod may start.
Passed 94 orchestration tests and 245 internal-lab tests. Updated optilab and verified both installed chaos plans in dry-run mode.
Abrupt run 20261127T180246Z recovered within 360 seconds but a failed intermediate bootstrap replaced the previous container log. Verify the original Kafka exit and stopped epoch in run- and pod-scoped Loki logs.
Replayed the retained Loki query for the failed run and confirmed evidence for the original SIGKILL and the fresh epoch. Passed all 245 internal-lab tests.
Live abrupt run 20261127T183552Z passed. Loki confirmed the original SIGKILL and a fresh epoch on the same pod in about 229 seconds. The audit matched all 32,992,854 publications on the main topics with zero missing terminal outcomes, duplicates, or handler failures.

<a id="core-100"></a>
### CORE-100 - Deliver results during planned warm-up Kafka drain

_Date: 2026-11-24_

Fence donor admission at drain acceptance and keep recipient consumers and result senders running for admitted work.
Close cleanly as soon as every selected donor confirms completion, or send one fallback fence after the result senders stop.
Preserve accepted early results and resolve the remaining records through the source ownership check before confirming context cleanup.
Verify message races, per-record processing and control-topic order, and emergency cleanup after broker loss.
Passed 146 unit tests, 46 Kafka integration tests, and two scenarios without Micrometer.
After bounding an already pending terminal acknowledgement by the broker deadline, reran the unit suite and all four broker drain scenarios.
Bound forwarding ACK waits after the terminal fence even when an early result belongs to a cancelled delegation.
Apply the broker deadline to recipient sender cleanup after DonorClosed, including when drain starts during an existing ACK wait.
Passed 147 unit tests, 10 targeted Kafka integration tests, and two scenarios without Micrometer after the review fixes.
Correlate warm-up writes and results before the forwarding ACK via an optional Kafka header with unchanged v6 payloads.
Switch in-progress graceful and forced recipient consumer cleanup to the broker deadline when drain arrives.
Passed 149 unit tests, 49 Kafka integration tests, and two scenarios without Micrometer.
Reverified the unit suite and the interrupted recipient stop scenario after preserving non-cancellable cleanup of late preparation resources.
Reserve time for the donor to finish fallback and confirm cleanup when SessionEnded is lost.
Determine the recipient delivery outcome from outstanding results and stored transport errors when the flush window expires.
Passed 151 unit tests, 10 targeted Kafka integration tests, and two scenarios without Micrometer after the deadline fixes.
Record the delivery failure before awaiting sender cleanup so stopping a participant preserves the recipient session outcome.
Reproduced the lost reason with Kafka before the fix. Passed 151 unit tests, 11 targeted Kafka tests, and two scenarios without Micrometer afterward.

<a id="demo-115"></a>
### DEMO-115 - Wire the warm-up in-flight delegation limit

_Date: 2026-11-25_

Bind the demo deployment setting and pass it to the shared warm-up context.
Verified with Kafka that a saturated donor handles the next record locally while the first result is pending.
Passed six focused demo tests.

<a id="infra-367"></a>
### INFRA-367 - Limit in-flight delegations in the recipient-loss experiment

_Date: 2026-11-25_

Set the shared donor context limit to 200 for the existing optilab recipient-loss target.
Verified the generated demo Deployment receives the limit and the experiment differs only by this setting.

<a id="core-101"></a>
### CORE-101 - Stagger donor quota windows

_Date: 2026-11-25_

Part of [GLOBAL-5](#global-5). Assign repeating quota window phases to concurrent recipient sessions on one donor.
Keep mapping quotas independent and preserve the shared in-flight delegation limit.
Verify phase boundaries, skipped windows, phase reuse after cleanup, and the shared 300-record limit with controlled clocks.
Passed 158 unit tests, 50 Kafka scenarios plus a focused rerun of the updated two-recipient scenario, two scenarios without Micrometer, and the demo in-flight limit integration test.

<a id="infra-368"></a>
### INFRA-368 - Limit in-flight warm-up delegations

_Date: 2026-11-25_

Part of [GLOBAL-5](#global-5). Set the shared donor limit to 300 for experiment targets with traffic warm-up enabled.
Validated all 11 experiment definitions and enabled target environments; installed and verified their profiles on optilab.
The running experiment retains its original resolved configuration until a new run.

<a id="core-102"></a>
### CORE-102 - Remove the alternative donor data plane

_Date: 2026-11-25_

Part of [GLOBAL-5](#global-5). Migrate warm-up tests to the logical donor store and typed participant lanes used by the DSL.
Preserve admission, routing, drain, revoke, cancellation, session isolation, and retryable cleanup coverage.
Passed 46 focused unit tests and 14 Kafka integration scenarios. Reviewed in commit `2e8704f8`.

<a id="core-107"></a>
### CORE-107 - Clean up late donor lanes

_Date: 2026-11-25_

Part of [GLOBAL-5](#global-5). Deregister a lane when its donor preparation loses the cancellation race.
Preserve retryable resource cleanup and isolate a replacement lane from cleanup retries for the previous lane.
Passed all 40 focused unit tests. Reviewed in commit `d1a25af2`.

<a id="core-103"></a>
### CORE-103 - Extract the warm-up recipient attempt

_Date: 2026-11-25_

Part of [GLOBAL-5](#global-5). Move discovery, result delivery, interruption, terminal outcome, broker-drain deadlines, and retryable cleanup into the recipient attempt.
Keep participant registration, main runtimes, donor coordination, and shared resources in the context.
Compiled warm-up production and test sources, the Spring Boot starter, and demo.
Verified the recipient lifecycle with the CORE-104 run at `2ac3dc25`: 66 focused unit tests, 51 Kafka integration scenarios, and 2 scenarios without Micrometer passed.

<a id="core-104"></a>
### CORE-104 - Simplify control and broker lifecycle

_Date: 2026-11-26_

Part of [GLOBAL-5](#global-5). Make control read state and broker connection state explicit and name the donor and recipient session owners.
Preserve client replacement, protocol deadlines, callback failure handling, and resource ownership.
Compiled warm-up production and test sources, the Spring Boot starter, and demo.
Passed 66 focused unit tests, 51 Kafka integration scenarios, and 2 scenarios without Micrometer. Reviewed in commit `2ac3dc25`.

<a id="core-105"></a>
### CORE-105 - Define and document the warm-up public API

_Date: 2026-11-26_

Part of [GLOBAL-5](#global-5). Keep wire types internal and document the DSL, lifecycle, callbacks, and extension contracts.
Verify that the broker supervisor CLI remains independently runnable and that warm-up can run without Micrometer.
Passed 449 unit tests across the four library modules, 4 standalone broker CLI integration scenarios, and 2 scenarios without Micrometer. Demo compiles against the narrowed API.

<a id="core-106"></a>
### CORE-106 - Split warm-up test suites

_Date: 2026-11-26_

Part of [GLOBAL-5](#global-5). Group context integration and donor manager tests by lifecycle responsibility, sharing only setup and cleanup.
Discover scenarios without Micrometer by their existing JUnit tag.
Matched all 31 context and 27 donor manager methods and their tags against the original suites and verified their JUnit reports.
Passed 159 warm-up unit tests, 51 Kafka integration scenarios, and both tagged scenarios without Micrometer.

<a id="core-108"></a>
### CORE-108 - Restore offset tracker and Kafka test coverage

_Date: 2026-11-26_

Part of [GLOBAL-5](#global-5). Restore experimental tracker test compilation against the shared core fixtures.
Make the existing freshness-first Kafka scenario discoverable by JUnit.
Passed 31 experimental unit tests and 24 core Kafka integration scenarios, including the restored freshness-first scenario.

<a id="core-109"></a>
### CORE-109 - Reorganize warm-up implementation packages

_Date: 2026-11-26_

Part of [GLOBAL-5](#global-5). Move warm-up implementation files and component tests into donor, recipient, data plane, runtime, Kafka, and broker packages.
Keep public entry points, end-to-end scenarios, and shared test fixtures in the root packages.
Capture expected background exceptions in two control transport tests so they do not affect subsequent coroutine tests.
Matched the executed scenarios before and after the move. All 159 unit tests, 51 Kafka integration scenarios, and 2 scenarios without Micrometer passed. Demo and starter compiled.

<a id="core-110"></a>
### CORE-110 - Move the optional Micrometer adapter into core

_Date: 2026-11-26_

Part of [GLOBAL-5](#global-5). Move the adapter to `avh.ckc.core.metrics.micrometer` and remove the standalone artifact.
Keep Micrometer optional for core and warm-up. The Spring Boot starter keeps its runtime dependency.
Decide whether to bind warm-up metrics based on the presence of `MeterRegistry`, and verify the registry, prefix, and tags through a delegated consumer metrics wrapper.
Passed 565 tests with `./gradlew :ckc-core:test :ckc-warmup:test :ckc-spring-boot-starter:test :ckc-demo:test`.
Exclude Micrometer from the standard core Kafka integration test runtime and assert its absence while testing record processing.
Passed 238 unit tests and 24 Kafka scenarios in one `./gradlew :ckc-core:check` run.
Passed 51 scenarios with `:ckc-warmup:integrationTest` and two with `:ckc-warmup:integrationTestWithoutMicrometer`. Passed all 20 lab sync unit tests.

<a id="core-111"></a>
### CORE-111 - Configure warm-up in the Spring Boot starter

_Date: 2026-11-26_

Part of [GLOBAL-5](#global-5). Bind opt-in named contexts, independent Kafka connections, and typed participant mappings through the existing starter.
Publish lifecycle and confirmed forwarding events through Spring. Expose per-participant warm-up phase and main subscription readiness in Actuator.
Include starter sources in the demo image fingerprint and verify that a starter-only change invalidates it.
Verified 62 starter tests, including four Kafka scenarios across separate main, control, and destination brokers, and 116 demo tests with `./gradlew :ckc-spring-boot-starter:test :ckc-demo:test`.
Passed 21 lab sync unit tests with `python3 -m unittest discover -s demo/infra/internal-lab/tests -p update_lab_sync_test.py`.
Review fixes retain terminal readiness failures in Actuator, distinguish stop cancellation from terminal drain timeout, and preserve main readiness when a waiting event arrives late.
Passed 65 starter tests and 116 demo tests with the review fixes. Kafka regressions cover incomplete recipient cleanup under REPORT_ONLY, a named stop drain timeout under EXIT_PROCESS, and a normal stop during warming.
Passed 159 unit tests and 53 integration scenarios, including two without Micrometer, with `./gradlew :ckc-warmup:check`.

<a id="demo-116"></a>
### DEMO-116 - Enable warm-up in the Spring Boot demo profile

_Date: 2026-11-26_

Part of [GLOBAL-5](#global-5). Bind the three demo consumers to one starter-managed warm-up context.
Preserve the existing `TRAFFIC_WARMUP_*` settings for broker lifecycle, Kafka connections, quotas, and forwarding.
Share lifecycle and offset logs and recipient metrics across demo profiles. Keep CUSTOM metrics and audit successful remote source records and recipient discards.
Passed 119 demo tests, including binding, audit, and shared event coverage, with `./gradlew :ckc-demo:test :ckc-spring-boot-starter:test`. The 65 starter tests remained up-to-date.
Keep the custom audit binding active with CKC meters disabled. A Kafka integration test starts two demo applications and verifies one successful audit entry for each of the confirmed source and destination offsets and no CKC consumer meters.
Passed 120 demo tests after the review fix. The 65 starter tests remained up-to-date.
Preserve the custom audit binding after Spring binds `CKC_METRICS_ENABLED=false` from the system environment. The two-application Kafka test reproduced the missing source audit before the fix and passed with the revised binding.

<a id="infra-369"></a>
### INFRA-369 - Qualify Spring Boot starter warm-up with local scale-up

_Date: 2026-11-26_

Part of [GLOBAL-5](#global-5). Add a short controlled one-to-two pod experiment with evidence for all three starter mappings.
Enable the dedicated warm-up Kafka for the starter profile and keep the main Kafka on PLAINTEXT for qualification.
Require cold donor readiness, successful recipient readiness, and one-to-one audit matching for the forwarded offsets of all three participants.
Publish the proof with the report and evidence archives. Delivery totals count original Kafka records, and warm-up destination records are checked against the forwarding proof.
Passed 244 internal-lab tests, 162 shared tests, 35 audit and packet-analysis tests, and 97 AWS adapter tests. The scale-up executor also passed a dry run with the resolved scenario.
Updated optilab and verified the installed experiment, helpers, and dry-run behavior. The live scale-up remains a separate operator command.
Live run `20261126T180803Z` passed qualification with 600 order, 589 batch, and 587 cauldron forwarding pairs verified by the audit.
Match both starter and DSL consumer IDs in topic dashboards and report queries. Verified the corrected queries against the saved run and rebuilt its evidence bundle with the existing Prometheus data.
Add the Spring Boot port of the sequential 20k cold/warm comparison, retaining its workload, autoscaling, resource sizing, and quota profile. Use PLAINTEXT for main Kafka and omit the freshness cap in unordered telemetry mode.
Passed the 75 planner and contract tests and all 121 demo tests. The CLI dry-run validated the new experiment from the GLOBAL-5 worktree using the task checkout's entrypoint.
Run both 20k comparison targets with at-least-once key ordering for orders and batches and pending-record replacement by key for telemetry. Keep the telemetry age cutoff disabled.
Passed 94 orchestration tests and 244 internal-lab tests. Updated optilab and verified both rendered deployments from the installed experiment and the CLI dry run.

<a id="core-112"></a>
### CORE-112 - Honor the donor processing policy for remote warm-up discards

_Date: 2026-11-27_

Part of [GLOBAL-5](#global-5). Apply the source consumer's policy to discard outcomes returned by the warm-up recipient.
Use ownership-checked local fallback when the donor cannot accept a remote discard.
Freshness age discards use the original timestamp and the donor's configured age limit. Queue discards require the corresponding freshness mode.
Public DSL Kafka tests verify local handling and source commit, acceptance of a compatible age discard, and replay by the next owner after revocation.
Ran core and warm-up checks and starter and demo tests. Two existing integration scenarios failed in the concurrent run and passed in the single-worker rerun, which also passed all three new Kafka scenarios and the full demo suite.
Keep an incompatible discard local to its record and report it as a rejected remote discard. The concurrent Kafka regression reproduced duplicate local handling before the fix and now verifies remote success for the other record and a commit past both offsets.
After review, ran core and warm-up checks plus starter and demo tests. The broker-replacement scenario again hit TopicExistsException in the full warm-up suite and passed on its own. The remaining 54 Kafka warm-up scenarios and both scenarios without Micrometer passed.

<a id="core-113"></a>
### CORE-113 - Reject warm-up routes into main subscriptions

_Date: 2026-11-27_

Part of [GLOBAL-5](#global-5). Validate warm-up producer destinations against all main subscriptions in the context using Kafka cluster identity.
Resolve cluster IDs only when a destination topic name appears in a main subscription. A conflict or failed cluster identity lookup disables context warm-up before control starts and allows consumers to start cold.
Kafka integration scenarios cover the sender's own subscription, another participant's unmapped subscribed topic through different bootstrap lists, a successful append to an identically named topic on another cluster, and an unavailable cluster ID.
Passed 159 warm-up unit tests, 59 Kafka warm-up scenarios, two warm-up scenarios without Micrometer, and 65 starter tests. Core checks were up to date. One existing demo warm-up test timed out after incomplete_donor_coverage in the full run and passed on its own. The other 119 demo tests passed in the full run.
Keep subscription validation, control startup, and broker lifecycle startup owned by the context when one participant stops. A Kafka regression holds the cluster ID lookup through one participant's stop and verifies delegation from the surviving participant.
Keep cluster lookup warnings limited to the fallback reason, route, and exception type. A unit test verifies that provider details and the exception object are absent.
Review checks passed all 160 warm-up unit tests, 60 Kafka warm-up scenarios, both scenarios without Micrometer, all 65 starter tests, and all 120 demo tests. Core checks were up to date. Repeated the warm-up unit suite and the 14 Kafka startup, subscription validation, and participant lifecycle scenarios after the final shutdown cleanup adjustment.
Resolve a recipient attempt as participant_stopped if its workflow was cancelled before it could record an outcome. A deterministic test holds the first participant's startup observer while a second participant starts and stops, then verifies the surviving main runtime starts once and becomes ready.
The startup race regression reproduced an awaitReady timeout before the fix. After the fix, all 161 warm-up unit tests, 28 Kafka startup, lifecycle, routing, and broker recovery scenarios, two scenarios without Micrometer, and 65 starter tests passed.

<a id="core-114"></a>
### CORE-114 - Expose offset tracker window gauges

_Date: 2026-11-28_

Track marked offsets and the highest mark incrementally, with constant-time reads.
Expose `offsettracker.completed.ahead` and `offsettracker.hole.offsets` through the existing partition gauge lifecycle.
Keep the window gauges limited to at-least-once modes and roll back partial registrations on a registry error.
Document both gauges in Exported Metrics. Passed all 242 core unit tests, including the blocked frontier, both freshness-first assignments, a registration conflict and retry, Kafka offset gaps, metadata restore, and ring compaction.

<a id="infra-370"></a>
### INFRA-370 - Show the offset tracker window in CKC Runtime

_Date: 2026-11-28_

Added one CKC Runtime panel for the two CORE-114 gauges, summing each gauge across partitions for the selected consumer and pod grouping. Combined includes all selected pods; By pod keeps separate consumer and pod series.
Completed ahead includes marked positions beyond the processed frontier, including closed Kafka gaps; Holes counts unmarked positions up to the highest mark.
Verified dashboard generation for internal-lab and AWS, both PromQL queries in both grouping modes, and the provisioned panel in Grafana on optilab.
All 31 shared dashboard tests and 245 internal-lab unit tests passed.

<a id="infra-371"></a>
### INFRA-371 - Add audit-derived throughput, rolling E2E latency, and latency episodes to experiment reports

_Date: 2026-11-28_

Add reproducible per-topic and target-level published/processed second-by-second series from the audit's matched records.
Persist exact latency-SLA counts together with rolling p99/p99.9 points, coverage metadata, and topic/target latency episodes.
Preserve publication-window measurement semantics and support late successful completions after load publication ends.
Reuse the same report model for internal-lab and AWS, with graceful degradation for legacy summaries that lack raw audit data.
Focused analyzer and report tests pass. The full exact replay of the 25 November archive read 66,109,411 records in 27:34.59, reached 477,732 KiB RSS, and produced a 4.0 MiB YAML model.
Its control values match the saved summary: sequential-scale-up order traffic is 91 / 6,201,617 with p99 700 ms and maximum 30,408 ms.
An independent archive comparison selected a 5-second rolling window with a 1-second step and a 100-sample p99 minimum: it exposes the short batch/cauldron spike at seconds 538–542, while 15 and 30 seconds keep those p99 values below one second.
The original archive summary was not modified.
Preserve window audit evidence when Prometheus is unavailable. Project fractional windows by overlapping second buckets, clip observed bounds to the available data, and calculate episode peaks from the projected points.
Measure fractional p99 coverage by duration and merge topic E2E histograms into window totals, including late completions in the publication cohort.
Pre-merge checks passed 34 audit analyzer, 245 internal-lab, 97 AWS, and 9 shared report tests.

<a id="infra-372"></a>
### INFRA-372 - Render the experiment results timeline

_Date: 2026-11-28_

Place one SVG per target after the result highlights, with an observed elapsed-time axis and shared vertical scales.
Show 15-second trailing throughput averages over audit data, the last publication and drain duration, and per-topic rolling p99 with SLA markers.
Distinguish applied, recovered, failed, and unconfirmed chaos attempts. Preserve independently queried Prometheus series and collect internal-lab worker readiness alongside broker metrics.
Re-rendered both targets of the 28 November comparison from the saved model and checked the cold-target trough and catch-up at 760 pixels wide.
Passed 248 internal-lab, 97 AWS, and 20 shared report and packaging tests, including offline evidence links for both SVGs.
Restrict SVG cleanup to generator-owned filenames and use only each target's event journal for chaos markers in results. Passed 249 internal-lab, 97 AWS, and 20 shared report and packaging tests after review.

<a id="infra-373"></a>
### INFRA-373 - Restructure the experiment report

_Date: 2026-11-28_

Compare full-target outcomes, latency episodes, and reserved CPU in Highlights.
Place timelines, episode details, and compact window comparisons in reading order and verify portable evidence links.
Keep publication-cohort latency separate from completion-time episode duration, and compare only windows with matching names and boundaries.
Preserve detailed tables in a linked diagnostics report. Include the sanitized model and diagnostics in published reports and evidence, with relative audit-summary links in unpacked evidence.
Rendered the saved 28 November internal-lab model and checked relative links after unpacking a preview archive outside the checkout.
Passed 250 internal-lab, 97 AWS, and 67 shared report, packaging, and orchestration tests.
After review, derive missing topic guarantees from each target's resolved processing mode, show p99 coverage gaps per topic, and sanitize ZIP report models through the same exporter as evidence bundles.
The saved comparison shows zero order and batch violations, 177 warmup publications without a terminal outcome on cauldron, and 34 seconds without p99 per topic in the warmup scale-up window. Passed 251 internal-lab, 97 AWS, and 67 shared tests.
Simplify the report after review: keep E2E target counts and timeline markers, highlight lost messages, and show the application and Warmup Kafka reserved CPU in a separate budget section.
Show per-topic E2E target cards, compare freshness-first drop rates and reserved CPU with the baseline, and summarize main broker CPU pressure and Kafka network traffic.
Standardize small percentages and compare latency and network results with the baseline. Group per-role traffic volumes and bytes per message with totals.
Use all published messages for the Highlights drop rate, simplify zero issue counts, and show audit throughput ranges and topic results in each window and the full run.
Render separate measurement-window tables and remove the extra diagnostics document and evidence links from the report. Preserve the model, evidence bundle, and audit archive.
Before merge, passed 251 internal-lab, 97 AWS, and 156 shared report, orchestration, and result-bundle tests.

<a id="infra-374"></a>
### INFRA-374 - Compact the planned load diagram

_Date: 2026-11-30_

Reuse free rows for time intervals and event cards. Draw intervals from a dot to an arrow, and fit card labels at the rendered font sizes.
Frame the diagram using the topology style and verify it against the saved experiment model.
Verified the saved 28 November report at 760 pixels wide. The three measurement windows use two rows, and the SVG height drops from 676 to 610 with the framed legend.
Before merge, passed 252 internal-lab, 97 AWS, and 42 shared reporting and dashboard tests.

<a id="infra-375"></a>
### INFRA-375 - Organize the results timeline into panels

_Date: 2026-11-30_

Separate throughput and end-to-end latency visually while keeping the target's shared time axis.
Use the topology palette, place source badges after the metric names, and keep the shared time axis inside the latency panel.
Rendered both target timelines from the saved 28 November report and checked their typography and source badges at 760 px.
Passed 252 internal-lab, 97 AWS, and 20 shared report and finalization tests.
Place topic headings above wider latency plots. Scale p99 by topic and target, with the configured target as the upper axis bound when the series stays within it.
Use a 20-second throughput average, round minute labels, and align the series keys with the plot edges.
Before merge, passed 252 internal-lab, 97 AWS, and 51 shared report, dashboard, and finalization tests.

<a id="infra-376"></a>
### INFRA-376 - Indent the per-topic E2E breakdown

_Date: 2026-11-30_

Use indented, regular-weight topic labels under the aggregate E2E result in Highlights.
Restore the audit-based temporal freshness breakdown for topics with drops in each measurement window and in the full run.
Before merge, passed 252 internal-lab, 97 AWS, and 20 shared report and finalization tests.


<a id="infra-377"></a>
### INFRA-377 - Align the pod scale with peak throughput

_Date: 2026-11-30_

Align the last pod count before load falls from its peak with the maximum audit publication rate up to that point.
Keep integer pod ticks and enough headroom for the full observed series. Re-render the latest saved experiment.
Verified the latest saved run at the 35-minute cooldown boundary, where 8 and 11 ready pods align with the respective publication peaks.
Passed 253 internal-lab, 97 AWS, and 20 shared report and finalization tests.
Place the load-profile event legend below the main frame, aligned with its left edge.

<a id="infra-378"></a>
### INFRA-378 - Show adaptive p99 on low-traffic timelines

_Date: 2026-11-30_

Use the shortest usable 5-, 15-, or 30-second window for the timeline, with at least 100 valid completions.
Draw expanded-window values as dashed lines and show sample size and window length. Keep episode calculations on the fixed five-second distribution.
Verified 30-, 15-, and five-second points on a short audit replay, including missing-data gaps and unchanged episode counts.
Passed 35 audit, 252 internal-lab, 97 AWS, and 20 shared report and finalization tests.
Before merge, passed 35 audit, 253 internal-lab, 97 AWS, and 20 shared report and finalization tests alongside INFRA-377.

<a id="core-115"></a>
### CORE-115 - Audit freshness-first lifecycle discards

_Date: 2026-11-30_

Report `lifecycle_discard` only when a confirmed Kafka commit covers a freshness-first record abandoned during rebalance or runtime cleanup.
Emit handoff evidence for offsets eligible for replay and retain the old generation's commit frontier for late queue removals.
Cover accepted and unobserved stash records, interrupted retries, canceled handlers, terminal queue cleanup, and replay replacing a stale queued record.
Passed 247 core, 161 warm-up, 65 Spring Boot starter, 121 demo, and 35 audit analyzer tests.
After review, isolate commits, cancellation, and cleanup by poll-loop assignment. Audit the current queued record when the first send loses a race with a replacement and channel close. Distinguish actual buffer eviction from cancellation during worker handoff.
Passed 252 core and 161 warm-up tests, plus four Kafka integration tests for freshness-first and rebalance.
After the second review, exclude uninitialized partitions from commits and serialize queue mutation with revocation of the incoming record’s assignment.
Passed 255 core tests, 161 warm-up tests, and four Kafka integration tests.
After the third review, capture the evicted record’s assignment status during queue mutation and emit the selected audit outcome after releasing the queue lock.
Passed 257 core tests and four Kafka integration tests. The 161 warm-up tests remained up-to-date.

<a id="core-116"></a>
### CORE-116 - Persist progress behind an open offset gap

_Date: 2026-12-01_

Count first-time record completions across the poll loop and commit updated tracker metadata even when the Kafka offset stays fixed.
Confirm only the submitted snapshot and preserve previously saved metadata when a replacement exceeds Kafka's size limit.
Passed 258 core, 161 warm-up, 65 Spring Boot starter, and three Kafka metadata integration tests.
Published 13,500 records to one Kafka partition at 1,000 per second and killed the consumer while record 10,000 was still in progress.
Kafka stored two snapshots at offset 9999 covering 36 and 1,038 completed records. Recovery reached offset 13500 with zero missing records, zero repeats from the saved snapshot, and 155 repeats among completions outside it.
After review, distinguish the initial read position from a confirmed Kafka offset. If the first snapshot is oversized, submit the safe offset without metadata and retry on the next interval or within the final commit deadline.
Document when an oversized candidate leaves the previously saved metadata available for recovery.
Passed 260 core, 161 warm-up, 65 Spring Boot starter, and three Kafka metadata integration tests after review.
After the second review, check the broker's saved position before sending an offset without metadata for an oversized snapshot. Preserve the broker's snapshot when a prior commit succeeded but its response timed out.
Record one metadata metric event per encoding, including when a prepared request is sent more than once.
Passed 261 core, 161 warm-up, 65 Spring Boot starter, and three Kafka metadata integration tests after the second review.
After the third review, defer only offsets that require a failed broker lookup and submit the other prepared snapshots. During handoff, retry the deferred positions within the deadline and report failure if any required position remains unresolved.
Passed 263 core, 161 warm-up, 65 Spring Boot starter, and three Kafka metadata integration tests.

<a id="infra-379"></a>
### INFRA-379 - Restore the controller CPU policy before audit analysis

_Date: 2026-12-01_

Apply the dedicated worker CPU policy at host setup and boot. Scope the controller CPU policy to the warm-up, load, and drain for each experiment.
Restore the controller before audit analysis and after failure or cancellation. Reuse the same policy cycle in each queued experiment.
Keep the system CPU policy by default in single-host labs.
Passed 254 internal-lab unit tests, systemd unit verification, and acquisition, restoration, and repeated release checks against simulated sysfs. Live OptiLab acceptance is pending.
After review, require the worker CPU service before k3s-agent can start. Keep a failed controller restoration in cancellation metadata and show the final retry outcome in managed status.
Passed 259 unit tests. Verified the systemd dependency with temporary services and a failed restoration followed by a retry against simulated sysfs.
After the second review, retry controller restoration when cancellation ends without confirmation, including when the runner cannot write its result. Passed 260 internal-lab unit tests.

<a id="infra-380"></a>
### INFRA-380 - Run the single-host internal lab from a checkout

_Date: 2026-12-01_

Use the controller checkout as the source for experiment definitions and runtime assets. Keep generated state and results under the checkout.
Start the user service locally without an operator SSH key. Route the shared runner through the same managed launch path for checkout labs.
Resolve Thread Stats 0.1.0 from Maven Central for the demo starter and Kafka agent. Built the demo and verified the downloaded artifacts with empty Gradle and Maven caches.
Passed 262 internal-lab, 167 shared-infrastructure, and 121 demo unit tests. Verified local startup, live YAML lookup, and status and log retrieval with a temporary user service and stubbed workload.
Clean Ubuntu bootstrap and the live smoke experiment remain pending.
After review, install ACL tooling on the controller, resolve shared Python imports through checkout links, bind-mount Grafana provider directories directly, and invoke the Telegram sender with Python.
Passed 265 internal-lab tests. Verified Kafka TLS preparation from a clean Ubuntu container, the provisioned dashboard through the Grafana API, and result export through checkout links with an empty PYTHONPATH.

<a id="infra-381"></a>
### INFRA-381 - Publish changed internal-lab images to the local registry

_Date: 2026-12-02_

Publish checkout images to a persistent local registry and use immutable digests in workload manifests.
Reuse per-image source inputs and fingerprint the packed files, pinned base images, build platform, and resolved system package versions.
Reject staged, unstaged, and untracked checkout changes before building or starting an experiment, including when reusing published images.
Record image provenance only after a successful push and registry digest lookup. Keep prior records for unchanged images and safe retries.
Passed 270 internal-lab and 167 shared tests. Verified Docker build, push, restart, digest pull, an injected push failure, and apt and apk version pinning in isolated containers. Live k3s pull and smoke acceptance remain pending.
After review, preserve successful pushes in build history and atomically activate the full image set. Reuse verified publications when retrying a failed update.
Persist Docker and k3s restart markers before configuration writes. Hash build inputs in blocks so Ubuntu 22.04 keeps the same fingerprints.
Passed 272 internal-lab tests. Verified the fingerprint on Ubuntu 22.04 with Python 3.10 and confirmed the requested manifest digest in an isolated k3s node's CRI after retrying interrupted registry configuration.

<a id="infra-382"></a>
### INFRA-382 - Record internal-lab run provenance

_Date: 2026-12-02_

Record the checkout revision and resolved definitions for each accepted experiment, and retain published image and Kubernetes runtime identities with the result.
Reject queued work when the checkout revision changes before launch, and preserve the accepted source and definitions with the result.
Observe Kubernetes image IDs throughout each target and associate the recorded workload images with their published builds. Render experiment and build commits in the shared report and retain full identities in the evidence archive.
Passed 274 internal-lab and 167 shared tests. On an isolated k3s node, verified that the observer recorded the same digest from a running pod that the registry published. OptiLab smoke acceptance remains pending.
After review, include already-running shared stubs in Kubernetes image provenance. Preserve the runner's early checkout rejection in queue status with the expected and actual SHA.
Passed 276 internal-lab and 167 shared tests. On an isolated k3s node, verified that initial collection captured the image ID of a pod already running with the shared stubs labels.
After the second review, install the queue service and its Git checks outside the mutable checkout. Require systemd to use that entry point before accepting a request and preserve rejection details for older status commands.
Passed 277 internal-lab and 167 shared tests. After accepting a request in a temporary checkout, switched all tracked files to a1fcc282 and ran the installed entry point through user systemd. The queue rejected the request before the runner and both status formats showed the two full SHAs.
After the third review, allow status and stop through the previous checkout entry point while an existing queue is active. Require lab up before starting a new queue if the installed service is missing. Passed 278 internal-lab tests.

<a id="infra-383"></a>
### INFRA-383 - Add a worker to an existing checkout lab

_Date: 2026-12-02_

Extend the checkout setup wizard to join a worker to the existing cluster and publish the topology after registry pull verification.
Prepare the worker over SSH with an HTTP registry mirror, controller-sourced chrony, and an independent boot-time CPU policy. Apply only peer-related changes on the existing controller.
Keep pending worker setup resumable, prevent experiment starts during the transition, and preserve earlier results. Verify the added node and a pinned registry image on that node before switching topology.
Passed 280 internal-lab and 167 shared tests. On an isolated two-node k3s cluster, verified worker readiness, probe placement, and the registry digest in CRI. Checked retry of the Flannel restart with stubbed systemd. Full Ubuntu bootstrap and OptiLab smoke remain pending.
After review, preserve LAN worker access in chrony on controller bootstrap and pin the worker installer to the controller's k3s release. Allow lab up to repair registry images during pending setup, while continuing to block experiment starts.
Passed 282 internal-lab tests. Verified the LAN bootstrap and installer arguments with service stubs in Ubuntu. Deleted a manifest from a temporary registry and verified that lab up republished only the missing image and lab setup resumed with the saved request.
After the second review, retry the controller's pending Flannel restart before asking the API for the k3s version. Passed 283 internal-lab and 167 shared tests. Reproduced a failed restart and successful retry with stubbed systemd in Ubuntu.

<a id="infra-384"></a>
### INFRA-384 - Capture internal-lab hardware outside experiment runs

_Date: 2026-12-02_

Capture controller and worker hardware and link details during setup and explicit refresh. Preserve the snapshot used by each experiment and keep workload placement and runtime telemetry tied to the run.
Validate the direct link and dedicated worker CPU policy at capture. Record live clock and CPU data through node-exporter and actual pod placement through Kubernetes, with no worker SSH during experiments.
Passed 281 internal-lab and 167 shared tests. Verified the refresh CLI in temporary state and exercised the live clock and CPU query against an isolated Prometheus and node-exporter. The two-node OptiLab smoke remains pending.
After review, export the clock and CPU time series for the target window, retry unresolved generator placement, and retain live hardware collection for installed v1 labs. Require both bounds of each pinned CPU policy and confirmed carrier at both ends of a direct link when saving a snapshot.
Passed 284 internal-lab and 168 shared tests. Exported time series with changing worker values from an isolated Prometheus and verified both samples of all three metrics after extracting the evidence archive.
After the second review, restore runtime CPU governors for both hosts in installed v1 lab metadata. The regression test verifies local and SSH collection, and both test suites passed again.

<a id="infra-385"></a>
### INFRA-385 - Fix lab CLI startup on a clean Ubuntu checkout

_Date: 2026-12-02_

Restore compatibility with Ubuntu's system Python and make CLI help available before lab setup.
Render Kafka limits using Python 3.10-compatible f-strings and normalize UTC timestamps in the broker drain check.
Test help without PyYAML, and keep the result-bundle test mocks compatible with Python 3.10.

<a id="infra-386"></a>
### INFRA-386 - Fix Kafka Thread Stats startup with the Maven Central agent

_Date: 2026-12-02_

Use the released Thread Stats agent's grouping properties for internal-lab Kafka.
Reload the bind-mounted agent configuration during base deployment for both Kafka topologies and show recent agent diagnostics if the metrics endpoint fails.
Verified the published 0.1.0 JAR with Kafka 4.3.1 in isolated containers. The existing single broker recovered after restart, and all three cluster brokers exposed Kafka thread groups. Passed 285 internal-lab tests.

<a id="infra-387"></a>
### INFRA-387 - Configure kubectl for the checkout lab operator

_Date: 2026-12-02_

Make the operator's private checkout kubeconfig the fallback for interactive Bash after lab setup.
Keep an explicit KUBECONFIG and the operator's existing default configuration. Repeated setup installs the shell hook once.
Passed 286 internal-lab tests. Verified both kubectl entry points read a temporary checkout kubeconfig as the non-root operator.

<a id="infra-388"></a>
### INFRA-388 - Wait for Linux CPU policy changes

_Date: 2026-12-02_

Verify both CPU limits and the governor after the kernel applies the policy during acquisition and restoration.
Keep the worker agent blocked if exact values do not settle, and report expected and actual policy values. Passed 287 internal-lab tests, including delayed and permanently mismatched readback.

<a id="infra-389"></a>
### INFRA-389 - Use registry bindings in checkout target preparation

_Date: 2026-12-02_

Use published image bindings on the checkout path and keep the import fingerprint check for installed v1 labs.
Verified all five published digests in the OptiLab registry. Passed 288 internal-lab tests, including target preparation in checkout and v1 layouts.

<a id="infra-390"></a>
### INFRA-390 - Prepare the hourly AWS 50k warm-up qualification

_Date: 2026-12-02_

Run two targets in one AWS session. Start Spring on three `kafka.m7g.xlarge` brokers, then recreate MSK with three `kafka.t3.small` brokers for CKC.
Create four single-partition CKC traffic warm-up topics on the primary T3 cluster through the existing Kafka reset.
The 23 October archive recorded 48,040 msg/s for Spring and 49,999 msg/s for CKC during the plateau. The Spring shortfall was concentrated in fleet telemetry, and the producer logs reported no send failures.
Increase the telemetry producer pool from one to two for Spring only. Verify the CKC workload matches the archived resolved test and keep all CKC target settings outside warm-up.
Show the observed MSK broker type in each target column of the shared report. Cost Explorer evidence remains scoped to the AWS session.
The definition, 97 AWS tests, 96 shared orchestration tests, and 288 internal-lab tests passed. No workload was launched.

<a id="infra-391"></a>
### INFRA-391 - Split the AWS Spring baseline load generator

_Date: 2026-12-02_

The 2 December Spring baseline averaged about 44.8k acknowledged messages/s on the plateau. Fleet telemetry dropped from 9.0k to 2.7k/s even with two producers. Kafka reported no producer buffer waits, throttling, retries, or send failures.
Spring now runs two indexed load-generator pods at 25k TPS each with two dispatcher threads per pod. Keep 100 workers per shard to halve the planned rate and simulated state growth per worker. The two pods still generate one fleet of 10,000 keys and run on the existing support node.
Keep CKC and the MSK configurations as before. Both the 97 AWS tests and 96 shared orchestration tests passed. The new publication rate still needs a live run.

<a id="infra-392"></a>
### INFRA-392 - Scale AWS CKC using Thread Stats

_Date: 2026-12-02_

Use one KEDA Prometheus AverageValue trigger on deployment-wide Thread Stats CPU, excluding `native-jit`, with a target of 85% of CPU request and 1–6 replicas.
Average the summed 30-second CPU rates over one minute. Show the Thread Stats strategy in the comparison report.
Keep the five-minute scale-down stabilization window.
The archived AWS scrape has the `native-jit` group. The autoscaling change passed 481 unit tests, and experiment validation and 99 tests passed after lowering the replica cap. No workload was launched.

<a id="infra-393"></a>
### INFRA-393 - Export shared AWS stub logs

_Date: 2026-12-02_

Query the shared `ckc-demo-stubs` stream alongside the target's Loki stream and retain the original labels and timestamps.
Include stub startup history from the session start in the first chunk, so later targets can reuse quiet stub pods and still preserve their logs.
Keep the required Loki application check. Passed 98 AWS tests, Bash syntax, and Python compilation. No workload was launched.

<a id="infra-394"></a>
### INFRA-394 - Prepare the short AWS CKC CPU HPA test

_Date: 2026-12-03_

Add a CKC-only AWS test with the existing 25-minute ramp to 50k and a five-minute steady window, followed by immediate publication stop and normal evidence collection.
Use native CPU HPA with 1–6 pods and a five-minute scale-down window. Lower its CPU target from 85% to 65% after the first run.
Retain the 150-second traffic warm-up on three `kafka.t3.small` brokers with 300 simultaneous delegations per donor and 500 processing workers per topic per pod.
Start after preparation without UTC-hour alignment. Passed 98 AWS and 97 shared orchestration tests. No AWS run was launched.
The tuned configuration passed validation and the focused HPA and warm-up manifest test.

<a id="infra-395"></a>
### INFRA-395 - Preserve historical metrics during evidence restore

_Date: 2026-12-03_

Set 100-year retention on the VictoriaMetrics and Prometheus instances that open archived evidence.
Apply the same retention to the temporary local VictoriaMetrics instance used for AWS report generation, including recovery from native chunks.
Verified that VictoriaMetrics keeps a year-old sample across restart and Prometheus keeps a year-old TSDB block alongside current data. Passed 52 result-bundle and 98 AWS tests.

<a id="infra-396"></a>
### INFRA-396 - Support a dedicated ARM warm-up Kafka broker in AWS

_Date: 2026-12-03_

Add an opt-in EKS ARM node group and deploy the shared warm-up broker there.
Keep workload topics on MSK and require the dedicated broker to finish its startup warm-up before measurement.
Preserve scheduling, utilization, cost, and cleanup evidence for the dedicated node.
Validated the ARM64 image, both Terraform configurations with a mock provider, and the AWS and internal-lab unit suites. Live AWS acceptance remains for review.
Review fixes select the single-AZ gp3 price by usage type, preserve cost and cleanup independently on early failures, and verify broker telemetry coverage independently of workload status.
Incomplete runs retain the available target snapshot and Grafana dashboard. Broker telemetry coverage requires a verifiable first container start.
Retry an empty Kubernetes pod response once after broker rollout so a transient read failure does not invalidate complete metrics.

<a id="infra-397"></a>
### INFRA-397 - Compare AWS warm-up broker placement at 50k

_Date: 2026-12-04_

Use completed control session `s-20261203-141332-9d5fce`.
Run one CKC target with dedicated ARM warm-up Kafka, a 50-minute ramp, a 10-minute 50k plateau, and 60% CPU HPA.
Compare broker credit consumption, replica readiness, throughput and SLA, audit results, and estimated infrastructure cost. Record differences in phase duration and CPU HPA.
Prepared and materialized the candidate against the archived control. Generated the control report with source CloudWatch timestamps, CloudTrail working-node lifetimes, and refreshed Cost Explorer data.
Session `s-20261204-072308-c0916e` stopped before workload deployment on an annotation incompatible with the runner's Python 3.9. Session-tagged cleanup passed and the runner import was corrected.
Session `s-20261204-083400-975e5c` completed the workload and cleanup. The final export failed on a nanosecond log timestamp under Python 3.9. Preserve raw runner artifacts before dashboard preparation and parse log timestamps at nanosecond precision. Streaming audit, metrics, and Loki logs survived locally.
Recovered the audit, metrics, dashboard, and comparison. The candidate sustained 50,002 publications/s with zero missing terminal records and plateau p99 below 2 s for all three topics.
The dedicated node and disk cost an estimated $0.038 for their full lifetime. MSK finished with 8.67–13.66 credits per broker versus 0.42–7.44 in the control. Keep the dedicated broker as a candidate for the two-peak test. Ramp length and HPA differ between these runs.
Exact candidate application-node termination times, original Kubernetes pod creation timestamps, and the final candidate Cost Explorer charge were unavailable during closeout.

<a id="infra-398"></a>
### INFRA-398 - Prepare an AWS Spring and CKC autoscaling shakedown at 50k

_Date: 2026-12-05_

Use the 50-minute ramp and 10-minute plateau. Calibrate per-topic Spring Kafka lag thresholds from the previous AWS run and restore CKC Thread Stats autoscaling excluding native JIT.
The control is `s-20261202-205956-03bd3a`. At first scrape the second order, batch, and telemetry pods saw about 626, 396, and 365 acknowledged records/s for their respective topics.
Use Kafka lag thresholds of 5,000, 5,000, and 2,500 records for order, batch, and telemetry. Three consecutive archived lag samples above four times these thresholds corresponded to approximately 7,311, 7,324, and 6,680 acknowledged records/s for the respective topics. This estimates the fifth replica signal under the historical workload.
Keep the Spring scale-down policy and restore CKC's 65% Thread Stats trigger (552.5m per replica). CKC retains dedicated ARM warm-up Kafka.
Carry forward the Python 3.9 import and nanosecond timestamp fixes and preserve raw runner files before dashboard preparation.
Include pod health in the evidence bundle for both targets.

<a id="core-117"></a>
### CORE-117 - Skip or complete warm-up when a main consumer group is overloaded

_Date: 2026-12-05_

Detect sustained local work-queue pressure and share expiring overload signals per main Kafka consumer group.
Check overload before discovery and complete active warm-up through the existing delegation drain protocol.
Measure the overload decision and time to the first main partition assignment, and assess the December 4 and 5 archives for a possible earlier CPU and traffic signal.
Complete control replay before dispatching live commands and reset replay on topic recreation. Retry unresolved cluster IDs as soon as control is ready, retain recent reports until the cluster is verified, and let overload interrupt broker admission and the participant startup wait.

Archive replay used the CKC targets from `s-20261204-083400-975e5c` and `s-20261205-104747-d86e04`. Use the mean 30-second Thread Stats CPU rate excluding `native-jit` for pods already at `MAIN_READY`. Combine CPU above 552.5m with the 60-second rate of acknowledged Kafka publications at least 5% above its value one minute earlier. Require three consecutive observations 15 seconds apart. Evaluate at five-second intervals during each logged warm-up.
On December 5, the rule would have triggered for the third pod at 13:12:55 UTC, about 3s into warming and 117s before the first archived 80% queue sample at 13:14:51.813. It would have triggered in all ten warm-ups across both days, including all seven whose observed per-topic p99 stayed at or below 2s through assignment. Raising the CPU threshold by 20% to 663m gave the same early signal for the third pod and triggered nine of ten warm-ups, including six of the seven within SLA. December 4's native HPA CPU metric and 510m target also triggered all five of that day's warm-ups. Keep the queue detector as the runtime policy.
The third pod first received real partitions at 13:15:28.121 UTC, 36.3s after the first archived 80% sample. The fourth started warming at 13:15:30.956 and first received real partitions at 13:18:07.652. A one-second VictoriaMetrics query using a 15-second histogram rate over 13:14:30–13:16:40 found 64s above 2s on at least one main topic and a 21.6s order p99 peak. The Grafana reference peak was 20.4s. Compare candidate and control using the same histogram and step settings.
The library changes passed the normal, skip, early drain, and control recovery checks. A comparable AWS load run is pending. For a direct replay use the CKC target of `demo/infra/experiments/aws-spring-ckc-autoscaling-50k-shakedown.yaml` and its full ramp. Compare first non-empty assignment timestamps per pod, peak order p99, and the union of per-topic SLA breach seconds during the corresponding overload episode. Verify the audit and `cleanup-report.json` before accepting the result.

<a id="infra-399"></a>
### INFRA-399 - Compare CKC autoscaling at 55% and 75% Thread Stats CPU on AWS

_Date: 2026-12-05_

Use the December 5 CKC target and AWS lab from INFRA-398. Keep the five ramp endpoints, use six-minute ramp segments, and hold 50k records/s for ten minutes.
Compare two CKC targets with KEDA Thread Stats CPU excluding native JIT. Set the thresholds to 55% and 75% of the 850m CPU request (467.5m and 637.5m). Both retain one to six replicas and the dedicated ARM warm-up broker.
Both targets ran CORE-117 in session `s-20261205-212737-a1324f`. The comparison report is available and the cleanup report found no remaining session resources. Batch messages exceeded the 2s E2E target 5.776% of the time at 55% and 12.483% at 75%.

<a id="core-118"></a>
### CORE-118 - Drive warm-up from main-consumer backpressure pauses

_Date: 2026-12-06_

Observe backpressure on the main poll loops and apply a one-time startup period from the first non-empty partition assignment.
Retain an overload signal while any backpressure pause persists or the minimum window since the last qualifying pause is open. Reuse CORE-117 group signaling and orderly recipient completion.
If cluster ID resolution finishes after a resumed pause's hold expires, publish no overload for that episode.

The December 4 archive shows the first assignments for `psfnz` at 09:57:40.123–.126 UTC and matching increments of five pauses and five resumes by the 09:57:51.180 scrape. The December 5 INFRA-399 archive at CPU 55% shows the first nearby order pause for the already-running `8wrr5` in the interval (22:36:19.483, 22:36:34.483] UTC. CORE-117 decided at 22:37:44.453 and the first recipient partitions were assigned at 22:37:50.995. The scrape brackets the pause about 70–85s before the decision.
Use `aws-ckc-cpu-60-50k-40m.yaml` for the candidate. Keep the 2,400-second load profile from INFRA-399, use one CKC target at 60% Thread Stats CPU (510m), and provision three `kafka.t3.small` main MSK brokers plus the dedicated `t4g.small` warm-up node. A like-for-like comparison requires a CORE-117 control using this sizing and CPU target.
For archive context, session `s-20261205-212737-a1324f` used larger main MSK brokers and CPU targets of 55% and 75%. With a 1s step and `histogram_quantile(0.99, sum by (topic, le) (rate(demo_ckc_record_end_to_end_duration_seconds_bucket[15s])))` for the three main topics and demo pods, order and batch hit the 30s histogram ceiling in both targets. At least one topic exceeded 2s for 284 sampled seconds at 55% and 435 at 75%. Compare pause, decision, and first-assignment timestamps independently of the scrape interval in the candidate.
Candidate session `s-20261206-073320-f05acf` completed and cleanup found no remaining resources. One replica skipped warm-up and four ended it early. The early decisions took 15–77ms from pause and first partition assignments took 4.5–5.7s. The skipped replica first received partitions 12.0s after the reported pause. Audit found zero missing terminal records and zero duplicate processed records. With the same histogram formula, peak order and batch p99 were 19.8s and 19.3s, with 198 sampled seconds above 2s on at least one topic. The matched CORE-117 control remains pending.

<a id="infra-400"></a>
### INFRA-400 - Document and pin Evidence Bundle restore images

_Date: 2026-12-07_

Document what the offline restore launches, exposes, and mounts.
Pin the public restore images to their Docker Hub manifest digests.
Verified the shared Evidence Bundle tests and the internal-lab and AWS unit suites.

<a id="doc-12"></a>
### DOC-12 - Create the public experiment registry

_Date: 2026-12-07_

Add a topic-based registry with two columns, run metadata badges, and per-archive SHA-256 values.
Use relative Markdown links to the stable experiment page and its report.
Verified the sample registry entry and doc-to-experiment links with a strict MkDocs build.

<a id="infra-401"></a>
### INFRA-401 - Build a native Loki evidence snapshot

_Date: 2026-12-07_

Build Loki chunks and their TSDB index from sanitized experiment logs during evidence finalization.
Mount the prepared Loki storage when starting the offline dashboard and retain JSONL import for legacy bundles.
Verified queries from an extracted archive with real Loki containers and ran the shared bundle, internal-lab, and AWS unit suites.

<a id="infra-402"></a>
### INFRA-402 - Fix AWS report topology and warm-up Kafka attribution

_Date: 2026-12-07_

Stack AWS support workloads vertically and show the dedicated warm-up broker for the targets that use it.
Prefer the deployment recorded in target run metadata when resolving warm-up traffic and broker configuration.
Show Alloy and Kafka exporter without cards and give the warm-up workloads their own EKS group with node sizing, broker version from logs, and pod resources.
Route the application arrow to the warm-up broker card and use dashed styling when only some targets use the dedicated broker.
Show the recorded MSK broker version and retain load-generator Java evidence from later targets in the shared AWS diagram.
Verified the AWS and internal-lab unit suites and refreshed all three local AWS reports from December 5–6.

<a id="infra-403"></a>
### INFRA-403 - Fix ordering checks for audit windows

_Date: 2026-12-07_

Use audit anomaly styling for nonzero ordering violations in shared reports.
Flag window counts that exceed the full-run audit and refresh the AWS Spring shakedown report.
Reproduced false window inversions on archived Spring records where the publish audit entry arrives after the completion entry.
Index publication cohorts before replaying terminal records in audit stream order, preserving partition and key checks.
Use a disk-backed index with TTL and report progress across indexing and analysis.
Verified the analyzer and report test suites and both archived Spring examples. The full archived run was not replayed.

<a id="infra-404"></a>
### INFRA-404 - Show Spring stale-record drops in experiment reports

_Date: 2026-12-07_

Recognize the Spring hardcoded expiry mode as freshness-first when a topic contract is inferred from its processing mode.
Verified that the regenerated AWS shakedown report shows all 764 Spring telemetry drops recorded as `stale_age`.

<a id="infra-405"></a>
### INFRA-405 - Compare Spring Kafka listener processing models

_Date: 2026-12-08_

Compare standard inline Spring Kafka processing with platform threads, virtual threads, and coroutine workers.
Use the same explicit Kafka partition counts and producer linger across the four targets.
Check that all targets materialize with the intended listener and worker topology.
Verified the shared orchestration, internal-lab, and AWS unit suites.

<a id="infra-406"></a>
### INFRA-406 - Resolve checkout image bases with Dockerfile platform flags

_Date: 2026-12-08_

Recognize platform flags while pinning Dockerfile base images for the checkout lab.
Keep the warm-up broker's build platform and stage references intact.
Verified the fix against the warm-up Dockerfile and ran the internal-lab unit suite.

<a id="demo-117"></a>
### DEMO-117 - Simplify application Thread Stats categories

_Date: 2026-12-08_

Move warm-up service executors to the demo fallback category.
Give JIT its own category and move the remaining native groups to the fallback category in metrics and Actuator reports.
Preserve group names used by autoscaling and detailed dashboards.
Verified the Actuator JSON and Prometheus categories in demo tests and ran the dashboard, internal-lab, and AWS unit suites.

<a id="infra-407"></a>
### INFRA-407 - Correct cAdvisor rates in Grafana

_Date: 2026-12-08_

Average per-series cAdvisor instant rates over one minute before aggregation, skipping rate samples that cross a reset and dropping series after 45 seconds without data.
On optilab run `20261208T074438Z`, recovered 1.123 application CPU cores, 5.247 MB/s of application-only receive traffic, and 1.429 optilab2 CPU cores at the three control points. Plateau medians stayed within 2% of the direct counter rates.
Confirmed warm-up broker CPU and network dips on archived AWS counters, retained network deduplication by interface, and kept the throttling ratio after checking it against raw CFS period increments.
Verified transitions, missing scrapes, resets, and pod replacement in Prometheus. Passed the shared bundle, internal-lab, and AWS unit suites and queried restored internal-lab and AWS Evidence Bundles through Grafana.
Updated the optilab Grafana dashboard file. No new experiment was started.

<a id="infra-408"></a>
### INFRA-408 - Refine the Grafana experiment overview

_Date: 2026-12-08_

Replace the Spring profile timeline with per-topic P99 beside total throughput.
Combine Cauldron warmup and main traffic, remove redundant runtime panels, and simplify client networking.
Show cAdvisor CPU, KEDA CPU, configured autoscaling thresholds, and current replicas per application deployment.
Collect workload state in internal-lab and AWS and update the installed checkout-lab dashboard.

<a id="infra-409"></a>
### INFRA-409 - Prevent false gaps in AWS Grafana cAdvisor metrics

_Date: 2026-12-08_

Apply the validated cAdvisor sample lookback to AWS live dashboards and evidence bundles.
Use explicit 45-second selectors for cAdvisor counter freshness, memory gauges, and fallback replica counts.
Preserve Kubernetes replica counts and internal-lab queries.
Verify the generated dashboard against preserved AWS MSK experiment metrics.

<a id="infra-410"></a>
### INFRA-410 - Consolidate workload image provenance in experiment reports

_Date: 2026-12-08_

Share one Markdown table across targets with identical workload image identities.
Keep differing and missing identities visible for the affected targets.
Re-rendered the archived Spring Kafka comparison on optilab and verified that four identical tables became one.
Passed 292 internal-lab, 107 AWS, and 11 shared report tests.

<a id="infra-411"></a>
### INFRA-411 - Tune local experiment configurations

_Date: 2026-12-08_

Use 75% CPU targets and 120-second scale-down stabilization for both CKC autoscaling targets.
Enable publish and consumer audit logging for the four Spring Kafka listener models.
Set the coroutine target queue capacity to 4096 for order, batch, and telemetry.
Passed 100 shared orchestration and 292 internal-lab unit tests.

<a id="infra-412"></a>
### INFRA-412 - Refine the local 10k autoscaling comparison

_Date: 2026-12-09_

Compare HPA as the baseline with KEDA using Thread Stats CPU excluding native JIT.
Set producer linger to 150 ms, consumer fetch wait to 170 ms, and the E2E latency target to 1,000 ms on all topics.
Passed all 100 shared experiment orchestration tests.

<a id="infra-413"></a>
### INFRA-413 - Refine experiment reports

_Date: 2026-12-09_

Show the standard p99 window on the timeline and describe it in the methodology.
Record exact Git tags in run provenance, add subtle environment and execution badges,
and show the packet capture source in the legend when a displayed metric uses it.
Passed 292 internal-lab and 107 AWS unit tests and rendered saved reports from both environments.

<a id="infra-414"></a>
### INFRA-414 - Expand the Spring Kafka comparison

_Date: 2026-12-09_

Restore the second target with one listener per partition feeding a platform thread pool.
Plan partitions for 10k TPS and use 4,000 queue slots and a one-second E2E limit across topics.
Use 500 workers per topic for virtual threads and coroutines, with one virtual-thread carrier.
Append a coroutine target with three partitions per topic to isolate the effect of partition count.
Passed all 100 shared experiment orchestration tests.

<a id="infra-415"></a>
### INFRA-415 - Compact the Grafana experiment panel

_Date: 2026-12-09_

Show the workload, base TPS, timeline reset, and experiment-wide logs on one line.
Link each target badge to its measurement window and its own Loki logs.
Match each badge color to the Grafana annotation marking the start of its measurement.
Space the target badges below the header and size the panel for the estimated number of wrapped rows.
Verified the open AWS bundle in Grafana and generated a two-target dashboard from saved internal-lab evidence.
Passed 57 shared bundle, 107 AWS, and 292 internal-lab unit tests.

<a id="infra-416"></a>
### INFRA-416 - Match Grafana annotation tag colors

_Date: 2026-12-09_

Use the target name as the annotation tag and keep the tooltip text to `measurement started`.
Use Grafana's tag color for the timeline marker and target badge.
Match the tooltip tag style and account for the wider badge padding when sizing the panel.
Preserve separate measurement markers when the target name repeats.
Verified matching colors in the Grafana tooltip and passed 457 unit tests.

<a id="infra-417"></a>
### INFRA-417 - Show autoscaling settings in experiment reports

_Date: 2026-12-09_

Keep the autoscaling comparison compact and show per-target settings in an expandable block.
Surface differing settings directly in the comparison for matching autoscaler types and workloads.
Show the static replica row when the experiment has no autoscalers.
Regenerated the two open internal-lab reports and verified rendering against saved AWS results.
Passed 292 internal-lab, 107 AWS, and 100 shared orchestration unit tests.

<a id="core-119"></a>
### CORE-119 - Expose the consumer builder and lifecycle to Java

_Date: 2026-12-10_

Use the existing consumer builder and validation from Java and the Kotlin DSL.
Support synchronous handlers, asynchronous handlers returning a completion stage, and Java durations.
Expose readiness, termination, and graceful stop as futures.
Route cancellation from synchronous and asynchronous Java handlers through the record failure policy while the pipeline is active.
Wait for the original stage on assignment loss and preserve the existing handoff timeout.
Passed 263 core unit tests and five Java integration tests against Kafka.
Compiled the warm-up module and Spring Boot starter.

<a id="core-120"></a>
### CORE-120 - Add warm-up readiness, attempt results, and DEBUG diagnostics

_Date: 2026-12-10_

Expose main-consumer readiness by participant and one result per recipient attempt.
Publish compatible lifecycle transitions and confirmed forwarding coordinates through independent DEBUG loggers.
Keep existing Kotlin observers and Spring events during migration.
Verify both Python parsers against emitted Kafka integration test logs.
Identify attempts before discovery by participant IDs. Report overload skips and incomplete cleanup as distinct outcomes.
Passed 171 warm-up unit tests, 6 Kafka startup tests, 67 starter tests, and 29 Python tests.

<a id="demo-118"></a>
### DEMO-118 - Use warm-up attempt results in both demo profiles

_Date: 2026-12-10_

Record recipient metrics from the attempt result in both CKC profiles.
Use library DEBUG logs for transitions and confirmed appends.
Verify main readiness, metrics, and audit coordinates in the Spring Boot demo.
Passed all 123 demo tests, including the two Kafka scenarios.

<a id="infra-418"></a>
### INFRA-418 - Enable library warm-up DEBUG logs in experiments

_Date: 2026-12-10_

Enable lifecycle logs for broker loss and drain scenarios, scale-up verification, and the AWS placement comparison.
Enable confirmed forwarding logs for the audited Spring Boot scale-up qualification.
Verify manifest environment variables and parser compatibility with library log messages.
Verified logger levels in Spring Boot and rendered manifests for all nine affected definitions.
Passed 292 internal-lab, 107 AWS, and 100 shared orchestration tests.

<a id="core-121"></a>
### CORE-121 - Reduce the public warm-up diagnostics API

_Date: 2026-12-10_

Use main readiness and attempt results in the starter and keep detailed transitions internal.
Pass overload metric fields directly to the metrics sink.
Verify that experiment parsers still read the library DEBUG logs.
Passed 171 warm-up unit tests, 13 warm-up Kafka tests, 66 starter tests, 123 demo tests, and 29 Python tests.

<a id="core-122"></a>
### CORE-122 - Expose warm-up builders for Java and Kotlin

_Date: 2026-12-10_

Use the same context and participant builders from Java and the Kotlin DSL.
Exercise warm-up, cold startup, and retryable cleanup from Java against Kafka.
Show the startup and shutdown path for both languages in the README.
Compiled both README examples for JVM 11.
Generate a new default identity per context and copy list-valued Kafka settings in context and participant snapshots.
Passed 172 warm-up unit tests, 11 warm-up Kafka tests, 66 starter tests, and 123 demo tests.

<a id="infra-419"></a>
### INFRA-419 - Upgrade Thread Stats and monitor warm-up Kafka

_Date: 2026-12-12_

Upgrade to Thread Stats 0.3.0 and move the Kafka grouping rules into shared YAML.
Collect warm-up broker Thread Stats in internal-lab and AWS and show them in the shared Grafana dashboard.
Verified the shared rules with the Kafka 4.3.1 container lifecycle test and SnakeYAML 2.5.
Passed the internal-lab, AWS, orchestration, dashboard, and focused demo checks. The demo suite passed 122 of 123 tests. The warm-up in-flight limit test timed out in the full suite and passed in the focused run.

<a id="demo-119"></a>
### DEMO-119 - Configure Thread Stats 0.5.0 in CKC Demo

_Date: 2026-12-12_

Use the starter for thread classification, Actuator reports, and Prometheus metrics.
Preserve Java groups, separate native JIT and GC, and export group and category CPU concentration at 0.5, 0.9, and 0.99.
Load the application YAML in Spring tests and select the supported telemetry mode explicitly for the affected Spring Kafka profiles.
Verified both 0.5.0 artifacts against Maven Central, all 17 focused demo tests, all 125 tests in the full demo suite, 4 snapshot collector tests, and 30 deployment plan tests including the KEDA query.
Verified the existing grouping YAML and Kafka network metrics with the 0.5.0 agent on a local Kafka 4.3.1 container. No lab experiment was launched.

<a id="infra-420"></a>
### INFRA-420 - Pin Kafka brokers to G1 and configure Thread Stats

_Date: 2026-12-12_

Pin the Kafka broker JVM settings and share the Thread Stats rules across internal-lab and AWS.
Apply Kafka 4.3.1 G1 flags and the agent at broker launch, preserving heap, CDS, and GC logging.
Split broker categories, enable both context switch counters and CPU concentration at 0.5, 0.9, and 0.99.
Narrow fetch matches to replica fetchers and the fetch executor. Preserve overlap precedence and all 186 observed Java thread group assignments.
Passed 295 internal-lab tests, 108 AWS tests, and 49 deployment plan and materialization tests. Verified the staged agent and the grouping YAML through the 0.5.0 agent classifier.
Verified G1, JSON snapshots, and Prometheus labels at one CPU on an isolated single broker across restart and on each broker in an isolated three-node cluster.
Passed the warm-up image lifecycle test at one CPU, including the GC log, both context switch types, the three concentration thresholds, and data retention across restart. The packaged agent checksum matched the staged 0.5.0 jar.
Preserve non-selector GC options and collect JSON before scraping Prometheus in the lifecycle test.
Installed lab rollout, the smoke experiment, and AWS runtime evidence verification remain pending.

<a id="infra-421"></a>
### INFRA-421 - Unify Grafana Thread Stats panels

_Date: 2026-12-12_

Generate a common set of Thread Stats panels for application, main Kafka, and warm-up Kafka JVMs.
Keep CPU concentration per JVM with a shared threshold selector. Preserve unavailable concentration readings in Prometheus evidence and keep the main Kafka row local to internal-lab.
Passed 52 result bundle tests, 295 internal-lab tests, and 108 AWS tests.
Restored synthetic data into Prometheus and evaluated 756 panel queries across grouping modes, instance selections, and thresholds. Checked weighted averages, zero counts, and unavailable readings.
Visually verified category colors, group legends, and a single blocked thread in Grafana 11.6.
Verified the AWS 15-second concentration window with VictoriaMetrics 1.102.1 remote write, category-first broker ordering with Prometheus, and exclusion of Grafana variables from metric export.
Installed lab rollout, smoke, and AWS runtime checks remain pending.

<a id="infra-422"></a>
### INFRA-422 - Set autoscaling comparison to 8,000 base TPS

_Date: 2026-12-12_

Use the same 8,000 TPS base rate for both HPA and KEDA no-JIT targets.
Keep the existing catalog filename and producer capacity limits.
Verified the resolved plans and BASE_TPS in both rendered load Jobs.
Passed the shared orchestration suite and validated both experiment definitions in the launch queue.

<a id="infra-423"></a>
### INFRA-423 - Size the Spring Kafka comparison load generator

_Date: 2026-12-13_

Set the common Spring Kafka workload to 8,000 base TPS and set an explicit heap for the load generator.
Use a 256–768 MiB heap and a 1280 MiB container limit, matching the successful 8,000 TPS autoscaling comparison.
The existing planner resolves 28 order, 20 batch, and 176 telemetry partitions for the first five targets. The sixth uses three per topic.
Passed 100 shared orchestration tests and validated the experiment definition. Runtime verification remains pending.

<a id="infra-424"></a>
### INFRA-424 - Find the latest checkout lab report

_Date: 2026-12-13_

Include checkout-based internal-lab reports alongside installed lab and AWS results.
Honor explicit result locations, deduplicate aliased directories, and use the selected lab root for portable paths.
Passed 296 internal-lab tests. Updated the installed packaging command on optilab and verified the ZIP from the latest finalized checkout report.

<a id="infra-425"></a>

### INFRA-425 - Redesign experiment result charts and SLA analysis

_Date: 2026-12-13_

- Plot 60-second audit throughput, actual SLA exceedances, and per-topic rolling P99.
- Compare exact violation counts in shared latency distribution intervals and report full-run P99.9.
- Retire P99 episodes and keep saved audits readable in the shared internal-lab and AWS report generator.
- Verify archived reports and sampled audit records from the Spring Kafka, HPA/KEDA, and smoke comparisons.

<a id="infra-426"></a>
### INFRA-426 - Compare full CPU and JIT-filtered KEDA signals

_Date: 2026-12-13_

Run HPA, KEDA with full container CPU, and KEDA with Thread Stats CPU excluding native JIT in that order.
Use identical scaling settings for both KEDA targets so the metric source is the controlled difference.
Measure steady state during the final five minutes of the load plateau, from 30:00 to 35:00.
Passed 100 shared orchestration tests, 302 internal-lab tests with isolated report discovery, and the launch dry run. The load experiment is pending.

<a id="infra-427"></a>
### INFRA-427 - Simplify results timeline target headings

_Date: 2026-12-13_

Use the target name alone above each results timeline.
Keep warm-up status in the report's configuration details.
Passed 313 report and internal-lab tests. Verified the headings by rendering the saved HPA/KEDA report model through the checkout lab.

<a id="infra-428"></a>
### INFRA-428 - Rename the local 8,000 TPS autoscaling experiment

_Date: 2026-12-13_

Use `ckc-thread-stats-autoscaling-8k-local` as the experiment name and YAML filename to match the configured 8,000 TPS peak.
Point the deployment-plan test at the renamed experiment.
Passed 100 shared orchestration tests and an internal-lab launch dry run with the new name.

<a id="infra-429"></a>
### INFRA-429 - Upgrade Grafana and scope dashboard filters to sections

_Date: 2026-12-14_

Upgrade Grafana to 13.4.0 in internal-lab, AWS, local development, and evidence restore.
Use one shared V2 dashboard with Overview, Application, and Infrastructure tabs and section-scoped controls.
Place summary panels directly in Overview. Restored experiments show their metadata panel above the summary charts.
Name the event-metrics section Topic Processing and add a time-aware, multi-select node filter to Kubernetes Nodes.
Retain Classic bundle support. Verify filter isolation, log links, and annotations with a copy of experiment `20261213T205205Z`.
Upgrade only Grafana on optilab, preserving its database, and verify Kafka exporter metrics and the workload log labels.
Passed 61 evidence bundle, 108 AWS, and 302 internal-lab tests. A new smoke run is pending.

<a id="infra-430"></a>
### INFRA-430 - Make experiment reports comparable

_Date: 2026-12-14_

Share replica chart scales and report pod counts across measurement windows.
Present delivery and latency counts with calculation methods. Keep collection diagnostics in the saved model and evidence bundle.
Rename the local 8,000 TPS measurement window to describe its position on the peak plateau.
Keep processing mode and ordering in application configuration and show autoscaling sources and queries from saved deployment manifests.
Passed 307 internal-lab, 108 AWS, 100 orchestration, 61 evidence bundle, and 11 shared report tests.
Verified the archived `20261213T205205Z` measurements. The approved window name is `peak-plateau-final-5m`.

<a id="infra-431"></a>
### INFRA-431 - Add a local KEDA CPU rate window control

_Date: 2026-12-14_

Compare KEDA full container CPU and Thread Stats CPU excluding native JIT in a separate experiment.
End the 8,000 TPS load profile at 35 minutes, immediately after the peak plateau. Measure minutes 30–35.
Use a 60-second CPU rate window in both targets with a 15-second scrape interval, a one-minute observation window, a 15-second query step, and the original scaling policies.
Passed 100 shared orchestration tests, 307 internal-lab tests, and an internal-lab launch dry run. Compared both rendered KEDA manifests with the original and verified the Prometheus scrape configuration. The load run is pending.

<a id="infra-432"></a>
### INFRA-432 - Raise the local KEDA control experiment to 9,000 TPS

_Date: 2026-12-14_

Set the peak load to 9,000 TPS for both KEDA targets.
Rename the experiment and its catalog file to `ckc-thread-stats-autoscaling-9k-keda-rate-60s-local`.
Keep the 35-minute load profile, final five-minute measurement window, and 60-second CPU rate window.
Passed 100 shared orchestration tests and an internal-lab launch dry run. Verified that both generated targets use 9,000 TPS.

<a id="infra-433"></a>
### INFRA-433 - Add a local 9,000 TPS KEDA linear ramp experiment

_Date: 2026-12-14_

Add a separate experiment for the full container CPU and JIT-filtered Thread Stats KEDA targets.
Ramp linearly from zero to 9,000 TPS over 25 minutes, hold the peak for ten minutes, and then stop load generation.
Measure minutes 30–35 and reuse the 60-second CPU rate window and scaling policies from INFRA-432.
Passed 100 shared orchestration tests and an internal-lab launch dry run. Verified the generated profile and measurement window in both targets.

<a id="infra-434"></a>
### INFRA-434 - Compare HPA and KEDA with a linear 8,000 TPS ramp

_Date: 2026-12-15_

Lower the linear experiment peak to 8,000 TPS and update its catalog name.
Run the standard CPU HPA baseline first, followed by full-CPU and JIT-filtered KEDA with their existing 60-second rate windows and scaling policies.
Keep the 25-minute ramp, ten-minute plateau, and measurement window at minutes 30–35.
Passed 100 shared orchestration tests and an internal-lab launch dry run. Verified all three generated autoscalers and the load profile for each target.

<a id="infra-435"></a>
### INFRA-435 - Show delay beyond the E2E target

_Date: 2026-12-15_

Label the histogram Delayed messages distribution and use the same signed seconds format for its maximum and all topic latency rows in Measurement windows and Full run.
Remove the histogram's redundant count caption, lower the horizontal axis title by 15 px, and use smaller, lighter text for the maximum.
Show the delay as a small gray "above target" note below the absolute latency and its baseline comparison. Remove the repeated E2E target row.
Update the methodology to explain the pooled histogram and the per-topic values in the tables.
Passed 309 internal-lab, 108 AWS, and 11 shared report tests. Verified matching maxima, identical report model data, and Chromium rendering with and without CSS on `20261215T071227Z`. Measured a 20 px gap below the maximum label in all three histograms.

<a id="infra-436"></a>
### INFRA-436 - Clarify HPA and KEDA roles in experiment reports

_Date: 2026-12-15_

Identify Kubernetes HPA as the autoscaler and show which configurations use a KEDA ScaledObject.
Describe the metrics API, provider, and target type for each resource or external metric.
Update the linear 8,000 TPS experiment goal and rebuild the latest report.
Rebuilt the working and final reports and the evidence archive for `20261215T071227Z` from the saved model.
Passed 309 internal-lab, 108 AWS, and 11 shared report tests. Confirmed both metrics APIs are available on optilab.
Use saved manifest targets in both report sections, omit unavailable scrape intervals, and clarify the experiment goal and singular dispatcher label.
Rebuilt the local report and evidence archive again and verified five SVGs and both PromQL blocks in Chromium.

<a id="infra-437"></a>

### INFRA-437 - Align HPA scaling behavior across Thread Stats autoscaling targets

_Date: 2026-12-15_

Use standard Kubernetes scaling policies across the three Thread Stats autoscaling targets.
Use application container CPU for the direct HPA and preserve both KEDA CPU signals.
Report the policies, metrics, and Prometheus CPU signal from saved autoscaler manifests when available.
Verify the archived 20261215T071227Z policies and preserve both PromQL queries.
Pass the shared, internal-lab, and AWS suites and prepare local manifests and a report preview for review.

<a id="infra-438"></a>
### INFRA-438 - Redesign the experiment report header

_Date: 2026-12-16_

Add an optional full name to experiment definitions.
Show the title, environment and status badges, and execution metadata above the experiment goal.
Show the Run ID in the header, using the minute-precision form for timestamp-based IDs.
Use the experiment ID as the title when an archived report has no full name.
Verify the December 15 report from saved evidence in Chromium and pass the internal-lab, AWS and shared test suites.

<a id="doc-13"></a>
### DOC-13 - Set up the Zensical website infrastructure

_Date: 2026-12-16_

Pin the Python dependencies in a dedicated website environment.
Provide Bash commands for setup, live preview, production builds, validation and cleanup.
Separate published documentation from repository notes and generated files.
Document how to build the website from a clean checkout without the experiment lab.
Check installed versions against the pins and lock shared files during website commands.
Verify live reload, concurrent builds and recovery after failed validation or replacement.

<a id="doc-14"></a>
### DOC-14 - Define the CKC website visual design

_Date: 2026-12-16_

Define the project mark, typography, colors and responsive layouts for documentation and technical pages.
Style shared components for light and dark themes through project-owned assets.
Provide a local gallery for design review and keep it out of production builds.
Verify both themes at eight viewport widths and retain the second C in the negative space around the sphere.

<a id="doc-15"></a>
### DOC-15 - Build the project homepage and navigation

_Date: 2026-12-16_

Introduce CKC, processing guarantees and integration options with Kotlin and Java consumer examples.
Connect the homepage to existing documentation and experiment resources.
Provide search, section navigation, page metadata, a footer and a custom 404 page.
Document URL conventions and verify navigation and search in both themes on desktop and mobile.
Support keyboard access to the mobile menu and search, and skip closed navigation links when tabbing.

<a id="doc-16"></a>
### DOC-16 - Define the experiment publication model

_Date: 2026-12-17_

Specify the files and identifiers for a single published experiment run.
Separate editorial content, recorded run metadata and values computed by the website.
Provide JSON Schemas and example publications for the internal lab and AWS.
Test valid and invalid metadata offline and verify the contract against saved runs from both environments.

<a id="doc-17"></a>
### DOC-17 - Generate the experiment registry

_Date: 2026-12-17_

Validate publication metadata and local materials against the versioned contract.
Generate the registry, analysis and report pages, JSON index and checksums from Git sources.
Integrate generation with website builds and local preview, and test valid and invalid publications offline.
Verify that removing a publication clears its pages and that a failed build keeps the last successful site.

<a id="core-123"></a>
### CORE-123 - Rename the microbenchmark module

_Date: 2026-12-17_

Move the opt-in JMH module to benchmarks/ckc-benchmarks and update its Gradle coordinates.
Enable module tasks with `-PwithBenchmarks=true` and remove an obsolete JMH parameter with no implementation.
Document the tracker and metadata codec comparisons alongside the current core implementation.
Keep the website's Experiments section focused on lab runs and their results.

<a id="doc-18"></a>
### DOC-18 - Build the experiment catalog interface

_Date: 2026-12-17_

Group publication cards by category with findings, materials and technical details.
Add client-side search, filters, date sorting, shareable URLs and copy controls.
Provide synthetic runs for local review and keep them out of production.

<a id="doc-19"></a>
### DOC-19 - Build the experiment analysis page

_Date: 2026-12-17_

Generate the publication header, findings, materials, run details and links to related runs.
Support captions, paired figures and enlarged images in authored Markdown.

<a id="doc-20"></a>
### DOC-20 - Integrate generated experiment reports

_Date: 2026-12-17_

Render existing report Markdown, tables and diagrams in a wide, theme-aware layout.
Keep the source report and generator intact, and link back to the analysis and materials.

<a id="doc-21"></a>
### DOC-21 - Publish the Thread Stats autoscaling experiment

_Date: 2026-12-17_

Prepare the study, Grafana screenshots and original technical report in the public registry format.
Verify the site build and record archive metadata when the public downloads are available.

<a id="doc-22"></a>
### DOC-22 - Interactive illustration viewer

_Date: 2026-12-18_

Use one responsive, keyboard-accessible image viewer in analyses and reports.
Keep zoom and native scrolling inside the original illustration area.
Retain direct access to original files and reset zoom as illustrations leave the viewport.
Smoothly zoom around the selected point, restore the finalized report header, and group result subsections in the contents.

<a id="doc-23"></a>
### DOC-23 - Adaptive publication illustrations

_Date: 2026-12-18_

Declare illustration variants once in analysis Markdown and validate their assets during generation.
Select by actual illustration width and active site palette with deterministic fallbacks.
Keep ordinary images and the inline zoom viewer compatible, including basic no-script rendering.

<a id="doc-24"></a>
### DOC-24 - Fixed illustration frame

_Date: 2026-12-18_

Move decorative borders and padding to the stationary viewer container and use theme colors.
Restore the original unframed Thread Stats screenshots without changing their plotted data.
Capture clean Grafana panels with the local publication tool.

<a id="doc-25"></a>

### DOC-25 - Adaptive Thread Stats screenshots

_Date: 2026-12-18_

Capture the six Grafana illustrations from the preserved experiment using adaptive full and half layouts.
Use the website’s responsive image declarations and verify the publication in both themes and on narrow screens.
Preserve the experiment data, article text, and published evidence references.

<a id="doc-26"></a>

### DOC-26 - Report SVG color themes

_Date: 2026-12-18_

Add a shared dark palette to report SVGs and retain the original light presentation for print.
Adapt preserved report SVGs during website generation and synchronize their palette with the site.
Preserve original evidence assets and diagram geometry.

<a id="doc-27"></a>
### DOC-27 - Remove the migrated CKC website

_Date: 2026-12-19_

Remove the site implementation and publication sources after acceptance of the equivalent migration.
Keep the library documentation, legacy experiment index, and experiment report generator in CKC.
Update repository links and local experiment publication instructions for the new layout.

<a id="infra-439"></a>

### INFRA-439 - Compare autoscaling under HTTP downstream slowdown

_Date: 2026-12-19_

Compare Spring Kafka and CKC using JIT-filtered CPU, alongside Spring Kafka with per-topic lag autoscaling.
Ramp to 3,000 TPS in 15 minutes and measure both ten-minute halves of the plateau.
The first comparison used 10× order and batch delays and 3× telemetry delays in the second half.
Recalibrate the stub delays from experiment set `20261219T181626Z`, where the lag target reached 5/5/3 replicas but processed about 664 of 1,237 incoming order events per second late in the slowdown.
Use 15/10/15 partitions for both Spring targets with at least 40% planned headroom at baseline.
Align pollers with partitions at the per-topic replica limits so the slowed plateau tests capacity near 5/5/3 replicas.

<a id="infra-440"></a>

### INFRA-440 - Separate delivery losses from drain remainder

_Date: 2026-12-20_

Keep audit collection open through graceful consumer shutdown, capture drain evidence and
final committed offsets, and preserve the evidence in report sources and portable bundles.
Classify committed missing records as losses only under an at-least-once topic contract;
keep freshness-first drops, measurement windows, SLA rules, and crash injection unchanged.
Determine tails and internal gaps from the maximum terminal offset, independently of commit.
Preserve confirmed loss/remainder counts with incomplete evidence and display confirmed minima.
Show separate red loss and orange timeout-remainder rows, independent uncertainty labels,
and singular/plural timeline captions. Historical results retain the audit-closing boundary.

Historical replay of target `20261219T185604Z` in experiment `20261219T181626Z` read
9,821,956 audit records: order has 68,586 tails / 0 internal gaps, batch has 8,134 / 0,
and telemetry has 0 / 0. Total tails: 76,720. Exact loss/remainder classification remains
N/A without final committed offsets. Rebuilt the historical report with the new model fields.

The operator-run smoke `20261220T132156Z` completed successfully (target `20261220T132544Z`):
88,643 publications, zero missing terminal records, zero losses, and zero timeout remainder.
Drain completed in 15.057 seconds with lag zero; graceful shutdown and final offsets for
all three topics were captured without errors. No successful processing occurred during
shutdown in this smoke. Timeout, shutdown-processing, replay, and mixed-loss scenarios
are covered by automated tests; this smoke validates the fully drained lifecycle path.

Pre-merge validation: audit, shared orchestration, AWS, report, bundle, and Bash syntax checks.
The earlier full internal-lab suite exposed an unrelated package-latest-report fixture
that selects existing checkout results instead of its temporary AWS fixture.

<a id="infra-441"></a>
### INFRA-441 - Simplify chaos intervals in experiment timelines

_Date: 2026-12-20_

Reuse planned timeline frames, icons, arrows and first-free-level packing for actual chaos execution.
Expand recorded sequence children and repetitions; omit pauses, parent containers and the old marker legend.
Place all arrows above compact bold labels, paint cards above dashed guides, and preserve text and panel padding.
Remove interval fills from the planned load chart; preserve experiment evidence and metric calculations.
The reviewed smoke report is under `.tmp/infra-441/smoke/selected/report.md`.

Pre-merge checks: 20 shared report tests and 108 AWS tests pass; internal-lab passes 308 of 309 tests,
including all 68 report tests. The known package-latest-report fixture failure selects existing local
smoke results instead of its temporary AWS fixture, as recorded in INFRA-440.

<a id="infra-442"></a>
### INFRA-442 - Make KEDA CPU signals resilient

_Date: 2026-12-20_

Combine total and hottest-pod CPU signals with optional Kubernetes CPU.
Use per-pod container CPU when Thread Stats is missing, and configure KEDA fallback.

Starting values under `application.hpa` for the combined comparison:

```yaml
enabled: true
min_replicas: 1
max_replicas: 12
cpu_trigger_enabled: false
target_cpu_utilization_percentage: 75
prometheus_cpu:
  replica_demand:
    target_utilization_percentage: 75
    averaging_window: 60s
    observation_window: 1m
    query_step: 15s
    aggregation: average
  hot_pod_percentage:
    threshold_percentage: 100
    averaging_window: 60s
    observation_window: 1m
    query_step: 15s
    aggregation: average
fallback:
  failureThreshold: 3
  replicas: 6
  behavior: currentReplicasIfHigher
```

Each Prometheus signal accepts `enabled`, `averaging_window`, `observation_window`,
`query_step`, and `aggregation`. Defaults are 30s, 2m, 15s, and `max`. The built-in CPU
threshold applies when `cpu_trigger_enabled` is true. The report exposes per-trigger
container CPU substitution queries. Use saved HPA target/current metrics and the
`SuccessfulRescale` events to attribute replica changes, and
`ckc_scaledobject_condition{condition="Fallback"}` to identify KEDA fallback.

Validation on optilab used a temporary deployment with synthetic Thread Stats samples
and real cAdvisor and Kubernetes Metrics Server data. Both external metrics and the
resource CPU metric appeared in the generated HPA. The outage scaled from one to six
replicas, retained eight when manually raised during the outage, and returned to one
after restoring the endpoint. The fallback condition was scraped before, during, and
after the outage. A replica-demand-only check also reached six on an HTTP error.

Shared tests passed (198), including real PromQL execution with promtool. AWS tests
passed (108). The same generated queries passed synthetic input checks on
VictoriaMetrics v1.102.1, the AWS runner's version. Internal-lab tests passed 308 of
309, with the existing package-latest-report fixture issue recorded in INFRA-440.

Review follow-up uses 60s rates and a 1m average with a 15s step in the comparison.
The startup regression confirms that prior container CPU still contributes briefly
after Thread Stats becomes available and then ages out of both signals.

Internal-lab saves Kubernetes SuccessfulRescale events under
`diagnostics/hpa-events.jsonl` for each run. The Evidence Bundle preserves that
file under `diagnostics/targets/<target>/`. Collection was verified against a
temporary Kubernetes event on optilab. Shared and AWS suites passed (199 and
108 tests). Internal-lab passed 309 of 310 with the existing packaging fixture issue.

<a id="infra-443"></a>
### INFRA-443 - Calibrate and compare autoscaling under HTTP slowdown

_Date: 2026-12-20_

Register the Spring Kafka calibration and the initial three-target Spring Kafka and CKC comparison.
In the first 18-minute calibration, CPU drove all three deployments to their replica limits before the slowdown.
In the 40-minute calibration with 600-second scale-down stabilization, Kafka lag triggered scale-out for order and batch.
Add a 35-minute CPU-only calibration starting with one pod per topic at 400m CPU and 80% target utilization.
The first CPU-only run reached all replica limits during ramp-up and sustained 4,000 TPS through the slowdown.
Increase order and batch HTTP delays, use 8 and 6 pollers per pod, and allow five replicas each.
Use 160 and 120 partitions so each poller gets five partitions at four replicas and four at five replicas.
The second CPU-only calibration reached 5/5/3 replicas before the slowdown. Use its 3,000 TPS ramp samples at 615–735 s (run 20261221T082531Z) to size the comparison.
At 1,241/1,158/601 records per second, processing averaged 9.13/7.56/10.47 ms and HTTP call rates per record were 0.270/0.423/1.000.
Increasing flavour/registry/ETA from 18/6/4 ms to 86/41/7 ms implies about 34.1/25.9/8.1 busy pollers, up from 11.3/8.7/6.3.
The measured CPU excluding JIT was 2.25 cores. At 320m per pod, seven to eight combined pods with 4/3/2 pollers should have baseline headroom and risk backlog during the slowdown.
Compare with 80/60/27 pollers per combined pod, 8/6/6 per dedicated lag-scaled pod (40/30/18 at maximum), and CKC with one dispatcher thread.
Use BATCH for Spring order and batch. Target 300 records per replica for each lifecycle topic and retain 1,800 for telemetry with five-second auto-commit.
All four targets use Thread Stats at 80% total and 100% hottest pod with 400m requested CPU. Measure against a one-second E2E target throughout the run, slow HTTP during minutes 25–35 and cool down for five minutes.
Validate peak poller capacity at the shared HPA maximum while keeping initial replicas and partition sizing unchanged.
All six ScaledObjects passed Kubernetes server dry-run. The four-target load experiment is pending.

<a id="demo-120"></a>
### DEMO-120 - Configure Spring Kafka lifecycle acknowledgements

_Date: 2026-12-21_

Use Spring Kafka's default BATCH acknowledgement for order and batch in the spring-kafka profile.
Keep TIME selectable for reproducing earlier measurements. Preserve telemetry auto-commit.

<a id="infra-444"></a>
### INFRA-444 - Combine per-topic CPU and Kafka lag triggers

_Date: 2026-12-21_

Use each topic deployment's CPU request and pod selector for both Thread Stats triggers.
Keep lag, fallback and optional Metrics Server CPU in the same ScaledObject and report their settings.
Preserve existing per-topic scaling defaults for experiments without Prometheus CPU signals.

<a id="infra-445"></a>
### INFRA-445 - Exclude pod startup from KEDA CPU scaling

_Date: 2026-12-21_

Exclude warming containers from both Thread Stats CPU signals and keep the current replica count as the scale-down floor during warmup.
Preserve KEDA fallback for missing metrics after warmup and keep Kafka lag and Metrics Server CPU independent.
Use a 90-second grace period in the four-target comparison and add a CKC-only calibration at 3,000 TPS.

Wait for the new Deployment's first state scrape before registering CPU ScaledObjects. Continue with KEDA fallback enabled if the state scrape times out.
Validate both CPU queries with promtool and VictoriaMetrics v1.102.1 and validate the calibration and comparison ScaledObjects with server dry-run.
Replay CKC metrics from experiment `20261221T120056Z`. The two startup peaks of 327.12% and 191.74% both become the neutral 100% signal. The replay uses historical deployment status and pod readiness to reconstruct replica inputs.
On an isolated optilab workload, KEDA holds one replica during cold startup and scales to two fallback replicas after sustained Thread Stats loss or loss of the Prometheus endpoint.

<a id="demo-121"></a>
### DEMO-121 - Integrate Thread Stats adaptive readiness

_Date: 2026-12-22_

Upgrade the demo starter and Kafka Java agent to Thread Stats 0.6.0.
Expose adaptive readiness through Actuator probes across demo profiles.
Preserve existing thread groups and CPU concentration metrics.
Verify the probe states and diagnostic endpoints over Armeria HTTP.
Verify both resolved artifacts against Maven Central.

<a id="infra-446"></a>
### INFRA-446 - Use adaptive readiness probes in experiment deployments

_Date: 2026-12-22_

Route the demo readiness and liveness probes to their dedicated Actuator endpoints in internal-lab and AWS.
Keep the CKC consumer indicator in readiness for the Spring Boot starter profile and use overall health for the optional startup probe.
Configure adaptive readiness through the experiment target runtime environment.
Verify the rendered probes and environment in combined and per-topic deployments for both environments.

<a id="demo-122"></a>
### DEMO-122 - Upgrade Thread Stats to 0.7.0

_Date: 2026-12-23_

Upgrade the demo starter and Kafka Java agent to 0.7.0 through the shared version property.
Split the demo JIT category into C1, C2, and other compiler groups while preserving category order and GC classification.
Keep adaptive readiness opt-in with the 60/30/240-second defaults and verify that an interval at exactly one third JIT CPU resets the stable window.
Verify the demo diagnostics, Prometheus labels, and HTTP probes, and run the existing Kafka classifier test with the new agent.

<a id="infra-449"></a>
### INFRA-449 - Support Thread Stats JIT categories

_Date: 2026-12-23_

Split Kafka JIT metrics into C1, C2, and other compiler groups, preserving category numbering and GC precedence.
Filter both KEDA Thread Stats signals and their sample-presence checks by JIT category.
Keep archived selectors readable in reports and verify the historical manifest from run `20261221T120056Z`.
Validate the queries with promtool and check separate compiler legends for the demo and Kafka in both Grafana variants.

<a id="infra-450"></a>
### INFRA-450 - Visualize Kafka load and lag by partition

_Date: 2026-12-23_

Add side-by-side partition ingress and lag Bar gauges to the three event rows in the shared Grafana dashboard.
Scope lag by consumer group and preserve observed zeroes while omitting unobserved values.
Stitch exporter series by partition before calculating the ingress rate.
Pair fallback offsets only when their scrape timestamps differ by at most 7.5 seconds.
Verify exporter restarts, missing samples, and acceptable scrape skew with promtool and check replay in VictoriaMetrics.
Distinguish compiler groups while preserving the aggregate JIT color.
Verify both dashboard environments and check historical experiment `20261219T181626Z` in Grafana.
Confirm 30 telemetry partitions with a 11.002–28.010 msg/s range and a 20.008 msg/s mean during the stable plateau.

<a id="infra-451"></a>
### INFRA-451 - Compare CKC autoscaling strategies with Thread Stats 0.7.0

_Date: 2026-12-23_

Prepare linear and bell-shaped 8,000 TPS experiments with four readiness and autoscaling targets.
Use the validated JIT category selector for the independent KEDA CPU signal.
Preserve the INFRA-447 workload and lab parameters while adding the symmetric scale-down phase.
Verify both rendered profiles and the 60-second KEDA query with promtool. Shared orchestration, internal-lab, and AWS unit tests pass.
Update internal-lab through INFRA-450 and submit the smoke run. The two comparison runs await operator launch.
