# CKC microbenchmarks

This optional module contains JMH comparisons for offset tracking and
commit metadata compression. The alternative implementations live in
[`src/testFixtures`](src/testFixtures/kotlin/avh/ckc/core/) and are shared
by the [correctness tests](src/test/kotlin/avh/ckc/core/) and
[JMH benchmarks](src/jmh/kotlin/avh/ckc/core/). The consumer runtime lives
in [`ckc-core`](../../ckc-core/).

## Running the module

Run the following commands from the repository root with Java 21.
Gradle includes the project but disables its tasks by default.
Enable them with `-PwithBenchmarks=true`.

Run the correctness tests and build the executable JMH jar:

```bash
./gradlew :ckc-benchmarks:test -PwithBenchmarks=true
./gradlew :ckc-benchmarks:jmhJar -PwithBenchmarks=true
```

List the available methods or select a single benchmark and input profile:

```bash
java -jar benchmarks/ckc-benchmarks/build/libs/coroutines-kafka-consumer-benchmarks-*-jmh.jar -l
java -jar benchmarks/ckc-benchmarks/build/libs/coroutines-kafka-consumer-benchmarks-*-jmh.jar \
  'OffsetMetadataCompressionBenchmark.encode' -p pattern=commitMetadata -p seed=42
```

Run the full suite with all default parameter combinations:

```bash
./gradlew :ckc-benchmarks:jmh -PwithBenchmarks=true
```

## Offset tracking

[`OffsetTrackerBenchmark`](src/jmh/kotlin/avh/ckc/core/OffsetTrackerBenchmark.kt)
compares a hash set, a sliding bitset and a ring bitset. It varies how often
the tracker advances the commit offset as records complete out of order.

[`OffsetTrackerConcurrencyBenchmark`](src/jmh/kotlin/avh/ckc/core/OffsetTrackerConcurrencyBenchmark.kt)
compares synchronization strategies for worker coroutines and a concurrent
commit loop. The variants use a monitor, a reentrant lock, a coroutine mutex,
a channel or a concurrent hash set.

When interpreting this concurrent scenario, note that the trackers start at
`-1` and the producer sends offsets starting at `1`. Offset `0` stays pending,
so the benchmark exercises concurrent updates while the commit offset is blocked.

The production [offset tracker](../../ckc-core/src/main/kotlin/avh/ckc/core/polling/partition/offset/OffsetTracker.kt)
uses a ring of 64-bit words to track completed offsets beyond the contiguous
processed range. The benchmark fixtures preserve alternative designs for
comparison.

## Offset metadata compression

[`OffsetMetadataCompressionBenchmark`](src/jmh/kotlin/avh/ckc/core/offset/compression/OffsetMetadataCompressionBenchmark.kt)
measures encode and decode throughput on synthetic bitset snapshots. It
compares raw words, four run-length encodings and two general-purpose codecs.

| Codec | Encoding |
| --- | --- |
| `raw` | Normalized bitset words in little-endian order |
| `wordRle` | Runs of identical 64-bit words |
| `bitRle` | Runs of processed or unprocessed bits |
| `byteRle` | Literal blocks alternating with runs of at least three `0x00` or `0xff` bytes |
| `byteRleNoLiteralLength` | Literal bytes with explicit run lengths for every `0x00` or `0xff` run |
| `zstd` | Bitset bytes compressed with zstd-jni |
| `lz4` | Bitset bytes compressed with lz4-java's fastest compressor |

The `commitMetadata` profile uses a 16 KiB bitset. About 98% of bits are set
in the first 15 KiB, 20% in the next 824 bytes and 50% in the last 200 bytes.
The other profiles are `clustered`, `sparse`, `dense` and `random`.

After building the JMH jar, print the encoded sizes as CSV:

```bash
java -cp "benchmarks/ckc-benchmarks/build/libs/*" \
  avh.ckc.core.offset.compression.OffsetMetadataCompressionReportKt
```

The report counts binary bytes produced by each benchmark codec. To interpret
these sizes, account for the additional steps in CKC's commit format.

1. [`OffsetTrackerSerializer`](../../ckc-core/src/main/kotlin/avh/ckc/core/polling/partition/offset/OffsetTrackerSerializer.kt)
   stores ring words raw up to 1 KiB. For larger payloads it uses Zstandard
   only when compression reduces the size.
2. [`OffsetTrackerMetadata`](../../ckc-core/src/main/kotlin/avh/ckc/core/polling/partition/offset/OffsetTrackerMetadata.kt)
   binds the snapshot to the consumer group, topic partition and committed
   offset, adds a CRC32C checksum, then encodes the envelope as unpadded
   URL-safe Base64 with the `ckc:v2:` prefix. The default 4,096-byte limit
   applies to that complete metadata string.
