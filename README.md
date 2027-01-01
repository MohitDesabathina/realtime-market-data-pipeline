# Tickline · Real-Time Market Data Pipeline

Tickline sends generated market ticks through Kafka and builds minute bars in PostgreSQL. The feed deliberately drops, duplicates and delays ticks so you can examine gaps and corrections to earlier bars.

[Implementation](src/main/java/tick/Ticks.java) · [Tests](src/test/java/tick/TicksTest.java) · [Architecture](ARCHITECTURE.md) · [Benchmark](BENCHMARK.md) · [CI runs](https://github.com/MohitDesabathina/realtime-market-data-pipeline/actions/workflows/ci.yml)

[Regression test](https://github.com/MohitDesabathina/realtime-market-data-pipeline/blob/b75c513474f1a2766528ecb662bdcf30ce9fb62c/src/test/java/tick/TicksTest.java#L54) · Two different payloads claim the same sequence. The second fails and stays pending for investigation.

> **Project history.** Published on GitHub in December 2026. The commit history includes reconstructed milestones. [Development notes](STATUS.md) explain the dates and the scope of the tests.

Synthetic data for a trusted local workstation. Keep the database and API private. No user authentication.

## Local workflow
Use Temurin 21.0.13.1+2 via JAVA_HOME or .runtime/jdk. On Windows run setup.bat, verify.bat fast, verify.bat full, then run.bat. Open the loopback port printed by Tomcat. Stop with Ctrl+C. The first setup fetches Maven 3.9.11 and locked dependencies from Maven Central. Supply offline to setup with the verified .runtime/m.zip and .runtime/repo caches. The Maven wrapper always works offline. For a failed checksum, preserve the suspect cache and build from a fresh copy.
On macOS use sh setup.sh, sh verify.sh fast, sh verify.sh full and sh run.sh. macOS not runtime-verified. Native platform coverage depends on the locked database binaries. Windows Lite is the target platform. Docker support is unverified.

The embedded server uses .runtime/data. Back up the directory after shutdown. Preserve the original if startup fails. Check for another instance and restore a known good copy separately. Never force a lock open. Test databases are separate. Reproduce Windows packaging with pwsh -NoProfile -File release.ps1 from a Git working tree with JAVA_HOME set, Git, Edge and PowerShell 7 available. The source archives omit runtime and private logs.

## Simulated market
One synthetic symbol. Each burst advances the sequence, suppresses every 17th tick, duplicates each remaining sequence divisible by 11, and delays event time by 65 seconds on sequences divisible by 13. The generator uses integer cents. Schema v1 supplies an implicit size of one, v2 includes quantity. Event timestamps are milliseconds from a synthetic origin. Late means older than the greatest timestamp seen. Minute bars use event time with sequence as tie breaker. Gap coverage uses the highest observed sequence during delivery and includes trailing omissions once drained.

POST /api/burst with X-Lab set to local and JSON {"count":50,"seed":22}. The count must be an integer from 1 to 2,000. The seed is a signed 64-bit integer. New bursts cannot push the pending queue over 4,096. HTTP 429 tells clients to wait. GET /api/state shows backlog, first 20 gaps and latest 30 minutes. POST /api/replay with the same header when drained resets and rebuilds the projections. Replay can temporarily exceed the admission limit. Retained history is unbounded. Use small local trials.
For optional containers, use TICK_PG_PASSWORD with docker compose up -d and TICK_PG_PORT from docker compose port postgres 5432. To use a separate local Kafka container, provide a dedicated topic ticks.v1 with at least the configured number of partitions and set TICK_KAFKA to a loopback host and mapped port such as 127.0.0.1:19092. Only PostgreSQL is defined in Compose. The automated suite targets embedded services. Docker profile untested.

## Multiple Kafka partitions

Set `TICK_PARTITIONS=3` in the launch environment to try three partitions. The default is one and the accepted range is 1–16. The embedded broker creates the requested partitions. For a separate loopback broker, provision them before launch. Keep the partition count fixed during a run. Run `verify.bat full` with the default embedded broker to exercise three-partition replay.

The dispatcher routes equal source sequences together and records each receipt’s partition and offset. One writer still commits in spool order, so an unavailable partition can delay the batch. The sink benchmark bypasses Kafka.

## Integrity monitor
Select a candle or a table row for detail. Filter recent bars by direction and volume before exporting CSV. VWAP uses quantity-weighted prices across unique ticks, independent of filters. GET /api/reconcile checks the spool against receipts, ticks and event-time bars. PENDING means wait for drainage. MISMATCH returns up to 20 examples. Replay only after preserving evidence. It cannot recover trades absent from the spool. Only one check runs at once. Counts must be integers.
