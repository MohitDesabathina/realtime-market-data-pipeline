# Sink latency

Windows x64, Core i5-12500T, Temurin 21.0.13.1+2. TicksTest.load generates 1,500 sequences then consumes persisted spool messages directly through the transactional PostgreSQL sink. Samples are spool IDs 1,001 through 1,500 after 1,000 warm-up receipts. Includes duplicate detection and synchronous commits. Excludes Kafka, HTTP and charting. Final count 1,412 distinct ticks. These are local sink measurements and cannot establish broker or cluster performance.

New runs write samples to `target/hot.csv` (elapsed nanoseconds). Sorted nearest ranks for 500 samples give p50 0.8499 ms, p95 1.3664 ms and p99 1.9337 ms. Single shared workstation run, local services only.

The test drains pending rows and times only `receive` for the selected IDs, including argument access. It asserts 500 timing rows and 1,412 distinct ticks. Spool lookup and later reconciliation are outside the timer.

## Reproduce locally

After setup, run `verify.bat full` in the project root on Windows. The CSV is generated locally. The original run’s `evidence/hot.csv` is absent from this checkout, so the reported figures are historical and cannot be recomputed from the repository alone. To check a new run, sort the nanoseconds, select one-based ranks `ceil(n × p / 100)` for p = 50, 95 and 99, and divide by 1,000,000 for milliseconds.
