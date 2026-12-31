> **Historical development log.** Checkpoints, pending tasks and artifact paths refer to the local builds described below. Files mentioned here may be absent from this checkout. See the [README](README.md) for usage instructions and notes on reconstructed dates.

# IMPLEMENTING | New app. Approval row inspected. Next verify core workflow.
Bootstrap Maven package -DskipTests exit 0 14.767s. Added sequenced ingest, replay, sink, Kafka and process fault tests. Next run full integration suite.
Maven -B -ntp -Dfull=true verify 7 passed exit 0 40.833s evidence/full.log. Worker JVMs 71 before commit, 72 after and 0 on redelivery left one receipt and 11 volume. Windows Kafka cleanup AccessDeniedException. OSV 267 JARs 4 flags. Next fresh setup.
probe.ps1 -Capture target exit 0 30.076 and 18.546s, 48 unique ticks, 4 duplicates, 3 late, 2 gaps. Keyboard helper expected element ID theme but React control uses text Dark mode. Corrected test to use actual label and await rendered theme change.
setup.bat fresh online .runtime/online-dd538/online.log exit 0 44.780s 842 entries. cache-test.ps1 correctly rejected missing and modified cache. Both screenshots inspected. Keyboard harness exit 0 evidence/key2.log. Next clean release.
 
## VERIFYING | independent audit pending
Fast 5 passed, full 7 passed including actual Kafka process recovery. Both clean launcher runs verified 48 unique ticks and identical bars. Archive contents verified. No independent review.
Windows Lite via pwsh -NoProfile -File release.ps1 in .release/b4abf72/Test é. Live STATUS updated after packaging. See FAANG-REVIEW-DRAFT.md for limitations.
setup .\setup.bat offline exit=0 seconds=18.5234197
fast .\verify.bat fast exit=0 seconds=27.6835069
full .\verify.bat full exit=0 seconds=41.1748521
launcher powershell -NoProfile -ExecutionPolicy Bypass -File probe.ps1 -Capture target exit=0 seconds=41.2523413
Both ZIPs SHA-256 74AEBB95EDDB8B19BFF2CD7687C07003D37FE0A383B8A8F8856DD73F613398D7
Unchanged source manifest SHA-256 C8DF73E961A6DE78A0B19FA84C427EAC1A9AE01F0CF73DFC0A0E8E029BF7FEBB
11 tests passed. The transfer manifest and ZIPs predate these changes.
