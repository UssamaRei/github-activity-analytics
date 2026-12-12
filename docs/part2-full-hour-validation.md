# Part 2 full-hour validation: Bronze, quarantine and Silver

Validated on 2026-12-12 from integrated commit `ba05644`, using Part 1's complete
hour **2022-01-01 03:00-04:00 UTC** (80,690 events, SHA-256
`a8a0024333c25d61615c9e37a3691172fe552221d9b99b5efe99fad4e65e08f4`, downloaded again
and identical). The stack was an isolated Compose project with fresh volumes on one
laptop: 8 CPUs, 8 GB for Docker, container limits from `docker-compose.yml`. Jobs ran
with the pipeline runner's own `spark-submit` command, not through Airflow.

## Results

| Stage | Kafka offsets / Bronze rows | Invalid | Unique Silver events |
| --- | --- | --- | --- |
| Complete hour, after an interrupted first attempt | 98,988 | 0 | **80,690** |
| Full replay plus 5 synthetic invalid records | 179,683 | 5 | **80,690** (unchanged) |

- Every source line is byte-identical (SHA-256) in Bronze and in Silver `payload_json`.
- All Bronze lines are accounted for in Silver or quarantine.
- The real archive contained no invalid records. Five labeled synthetic records sent
  directly to Kafka reached quarantine with the expected reasons: truncated JSON,
  missing ID, missing repository name, invalid timestamp, timestamp without timezone.
- The first publication was interrupted for real: the laptop slept for 13 minutes and
  the producer stopped with `KafkaTimeoutError` after 18,297 acknowledgements (the
  broker held 18,298). The Bronze stream resumed by itself. Retrying with the same
  manifest replayed the file, and Silver removed the 18,298 duplicates.

## Processing time and memory

| Step | Time |
| --- | --- |
| Kafka publication (80,690 events) | 232 s; replay 172 s |
| Silver, 98,988 Bronze rows | 84 s |
| Silver, 179,683 Bronze rows | 116 s |
| Silver quality gate | 16-23 s |

The runner reached its 1,536 MiB limit during Silver. The kernel reclaimed file cache
and there were no out-of-memory kills, but there is little headroom. Silver rescans
all Bronze history, so its time and memory pressure grow with every ingested hour.
Several complete hours have not been tested.

## Failure found and fixed

`maxOffsetsPerTrigger=1000` with a five-second trigger limited Bronze to 200 events/s
while the producer delivered about 350/s. Bronze finished **179 s** after publication,
longer than the 150 s that Airflow's `wait_for_bronze` allows, so a complete hour could
fail there. The default is now 10,000, configurable with
`BRONZE_MAX_OFFSETS_PER_TRIGGER`. On the replay Bronze had already caught up when
publication ended. The stream resumed from its existing checkpoint after the change.

A first start can also fail with `unresolved dependency` when Maven is briefly
unreachable. `docker compose restart spark-bronze` resolved it.

## Repeat the check

`scripts/verify_lake.py` compares a source file with Bronze, Silver and quarantine and
exits non-zero on a missing line or duplicate ID. It expects one version of each event
ID. With the hour downloaded by the pipeline (`full_hour: true`):

```powershell
docker compose exec -T pipeline-runner python3 -c "import subprocess,sys; from orchestration.runner import ROOT, spark_command; sys.exit(subprocess.call(spark_command(ROOT/'scripts/verify_lake.py', ['--expected','file:///opt/project/data/runtime/downloads/2022-01-01-03-full.jsonl'])))"
```
