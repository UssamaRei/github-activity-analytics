# Part 4 full-hour validation: the complete pipeline through Airflow

Validated on 2026-12-12 from integrated commit `939045d` (Parts 1-3 full-hour work),
plus the Silver fix described below. Unlike the per-part checks, every step ran as a
task of `il05_pipeline_manual`, triggered through the Airflow CLI, and the result was
published to PostgreSQL and Superset.

Machine: one Windows laptop, Docker Desktop with 12 CPUs and 7.6 GiB, container limits
from `docker-compose.yml`. The stack reused the existing volumes holding the earlier
200 sample events. An unrelated Compose project was stopped first so that il05 had the
Docker memory to itself.

## Hours and events per stage

Run 2 uses the same UTC hour one day later, so growth has a baseline.

| | Run 1 `fullhour-2022-01-01-03` | Run 2 `fullhour-2022-01-02-03` |
| --- | --- | --- |
| Conf | `{"source_hour":"2022-01-01-03","full_hour":true}` | `{"source_hour":"2022-01-02-03","full_hour":true}` |
| Downloaded and published to Kafka | 80,690 | 84,254 |
| Committed Bronze offset (cumulative) | 80,970 | 165,224 |
| Silver valid source rows / invalid | - | 165,224 / 0 |
| Events upserted into Silver | 80,690 new | 84,254 new (80,690 unchanged skipped) |
| Real events in Gold (all hours) | 80,890 | **165,144** |
| Gold rows: repository / language / contributor / clusters | 22,514 / 196 / 14,291 / 22,503 | 48,383 / 384 / 32,796 / 42,421 |
| KMeans | K=6, silhouette 0.7335 | K=6, silhouette 0.6985 |
| Overall result | success, 19 min 20 s | success after the Silver fix |

Gold per UTC hour: 80,690 (2022-01-01 03:00), 84,254 (2022-01-02 03:00), 100 and 100
(the earlier samples). The expected total 165,144 was computed as the distinct event
IDs over the four downloaded files, not taken from Gold.

## Task durations (seconds)

| Task | Run 1 | Run 2 |
| --- | --- | --- |
| check_parts_2_and_3 | 5.4 | 0.2 |
| download_utc_hour_sample | 15.0 | 7.7 |
| publish_hour_to_kafka | 288.6 | 154.8 |
| wait_for_committed_bronze | 5.9 | 3.3 |
| build_silver_hudi | 150.1 | 149.3, 200.3, 245.8 (failed); 135.8 after the fix |
| check_silver_quality | 27.5 | 21.6 |
| build_repository_and_contributor_gold | 54.9 | 51.1 |
| build_language_gold | 524.4 | 546.3 |
| train_repository_clusters | 49.6 | 73.6 |
| export_and_validate_hudi_gold | 19.7 | 27.2 |
| publish_gold_to_sql | 1.9 | 5.3 |

Successful tasks of run 2 add up to about 17 minutes. Language lookups are half of each run.
With `BRONZE_MAX_OFFSETS_PER_TRIGGER=10000` Bronze had committed every offset by the time
publication ended, so `wait_for_committed_bronze` needed seconds, not the 150 s limit.

## Memory

Peaks sampled every 5 s with `docker stats`:

| Container (limit) | Run 1 | Run 2 |
| --- | --- | --- |
| pipeline-runner (1,536 MiB) | 1,473 MiB, during Silver | 1,446 / 1,457 / 1,473 in the failed tries; 1,473 after the fix |
| airflow (2,048 MiB) | 1,297 | 1,321 |
| spark-bronze (1,536 MiB) | 863 | 828 |
| kafka (768 MiB) | 586 | 596 |

No container was killed (`OOMKilled=false`, no restarts). The runner stays within
about 60 MiB of its limit during Silver, so there is still little headroom.

## Problem found and fixed: Silver ran out of heap on the second hour

Run 2 failed in `build_silver_hudi` on all three tries with
`java.lang.OutOfMemoryError: Java heap space` inside
`Error upserting bucketType UPDATE`. This was Spark's 768 MB heap, not a Docker kill.

Cause: Silver rescans all Bronze and used to upsert every event. Run 1 had stored the
complete first hour as a single 49.2 MB parquet file group. In run 2, all 80,690 of
those unchanged events arrived again as updates, so Hudi had to merge the whole file
(about 330 MB of JSON) in one task. Run 1 passed only because those events were inserts.
Retries could not help, and every additional hour would make it worse.

Fix (Part 2 code, `storage/silver_job.py` and `storage/hudi_io.py`): before writing,
Silver drops events whose `event_id` and `record_order` it already holds. `record_order`
ends with the SHA-256 of the raw line, so an equal pair is the identical event and the
skipped upsert changed nothing. New events and newer versions are still upserted, and
an empty batch writes nothing. A Spark unit test covers both cases. A side effect,
noted in the data contract, is that `ingested_at` keeps the time an event version was
first written. After clearing the failed tasks of the same run (same source hour, Kafka
publication reused), Silver succeeded in 135.8 s and wrote only the 84,254 new events.

## Language coverage

`data/runtime/reports/language_coverage.json`, saved after each run. The report covers
every hour in Silver, not only the new one.

| Outcome (events / repositories) | Run 1 | Run 2 | Run 2, language step rerun |
| --- | --- | --- | --- |
| From pull-request events | 21,406 / 2,546 | 32,023 / 3,966 | 32,023 / 3,966 |
| Found by the API | 26,127 / 8,802 | 61,411 / 18,093 | 68,541 / 25,223 |
| No language | 13,693 / 2,320 | 26,688 / 4,153 | 27,748 / 5,213 |
| Not found | 14,046 / 3,217 | 35,326 / 6,513 | 36,832 / 8,019 |
| Failed | 0 | 0 | 0 |
| Skipped | 5,618 / 5,618 | 9,696 / 9,696 | **0** |
| GraphQL requests | 143 | 145 | 97 |
| **Unknown events** | **41.24%** | **43.42%** | **39.11%** |

This is the first run of the authenticated GraphQL path inside Docker: 385 requests,
none failed. Runs 1 and 2 stopped at the job's 480 s time budget, not the 500-request
budget, so the least active repositories (one event each) were `skipped`; run 2 had
roughly twice the repositories. Clearing run 2's `build_language_gold` and the tasks
after it (same hour, nothing downloaded or published again) resumed from the cache and
answered every remaining repository in 397 s.

The remaining 39.11% unknown is GitHub's answer, not missing lookups: 22.3% of events
belong to repositories deleted or made private since January 2022 (`not_found`) and
16.8% to repositories where GitHub detects no language (`no_language`). A recent hour
would have fewer deleted repositories. Nothing is guessed.

## Serving checks

| Check | Result |
| --- | --- |
| `docker compose exec -T pipeline-runner python3 -m orchestration.verify_serving` | PASS: validation, rollback, demo/Gold isolation, read-only access |
| `docker compose exec -T superset python /opt/project/dashboard/verify_superset.py --expected-real-events 165144` | PASS: totals, UTC filtering, growth views and provenance; 165,144 real events |
| Growth for 2022-01-02 03:00 | 5,951 of 25,869 repositories have a growth value (the rest had no activity the day before, so NULL); e.g. Python 5,050 -> 9,652 events (+91.13%), JavaScript 11,938 -> 6,376 (-46.59%) |

Growth was checked through the SQL views and Superset's chart API, not visually.

## Problem found and fixed: a rerun republished the old export

The language rerun rebuilt Hudi Gold, but SQL still showed 43.42% unknown. The runner
kept one export per run, and `export_gold.py` reuses a completed export ("A completed
export already exists for this run"), so clearing a run's analytics tasks republished
the tables exported before the rerun. The runner now removes the run's previous export
before exporting (`orchestration/runner.py`, with a unit test). After the fix the
export was written again and SQL shows 39.11% unknown, matching the coverage report.
Final publication: snapshot `2c10c9a4...`, 124,023 rows, 423 language rows.

## Dashboard review after the full hours

With real full-hour data, five Gold charts were technically correct but misleading.
All were fixed in `dashboard/bootstrap_superset.py`; the Gold data is unchanged.

| Chart | Problem with full-hour data | Change |
| --- | --- | --- |
| Hourly activity | A line joined 2022 and 2025 hours, suggesting a steady decline | Bars on a categorical axis, labelled by an hour text column (the first version showed `NaN` labels) |
| Activity by language | Top 20 only: `unknown` showed 45.61% instead of 43.42% | Top 10 plus `Other`; `unknown` now 43.42% |
| Repository / language growth | Led by 1-event baselines (1 -> 30 = +2900%) | Baseline of at least 20 events; top is now e.g. Ruby 402 -> 817 (+103%) |
| Contributor ranking | Led by `github-actions[bot]` and `dependabot[bot]` | Logins ending in `[bot]` excluded in this chart only |
| Repository groups | Unsorted; 1-event repositories first | Sorted by events |

All nine Gold and nine demo chart queries were run as saved through Superset's
chart-data API; `verify_superset.py` still passes with 165,144 events. The demo growth
tables stay empty because its fixture has no previous-day hour.

## Limits

- Two complete hours were tested, not a day. Silver still reads all of Bronze
  (517 MB after two hours). Its write now scales with new events, but the scan and the
  analytics jobs still grow with history.
- The runner's Silver peak is close to its 1,536 MiB limit.
- Language growth compares hours with different coverage; part of the change in
  `unknown` and named languages comes from lookups, not activity.
- Languages from the API describe repositories in December 2026, not in January 2022.

## Repeat the run

```powershell
docker compose up --build -d
docker compose exec -T airflow airflow dags trigger il05_pipeline_manual --run-id fullhour-2022-01-01-03 --conf '{\"source_hour\":\"2022-01-01-03\",\"full_hour\":true}'
```

Wait for success in Airflow (http://localhost:18082), then run the same command for
`2022-01-02-03` and the two checks above. Never run two pipeline runs at once. To retry
a failed run with the same hour, clear its failed tasks:

```powershell
docker compose exec -T airflow airflow tasks clear il05_pipeline_manual -t build_silver_hudi --downstream --only-failed --yes
```
