# Shared data contract - integrated v0.3

These conventions describe how components connect. They do not assign work.

## Source and Kafka

- Source: public GH Archive hourly JSON gzip files; timestamps are UTC.
- Fixture: six fictional events in `data/samples/`, labeled separately from real data.
- Topic: `github_events` (required by IL-05); one partition for the local demo.
- Internal broker: `kafka:9092`; host broker: `localhost:29092` by default.
- Message key: UTF-8 `repo.name` so a repository's events share a partition.
- Message value: original UTF-8 JSON line, with its record-ending newline removed.
- No wrapper and no JSON reserialization. Extra fields are preserved.
- Validated fields: nonempty string `id`, `type`, `actor.login`, `repo.name`,
  timezone-aware `created_at`, and object `payload`.
- Other event types are retained, not silently filtered. Analytics can later select
  push, issue, and pull-request events.
- Delivery: at least once. Replaying a file repeats records. Bronze preserves
  duplicates; Silver deduplicates/upserts on the source event `id`.
- A producer run may publish a prefix before encountering a bad line. It exits
  with an error rather than claiming the whole file succeeded.

## Hourly ingestion handoff

- Download with `python -m ingestion.download --hour YYYY-MM-DD-HH --output-dir data/downloads`
  and repeat `--hour` to select more hours. The default is a sample of up to 1,000
  events per hour. Supply `--limit N` for another sample size or `--full-hour`
  to read the entire archive. Output names are `<hour>-sample-<N>.jsonl` or
  `<hour>-full.jsonl`. Files appear at these paths after a successful download.
  Keep the directory on persistent storage so retries reuse completed files.
  Temporary network and gzip read failures get up to three attempts.
- Publish each downloaded file with `python -m ingestion.producer --input FILE --hour YYYY-MM-DD-HH --manifest MANIFEST.json`.
  Use the file's archive hour and a distinct manifest path per input selection
  and Kafka destination. Run one publisher at a time for each manifest and
  keep the input immutable during a run. The producer reads the entire input
  by default. An explicit producer `--limit N` applies to that publication only.
- Both commands return 0 on success (including an already completed selection),
  1 on a processing failure and 2 for invalid CLI arguments. The producer
  returns 130 on keyboard interruption.
- The manifest records `source_hour_utc`, `input_sha256`, `limit`, `brokers`,
  `topic`, `status`, `records_sent`, `offsets`, and `error`. The source hour
  comes from the archive selection. The payload and original event ID are
  unchanged.
- Use only a manifest with `status: complete` to drive Bronze completion.
  Its `offsets` object is keyed by Kafka partition. Each entry contains the
  inclusive `first_offset` and `last_offset` and the acknowledged
  `records_sent` for that partition. Other producers may have written within
  the range. A Bronze checkpoint must commit a next offset at least
  `last_offset + 1` in every listed partition.
- On a reported failure, `status: failed` records known acknowledgments for
  that attempt and an error. Abrupt termination can leave `status: running`
  with only the initial counters. Kafka may have accepted an event whose
  acknowledgment was lost. Rerun with the same input and manifest to replay
  from the start. Bronze can contain duplicates and Silver deduplicates by
  event ID. A successful retry records that attempt's acknowledgments.
  Keep completed manifests with the Kafka data they describe. If the topic
  or cluster is recreated, use fresh manifests before republishing.

## HDFS locations

| HDFS path (under `hdfs://namenode:9000`) | Contents |
| --- | --- |
| `/lake/bronze/github_events` | Raw JSONL, including replay duplicates |
| `/checkpoints/github_events_bronze` | Durable stream progress |
| `/lake/silver/github_events` | Valid Hudi events keyed by event ID |
| `/lake/quarantine/github_events` | Invalid records and reasons |
| `/lake/gold/repository_activity_hourly` | Repository activity and growth |
| `/lake/gold/language_activity_hourly` | Language activity and growth |
| `/lake/gold/contributor_activity_hourly` | Hourly contributors |
| `/lake/gold/contributor_rankings_daily` | Additional daily rankings |
| `/lake/gold/repository_clusters` | KMeans assignments and explanations |
| `/lake/models/repository-kmeans` | Fitted model |

The streaming query starts at earliest retained Kafka offsets only for its **first**
run. Subsequent runs resume the checkpoint. Kafka keeps approximately 24 hours of
data locally; if the job falls behind retention, it fails rather than hiding lost data.
Do not delete a checkpoint while retaining the associated sink and claim a clean replay.

## Silver columns

| Column | Type | Notes |
| --- | --- | --- |
| `event_id` | string | Source event ID and Hudi record key |
| `event_type` | string | Source event type |
| `actor_id` | bigint, nullable | Source actor ID when present |
| `actor_login` | string | Validated actor login |
| `repository_id` | bigint, nullable | Source repository ID when present |
| `repo_name` | string | Validated repository name |
| `created_at` | timestamp | Normalized to UTC |
| `event_date` | date | UTC calendar date derived from `created_at` |
| `ingested_at` | timestamp | UTC processing time |
| `payload_json` | string | Exact original event JSON line, including unknown fields |
| `record_order` | string | Deterministic source timestamp plus source-line SHA-256; Hudi precombine field |

Silver uses `event_id` as its Hudi record key and partitions by UTC `event_date`.
The global Bloom index keeps event IDs unique if a corrected record moves to
another date partition. Hudi's `record_order` precombine value is the source
`updated_at` timestamp when valid, otherwise `created_at`, normalized to UTC and
followed by a SHA-256 of the exact raw event line. Duplicate IDs therefore select
the latest source update/event time deterministically, with a stable hash tie-break.
`ingested_at` records processing time and is not used to choose a winner.
Run `docker compose run --rm spark-silver` to reprocess Bronze: valid rows are
validated and upserted, while invalid rows are appended to quarantine with the
original record and a human-readable reason. `payload_json` contains the complete
original event JSON line, preserving unknown source fields. Re-running can add
duplicate quarantine entries; it does not increase the current Silver record
count for the same event IDs.

Silver still rescans all of Bronze, but only upserts **new or changed** events: a
winner whose `event_id` and `record_order` Silver already holds is the identical
source line and is skipped. Upserting it again changed nothing but made Hudi rewrite
whole file groups, which ran out of memory on the second complete hour. As a
consequence `ingested_at` keeps the time an event version was first written to Silver.

If `/lake/silver/github_events` already contains a table created by the earlier
unpartitioned contract (with `repo_id` and `ingested_at` precombine), do not point
the partitioned writer at it and do not delete it. Hudi table partition settings
are established at table creation; preserve that table and perform a separately
reviewed Bronze-to-new-table migration before switching the canonical path.

The reusable Spark reader is `storage/hudi_io.py::read_silver(spark, path)`.
`analytics/read_silver.py` uses it to load the Hudi table, check the contract
columns, and run an event-type count. See `analytics/README.md` for its command.

## Analytics definitions to preserve

- `event_count`: number of deduplicated events, not number of commits.
- `active_contributors`: distinct actors observed in the selected event types;
  this includes accounts that might be bots unless explicitly filtered.
- Trends must compare matching UTC periods and state how growth is calculated.
- Language is **not a universal field on GH Archive events**. Language analytics
  needs repository metadata enrichment and caching (e.g. GitHub's repository API).
  Store unknown languages explicitly; do not infer a language from a repo name.

- KMeans groups repositories by documented activity features; it is not a
  prediction model. Selected: features `event_count`, `active_contributors`,
  `push_share`, `pr_share`, `issue_share` over a UTC period; `log1p` on the two
  counts, then `StandardScaler` (mean 0, std 1); K chosen by best silhouette in
  [2, 6] unless forced; seed 42. Settings and cluster explanations are saved as JSON.

## Gold tables

Produced by `analytics/` (see [analytics/README.md](../analytics/README.md) for
commands). All tables live under `hdfs://namenode:9000/lake/gold/<table>`, are Hudi
snapshots keyed as below with `computed_at` as precombine column, and are partitioned
by the listed date column (Hive-style). Example exports from **test fixtures**:
`data/samples/gold/`.

| Table | Record key | Partition |
| --- | --- | --- |
| `repository_activity_hourly` | `hour_utc`, `repo_name` | `event_date` |
| `contributor_rankings_daily` | `event_date`, `actor_login` | `event_date` |
| `language_activity_hourly` | `hour_utc`, `language` | `event_date` |
| `repository_clusters` | `snapshot_utc`, `repo_name` | `period_end` |
| `contributor_activity_hourly` | `hour_utc`, `actor_login` | `event_date` |

**repository_activity_hourly:** `hour_utc` (timestamp, UTC hour start), `repo_name`,
`event_count`, `push_count`, `pr_count`, `issue_count`, `active_contributors` (long),
`event_date` (date), `previous_event_count` (long, nullable), `growth_pct` (double,
nullable), `computed_at` (timestamp).

**contributor_rankings_daily:** `event_date`, `actor_login`, `event_count`,
`repo_count` (distinct repositories), `rank` (1 = most events that UTC day; ties share
a rank), `computed_at`.

**language_activity_hourly:** `hour_utc`, `language` (GitHub primary language or
`unknown`), `event_count`, `repo_count`, `active_repositories` (same repository count), `active_contributors` (distinct actors across
that language's repositories), `event_date`, `previous_event_count`, `growth_pct`,
`computed_at`.

**contributor_activity_hourly:** `hour_utc`, `actor_login`, `event_count`, `repo_count`, `event_date`, `computed_at`.

**repository_clusters:** `snapshot_utc` (UTC timestamp), `period_start`, `period_end` (dates), `repo_name`,
`cluster_id`, `cluster_label` (readable description), `event_count`,
`active_contributors`, `push_share`, `pr_share`, `issue_share` (raw, unscaled),
`k`, `silhouette`, `computed_at`.

**Growth:** `growth_pct = (event_count - previous_event_count) / previous_event_count * 100`,
rounded to 2 decimals, where `previous_event_count` is the value for the **same key
and same UTC hour one day earlier**. Null when that earlier row does not exist (the
hour may not have been ingested) or is 0.

**Language enrichment:** sources in order: (1) `pull_request.base.repo.language`
inside pull-request events, when `full_name` matches the event's repository (latest
event wins); (2) the local cache; (3) the GitHub API, busiest repositories first:
GraphQL `primaryLanguage` in batches of 100 with `GITHUB_TOKEN`, otherwise
`GET /repos/{repo_name}`. API values describe the repository at lookup time, not at
event time. Each unknown has one reason in the run's coverage report:

| Outcome | Meaning | Cached |
| --- | --- | --- |
| `event_payload` | known from a pull-request event | no, read again from Silver |
| `found` | known from the API | yes |
| `no_language` | repository exists, GitHub detects no language | 30 days |
| `not_found` | deleted, private, blocked or invalid name | 30 days |
| `failed` | temporary API error | no, retried next run |
| `skipped` | never asked: request/time budget, rate limit or offline | no |

The last four are stored as `unknown` in Gold. Cache entries hold `status`,
`language` and `fetched_at`; older entries without `status` and language are asked again.

## Integrated snapshot and serving behavior

Silver retains the six fictional sample IDs for replay demonstrations. The real
analytics reader excludes those known IDs. Fixture modes are only for previews.

Jobs accept `--hour` as a stable UTC source/snapshot identity. Silver scans the
complete Bronze history; analytics scans the current full Silver snapshot.
Gold uses Hudi `insert_overwrite_table` so enrichment changes cannot leave stale
aggregate keys. The SQL exporter reads four complete Gold tables and publishes
them in one transaction. Daily rankings are additional to the hourly contract.

`demo` contains the labeled SQL fixture; `gold` contains validated real exports.
Growth views compare the same key/hour one day earlier. Missing/zero baselines
yield NULL. All services start with `docker compose up --build -d`.
See [integration details](part4-integration.md).
