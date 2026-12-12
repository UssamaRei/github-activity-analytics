# Part 1 full-hour validation and Part 2 handoff

Validated on 2026-12-04 from integrated commit `ba05644`, on branch
`feature/part-1-full-hour-validation`.

## Source file

- UTC hour: **2022-01-01 03:00–04:00 UTC**.
- Mode: complete real GH Archive hour, downloaded using `--full-hour`.
- Output: `data/downloads/2022-01-01-03-full.jsonl`.
- Uncompressed JSONL size: **333,649,671 bytes** (318.19 MiB).
- Records: **80,690**, all with unique event IDs and timestamps within the selected hour.
- Download and JSONL validation wall time: **55.94 seconds**.
- JSONL SHA-256: `a8a0024333c25d61615c9e37a3691172fe552221d9b99b5efe99fad4e65e08f4`.

The archive remains local and is ignored by Git. To reproduce the input from
the repository root:

```powershell
python -m ingestion.download --hour 2022-01-01-03 --full-hour --output-dir data/downloads
```

For Part 2, start Kafka and the Bronze services on your test stack. Then
publish that same file without a producer limit:

```powershell
docker compose run --rm producer python -m ingestion.producer --input data/downloads/2022-01-01-03-full.jsonl --hour 2022-01-01-03 --manifest data/downloads/2022-01-01-03-full.publish.json
```

Use a new manifest on each independent broker. To test replay on the same
broker, use a separate manifest for the deliberate second publication. A
completed manifest suppresses duplicate publication on retry. On an isolated
Bronze and Silver test with only this archive, expect **80,690 unique IDs**.

## Kafka publication and recovery

The isolated `github_events` topic started empty. A deliberate SIGINT during
publication produced exit code 130 after 26.24 seconds. The producer recorded
a failed manifest with 107 known acknowledgements. Kafka's end offset was 108,
so one more record reached the broker before the producer recorded its acknowledgement.

Retrying with the same manifest and no limit replayed the archive from its first
line. Kafka acknowledged all **80,690** events in **1,285.14 seconds** (21 min
25 sec), measured from producer start through exit. The successful attempt
wrote partition 0 offsets **108–80,797** inclusive, and the broker's end offset
was **80,798**. Invoking the producer again with the completed manifest left
that offset unchanged. The first 108 records are expected duplicates in this
interruption test.

All 12 ingestion tests passed. The downloader recovered from a truncated gzip
in the test suite. An injected persistent network failure exhausted three
attempts with one- and two-second backoffs and left no partial output.

The clean Docker rebuild hit a Docker Hub TLS timeout. The live test mounted
the integrated branch's ingestion source in the cached producer image and
used an isolated Kafka broker. Timing excludes broker startup. Bronze, Silver,
and quarantine were outside this Part 1 run.
