# Part 3 validation: language coverage, Gold and KMeans

Validated on 2026-12-12 from integrated commit `ba05644`.

## Why 79% of test events were unknown

The 200-event test covers 183 repositories. The job allowed 30 lookups per run, one
repository each, in alphabetical order, so two runs could ask about at most 60. The
rest were never looked up but were stored as `unknown`, like repositories that really
have no language.

## New unknown percentage

| Outcome | Same 200 events (183 repositories) | Complete hour 2022-01-01 03:00 UTC, 80,690 events (22,328 repositories) |
| --- | --- | --- |
| Known from pull-request events | 23 events | 21,383 events |
| Known from the GitHub API | 112 | 29,817 |
| No language detected by GitHub | 31 | 14,551 |
| Not found (deleted, private or blocked) | 34 | 14,939 |
| Failed | 0 | 0 |
| Skipped | 0 | 0 |
| **Unknown events** | **32.5%** (before: 79%) | **36.55%** |

Every repository was answered, so the remaining unknowns come from GitHub and not from
the request budget. They stay `unknown`; nothing is guessed. API languages describe the
repository in December 2026, not at the time of the event.

## What changed

- Pull-request events already contain GitHub's language for the repository: no request.
- With `GITHUB_TOKEN`, one GraphQL request covers 100 repositories. The complete hour
  needed 198 requests, about 10 minutes. The first run stopped at the 480 s time budget
  (the runner kills jobs at 900 s) and the second resumed from the cache.
- Busiest repositories first; default budget 500 requests.
- The cache separates "no language" from "not found", asks again after 30 days, saves
  progress during the run and survives a damaged file.
- Each run reports the table above (`data/runtime/reports/language_coverage.json`).

**To reproduce this coverage the machine running the pipeline needs `GITHUB_TOKEN` in
`.env`.** Without it GitHub allows 60 lookups per hour and most repositories are
reported as `skipped`.

## Gold and KMeans on the complete hour

Input: the 80,690-event Silver table from
[Part 2's validation](part2-full-hour-validation.md), after the replay.

| Job | Output | Time |
| --- | --- | --- |
| Repository metrics | 22,328 repository rows; 14,123 contributor rows (hourly and daily) | 36 s |
| Language metrics (cached languages) | 181 languages, including `unknown` | 34 s |
| KMeans | 22,328 repositories, K=6, silhouette 0.7644 | 43 s |
| Dashboard export | four tables accepted by its schema and total checks | 17 s |

| Repositories | Cluster |
| --- | --- |
| 10,374 | low activity, single contributor, mostly pushes |
| 6,533 | low activity, single contributor, mostly other events |
| 1,832 | high activity, single contributor, mixed event types |
| 1,649 | high activity, many contributors, mostly other events |
| 1,560 | high activity, single contributor, mostly pushes |
| 380 | moderate activity, single contributor, mostly issues |

Labels are relative to the average repository in the hour: "many contributors" here
means 2.3 on average. The full hour exposed a wrong label: repositories dominated by
branch creation, stars or forks were called "mixed event types". They are now "mostly
other events". K=6 is the top of the search range; trying up to 10 gave K=9 with only a
slightly better silhouette (0.7768) and groups as small as 68, so the range is unchanged.

## Limits

- Lookups were made on the host with the same code, through an authenticated GitHub CLI.
  The Spark job then ran in Docker from that cache (`--offline`). The job's own
  authenticated request inside Docker has not been exercised.
- Jobs ran with the runner's `spark-submit` command, not through Airflow, and results
  were not published to Superset.
- One hour has no previous day, so growth is null here.
