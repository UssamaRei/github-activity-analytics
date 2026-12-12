"""Silver events + repository language metadata -> Gold language_activity_hourly.

Language sources, in order (docs/data-contract.md):
1. Pull-request events embed GitHub's own metadata for the repository
   (`payload.pull_request.base.repo.language`). Free, and as of the event.
2. A local JSON cache of earlier API answers.
3. The GitHub API, busiest repositories first. With GITHUB_TOKEN, one GraphQL
   request covers 100 repositories; without it, one REST request covers one and
   GitHub allows only 60 per hour.

Missing languages stay "unknown", never guessed from names. Every run reports why:
no_language (GitHub detects none), not_found (deleted, private or renamed away),
failed (temporary error, retried next run) or skipped (never asked: budget, time,
rate limit or offline). GITHUB_TOKEN is only sent to api.github.com, never stored.

Run on the six-event TEST fixture with FICTIONAL languages (no network):
    python -m analytics.language_metrics --source fixture --languages fixture --output tmp/gold
"""

from __future__ import annotations

import argparse
import json
import os
import re
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from http.client import HTTPException
from pathlib import Path

UNKNOWN = "unknown"
DEFAULT_CACHE = Path(__file__).resolve().parents[1] / "data/cache/repo_languages.json"
API = "https://api.github.com"
GRAPHQL_BATCH = 100
REPO_NAME = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")

# Cached answers. "no_language" and "not_found" expire: a repository can gain
# code or become public again, so they are asked again after NEGATIVE_TTL.
FOUND, NO_LANGUAGE, NOT_FOUND = "found", "no_language", "not_found"
NEGATIVE_TTL = timedelta(days=30)
# Per-run outcomes that are not cached.
EVENT, FAILED, SKIPPED = "event_payload", "failed", "skipped"
OUTCOMES = (EVENT, FOUND, NO_LANGUAGE, NOT_FOUND, FAILED, SKIPPED)
MAX_CONSECUTIVE_FAILURES = 3
CHECKPOINT_EVERY = 20


class TemporaryLookupError(Exception):
    """Network, server or limit error: retry on a later run.

    stop=True means further requests in this run would fail the same way
    (rate limit reached, or the token was rejected).
    """

    def __init__(self, message: str, stop: bool = False):
        super().__init__(message)
        self.stop = stop


def _request_json(url: str, token: str | None, body: dict | None = None, timeout: float = 30):
    request = urllib.request.Request(url, headers={
        "Accept": "application/vnd.github+json", "User-Agent": "IL05-GitHub-Analytics/0.3"})
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    if body is not None:
        request.data = json.dumps(body).encode("utf-8")
        request.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def _answer(language: str | None) -> dict:
    return {"status": FOUND if language else NO_LANGUAGE, "language": language}


def fetch_rest(repo: str, token: str | None = None, request_json=_request_json) -> dict:
    """Look up one repository. Returns {repo: answer}."""
    try:
        return {repo: _answer(request_json(f"{API}/repos/{repo}", token).get("language"))}
    except urllib.error.HTTPError as exc:
        if exc.code in (404, 451):
            return {repo: {"status": NOT_FOUND, "language": None}}
        raise


def fetch_graphql(repos: list, token: str, request_json=_request_json) -> dict:
    """Look up to 100 repositories in one request. Returns {repo: answer}.

    A repository absent from the result had a per-repository temporary error.
    """
    fields = []
    for index, repo in enumerate(repos):
        owner, name = repo.split("/")
        fields.append(f"r{index}:repository(owner:{json.dumps(owner)},name:{json.dumps(name)}){{primaryLanguage{{name}}}}")
    response = request_json(f"{API}/graphql", token, {"query": "{" + " ".join(fields) + "}"})
    errors = response.get("errors") or []
    if any(error.get("type") == "RATE_LIMITED" for error in errors):
        raise TemporaryLookupError("GraphQL rate limit reached", stop=True)
    data = response.get("data")
    if data is None:
        detail = response.get("message") or (errors[0].get("message") if errors else "no reason given")
        raise TemporaryLookupError(f"GraphQL returned no data: {detail}")
    missing = {error["path"][0] for error in errors if error.get("type") == "NOT_FOUND" and error.get("path")}
    answers = {}
    for index, repo in enumerate(repos):
        node = data.get(f"r{index}")
        if node is not None:
            answers[repo] = _answer((node.get("primaryLanguage") or {}).get("name"))
        elif f"r{index}" in missing:
            answers[repo] = {"status": NOT_FOUND, "language": None}
    return answers


def fetch_languages(repos: list, token: str | None) -> dict:
    try:
        return fetch_graphql(repos, token) if token else fetch_rest(repos[0])
    except urllib.error.HTTPError as exc:
        hint = " (GITHUB_TOKEN rejected)" if exc.code == 401 else ""
        raise TemporaryLookupError(f"HTTP {exc.code}{hint}", stop=exc.code in (401, 403, 429)) from exc
    except (OSError, HTTPException, ValueError) as exc:  # network, truncated or invalid response
        raise TemporaryLookupError(f"{type(exc).__name__}: {exc}") from exc


class LanguageCache:
    """Persistent answers plus, for the current run, the outcome of every repo."""

    def __init__(self, path: str | Path = DEFAULT_CACHE, fetch=fetch_languages, now=None):
        self.path = Path(path)
        self.fetch = fetch
        self.now = now or datetime.now(timezone.utc)
        self.entries = self._load()
        self.outcomes: dict = {}
        self.failures: list = []
        self.requests = 0
        self.stop_reason = None

    def _load(self) -> dict:
        if not self.path.exists():
            return {}
        try:
            entries = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(entries, dict):
                raise ValueError("cache must be a JSON object")
            return entries
        except ValueError as exc:
            # A cache can always be rebuilt; keep the bad file for inspection.
            backup = self.path.with_suffix(".corrupt")
            self.path.replace(backup)
            print(f"WARNING: unreadable language cache moved to {backup}: {exc}")
            return {}

    def _is_fresh(self, repo: str) -> bool:
        entry = self.entries.get(repo)
        if not entry:
            return False
        if entry.get("language"):
            return True
        # v0.2 entries have no status, so "null" there is ambiguous: ask again.
        if entry.get("status") not in (NO_LANGUAGE, NOT_FOUND):
            return False
        return self.now - datetime.fromisoformat(entry["fetched_at"]) < NEGATIVE_TTL

    def resolve(self, repo_names, embedded: dict | None = None, allow_fetch: bool = True,
                max_requests: int | None = None, max_seconds: float | None = None) -> dict:
        """Return {repo_name: language or "unknown"} for every requested repo.

        Pass the busiest repos first: when a limit stops the run, the repos left
        unknown are the least active. `embedded` holds languages found in events.
        """
        embedded = embedded or {}
        token = os.getenv("GITHUB_TOKEN") or None
        repos = list(dict.fromkeys(repo_names))
        pending = []
        for repo in repos:
            if repo in embedded or self._is_fresh(repo):
                continue
            if REPO_NAME.fullmatch(repo):
                pending.append(repo)
            else:
                self._store(repo, {"status": NOT_FOUND, "language": None})
        failed = self._fetch_pending(pending, token, max_requests, max_seconds) if allow_fetch else set()
        if pending and not allow_fetch:
            self.stop_reason = "offline"

        result = {}
        for repo in repos:
            entry = self.entries.get(repo) or {}
            if repo in embedded:
                outcome, language = EVENT, embedded[repo]
            elif entry.get("language"):
                outcome, language = FOUND, entry["language"]
            elif repo in failed:
                outcome, language = FAILED, None
            else:
                outcome, language = entry.get("status", SKIPPED), None
            self.outcomes[repo] = outcome
            result[repo] = language or UNKNOWN
        return result

    def _fetch_pending(self, pending, token, max_requests, max_seconds) -> set:
        size = GRAPHQL_BATCH if token else 1
        started, consecutive, failed = time.monotonic(), 0, set()
        for start in range(0, len(pending), size):
            if max_requests is not None and self.requests >= max_requests:
                self.stop_reason = f"request budget ({max_requests}) used"
                break
            if max_seconds is not None and time.monotonic() - started >= max_seconds:
                self.stop_reason = f"time budget ({max_seconds:g}s) used"
                break
            batch = pending[start:start + size]
            self.requests += 1
            try:
                answers = self.fetch(batch, token)
            except TemporaryLookupError as exc:
                self.failures.append(str(exc))
                failed.update(batch)
                consecutive += 1
                if exc.stop or consecutive >= MAX_CONSECUTIVE_FAILURES:
                    self.stop_reason = f"GitHub API: {exc}"
                    break
                continue
            consecutive = 0
            for repo in batch:
                if repo in answers:
                    self._store(repo, answers[repo])
                else:
                    failed.add(repo)
            if self.requests % CHECKPOINT_EVERY == 0:
                self.save()  # a killed job keeps the answers it already paid for
        return failed

    def _store(self, repo: str, answer: dict) -> None:
        self.entries[repo] = {**answer, "fetched_at": self.now.isoformat()}

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        _write_json(self.path, self.entries)


def _write_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, indent=1, sort_keys=True), encoding="utf-8")
    tmp.replace(path)  # atomic: a crash never leaves a half-written file


def coverage_report(repo_event_counts: dict, outcomes: dict) -> dict:
    """Events and repositories per lookup outcome; unknown_* covers the last four."""
    breakdown = {name: {"events": 0, "repositories": 0} for name in OUTCOMES}
    for repo, events in repo_event_counts.items():
        row = breakdown[outcomes[repo]]
        row["events"] += events
        row["repositories"] += 1
    events = sum(row["events"] for row in breakdown.values())
    repositories = sum(row["repositories"] for row in breakdown.values())
    unknown = [breakdown[name] for name in (NO_LANGUAGE, NOT_FOUND, FAILED, SKIPPED)]
    unknown_events = sum(row["events"] for row in unknown)
    unknown_repositories = sum(row["repositories"] for row in unknown)
    return {
        "events": events, "repositories": repositories,
        "unknown_events": unknown_events, "unknown_repositories": unknown_repositories,
        "unknown_event_pct": round(100 * unknown_events / events, 2) if events else 0.0,
        "breakdown": breakdown,
    }


def print_report(report: dict) -> None:
    print(f"language coverage: {report['unknown_event_pct']}% of events unknown "
          f"({report['unknown_events']}/{report['events']} events, "
          f"{report['unknown_repositories']}/{report['repositories']} repositories)")
    for name, row in report["breakdown"].items():
        print(f"  {name}: {row['events']} events, {row['repositories']} repositories")


def embedded_languages(silver) -> dict:
    """Languages GitHub put inside pull-request events, for the event's own repo.

    Uses the base repository only (the head may be a fork) and the latest event
    when several disagree.
    """
    from pyspark.sql import functions as F

    base = "$.payload.pull_request.base.repo."
    rows = (
        silver.where(F.col("event_type").startswith("PullRequest"))
        .select("repo_name", "created_at", "event_id",
                F.get_json_object("payload_json", base + "language").alias("language"),
                F.get_json_object("payload_json", base + "full_name").alias("full_name"))
        .where(F.col("language").isNotNull() & (F.col("full_name") == F.col("repo_name")))
        .groupBy("repo_name")
        .agg(F.max(F.struct("created_at", "event_id", "language")).alias("latest"))
        .select("repo_name", "latest.language")
    )
    return {row.repo_name: row.language for row in rows.collect()}


def language_activity_hourly(silver, languages: dict):
    """One row per (hour_utc, language). Repos missing from `languages` -> unknown."""
    from pyspark.sql import functions as F

    from analytics.repository_metrics import deduplicate

    spark = silver.sparkSession
    mapping = spark.createDataFrame(list(languages.items()), "repo_name string, language string")
    return (
        deduplicate(silver)
        .join(F.broadcast(mapping), "repo_name", "left")
        .withColumn("language", F.coalesce(F.col("language"), F.lit(UNKNOWN)))
        .withColumn("hour_utc", F.date_trunc("hour", F.col("created_at")))
        .groupBy("hour_utc", "language")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("repo_name").alias("repo_count"),
            F.countDistinct("repo_name").alias("active_repositories"),
            F.countDistinct("actor_login").alias("active_contributors"),
        )
        .withColumn("event_date", F.to_date("hour_utc"))
    )


def main(argv=None):
    from pyspark.sql import functions as F

    from analytics.gold_io import GOLD_PATH, SILVER_PATH, build_spark, load_silver, write_gold
    from analytics.repository_metrics import add_growth, deduplicate

    parser = argparse.ArgumentParser(description="Silver -> Gold language activity")
    parser.add_argument('--hour', help='UTC source-hour identity; recompute the complete Silver snapshot')
    parser.add_argument("--source", default="hudi", choices=["hudi", "parquet", "fixture", "cluster-fixture"])
    parser.add_argument("--silver", default=SILVER_PATH)
    parser.add_argument("--output", default=GOLD_PATH)
    parser.add_argument("--format", default="hudi", choices=["hudi", "parquet", "csv", "local-csv"])
    parser.add_argument("--languages", default="cache", choices=["cache", "fixture"],
                        help="'fixture' = FICTIONAL test mapping, no network")
    parser.add_argument("--cache", default=str(DEFAULT_CACHE))
    parser.add_argument("--offline", action="store_true", help="use events and cache only; no API calls")
    parser.add_argument("--max-requests", type=int, default=500,
                        help="API requests per run (100 repositories each with GITHUB_TOKEN, else 1)")
    parser.add_argument("--max-seconds", type=float, default=480,
                        help="stop new lookups after this long; the runner kills jobs at 900s")
    parser.add_argument("--report", help="write the coverage breakdown to this JSON file")
    args = parser.parse_args(argv)

    spark = build_spark("IL05-Language-Metrics")
    try:
        silver = load_silver(spark, args.source, args.silver)
        # Busiest repositories first, so a limited API budget covers the most events.
        counts = deduplicate(silver).groupBy("repo_name").count().orderBy(F.desc("count"), "repo_name")
        repo_event_counts = {row.repo_name: row["count"] for row in counts.collect()}
        repos = list(repo_event_counts)
        if args.languages == "fixture":
            from analytics.fixtures import FICTIONAL_LANGUAGES

            languages = {repo: FICTIONAL_LANGUAGES.get(repo, UNKNOWN) for repo in repos}
        else:
            cache = LanguageCache(args.cache)
            if not args.offline and not os.getenv("GITHUB_TOKEN"):
                print("WARNING: GITHUB_TOKEN not set; GitHub allows only 60 lookups per hour")
            languages = cache.resolve(repos, embedded_languages(silver), allow_fetch=not args.offline,
                                      max_requests=args.max_requests, max_seconds=args.max_seconds)
            cache.save()
            if cache.failures:
                print(f"WARNING: {len(cache.failures)} failed API requests, last: {cache.failures[-1]}")
            report = coverage_report(repo_event_counts, cache.outcomes)
            report.update(hour=args.hour, api_requests=cache.requests, lookups_stopped_by=cache.stop_reason,
                          computed_at=cache.now.isoformat())
            print_report(report)
            if args.report:
                _write_json(Path(args.report), report)
        result = add_growth(language_activity_hourly(silver, languages), keys=("language",))
        path = write_gold(result, "language_activity_hourly", args.output, args.format)
        print(f"wrote language_activity_hourly: {result.count()} rows -> {path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
