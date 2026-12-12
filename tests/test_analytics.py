import contextlib
import importlib.util
import io
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from analytics.fixtures import CLUSTER_PROFILES, REPOS_PER_PROFILE, SILVER_COLUMNS, cluster_fixture_rows, load_silver_rows
from analytics.language_metrics import (UNKNOWN, LanguageCache, TemporaryLookupError, coverage_report, fetch_graphql,
                                        fetch_languages)

HAS_SPARK = importlib.util.find_spec("pyspark") is not None


class FixtureTests(unittest.TestCase):
    """Run in CI without pyspark."""

    def test_fixture_has_silver_columns_and_six_ids(self):
        rows = load_silver_rows()
        self.assertEqual(len(rows), 6)
        self.assertEqual({row["event_id"] for row in rows}, {f"demo-00{i}" for i in range(1, 7)})
        self.assertTrue(all(tuple(row) == SILVER_COLUMNS for row in rows))

    def test_created_at_is_utc(self):
        row = load_silver_rows()[0]
        self.assertEqual(row["created_at"], datetime(2025, 1, 1, 15, 0, tzinfo=timezone.utc))
        self.assertEqual(str(row["event_date"]), "2025-01-01")

    def test_cluster_fixture_is_deterministic_and_unique(self):
        first, second = cluster_fixture_rows(), cluster_fixture_rows()
        self.assertEqual(first, second)
        self.assertEqual(len({row["event_id"] for row in first}), len(first))
        self.assertEqual(len({row["repo_name"] for row in first}), len(CLUSTER_PROFILES) * REPOS_PER_PROFILE)


def found(language):
    return {"status": "found", "language": language}


class LanguageCacheTests(unittest.TestCase):
    """No network: the GitHub API is replaced by a fake."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "cache.json"
        self.use_token("")

    def use_token(self, value):
        patcher = patch.dict("os.environ", {"GITHUB_TOKEN": value})
        patcher.start()
        self.addCleanup(patcher.stop)

    def make_cache(self, answers, **kwargs):
        calls = []

        def fake_fetch(repos, token):
            calls.append(list(repos))
            for repo in repos:
                if isinstance(answers.get(repo), Exception):
                    raise answers[repo]
            return {repo: answers[repo] for repo in repos if repo in answers}

        return LanguageCache(self.path, fetch=fake_fetch, **kwargs), calls

    def test_every_unknown_has_a_reason(self):
        cache, _calls = self.make_cache({
            "o/py": found("Python"), "o/docs": {"status": "no_language", "language": None},
            "o/gone": {"status": "not_found", "language": None}, "o/flaky": TemporaryLookupError("HTTP 503"),
        })
        result = cache.resolve(["o/pr", "o/py", "o/docs", "o/gone", "o/flaky", "o/late"],
                               embedded={"o/pr": "Go"}, max_requests=4)
        self.assertEqual(result, {"o/pr": "Go", "o/py": "Python", "o/docs": UNKNOWN,
                                  "o/gone": UNKNOWN, "o/flaky": UNKNOWN, "o/late": UNKNOWN})
        self.assertEqual(cache.outcomes, {"o/pr": "event_payload", "o/py": "found", "o/docs": "no_language",
                                          "o/gone": "not_found", "o/flaky": "failed", "o/late": "skipped"})
        cache.save()
        # Failures and skips are not cached, so they are retried next run.
        self.assertEqual(set(json.loads(self.path.read_text(encoding="utf-8"))), {"o/py", "o/docs", "o/gone"})

    def test_cache_hit_makes_no_request_and_offline_mode(self):
        first, _calls = self.make_cache({"o/py": found("Python")})
        first.resolve(["o/py"])
        first.save()
        again, calls = self.make_cache({})
        self.assertEqual(again.resolve(["o/py", "o/new"], allow_fetch=False), {"o/py": "Python", "o/new": UNKNOWN})
        self.assertEqual((calls, again.outcomes["o/new"], again.stop_reason), ([], "skipped", "offline"))

    def test_negative_answers_expire_and_ambiguous_old_entries_are_rechecked(self):
        now = datetime(2026, 12, 12, tzinfo=timezone.utc)
        self.path.write_text(json.dumps({
            "o/recent": {"status": "no_language", "language": None, "fetched_at": "2026-12-01T00:00:00+00:00"},
            "o/stale": {"status": "not_found", "language": None, "fetched_at": "2026-10-01T00:00:00+00:00"},
            "o/v02-null": {"language": None, "fetched_at": "2026-12-01T00:00:00+00:00"},
            "o/v02-java": {"language": "Java", "fetched_at": "2026-11-24T00:00:00+00:00"},
        }), encoding="utf-8")
        cache, calls = self.make_cache({"o/stale": found("C"), "o/v02-null": found("Go")}, now=now)
        result = cache.resolve(["o/recent", "o/stale", "o/v02-null", "o/v02-java"])
        self.assertEqual(calls, [["o/stale"], ["o/v02-null"]])
        self.assertEqual(result, {"o/recent": UNKNOWN, "o/stale": "C", "o/v02-null": "Go", "o/v02-java": "Java"})

    def test_budget_goes_to_repos_in_given_priority_order(self):
        cache, calls = self.make_cache({"z/busy": found("Rust"), "a/quiet": found("C")})
        self.assertEqual(cache.resolve(["z/busy", "a/quiet"], max_requests=1), {"z/busy": "Rust", "a/quiet": UNKNOWN})
        self.assertEqual(calls, [["z/busy"]])  # not alphabetical
        self.assertIn("request budget", cache.stop_reason)

    def test_time_budget_stops_lookups(self):
        cache, calls = self.make_cache({})
        cache.resolve(["a/1"], max_seconds=0)
        self.assertEqual((calls, cache.outcomes["a/1"]), ([], "skipped"))

    def test_token_batches_one_hundred_repositories_per_request(self):
        self.use_token("test-token")
        repos = [f"o/r{n}" for n in range(250)]
        cache, calls = self.make_cache({repo: found("C") for repo in repos})
        cache.resolve(repos)
        self.assertEqual([len(batch) for batch in calls], [100, 100, 50])

    def test_rate_limit_and_repeated_failures_stop_further_lookups(self):
        cache, calls = self.make_cache({"a/1": TemporaryLookupError("HTTP 403", stop=True), "a/2": found("Go")})
        cache.resolve(["a/1", "a/2"])
        self.assertEqual((calls, cache.outcomes), ([["a/1"]], {"a/1": "failed", "a/2": "skipped"}))
        down = TemporaryLookupError("HTTP 503")
        cache, calls = self.make_cache({f"a/{n}": down for n in range(9)})
        cache.resolve([f"a/{n}" for n in range(9)])
        self.assertEqual(len(calls), 3)

    def test_corrupt_cache_is_set_aside(self):
        self.path.write_text('{"o/py": {"langu', encoding="utf-8")
        with contextlib.redirect_stdout(io.StringIO()):
            cache, _calls = self.make_cache({"o/py": found("Python")})
        self.assertEqual(cache.resolve(["o/py"]), {"o/py": "Python"})
        self.assertTrue(self.path.with_suffix(".corrupt").exists())

    def test_malformed_names_are_never_sent_to_the_api(self):
        cache, calls = self.make_cache({})
        self.assertEqual(cache.resolve(["/", 'o/"){viewer{login}}']), {"/": UNKNOWN, 'o/"){viewer{login}}': UNKNOWN})
        self.assertEqual(calls, [])


class GitHubApiTests(unittest.TestCase):
    def test_graphql_separates_found_empty_missing_and_errored(self):
        response = {
            "data": {"r0": {"primaryLanguage": {"name": "Scala"}}, "r1": {"primaryLanguage": None}, "r2": None, "r3": None},
            "errors": [{"type": "NOT_FOUND", "path": ["r2"]}, {"type": "SERVICE_UNAVAILABLE", "path": ["r3"]}],
        }
        answers = fetch_graphql(["o/a", "o/b", "o/c", "o/d"], "t", request_json=lambda *args: response)
        self.assertEqual({repo: a["status"] for repo, a in answers.items()},
                         {"o/a": "found", "o/b": "no_language", "o/c": "not_found"})  # o/d: retry

    def test_graphql_rate_limit_stops(self):
        with self.assertRaises(TemporaryLookupError) as caught:
            fetch_graphql(["o/a"], "t", request_json=lambda *args: {"errors": [{"type": "RATE_LIMITED"}]})
        self.assertTrue(caught.exception.stop)

    def test_http_errors_are_classified(self):
        def failing(code):
            return patch("urllib.request.urlopen", side_effect=HTTPError("u", code, "m", {}, io.BytesIO()))

        with failing(404):
            self.assertEqual(fetch_languages(["o/a"], None)["o/a"]["status"], "not_found")
        for code, stop in ((401, True), (403, True), (429, True), (502, False)):
            with failing(code), self.assertRaises(TemporaryLookupError) as caught:
                fetch_languages(["o/a"], "t")
            self.assertEqual(caught.exception.stop, stop, code)

    def test_report_counts_events_not_only_repositories(self):
        report = coverage_report({"big/repo": 8, "s/1": 1, "s/2": 1},
                                 {"big/repo": "found", "s/1": "not_found", "s/2": "skipped"})
        self.assertEqual((report["unknown_event_pct"], report["unknown_repositories"]), (20.0, 2))
        self.assertEqual(report["breakdown"]["skipped"], {"events": 1, "repositories": 1})


@unittest.skipUnless(HAS_SPARK, "pyspark not installed")
class SparkAnalyticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from analytics import cluster_repositories, language_metrics, repository_metrics
        from analytics.gold_io import build_spark, load_silver

        cls.metrics = repository_metrics
        cls.languages = language_metrics
        cls.clusters = cluster_repositories
        cls.spark = build_spark("IL05-analytics-tests")
        cls.silver = load_silver(cls.spark, "fixture")
        cls.cluster_silver = load_silver(cls.spark, "cluster-fixture")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def hourly_by_repo(self, silver):
        rows = self.metrics.repository_activity_hourly(silver).collect()
        return {row.repo_name: row for row in rows}

    # --- repository_activity_hourly -------------------------------------
    def test_known_fixture_totals(self):
        result = self.hourly_by_repo(self.silver)
        self.assertEqual(set(result), {"demo-org/alpha", "demo-org/beta"})
        alpha, beta = result["demo-org/alpha"], result["demo-org/beta"]
        self.assertEqual((alpha.event_count, alpha.active_contributors), (4, 3))
        self.assertEqual((beta.event_count, beta.active_contributors), (2, 2))
        self.assertEqual((alpha.push_count, alpha.pr_count, alpha.issue_count), (2, 0, 2))
        self.assertEqual((beta.push_count, beta.pr_count, beta.issue_count), (1, 1, 0))
        self.assertEqual(str(alpha.hour_utc), "2025-01-01 15:00:00")

    def test_replay_does_not_inflate_counts(self):
        replayed = self.silver.unionByName(self.silver)
        self.assertEqual(self.hourly_by_repo(replayed)["demo-org/alpha"].event_count, 4)

    # --- contributor_rankings_daily -------------------------------------
    def test_contributor_rankings(self):
        rows = {r.actor_login: r for r in self.metrics.contributor_rankings(self.silver).collect()}
        # alice 2, bob 2, charlie 2: all tie at rank 1.
        self.assertEqual({login: r.event_count for login, r in rows.items()},
                         {"demo-alice": 2, "demo-bob": 2, "demo-charlie": 2})
        self.assertEqual({r.rank for r in rows.values()}, {1})
        self.assertEqual(rows["demo-alice"].repo_count, 2)

    def test_hourly_contributor_contract_and_reconciliation(self):
        rows = self.metrics.contributor_activity_hourly(self.silver).collect()
        self.assertEqual(sum(row.event_count for row in rows), 6)
        self.assertEqual({row.actor_login for row in rows}, {'demo-alice', 'demo-bob', 'demo-charlie'})
        self.assertEqual({str(row.hour_utc) for row in rows}, {'2025-01-01 15:00:00'})
        self.assertEqual({row.actor_login: row.repo_count for row in rows},
                         {'demo-alice': 2, 'demo-bob': 1, 'demo-charlie': 2})

    # --- growth -----------------------------------------------------------
    def test_growth_compares_same_hour_previous_day(self):
        hourly = self.spark.createDataFrame(
            [
                ("r", datetime(2025, 1, 1, 15), 4),
                ("r", datetime(2025, 1, 2, 14), 100),  # different hour: must be ignored
                ("r", datetime(2025, 1, 2, 15), 6),
                ("r", datetime(2025, 1, 3, 9), 1),     # no row a day earlier
            ],
            "repo_name string, hour_utc timestamp, event_count long",
        )
        rows = {row.hour_utc.day * 100 + row.hour_utc.hour: row for row in self.metrics.add_growth(hourly).collect()}
        self.assertEqual((rows[215].previous_event_count, rows[215].growth_pct), (4, 50.0))
        self.assertIsNone(rows[115].previous_event_count)
        self.assertIsNone(rows[309].growth_pct)

    # --- language_activity_hourly ---------------------------------------
    def test_language_activity_uses_unknown_for_missing(self):
        from analytics.fixtures import FICTIONAL_LANGUAGES

        rows = {r.language: r for r in self.languages.language_activity_hourly(self.silver, FICTIONAL_LANGUAGES).collect()}
        self.assertEqual(set(rows), {"Python", UNKNOWN})
        self.assertEqual((rows["Python"].event_count, rows["Python"].active_contributors), (4, 3))
        self.assertEqual((rows[UNKNOWN].event_count, rows[UNKNOWN].repo_count), (2, 1))

    def test_embedded_languages_use_the_base_repository_and_latest_event(self):
        def event(number, repo, language, full_name=None, kind="PullRequestEvent"):
            payload = {"payload": {"pull_request": {"base": {"repo": {"full_name": full_name or repo, "language": language}}}}}
            return (str(number), kind, repo, datetime(2025, 1, 1, number), json.dumps(payload))

        silver = self.spark.createDataFrame([
            event(1, "o/a", "C"), event(2, "o/a", "Rust"), event(3, "o/null", None),
            event(4, "o/other", "Java", full_name="x/y"), event(5, "o/review", "Go", kind="PullRequestReviewEvent"),
            event(6, "o/push", "Go", kind="PushEvent"),
        ], "event_id string, event_type string, repo_name string, created_at timestamp, payload_json string")
        self.assertEqual(self.languages.embedded_languages(silver), {"o/a": "Rust", "o/review": "Go"})

    # --- repository_clusters --------------------------------------------
    def test_features_are_shares_of_events(self):
        rows = {r.repo_name: r for r in self.clusters.repository_features(self.silver).collect()}
        alpha = rows["demo-org/alpha"]
        self.assertEqual((alpha.event_count, alpha.push_share, alpha.issue_share, alpha.pr_share), (4, 0.5, 0.5, 0.0))

    def test_kmeans_recovers_fixture_profiles_and_explains_them(self):
        features = self.clusters.repository_features(self.cluster_silver)
        clustered, k, scores, _model = self.clusters.fit_clusters(features)
        self.assertEqual(k, 3, scores)
        by_profile = {}
        for row in clustered.collect():
            profile = row.repo_name.split("/")[0].replace("fixture-", "", 1)
            by_profile.setdefault(profile, set()).add(row.cluster_id)
        self.assertTrue(all(len(ids) == 1 for ids in by_profile.values()), by_profile)
        self.assertEqual(len({next(iter(ids)) for ids in by_profile.values()}), 3)
        labels = {c["cluster_id"]: c["label"] for c in self.clusters.explain_clusters(clustered)}
        label = {p: labels[next(iter(ids))] for p, ids in by_profile.items()}
        self.assertIn("single contributor", label["automation"])
        self.assertIn("mostly pushes", label["automation"])
        self.assertIn("many contributors", label["community"])
        self.assertIn("low activity", label["quiet"])

    def test_cluster_label_names_activity_outside_the_three_main_types(self):
        overall = {"event_count": 2, "active_contributors": 1}
        means = {"event_count": 2, "active_contributors": 1, "push_share": 0.04, "pr_share": 0.0, "issue_share": 0.0}
        self.assertIn("mostly other events", self.clusters.describe_cluster(means, overall))
        means.update(push_share=0.4, pr_share=0.3)
        self.assertIn("mixed event types", self.clusters.describe_cluster(means, overall))


if __name__ == "__main__":
    unittest.main()
