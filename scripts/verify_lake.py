"""Compare one source JSONL file with Bronze, Silver and quarantine.

Run with spark-submit inside the pipeline runner (see docs/part2-full-hour-validation.md).
Exits non-zero when a source event is missing or altered, or when Silver and
quarantine do not account for every distinct Bronze line.
"""

import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from storage.hudi_io import read_silver

LAKE = "hdfs://namenode:9000/lake"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected", required=True, help="source JSONL, e.g. file:///opt/project/data/...")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("IL05-Verify-Lake")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        # Compare digests: event lines can be large, their SHA-256 is not.
        def digests(frame, column):
            return frame.select(F.sha2(F.col(column), 256).alias("digest"))

        source = digests(spark.read.text(args.expected), "value").cache()
        bronze = digests(spark.read.text(LAKE + "/bronze/github_events"), "value").cache()
        silver_table = read_silver(spark, LAKE + "/silver/github_events")
        silver = digests(silver_table, "payload_json").cache()
        files = spark._jvm.org.apache.hadoop.fs.Path(LAKE + "/quarantine/github_events")
        has_quarantine = files.getFileSystem(spark._jsc.hadoopConfiguration()).exists(files)
        quarantine = (spark.read.schema("raw_event string, reason string")
                      .json(LAKE + "/quarantine/github_events").cache() if has_quarantine else None)

        accounted = silver.union(digests(quarantine, "raw_event")) if has_quarantine else silver
        result = {
            "source_rows": source.count(),
            "bronze_rows": bronze.count(),
            "bronze_distinct_lines": bronze.distinct().count(),
            "source_lines_missing_from_bronze": source.join(bronze, "digest", "left_anti").count(),
            "silver_rows": silver.count(),
            "silver_distinct_event_ids": silver_table.select("event_id").distinct().count(),
            "source_lines_missing_from_silver": source.join(silver, "digest", "left_anti").count(),
            "quarantine_rows": quarantine.count() if has_quarantine else 0,
            "quarantine_distinct_events": quarantine.select("raw_event").distinct().count() if has_quarantine else 0,
            "bronze_lines_unaccounted_for": bronze.join(accounted, "digest", "left_anti").distinct().count(),
        }
        print("LAKE " + json.dumps(result), flush=True)
        if has_quarantine:
            for row in quarantine.groupBy("reason").count().orderBy("reason").collect():
                print("QUARANTINE {} x {}".format(row["count"], row.reason), flush=True)
        failed = [name for name in ("source_lines_missing_from_bronze", "source_lines_missing_from_silver",
                                    "bronze_lines_unaccounted_for") if result[name]]
        if result["silver_rows"] != result["silver_distinct_event_ids"]:
            failed.append("duplicate Silver event IDs")
        if failed:
            raise SystemExit("FAIL: " + ", ".join(failed))
        print("PASS: source preserved in Bronze and Silver; every Bronze line accounted for", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
