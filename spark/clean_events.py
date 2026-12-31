"""Clean hourly files of GitHub events and save them as Parquet.

Keeps tracked tools, flattens the core fields, removes duplicates and flags bots.

Run from the project root:
    python spark/clean_events.py data/raw/tracked/2026-12-27-*.json.gz

Output: data/clean/source_hour=2026-12-27-15/event_date=2026-12-27/*.parquet
"""
import argparse
import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

TOOLS_PATH = "config/tools.csv"
BOTS_PATH = "config/bots.csv"
OUTPUT_DIR = "data/clean"

# Matches "name[bot]", and "bot" or "robot" as a separate word, such as "duckdb-bot".
# It does not match names that only contain those letters, such as "JoTalbot".
BOT_PATTERN = r"(?i)(\[bot\]$|(^|[-_])(ro)?bot([-_]|$))"

# Only the fields we need. Spark ignores the rest of each event.
EVENT_SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("type", StringType()),
    StructField("created_at", StringType()),
    StructField("actor", StructType([
        StructField("id", LongType()),
        StructField("login", StringType()),
    ])),
    StructField("repo", StructType([
        StructField("id", LongType()),
        StructField("name", StringType()),
    ])),
    StructField("payload", StructType([
        StructField("action", StringType()),
        StructField("number", LongType()),
        StructField("pull_request", StructType([
            StructField("number", LongType()),
        ])),
        # Comments on pull requests also arrive as "issue", with pull_request filled in.
        StructField("issue", StructType([
            StructField("number", LongType()),
            StructField("created_at", StringType()),
            StructField("closed_at", StringType()),
            StructField("user", StructType([StructField("id", LongType())])),
            StructField("pull_request", StructType([
                StructField("merged_at", StringType()),
            ])),
        ])),
        StructField("review", StructType([
            StructField("state", StringType()),
        ])),
    ])),
])


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.master("local[*]")
        .appName("clean-events")
        # GitHub timestamps are UTC. Without this, Spark uses the laptop's timezone.
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_tools(spark: SparkSession) -> DataFrame:
    tools = spark.read.csv(TOOLS_PATH, header=True)
    return tools.select(F.col("repo_id").cast("long").alias("repo_id"))


def read_bots(spark: SparkSession) -> DataFrame:
    """Known bots whose names don't match BOT_PATTERN."""
    return spark.read.csv(BOTS_PATH, header=True).select("actor_login")


def source_hour_from(input_path: str) -> str:
    """Get the hour from the filename: .../2026-12-27-15.json.gz -> 2026-12-27-15"""
    match = re.fullmatch(r"(\d{4}-\d{2}-\d{2}-\d{1,2})\.json\.gz", Path(input_path).name)
    if not match:
        raise ValueError(f"Expected a file named YYYY-MM-DD-H.json.gz, got: {input_path}")
    return match.group(1)


def flatten_events(events: DataFrame) -> DataFrame:
    """One row per event. The item_* columns describe the issue or pull request it is about.

    GitHub sends full details for issues, but only the number for most pull request
    events, so item_created_at and the columns after it are often null for those.
    """
    item_number = F.coalesce(
        F.col("payload.number"),
        F.col("payload.issue.number"),
        F.col("payload.pull_request.number"),
    )
    is_issue = F.col("payload.issue").isNotNull() & F.col("payload.issue.pull_request").isNull()
    return events.select(
        F.col("id").alias("event_id"),
        F.col("type").alias("event_type"),
        F.col("payload.action").alias("action"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.to_timestamp("created_at").alias("created_at"),
        item_number.alias("item_number"),
        F.when(is_issue, "issue")
        .when(item_number.isNotNull(), "pull_request")
        .alias("item_type"),
        F.col("payload.issue.user.id").alias("item_author_id"),
        F.to_timestamp("payload.issue.created_at").alias("item_created_at"),
        F.to_timestamp("payload.issue.closed_at").alias("item_closed_at"),
        F.to_timestamp("payload.issue.pull_request.merged_at").alias("item_merged_at"),
        F.col("payload.review.state").alias("review_state"),
    )


def keep_tracked_tools(events: DataFrame, tools: DataFrame) -> DataFrame:
    """Keep only events whose repo_id is in our tool list.

    A left_semi join filters events without adding columns or duplicating rows.
    Events with no repo_id are dropped, because null never matches anything.
    """
    return events.join(F.broadcast(tools), on="repo_id", how="left_semi")


def remove_duplicates(events: DataFrame) -> DataFrame:
    """Keep one row per event_id."""
    return events.dropDuplicates(["event_id"])


def flag_bots(events: DataFrame, bots: DataFrame) -> DataFrame:
    """Add is_bot. Bots are flagged, not removed, so each metric can decide."""
    known = F.broadcast(bots.distinct().withColumn("in_bot_list", F.lit(True)))
    return (
        events.join(known, on="actor_login", how="left")
        .withColumn(
            "is_bot",
            F.coalesce(F.col("actor_login").rlike(BOT_PATTERN), F.lit(False))
            | F.coalesce(F.col("in_bot_list"), F.lit(False)),
        )
        .drop("in_bot_list")
    )


def write_events(events: DataFrame, output_dir: str, source_hour: str) -> None:
    """Replace this source file's output, and nothing else.

    Events arrive late, so many source files contain events for the same date.
    Giving each source file its own folder means rerunning one hour can't
    overwrite another hour's events.
    """
    (
        events.withColumn("event_date", F.to_date("created_at"))
        .coalesce(1)  # about 1,000 rows, so avoid many tiny files
        .write.mode("overwrite")
        .partitionBy("event_date")
        .parquet(f"{output_dir}/source_hour={source_hour}")
    )


def clean_file(spark: SparkSession, input_path: str, output_dir: str) -> None:
    source_hour = source_hour_from(input_path)
    events = spark.read.schema(EVENT_SCHEMA).json(input_path)
    tracked = keep_tracked_tools(flatten_events(events), read_tools(spark))
    # Cached because it is used twice, and reading the raw file again is slow.
    cleaned = flag_bots(remove_duplicates(tracked), read_bots(spark)).cache()

    summary = cleaned.agg(
        F.count("*").alias("rows"),
        F.countDistinct("repo_id").alias("tools"),
        F.sum(F.col("is_bot").cast("int")).alias("bots"),
    ).first()
    if summary["rows"] == 0:
        raise RuntimeError(f"No tracked events in {input_path}. Nothing was written.")

    write_events(cleaned, output_dir, source_hour)
    cleaned.unpersist()
    print(f"{source_hour} | rows: {summary['rows']} | tools: {summary['tools']} "
          f"| bot events: {summary['bots']}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("input_paths", nargs="+")
    parser.add_argument("--output-dir", default=OUTPUT_DIR)
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    for input_path in args.input_paths:
        clean_file(spark, input_path, args.output_dir)
    spark.stop()


if __name__ == "__main__":
    main()
