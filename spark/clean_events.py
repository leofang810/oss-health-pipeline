"""Clean one hour of GitHub events: keep tracked tools and flatten the core fields.

Run from the project root:
    python spark/clean_events.py data/sample/2026-12-27-15.json.gz
"""
import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

TOOLS_PATH = "config/tools.csv"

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


def flatten_events(events: DataFrame) -> DataFrame:
    """One row per event, with these columns:
    event_id, event_type, action, actor_id, actor_login, repo_id, repo_name, created_at
    """
    return events.select(
        F.col("id").alias("event_id"),
        F.col("type").alias("event_type"),
        F.col("payload.action").alias("action"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.to_timestamp("created_at").alias("created_at"),
    )


def keep_tracked_tools(events: DataFrame, tools: DataFrame) -> DataFrame:
    """Keep only events whose repo_id is in our tool list.

    A left_semi join filters events without adding columns or duplicating rows.
    Events with no repo_id are dropped, because null never matches anything.
    """
    return events.join(F.broadcast(tools), on="repo_id", how="left_semi")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("input_path")
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")

    events = spark.read.schema(EVENT_SCHEMA).json(args.input_path)
    cleaned = keep_tracked_tools(flatten_events(events), read_tools(spark))

    cleaned.printSchema()
    cleaned.show(10, truncate=False)
    print("rows:", cleaned.count())
    print("tools:", cleaned.select("repo_id").distinct().count())

    spark.stop()


if __name__ == "__main__":
    main()
