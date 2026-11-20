"""Checks that Spark is reachable and can read the canonical activity. Replaced by analytics/ in Task 5."""
from pyspark.sql import SparkSession

from . import config


def main():
    spark = SparkSession.builder.remote(config.SPARK_REMOTE).appName("kestrel-m2-setup").getOrCreate()
    try:
        assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
        rows = spark.read.parquet(str(config.CANONICAL_PATH)).count()
        print(f"Spark check passed: {rows:,} canonical rows readable.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
