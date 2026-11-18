"""Phase 0 Spark smoke check against M1's canonical Parquet."""
from pyspark.sql import SparkSession

from . import config


def main():
    spark = SparkSession.builder.remote(config.SPARK_REMOTE).appName("kestrel-m2-setup").getOrCreate()
    try:
        assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
        rows = spark.read.parquet(str(config.BOOTSTRAP_CANONICAL_PATH)).count()
        print(f"Phase 0 Spark check passed: {rows:,} M1 rows readable. Analyses arrive in Phase 6.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
