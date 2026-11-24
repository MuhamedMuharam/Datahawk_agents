"""Bonus: a tumbling one-minute window per tenant over the curated stream, in Spark (Task 4).

    python -m kestrel_m2.streaming.windows        needs the spark service and a filled curated topic

Spark reads kestrel.agent.events.curated as a stream (readStream, as in Lab 7 section 3):
    withWatermark('event_time', '60 seconds')         the same 60 s as the consumer's watermark
    dropDuplicatesWithinWatermark(['event_id'])        at-least-once: a curated message sent twice counts once
    groupBy(window(event_time, '1 minute'), tenant_id) events, and denied tool calls
It runs with trigger(availableNow=True): everything in the topic now, then stop (Lab 7 section 4),
into the memory sink in complete mode, and the result is saved to output/stream/tenant_minute.csv.

How late data is handled, in two places:
  1. A record more than 60 s older than the newest accepted event_time of its partition never
     reaches this topic: the consumer rejects it as LATE_BEYOND_WATERMARK (fact_rejected_record).
  2. A record late by up to 60 s is on the topic and is counted in the window of its event_time
     (as the brief requires; never its arrival), so its window's row is updated.
Output modes: complete (the whole table every trigger) is used. update is not supported by the
memory sink; append writes a window only once the watermark (newest event_time - 60 s) passes its
end, so with availableNow the last windows would never be written.
The result is checked against the same count in SQL over stream_activity, the curated table.
"""
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sqlalchemy import create_engine

from kestrel_m2 import config

FIELDS = 'event_id string, tenant_id string, event_type string, status string, event_time_utc string'
SQL_CHECK = """
    SELECT date_trunc('minute', event_time_utc) AS window_start, tenant_id, count(*) AS events,
           count(*) FILTER (WHERE event_type = 'tool.call' AND status = 'denied') AS denied_tool_calls
    FROM stream_activity GROUP BY 1, 2"""


def tenant_minutes(spark):
    """The windowed aggregate over the curated topic, as a pandas DataFrame."""
    events = (spark.readStream.format('kafka')
              .option('kafka.bootstrap.servers', config.SPARK_KAFKA_BOOTSTRAP)
              .option('subscribe', config.CURATED_TOPIC)
              .option('startingOffsets', 'earliest')
              .load()
              .select(F.from_json(F.col('value').cast('string'), FIELDS).alias('e'))
              .select('e.*')
              .withColumn('event_time', F.col('event_time_utc').cast('timestamp')))
    per_minute = (events
                  .withWatermark('event_time', f'{config.WATERMARK_S} seconds')
                  .dropDuplicatesWithinWatermark(['event_id'])
                  .groupBy(F.window('event_time', '1 minute'), 'tenant_id')
                  .agg(F.count('*').alias('events'),
                       F.sum(F.when((F.col('event_type') == 'tool.call') & (F.col('status') == 'denied'), 1)
                             .otherwise(0)).alias('denied_tool_calls')))
    query = (per_minute.writeStream.format('memory').queryName('tenant_minute')
             .outputMode('complete').trigger(availableNow=True).start())
    query.awaitTermination()
    result = spark.sql('SELECT window.start AS window_start, window.end AS window_end, tenant_id, '
                       'events, denied_tool_calls FROM tenant_minute ORDER BY window_start, tenant_id').toPandas()
    return result


def check_against_table(result):
    """The same numbers from stream_activity in PostgreSQL. Returns the rows that differ."""
    engine = create_engine(config.DATABASE_URL)
    try:
        expected = pd.read_sql_query(SQL_CHECK, engine)
    finally:
        engine.dispose()
    expected['window_start'] = pd.to_datetime(expected.window_start, utc=True)
    got = result.assign(window_start=pd.to_datetime(result.window_start, utc=True))   # Spark's UTC session time
    both = got.merge(expected, on=['window_start', 'tenant_id'], how='outer', suffixes=('', '_sql'), indicator=True)
    return both.loc[both._merge.ne('both') | both.events.ne(both.events_sql)
                    | both.denied_tool_calls.ne(both.denied_tool_calls_sql)]


def main():
    spark = SparkSession.builder.remote(config.SPARK_REMOTE).getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    result = tenant_minutes(spark)
    folder = config.OUTPUT_DIR / 'stream'
    folder.mkdir(parents=True, exist_ok=True)
    result.to_csv(folder / 'tenant_minute.csv', index=False)
    print(result.to_string(index=False))
    differences = check_against_table(result)
    print(f'{len(result)} (minute, tenant) windows, {result.events.sum():,} events, '
          f'{result.denied_tool_calls.sum():,} denied tool calls -> {folder / "tenant_minute.csv"}')
    if len(differences):
        raise SystemExit(f'{len(differences)} windows differ from stream_activity:\n{differences.to_string()}')
    print('Every window equals the same count in SQL over stream_activity.')


if __name__ == '__main__':
    main()
