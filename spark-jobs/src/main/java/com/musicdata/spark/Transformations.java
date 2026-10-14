package com.musicdata.spark;

import static org.apache.spark.sql.functions.approx_count_distinct;
import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.countDistinct;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.to_date;
import static org.apache.spark.sql.functions.when;
import static org.apache.spark.sql.functions.window;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/**
 * Pure DataFrame transformations shared by the streaming and batch jobs. Kept free of I/O so they
 * can be unit-tested against small in-memory DataFrames.
 */
public final class Transformations {

  /** Must match {@code com.musicdata.common.ListeningEvent} (snake_case JSON). */
  public static final StructType EVENT_SCHEMA =
      new StructType()
          .add("event_id", DataTypes.StringType)
          .add("user_id", DataTypes.StringType)
          .add("track_id", DataTypes.StringType)
          .add("artist_id", DataTypes.StringType)
          .add("country", DataTypes.StringType)
          .add("platform", DataTypes.StringType)
          .add("event_time_ms", DataTypes.LongType)
          .add("ms_played", DataTypes.LongType)
          .add("track_duration_ms", DataTypes.LongType)
          .add("end_reason", DataTypes.StringType);

  public static final long QUALIFIED_STREAM_MS = 30_000L;

  private Transformations() {}

  /**
   * Parses the Kafka {@code value} column into typed event columns plus {@code event_ts} and
   * {@code event_date}. Malformed payloads (null after parsing) are dropped.
   */
  public static Dataset<Row> parseKafkaValue(Dataset<Row> kafka) {
    return withEventTime(
        kafka
            .select(from_json(col("value").cast("string"), EVENT_SCHEMA).as("e"))
            .select("e.*")
            .filter(col("event_id").isNotNull().and(col("event_time_ms").isNotNull())));
  }

  public static Dataset<Row> withEventTime(Dataset<Row> events) {
    return events
        .withColumn("event_ts", expr("timestamp_millis(event_time_ms)"))
        .withColumn("event_date", to_date(col("event_ts")));
  }

  public static Column isQualifiedStream() {
    return col("ms_played").geq(QUALIFIED_STREAM_MS);
  }

  /**
   * Sliding-window stream counts per (country, track). Used for the "trending now" chart. Works on
   * both streaming and batch DataFrames.
   */
  public static Dataset<Row> trendingCounts(
      Dataset<Row> events, String windowDuration, String slideDuration) {
    return events
        .filter(isQualifiedStream())
        .groupBy(
            window(col("event_ts"), windowDuration, slideDuration), col("country"), col("track_id"))
        .agg(count(lit(1)).as("streams"), approx_count_distinct("user_id").as("listeners"))
        .select(
            col("country"),
            col("window.start").as("window_start"),
            col("window.end").as("window_end"),
            col("track_id"),
            col("streams"),
            col("listeners"));
  }

  /** Per-track daily rollup: the batch "source of truth" for play counts. */
  public static Dataset<Row> dailyTrackStats(Dataset<Row> events) {
    return events
        .groupBy(col("event_date"), col("track_id"), col("artist_id"))
        .agg(
            sum(when(isQualifiedStream(), 1L).otherwise(0L)).as("streams"),
            countDistinct(when(isQualifiedStream(), col("user_id"))).as("unique_listeners"),
            sum(col("ms_played")).as("total_ms_played"),
            avg(when(col("end_reason").equalTo("SKIPPED"), 1.0).otherwise(0.0)).as("skip_rate"));
  }

  /** Top-N tracks per (country, day), ranked with a window function in Spark SQL. */
  public static Dataset<Row> dailyTopTracks(SparkSession spark, Dataset<Row> events, int topN) {
    events.createOrReplaceTempView("events_for_top_tracks");
    return spark.sql(
        """
        WITH streams AS (
          SELECT country, event_date, track_id, first(artist_id) AS artist_id, count(*) AS streams
          FROM events_for_top_tracks
          WHERE ms_played >= %d
          GROUP BY country, event_date, track_id
        ),
        ranked AS (
          SELECT *, CAST(row_number() OVER (
                   PARTITION BY country, event_date
                   ORDER BY streams DESC, track_id ASC) AS INT) AS rank
          FROM streams
        )
        SELECT country, event_date, rank, track_id, artist_id, streams
        FROM ranked
        WHERE rank <= %d
        """
            .formatted(QUALIFIED_STREAM_MS, topN));
  }
}
