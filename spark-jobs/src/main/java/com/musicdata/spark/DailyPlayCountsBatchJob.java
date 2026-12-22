package com.musicdata.spark;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;

import java.time.LocalDate;
import java.time.ZoneOffset;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

/**
 * Daily batch job: the source of truth for play counts.
 *
 * <p>Reads one day of raw events from the S3 data lake (partition-pruned on {@code event_date}),
 * removes <i>all</i> duplicate event ids (including ones that arrived after the streaming
 * watermark), and writes:
 *
 * <ul>
 *   <li>{@code daily_track_stats} and {@code daily_top_tracks} in Cassandra for serving, and
 *   <li>a curated Parquet table on S3 for analysts and ML feature pipelines.
 * </ul>
 *
 * <p>The job is <b>idempotent</b>: re-running a date overwrites the same Cassandra keys and only that
 * date's S3 partition (dynamic partition overwrite), so backfills are safe.
 *
 * <pre>spark-submit --class com.musicdata.spark.DailyPlayCountsBatchJob spark-jobs.jar 2026-10-12</pre>
 */
public final class DailyPlayCountsBatchJob {

  private static final int TOP_N = 200;

  public static void main(String[] args) {
    LocalDate date = args.length > 0 ? LocalDate.parse(args[0]) : LocalDate.now(ZoneOffset.UTC).minusDays(1);
    JobConfig cfg = JobConfig.fromEnv();
    SparkSession spark =
        cfg.applyTo(SparkSession.builder().appName("daily-play-counts-" + date)).getOrCreate();

    Dataset<Row> events = eventsForDay(spark.read().parquet(cfg.lakePath()), date).cache();

    Dataset<Row> trackStats = Transformations.dailyTrackStats(events);
    Dataset<Row> topTracks = Transformations.dailyTopTracks(spark, events, TOP_N);

    writeCassandra(trackStats, cfg.keyspace(), "daily_track_stats");
    writeCassandra(topTracks, cfg.keyspace(), "daily_top_tracks");

    trackStats
        .write()
        .mode(SaveMode.Overwrite) // dynamic: replaces only this event_date partition
        .partitionBy("event_date")
        .parquet(cfg.curatedPath() + "/daily_track_stats");

    events.unpersist();
    spark.stop();
  }

  /** One day of lake events with every duplicate event id removed. */
  static Dataset<Row> eventsForDay(Dataset<Row> lake, LocalDate date) {
    return Transformations.withEventTime(
            lake.filter(col("event_date").equalTo(lit(date.toString()).cast("date")))
                .drop("event_date"))
        .dropDuplicates("event_id");
  }

  private static void writeCassandra(Dataset<Row> df, String keyspace, String table) {
    df.write()
        .format("org.apache.spark.sql.cassandra")
        .option("keyspace", keyspace)
        .option("table", table)
        .mode(SaveMode.Append)
        .save();
  }
}
