package com.musicdata.spark;

import java.util.concurrent.TimeoutException;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.streaming.Trigger;

/**
 * Near-real-time pipeline from Kafka to (1) deduplicated trending charts in Cassandra and (2) a raw
 * data lake on S3 that keeps every parsed event.
 *
 * <p>Guarantees:
 *
 * <ul>
 *   <li><b>Late data:</b> a 15-minute event-time watermark accepts events from devices that sync
 *       late; anything older is dropped from the real-time view. The lake is written before that
 *       filter, so the daily batch still counts it.
 *   <li><b>Duplicates:</b> {@code dropDuplicatesWithinWatermark(event_id)} removes client retries
 *       from the real-time view. The lake keeps them and the daily batch removes them.
 *   <li><b>Effectively-once to Cassandra:</b> Kafka offsets are checkpointed and every write is an
 *       idempotent upsert keyed by (country, window_start, track_id), so a replayed micro-batch
 *       overwrites rather than double-counts.
 *   <li><b>Exactly-once to S3:</b> the Parquet file sink commits through its own metadata log.
 * </ul>
 */
public final class TrendingChartsStreamingJob {

  public static void main(String[] args) throws TimeoutException, StreamingQueryException {
    JobConfig cfg = JobConfig.fromEnv();
    SparkSession spark =
        cfg.applyTo(SparkSession.builder().appName("trending-charts-streaming")).getOrCreate();

    Dataset<Row> kafka =
        spark
            .readStream()
            .format("kafka")
            .option("kafka.bootstrap.servers", cfg.kafkaBootstrap())
            .option("subscribe", cfg.topic())
            .option("startingOffsets", "latest")
            .option("maxOffsetsPerTrigger", cfg.maxOffsetsPerTrigger())
            .option("failOnDataLoss", "false")
            .load();

    Dataset<Row> parsed = Transformations.parseKafkaValue(kafka);

    // 1) Trending: 10-minute windows sliding every minute, upserted into Cassandra.
    Dataset<Row> trending = Transformations.trendingCounts(liveEvents(parsed), "10 minutes", "1 minute");
    VoidFunction2<Dataset<Row>, Long> upsertTrending =
        (batch, batchId) ->
            batch
                .write()
                .format("org.apache.spark.sql.cassandra")
                .option("keyspace", cfg.keyspace())
                .option("table", "track_window_counts")
                .mode(SaveMode.Append)
                .save();

    trending
        .writeStream()
        .queryName("trending-to-cassandra")
        .outputMode(OutputMode.Update())
        .trigger(Trigger.ProcessingTime("30 seconds"))
        .option("checkpointLocation", cfg.checkpointPath() + "/trending")
        .foreachBatch(upsertTrending)
        .start();

    // 2) Data lake: every parsed event as Parquet, partitioned for pruning by the batch job.
    lakeEvents(parsed)
        .writeStream()
        .queryName("raw-events-to-s3")
        .format("parquet")
        .outputMode(OutputMode.Append())
        .partitionBy("event_date", "country")
        .trigger(Trigger.ProcessingTime("1 minute"))
        .option("path", cfg.lakePath())
        .option("checkpointLocation", cfg.checkpointPath() + "/raw-events")
        .start();

    spark.streams().awaitAnyTermination();
  }

  /** Real-time view: drops retries and events more than 15 minutes behind the newest one. */
  static Dataset<Row> liveEvents(Dataset<Row> parsed) {
    return parsed
        .withWatermark("event_ts", "15 minutes")
        .dropDuplicatesWithinWatermark(new String[] {"event_id"});
  }

  /** Lake view: no watermark or dedupe, so late events reach the daily batch. */
  static Dataset<Row> lakeEvents(Dataset<Row> parsed) {
    return parsed.drop("event_ts");
  }
}
