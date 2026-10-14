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
 * Near-real-time pipeline: Kafka -> dedupe -> (1) trending charts in Cassandra, (2) raw data lake on
 * S3.
 *
 * <p>Guarantees:
 *
 * <ul>
 *   <li><b>Late data:</b> a 15-minute event-time watermark accepts events from devices that sync
 *       late; anything older is dropped from the real-time view and picked up by the daily batch.
 *   <li><b>Duplicates:</b> {@code dropDuplicatesWithinWatermark(event_id)} removes client retries.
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

    Dataset<Row> events =
        Transformations.parseKafkaValue(kafka)
            .withWatermark("event_ts", "15 minutes")
            .dropDuplicatesWithinWatermark(new String[] {"event_id"});

    // 1) Trending: 10-minute windows sliding every minute, upserted into Cassandra.
    Dataset<Row> trending = Transformations.trendingCounts(events, "10 minutes", "1 minute");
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

    // 2) Data lake: deduplicated raw events as Parquet, partitioned for pruning by the batch job.
    events
        .drop("event_ts")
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
}
