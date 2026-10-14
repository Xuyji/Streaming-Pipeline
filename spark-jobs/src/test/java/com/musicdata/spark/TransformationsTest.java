package com.musicdata.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class TransformationsTest {

  private static SparkSession spark;

  // 2026-10-13T12:00:00Z
  private static final long T0 = 1_791_892_800_000L;
  private static final long MIN = 60_000L;

  @BeforeAll
  static void start() {
    spark =
        SparkSession.builder()
            .master("local[2]")
            .appName("transformations-test")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate();
  }

  @AfterAll
  static void stop() {
    spark.stop();
  }

  private static String json(
      String id, String user, String track, String country, long time, long msPlayed, String end) {
    return """
        {"event_id":"%s","user_id":"%s","track_id":"%s","artist_id":"a1","country":"%s",\
        "platform":"IOS","event_time_ms":%d,"ms_played":%d,"track_duration_ms":200000,"end_reason":"%s"}"""
        .formatted(id, user, track, country, time, msPlayed, end);
  }

  private static Dataset<Row> kafkaFrame(List<String> payloads) {
    StructType schema = new StructType().add("value", DataTypes.BinaryType);
    List<Row> rows =
        payloads.stream()
            .map(p -> RowFactory.create((Object) p.getBytes(StandardCharsets.UTF_8)))
            .collect(Collectors.toList());
    return spark.createDataFrame(rows, schema);
  }

  private Dataset<Row> sampleEvents() {
    return Transformations.parseKafkaValue(
        kafkaFrame(
            List.of(
                json("e1", "u1", "t1", "US", T0, 200_000, "COMPLETED"),
                json("e2", "u2", "t1", "US", T0 + MIN, 45_000, "SKIPPED"),
                json("e3", "u1", "t2", "US", T0 + 2 * MIN, 10_000, "SKIPPED"), // not a stream
                json("e4", "u3", "t2", "US", T0 + 3 * MIN, 200_000, "COMPLETED"),
                json("e5", "u4", "t1", "GB", T0 + 4 * MIN, 200_000, "COMPLETED"),
                "{this is not json}")));
  }

  @Test
  void parseDropsMalformedPayloadsAndDerivesEventDate() {
    Dataset<Row> events = sampleEvents();
    assertEquals(5, events.count());
    assertEquals(
        "2026-10-13",
        events.select("event_date").distinct().as(Encoders.STRING()).collectAsList().get(0));
  }

  @Test
  void trendingCountsOnlyQualifiedStreams() {
    List<Row> rows =
        Transformations.trendingCounts(sampleEvents(), "10 minutes", "10 minutes")
            .orderBy("country", "track_id")
            .collectAsList();

    assertEquals(3, rows.size());
    assertEquals("GB/t1=1", key(rows.get(0)));
    assertEquals("US/t1=2", key(rows.get(1)));
    assertEquals("US/t2=1", key(rows.get(2))); // the 10s skip is excluded
  }

  @Test
  void dailyTopTracksRanksPerCountry() {
    List<Row> top =
        Transformations.dailyTopTracks(spark, sampleEvents(), 10)
            .orderBy("country", "rank")
            .collectAsList();

    assertEquals(3, top.size());
    Row usFirst = top.get(1);
    assertEquals("US", usFirst.getAs("country"));
    assertEquals(1, (int) usFirst.getAs("rank"));
    assertEquals("t1", usFirst.getAs("track_id"));
    assertEquals(2L, (long) usFirst.getAs("streams"));
  }

  @Test
  void dailyTrackStatsComputesSkipRateAndUniqueListeners() {
    Row t2 =
        Transformations.dailyTrackStats(sampleEvents())
            .filter("track_id = 't2'")
            .collectAsList()
            .get(0);

    assertEquals(1L, (long) t2.getAs("streams"));
    assertEquals(1L, (long) t2.getAs("unique_listeners"));
    assertEquals(210_000L, (long) t2.getAs("total_ms_played"));
    assertEquals(0.5, (double) t2.getAs("skip_rate"), 1e-9);
  }

  private static String key(Row r) {
    return r.getAs("country") + "/" + r.getAs("track_id") + "=" + r.getAs("streams");
  }
}
