package com.musicdata.flink;

import com.musicdata.common.EventJson;
import com.musicdata.common.ListeningEvent;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/**
 * Flink job: groups each user's listening events into sessions (30 minutes of inactivity closes a
 * session) and publishes per-session skip rate and listening time to the {@code user-sessions}
 * topic. These are inputs to recommendation and "taste" models.
 *
 * <ul>
 *   <li>Event-time processing with bounded out-of-orderness watermarks and idle-partition handling.
 *   <li>Keyed-state deduplication with TTL.
 *   <li>Late events go to a side output (dead-letter topic) instead of being silently lost.
 *   <li>Exactly-once end to end: checkpointing + transactional Kafka sink.
 * </ul>
 */
public final class SkipRateSessionJob {

  static final OutputTag<ListeningEvent> LATE_EVENTS = new OutputTag<>("late-events") {};

  public static void main(String[] args) throws Exception {
    ParameterTool params = ParameterTool.fromArgs(args);
    String bootstrap = params.get("bootstrap", "localhost:9092");
    String inputTopic = params.get("input-topic", "listening-events");
    String sessionTopic = params.get("output-topic", "user-sessions");
    String lateTopic = params.get("late-topic", "listening-events-late");
    Duration sessionGap = Duration.ofMinutes(params.getInt("session-gap-minutes", 30));

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.enableCheckpointing(60_000, CheckpointingMode.EXACTLY_ONCE);
    env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30_000);

    KafkaSource<ListeningEvent> source =
        KafkaSource.<ListeningEvent>builder()
            .setBootstrapServers(bootstrap)
            .setTopics(inputTopic)
            .setGroupId("skip-rate-sessions")
            .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST))
            .setValueOnlyDeserializer(new ListeningEventDeserializer())
            .build();

    WatermarkStrategy<ListeningEvent> watermarks =
        WatermarkStrategy.<ListeningEvent>forBoundedOutOfOrderness(Duration.ofMinutes(5))
            .withTimestampAssigner((event, ts) -> event.eventTimeMs())
            .withIdleness(Duration.ofMinutes(1));

    DataStream<ListeningEvent> deduped =
        env.fromSource(source, watermarks, "kafka:" + inputTopic)
            .keyBy(ListeningEvent::eventId)
            .filter(new DeduplicateByEventId())
            .name("dedupe-by-event-id");

    SingleOutputStreamOperator<UserSession> sessions =
        deduped
            .keyBy(ListeningEvent::userId)
            .window(EventTimeSessionWindows.withGap(sessionGap))
            .allowedLateness(Duration.ofMinutes(5))
            .sideOutputLateData(LATE_EVENTS)
            .aggregate(new SessionAggregator(), new ToUserSession())
            .name("sessionize");

    sessions
        .sinkTo(kafkaSink(bootstrap, sessionTopic, UserSession::userId, "user-sessions"))
        .name("kafka:" + sessionTopic);

    sessions
        .getSideOutput(LATE_EVENTS)
        .sinkTo(kafkaSink(bootstrap, lateTopic, ListeningEvent::userId, "late-events"))
        .name("kafka:" + lateTopic);

    env.execute("skip-rate-sessions");
  }

  /** Attaches window bounds and the user key to the incremental aggregate. */
  static class ToUserSession
      extends ProcessWindowFunction<SessionAggregator.Acc, UserSession, String, TimeWindow> {
    @Override
    public void process(
        String userId,
        Context ctx,
        Iterable<SessionAggregator.Acc> accs,
        Collector<UserSession> out) {
      SessionAggregator.Acc acc = accs.iterator().next();
      out.collect(toSession(userId, ctx.window(), acc));
    }
  }

  static UserSession toSession(String userId, TimeWindow window, SessionAggregator.Acc acc) {
    double skipRate = acc.plays == 0 ? 0.0 : (double) acc.skips / acc.plays;
    return new UserSession(
        userId,
        window.getStart(),
        window.getEnd(),
        acc.plays,
        acc.skips,
        acc.qualifiedStreams,
        acc.totalMsPlayed,
        skipRate);
  }

  /** Malformed messages deserialize to null, which the Kafka source skips. */
  static class ListeningEventDeserializer extends AbstractDeserializationSchema<ListeningEvent> {
    @Override
    public ListeningEvent deserialize(byte[] message) {
      return EventJson.tryFromBytes(message, ListeningEvent.class);
    }
  }

  interface KeyFn<T> extends java.io.Serializable {
    String key(T value);
  }

  static <T> KafkaSink<T> kafkaSink(
      String bootstrap, String topic, KeyFn<T> keyFn, String transactionalIdPrefix) {
    SerializationSchema<T> keySchema = v -> keyFn.key(v).getBytes(StandardCharsets.UTF_8);
    SerializationSchema<T> valueSchema = EventJson::toBytes;
    return KafkaSink.<T>builder()
        .setBootstrapServers(bootstrap)
        .setRecordSerializer(
            KafkaRecordSerializationSchema.<T>builder()
                .setTopic(topic)
                .setKeySerializationSchema(keySchema)
                .setValueSerializationSchema(valueSchema)
                .build())
        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .setTransactionalIdPrefix(transactionalIdPrefix)
        // Must not exceed the broker's transaction.max.timeout.ms (15 minutes by default).
        .setProperty("transaction.timeout.ms", "900000")
        .build();
  }
}
