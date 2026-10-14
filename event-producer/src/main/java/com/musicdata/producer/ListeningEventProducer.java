package com.musicdata.producer;

import com.musicdata.common.EventJson;
import com.musicdata.common.ListeningEvent;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Publishes synthetic listening events to Kafka at a fixed rate.
 *
 * <p>Records are keyed by user id so all events for a user land on one partition, which preserves
 * per-user ordering for downstream sessionization (Flink). The producer is idempotent with
 * {@code acks=all}, so broker-side retries never create duplicates.
 *
 * <pre>
 * java -jar event-producer.jar --bootstrap localhost:9092 --topic listening-events --rate 2000
 * </pre>
 */
public final class ListeningEventProducer {

  private static final Logger LOG = LoggerFactory.getLogger(ListeningEventProducer.class);

  public static void main(String[] args) throws InterruptedException {
    Map<String, String> opts = parseArgs(args);
    String bootstrap = opts.getOrDefault("bootstrap", env("KAFKA_BOOTSTRAP", "localhost:9092"));
    String topic = opts.getOrDefault("topic", env("KAFKA_TOPIC", "listening-events"));
    int rate = Integer.parseInt(opts.getOrDefault("rate", env("EVENTS_PER_SECOND", "1000")));
    long durationSec = Long.parseLong(opts.getOrDefault("duration-seconds", "0"));
    int users = Integer.parseInt(opts.getOrDefault("users", "200000"));
    int tracks = Integer.parseInt(opts.getOrDefault("tracks", "50000"));

    ListeningEventGenerator generator =
        new ListeningEventGenerator(users, tracks, 0.02, 0.03, System.nanoTime(), Clock.systemUTC());

    AtomicLong sent = new AtomicLong();
    AtomicLong failed = new AtomicLong();

    try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(producerProps(bootstrap))) {
      Runtime.getRuntime().addShutdownHook(new Thread(producer::flush));
      LOG.info("Producing {} events/s to {} on {}", rate, topic, bootstrap);

      long start = System.nanoTime();
      long nanosPerEvent = TimeUnit.SECONDS.toNanos(1) / Math.max(rate, 1);
      long next = start;
      long lastReport = start;

      while (durationSec <= 0 || System.nanoTime() - start < TimeUnit.SECONDS.toNanos(durationSec)) {
        ListeningEvent event = generator.next();
        producer.send(
            new ProducerRecord<>(topic, event.userId(), EventJson.toBytes(event)),
            (metadata, error) -> {
              if (error != null) {
                failed.incrementAndGet();
                LOG.warn("Send failed: {}", error.toString());
              } else {
                sent.incrementAndGet();
              }
            });

        next += nanosPerEvent;
        long sleepNanos = next - System.nanoTime();
        if (sleepNanos > 0) {
          TimeUnit.NANOSECONDS.sleep(sleepNanos);
        }
        if (System.nanoTime() - lastReport > TimeUnit.SECONDS.toNanos(10)) {
          LOG.info("sent={} failed={}", sent.get(), failed.get());
          lastReport = System.nanoTime();
        }
      }
    }
    LOG.info("Done. sent={} failed={}", sent.get(), failed.get());
  }

  static Properties producerProps(String bootstrap) {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    // Durability + no duplicates from producer retries.
    props.put(ProducerConfig.ACKS_CONFIG, "all");
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
    // Throughput: batch and compress.
    props.put(ProducerConfig.LINGER_MS_CONFIG, "20");
    props.put(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(128 * 1024));
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
    props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "120000");
    return props;
  }

  static Map<String, String> parseArgs(String[] args) {
    Map<String, String> opts = new HashMap<>();
    for (int i = 0; i < args.length - 1; i += 2) {
      if (!args[i].startsWith("--")) {
        throw new IllegalArgumentException("Expected --name value pairs, got: " + args[i]);
      }
      opts.put(args[i].substring(2), args[i + 1]);
    }
    return opts;
  }

  private static String env(String name, String fallback) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? fallback : value;
  }
}
