package com.musicdata.producer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.musicdata.common.EventJson;
import com.musicdata.common.ListeningEvent;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ListeningEventGeneratorTest {

  private static final Instant NOW = Instant.parse("2026-10-13T12:00:00Z");
  private final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);

  @Test
  void popularityIsHeavilySkewedTowardHeadTracks() {
    ListeningEventGenerator gen = new ListeningEventGenerator(10_000, 5_000, 0, 0, 42, clock);
    Map<String, Integer> counts = new HashMap<>();
    for (int i = 0; i < 50_000; i++) {
      counts.merge(gen.next().trackId(), 1, Integer::sum);
    }
    int head = counts.getOrDefault(ListeningEventGenerator.trackId(0), 0);
    int tail = counts.getOrDefault(ListeningEventGenerator.trackId(4_000), 0);
    assertTrue(head > 50 * Math.max(tail, 1), "head=" + head + " tail=" + tail);
  }

  @Test
  void duplicatesReuseTheSameEventId() {
    ListeningEventGenerator gen = new ListeningEventGenerator(1_000, 1_000, 0.5, 0, 7, clock);
    Set<String> ids = new HashSet<>();
    int total = 10_000;
    for (int i = 0; i < total; i++) {
      ids.add(gen.next().eventId());
    }
    int duplicates = total - ids.size();
    assertTrue(duplicates > 2_000 && duplicates < 4_500, "duplicates=" + duplicates);
  }

  @Test
  void lateEventsAreBackdatedButNeverInTheFuture() {
    ListeningEventGenerator gen = new ListeningEventGenerator(1_000, 1_000, 0, 1.0, 3, clock);
    for (int i = 0; i < 1_000; i++) {
      long t = gen.next().eventTimeMs();
      assertTrue(t < NOW.toEpochMilli());
      assertTrue(t >= NOW.toEpochMilli() - 15 * 60 * 1000L);
    }
  }

  @Test
  void countryIsStablePerUser() {
    ListeningEventGenerator gen = new ListeningEventGenerator(1_000, 1_000, 0, 0, 1, clock);
    Map<String, String> userCountry = new HashMap<>();
    for (int i = 0; i < 20_000; i++) {
      ListeningEvent e = gen.next();
      String previous = userCountry.putIfAbsent(e.userId(), e.country());
      if (previous != null) {
        assertEquals(previous, e.country());
      }
    }
  }

  @Test
  void eventsRoundTripThroughSnakeCaseJson() {
    ListeningEvent event = new ListeningEventGenerator(10, 10, 0, 0, 1, clock).next();
    String json = new String(EventJson.toBytes(event));
    assertTrue(json.contains("\"event_time_ms\""), json);
    assertEquals(event, EventJson.fromBytes(json.getBytes(), ListeningEvent.class));
  }

  @Test
  void malformedPayloadIsSkippedNotThrown() {
    assertNull(EventJson.tryFromBytes("{not json".getBytes(), ListeningEvent.class));
  }
}
