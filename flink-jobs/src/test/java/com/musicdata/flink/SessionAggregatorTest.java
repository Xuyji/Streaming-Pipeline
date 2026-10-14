package com.musicdata.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.musicdata.common.ListeningEvent;
import com.musicdata.common.ListeningEvent.EndReason;
import com.musicdata.common.ListeningEvent.Platform;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.junit.jupiter.api.Test;

class SessionAggregatorTest {

  private final SessionAggregator aggregator = new SessionAggregator();

  private static ListeningEvent event(long msPlayed, EndReason reason) {
    return new ListeningEvent(
        "e", "u1", "t1", "a1", "US", Platform.IOS, 0L, msPlayed, 200_000L, reason);
  }

  @Test
  void countsPlaysSkipsAndQualifiedStreams() {
    SessionAggregator.Acc acc = aggregator.createAccumulator();
    aggregator.add(event(200_000, EndReason.COMPLETED), acc);
    aggregator.add(event(5_000, EndReason.SKIPPED), acc);
    aggregator.add(event(40_000, EndReason.SKIPPED), acc);
    aggregator.add(event(10_000, EndReason.PAUSED), acc);

    assertEquals(4, acc.plays);
    assertEquals(2, acc.skips);
    assertEquals(2, acc.qualifiedStreams);
    assertEquals(255_000, acc.totalMsPlayed);

    UserSession session = SkipRateSessionJob.toSession("u1", new TimeWindow(100, 900), acc);
    assertEquals(0.5, session.skipRate(), 1e-9);
    assertEquals(100, session.sessionStartMs());
    assertEquals(900, session.sessionEndMs());
  }

  @Test
  void mergeCombinesSessionsBridgedByALateEvent() {
    SessionAggregator.Acc a = aggregator.createAccumulator();
    aggregator.add(event(200_000, EndReason.COMPLETED), a);
    SessionAggregator.Acc b = aggregator.createAccumulator();
    aggregator.add(event(3_000, EndReason.SKIPPED), b);

    SessionAggregator.Acc merged = aggregator.merge(a, b);
    assertEquals(2, merged.plays);
    assertEquals(1, merged.skips);
    assertEquals(203_000, merged.totalMsPlayed);
  }
}
