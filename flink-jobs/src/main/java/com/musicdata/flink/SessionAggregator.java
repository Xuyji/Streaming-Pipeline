package com.musicdata.flink;

import com.musicdata.common.ListeningEvent;
import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * Incrementally aggregates a user's events inside a session window, so Flink keeps one small
 * accumulator per open session instead of buffering every event.
 */
public class SessionAggregator
    implements AggregateFunction<ListeningEvent, SessionAggregator.Acc, SessionAggregator.Acc> {

  /** Mutable Flink POJO: public no-arg constructor and public fields. */
  public static class Acc {
    public long plays;
    public long skips;
    public long qualifiedStreams;
    public long totalMsPlayed;

    public Acc() {}
  }

  @Override
  public Acc createAccumulator() {
    return new Acc();
  }

  @Override
  public Acc add(ListeningEvent event, Acc acc) {
    acc.plays++;
    if (event.isSkip()) {
      acc.skips++;
    }
    if (event.isQualifiedStream()) {
      acc.qualifiedStreams++;
    }
    acc.totalMsPlayed += event.msPlayed();
    return acc;
  }

  @Override
  public Acc getResult(Acc acc) {
    return acc;
  }

  /** Session windows merge when a late event bridges two sessions. */
  @Override
  public Acc merge(Acc a, Acc b) {
    Acc merged = new Acc();
    merged.plays = a.plays + b.plays;
    merged.skips = a.skips + b.skips;
    merged.qualifiedStreams = a.qualifiedStreams + b.qualifiedStreams;
    merged.totalMsPlayed = a.totalMsPlayed + b.totalMsPlayed;
    return merged;
  }
}
