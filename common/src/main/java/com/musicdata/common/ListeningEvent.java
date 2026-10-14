package com.musicdata.common;

import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

/**
 * One playback of one track by one user, emitted by a client when playback ends.
 *
 * <p>Serialized as snake_case JSON on the {@code listening-events} Kafka topic. The Spark schema in
 * {@code Transformations.EVENT_SCHEMA} must stay in sync with this record.
 */
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public record ListeningEvent(
    String eventId,
    String userId,
    String trackId,
    String artistId,
    String country,
    Platform platform,
    long eventTimeMs,
    long msPlayed,
    long trackDurationMs,
    EndReason endReason) {

  /** Industry-standard threshold: a play counts as a "stream" after 30 seconds. */
  public static final long QUALIFIED_STREAM_MS = 30_000L;

  public boolean isQualifiedStream() {
    return msPlayed >= QUALIFIED_STREAM_MS;
  }

  public boolean isSkip() {
    return endReason == EndReason.SKIPPED;
  }

  public enum Platform { IOS, MACOS, ANDROID, WEB, CARPLAY, HOMEPOD }

  public enum EndReason { COMPLETED, SKIPPED, PAUSED, ERROR }
}
