package com.musicdata.flink;

import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

/** One listening session: activity from a user with no gap longer than the session gap. */
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public record UserSession(
    String userId,
    long sessionStartMs,
    long sessionEndMs,
    long plays,
    long skips,
    long qualifiedStreams,
    long totalMsPlayed,
    double skipRate) {}
