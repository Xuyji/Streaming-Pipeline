package com.musicdata.producer;

import com.musicdata.common.ListeningEvent;
import com.musicdata.common.ListeningEvent.EndReason;
import com.musicdata.common.ListeningEvent.Platform;
import java.time.Clock;
import java.util.Arrays;
import java.util.Random;
import java.util.UUID;

/**
 * Generates realistic synthetic listening events.
 *
 * <ul>
 *   <li>Track popularity follows a Zipf distribution, so charts have a clear head and long tail.
 *   <li>Each user belongs to one country, weighted toward large markets.
 *   <li>A configurable share of events is <b>re-sent</b> (same event id) to mimic client retries.
 *   <li>A configurable share arrives <b>late</b> (event time up to 15 minutes in the past) to mimic
 *       devices syncing after being offline.
 * </ul>
 */
public final class ListeningEventGenerator {

  static final String[] COUNTRIES = {"US", "GB", "JP", "DE", "FR", "BR", "CA", "MX", "AU", "KR"};
  private static final double[] COUNTRY_WEIGHTS = {35, 10, 10, 8, 7, 7, 6, 6, 5, 6};
  private static final Platform[] PLATFORMS = Platform.values();
  private static final long MAX_LATENESS_MS = 15 * 60 * 1000L;

  private final Random random;
  private final Clock clock;
  private final int numUsers;
  private final double duplicateRate;
  private final double lateRate;
  private final double[] trackCdf;
  private final double[] countryCdf;
  private ListeningEvent lastEvent;

  public ListeningEventGenerator(
      int numUsers, int numTracks, double duplicateRate, double lateRate, long seed, Clock clock) {
    if (numUsers <= 0 || numTracks <= 0) {
      throw new IllegalArgumentException("numUsers and numTracks must be positive");
    }
    this.random = new Random(seed);
    this.clock = clock;
    this.numUsers = numUsers;
    this.duplicateRate = duplicateRate;
    this.lateRate = lateRate;
    this.trackCdf = zipfCdf(numTracks, 1.07);
    this.countryCdf = cdf(COUNTRY_WEIGHTS);
  }

  public ListeningEvent next() {
    if (lastEvent != null && random.nextDouble() < duplicateRate) {
      ListeningEvent retry = lastEvent;
      lastEvent = null;
      return retry;
    }

    int track = sample(trackCdf);
    int user = random.nextInt(numUsers);
    long durationMs = trackDurationMs(track);
    EndReason endReason = pickEndReason();
    long msPlayed =
        switch (endReason) {
          case COMPLETED -> durationMs;
          case SKIPPED -> 1_000 + (long) (random.nextDouble() * Math.min(durationMs, 60_000));
          case PAUSED, ERROR -> (long) (random.nextDouble() * durationMs);
        };

    long eventTime = clock.millis();
    if (random.nextDouble() < lateRate) {
      eventTime -= 1 + (long) (random.nextDouble() * MAX_LATENESS_MS);
    }

    lastEvent =
        new ListeningEvent(
            UUID.randomUUID().toString(),
            userId(user),
            trackId(track),
            artistId(track),
            countryForUser(user),
            PLATFORMS[random.nextInt(PLATFORMS.length)],
            eventTime,
            msPlayed,
            durationMs,
            endReason);
    return lastEvent;
  }

  static String userId(int user) {
    return String.format("u%07d", user);
  }

  static String trackId(int track) {
    return String.format("t%06d", track);
  }

  /** Roughly eight tracks per artist; neighbouring ranks share an artist. */
  static String artistId(int track) {
    return String.format("a%05d", track / 8);
  }

  /** Deterministic per track, between 2:00 and 6:00. */
  static long trackDurationMs(int track) {
    return 120_000L + (track * 7_919L) % 240_000L;
  }

  /** Deterministic per user so a user never "moves" between countries. */
  String countryForUser(int user) {
    double u = (Integer.toUnsignedLong(Integer.hashCode(user) * 0x9E3779B9) % 10_000) / 10_000.0;
    int idx = Arrays.binarySearch(countryCdf, u);
    return COUNTRIES[idx >= 0 ? idx : Math.min(-idx - 1, COUNTRIES.length - 1)];
  }

  private EndReason pickEndReason() {
    double r = random.nextDouble();
    if (r < 0.68) return EndReason.COMPLETED;
    if (r < 0.93) return EndReason.SKIPPED;
    if (r < 0.99) return EndReason.PAUSED;
    return EndReason.ERROR;
  }

  private int sample(double[] cdf) {
    int idx = Arrays.binarySearch(cdf, random.nextDouble());
    return Math.min(idx >= 0 ? idx : -idx - 1, cdf.length - 1);
  }

  private static double[] zipfCdf(int n, double exponent) {
    double[] weights = new double[n];
    for (int k = 0; k < n; k++) {
      weights[k] = 1.0 / Math.pow(k + 1, exponent);
    }
    return cdf(weights);
  }

  private static double[] cdf(double[] weights) {
    double total = Arrays.stream(weights).sum();
    double[] cdf = new double[weights.length];
    double running = 0;
    for (int i = 0; i < weights.length; i++) {
      running += weights[i] / total;
      cdf[i] = running;
    }
    cdf[cdf.length - 1] = 1.0;
    return cdf;
  }
}
