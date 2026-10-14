-- Query-driven Cassandra model for serving listening analytics.
-- Local dev uses RF=1. In production use NetworkTopologyStrategy with RF=3 per data center
-- and LOCAL_QUORUM reads/writes so each DC serves traffic independently.
CREATE KEYSPACE IF NOT EXISTS music_analytics
  WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1};

-- "Trending now" per country. One partition per (country, window) holds every track's count for
-- that window, so the API reads a single partition and ranks in memory.
-- Written by TrendingChartsStreamingJob (idempotent upserts). TTL'd: real-time data only.
-- TimeWindowCompactionStrategy fits append-mostly, TTL'd time-series data.
CREATE TABLE IF NOT EXISTS music_analytics.track_window_counts (
  country       text,
  window_start  timestamp,
  track_id      text,
  window_end    timestamp,
  streams       bigint,
  listeners     bigint,
  PRIMARY KEY ((country, window_start), track_id)
) WITH default_time_to_live = 172800
  AND compaction = {'class': 'TimeWindowCompactionStrategy',
                    'compaction_window_unit': 'HOURS',
                    'compaction_window_size': 6};

-- Play-count history for a track: "streams per day for the last N days" is one partition scan.
CREATE TABLE IF NOT EXISTS music_analytics.daily_track_stats (
  track_id          text,
  event_date        date,
  artist_id         text,
  streams           bigint,
  unique_listeners  bigint,
  total_ms_played   bigint,
  skip_rate         double,
  PRIMARY KEY ((track_id), event_date)
) WITH CLUSTERING ORDER BY (event_date DESC);

-- Daily chart per country, pre-ranked by the batch job.
CREATE TABLE IF NOT EXISTS music_analytics.daily_top_tracks (
  country     text,
  event_date  date,
  rank        int,
  track_id    text,
  artist_id   text,
  streams     bigint,
  PRIMARY KEY ((country, event_date), rank)
) WITH CLUSTERING ORDER BY (rank ASC);
