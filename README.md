# Music Streaming Pipeline

[![CI](https://github.com/Xuyji/Streaming-Pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Xuyji/Streaming-Pipeline/actions/workflows/ci.yml)

A streaming and batch data pipeline for music listening events, written in Java. It turns raw
playback events into **real-time trending charts**, **daily play counts** and **user listening
sessions**. These are the data products behind features like "Top Charts", "Replay" and
recommendations in a music streaming service.

> **Status:** a portfolio project on generated events. CI runs the unit tests and checks the whole pipeline end to
> end in Docker. Load and recovery are [measured](docs/benchmark.md) on one machine. Nothing here is deployed, on AWS
> or elsewhere: [what local tests can't show](docs/local-vs-aws.md).

**Stack:** Java 17 · Apache Kafka · Spark Structured Streaming · Spark SQL · Apache Flink ·
Apache Cassandra · Amazon S3 (MinIO locally) · Parquet · Docker · Kubernetes (Spark Operator,
Flink Operator) · Maven · GitHub Actions

```mermaid
flowchart LR
    P[event-producer<br/>idempotent Kafka producer] -->|listening-events<br/>12 partitions, keyed by user| K[(Kafka)]
    K --> SS[Spark Structured Streaming]
    SS -->|watermark + dedupe<br/>10-min sliding windows<br/>idempotent upserts| C[(Cassandra<br/>track_window_counts)]
    SS -->|every event, Parquet<br/>by date/country| S3[(S3 data lake)]
    S3 --> B[Spark SQL daily batch<br/>exact dedupe, rollups]
    B --> C2[(Cassandra<br/>daily_track_stats<br/>daily_top_tracks)]
    B --> S3C[(S3 curated tables)]
    K --> F[Flink sessionization<br/>event-time session windows]
    F -->|exactly-once| KS[(Kafka user-sessions)]
    F -->|late events| DLQ[(Kafka late-events DLQ)]
```

## Components

| Module | What it does | Key techniques |
|---|---|---|
| [`event-producer`](event-producer/src/main/java/com/musicdata/producer) | Generates realistic play events: Zipf-distributed track popularity, users per country, **2% duplicate retries**, **3% late arrivals** (offline sync) | Idempotent producer, `acks=all`, LZ4 compression, batching, keyed by user for per-user ordering |
| [`TrendingChartsStreamingJob`](spark-jobs/src/main/java/com/musicdata/spark/TrendingChartsStreamingJob.java) | "Trending now" per country, refreshed every 30s, plus the raw S3 data lake | Event-time watermark, `dropDuplicatesWithinWatermark`, sliding windows, `foreachBatch` upserts, checkpointing, RocksDB state store (Kubernetes config only) |
| [`DailyPlayCountsBatchJob`](spark-jobs/src/main/java/com/musicdata/spark/DailyPlayCountsBatchJob.java) | Source-of-truth daily play counts, skip rate, unique listeners, top-200 per country | Spark SQL window functions, partition pruning, **idempotent backfills** via dynamic partition overwrite, AQE skew handling (Kubernetes config only) |
| [`SkipRateSessionJob`](flink-jobs/src/main/java/com/musicdata/flink/SkipRateSessionJob.java) | Groups each user's plays into sessions and emits session skip rate and listening time (recommendation signals) | Event-time session windows, keyed state with TTL, side outputs for late data, **exactly-once Kafka sink** (two-phase commit) |
| [`cassandra/schema.cql`](cassandra/schema.cql) | Serving tables | Query-driven modelling, partition-key design, TTL, TimeWindowCompactionStrategy, LOCAL_QUORUM |

## Measured results

Two runs on one 4-CPU GitHub runner, with generated events:

| | Result |
|---|---|
| Highest rate tried | 4,000 events per second. The job kept up, so its limit is higher and not known |
| Delay to the chart table at that rate | p50 24 s, p95 38 s, p99 40 s. Most of it is waiting for the next 30-second batch |
| Largest lag at that rate | About 160,000 events for the charts |
| Spark killed for 30 s at 1,000 events per second | Normal lag again within 26 s of the restart |
| Correctness | All 1,679,999 events in the lake and every chart count exact, in both runs |

Method, memory use and what was not tested: [docs/benchmark.md](docs/benchmark.md).

## Design decisions

**Correctness under retries and late data.** Clients retry, and phones sync hours later. The
live chart deduplicates on `event_id` inside a 15-minute watermark, which keeps state bounded, and
drops anything later. The data lake is written before that filter and keeps every event, so the daily
batch job can dedupe the whole day exactly. This is the classic split: a fast approximate view plus a
slower exact view. An event that arrives after its day's batch has run (02:30 UTC in the Kubernetes
schedule) is counted when that date is re-run.

**Effectively-once writes without distributed transactions.** Spark checkpoints its Kafka offsets.
Every Cassandra write is an upsert on a deterministic primary key, so replaying a micro-batch after
a failure overwrites rows instead of double-counting them. Flink uses true exactly-once through
transactional Kafka producers that are tied to its checkpoints. An event up to 5 minutes late makes
Flink emit an updated version of its session, so consumers of `user-sessions` should keep the latest. Event time stands still when no
events arrive at all, so the last sessions before a silence close only when traffic returns.

**Data modelling for reads.** Each Cassandra table answers exactly one API query with a
single-partition read:

* the trending chart for a country and window
* a track's daily history
* the daily top chart for a country

Real-time partitions carry a TTL, so storage doesn't grow without limit.

**Safe reprocessing.** The batch job takes a date argument. Re-running it replaces only that date,
in Cassandra and in S3, so a bug fix can be backfilled over a whole year one day at a time without
touching other partitions.

**Scaling knobs.**

* Kafka partitions set the maximum consumer parallelism.
* `maxOffsetsPerTrigger` caps micro-batch size, so a backlog after an outage drains steadily
  instead of failing the job with out-of-memory errors.
* `spark.sql.shuffle.partitions` is sized to the executor cores.
* Flink parallelism is set per operator.

## Run locally

Prerequisites: JDK 17+, Maven 3.9+, Docker. Spark and Flink run in containers.

```bash
mvn verify                      # build + unit tests (Spark tests run in local mode)
docker compose up -d            # Kafka, Cassandra, MinIO; creates topics, schema, bucket

# 1. Streaming job, then events
docker compose --profile apps up -d spark-streaming
docker compose --profile apps run --rm event-producer --rate 2000 --duration-seconds 120

# 2. Query the trending chart
docker compose exec cassandra cqlsh -e \
  "SELECT window_start, track_id, streams FROM music_analytics.track_window_counts LIMIT 20;"

# 3. Daily batch for a date
docker compose --profile apps run --rm spark-batch $(date -u +%F)

# 4. Flink sessions
docker compose --profile apps up -d flink-sessions
```

## Deploy to Kubernetes

These manifests have not been applied to a cluster. Replace `YOUR_GITHUB_USER` in them with your
registry before use.

```bash
docker build -t ghcr.io/<you>/spark-jobs:1.0.0 spark-jobs   # likewise for event-producer, flink-jobs
kubectl apply -k k8s/
```

* The streaming job runs as a `SparkApplication` that restarts itself on failure.
* The batch job is a nightly `ScheduledSparkApplication`.
* The Flink job is a `FlinkDeployment` that takes a savepoint before each upgrade.

## Tests

CI runs these on every pull request.

```
event-producer   6 tests  popularity skew, duplicate/late generation, per-user country, JSON round-trip
spark-jobs       5 tests  parsing + malformed input, windowed counts, Spark SQL ranking, skip rate,
                          a 40-minute-late event (streaming; skipped on Windows)
flink-jobs       2 tests  session aggregation and window merge
bench            7 tests  latency, lag and recount maths
```

It then starts the real stack from `docker-compose.yml` and runs two checks:

* `python3 bench/run.py e2e` sends 30,000 generated events and two malformed records, then compares every chart count in
  Cassandra, every event in the data lake and the daily tables with a separate recount of the Kafka topic. The daily batch
  runs twice and must give the same result.
* `python3 bench/run.py sessions` sends one listening session with a duplicate and a skip, then an event that is too late.
  Flink must publish exactly one correct session and move the late event to its own topic.

`python3 bench/run.py load` is the [benchmark](docs/benchmark.md), in its own workflow. All three need Docker and the
jars from `mvn package`. Run them on a fresh stack (`docker compose --profile apps down -v` deletes the local data).
