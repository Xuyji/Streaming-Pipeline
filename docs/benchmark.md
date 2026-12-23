# Benchmark

**One GitHub-hosted runner, generated events, nothing deployed.** Every number appears twice: first run / second run, on the
same pipeline code. Raw results: [`load-1.json`](../bench/results/load-1.json) ([run 1](https://github.com/Xuyji/Streaming-Pipeline/actions/runs/51196042619)),
[`load-2.json`](../bench/results/load-2.json) ([run 2](https://github.com/Xuyji/Streaming-Pipeline/actions/runs/51198038228)).

## In short

- The streaming job kept up with every rate tried, up to **4,000 events per second**. Its limit was not reached, so it is
  not known.
- At 4,000 events per second, an event reached the chart table in 24 seconds at the median and 40 seconds at the 99th
  percentile. **Most of that is waiting:** the job writes charts every 30 seconds and the data lake every 60.
- After the Spark process was killed for 30 seconds under load, it was back to its normal lag within 26 seconds of the
  restart. **Nothing was lost or counted twice** in either run.

## Setup

| | |
|---|---|
| Machine | `ubuntu-latest` runner, 4 CPUs, 15.6 GiB of memory, shared by everything below |
| Services | One Kafka broker (12 partitions), one Cassandra node, one MinIO server, in Docker |
| Spark | 3.5.3, `local[4]`, 4 GB driver, RocksDB state store |
| Load | 180 seconds at each rate, then a pause until everything is processed |

## Latency and lag

Latency runs from the moment an event is sent until the first finished batch that includes it, in seconds. It covers every
event, not a sample. Lag is the largest number of events sent but not yet in a finished batch.

**Charts in Cassandra (a batch every 30 seconds)**

| Events per second | p50 | p95 | p99 | Largest lag | Longest batch (s) |
|---|---|---|---|---|---|
| 500 | 19.7 / 19.5 | 32.9 / 32.6 | 34.6 / 34.8 | 17,692 / 18,078 | 6.3 / 6.4 |
| 1,000 | 19.3 / 18.8 | 32.7 / 32.4 | 34.3 / 33.8 | 34,391 / 34,171 | 5.2 / 4.5 |
| 2,000 | 20.9 / 20.7 | 34.7 / 34.2 | 36.5 / 35.8 | 74,776 / 74,347 | 8.0 / 7.5 |
| 4,000 | 24.1 / 24.3 | 37.7 / 38.1 | 39.6 / 40.2 | 157,575 / 160,684 | 10.3 / 11.0 |

**Data lake (a batch every 60 seconds)**

| Events per second | p50 | p95 | p99 | Largest lag | Longest batch (s) |
|---|---|---|---|---|---|
| 500 | 32.2 / 31.9 | 59.0 / 58.9 | 61.4 / 61.3 | 30,696 / 30,585 | 3.1 / 2.7 |
| 1,000 | 31.9 / 31.4 | 59.1 / 58.8 | 61.5 / 61.2 | 61,388 / 61,179 | 2.3 / 2.5 |
| 2,000 | 32.0 / 31.5 | 59.2 / 58.8 | 61.6 / 61.2 | 122,769 / 122,342 | 2.3 / 2.4 |
| 4,000 | 32.2 / 32.1 | 59.3 / 59.3 | 61.7 / 61.7 | 245,537 / 248,690 | 2.6 / 2.5 |

The job keeps up when its longest batch is shorter than the time between batches.

## Peak memory (MiB)

| Events per second | Spark | Cassandra | Kafka | MinIO |
|---|---|---|---|---|
| 500 | 2,494 / 2,389 | 1,353 / 1,400 | 662 / 660 | 307 / 307 |
| 1,000 | 2,682 / 2,499 | 1,391 / 1,464 | 885 / 905 | 369 / 365 |
| 2,000 | 3,383 / 2,551 | 1,417 / 1,458 | 959 / 961 | 411 / 408 |
| 4,000 | 3,687 / 2,659 | 1,505 / 1,552 | 977 / 978 | 412 / 406 |

Docker reports these every few seconds, so short peaks can be missed.

## Killing the Spark job

At a steady 1,000 events per second, the Spark container was stopped with `kill -9`, left down for 30 seconds and started
again. Events kept arriving.

| | Charts | Data lake |
|---|---|---|
| Largest lag before the kill | 35,395 / 36,180 | 60,388 / 61,174 |
| Largest lag after the kill | 74,376 / 68,163 | 61,392 / 61,175 |
| Restart to first finished batch | 25.3 s / 23.9 s | 11.9 s / 12.4 s |
| Restart to normal lag | 25.3 s / 23.9 s | 11.9 s / 12.4 s |

The data lake barely noticed. Its batches are a minute apart, so the outage most likely fell between two of them.

## Were the results right?

After each run, the whole Kafka topic was read back and counted again by separate code.

| | Run 1 | Run 2 |
|---|---|---|
| Events sent | 1,679,999 | 1,679,999 |
| Events in the data lake | 1,679,999 | 1,679,999 |
| Different events, after removing duplicates | 1,647,040 | 1,646,907 |
| Chart partitions checked | 459 | 456 |
| Chart partitions with a wrong count | 0 | 0 |

## Not tested

- The highest rate the job can sustain, and runs longer than three minutes per rate.
- A failure of Kafka, Cassandra, MinIO or the machine. Only the Spark process was killed, once per run.
- Load on the Flink job. It has a [correctness check](../README.md#tests) but no benchmark.
- More than one machine, or [AWS](local-vs-aws.md).

## Repeat it

```bash
mvn -B package
docker compose --profile apps down -v     # deletes this project's local data
python3 bench/run.py load                 # about 25 minutes
```

The [Benchmark workflow](../.github/workflows/benchmark.yml) runs the same command.
